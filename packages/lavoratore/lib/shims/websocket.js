// Server-side WebSockets as in Cloudflare Workers: WebSocketPair, the WebSocket class of its two ends, and Responses
// with status 101 carrying one of them.

import { AsyncResource } from 'node:async_hooks'
import { deserialize, serialize } from 'node:v8'
import { rememberBody } from '../buffered-body.js'

const CONNECTING = 0
const OPEN = 1
const CLOSING = 2
const CLOSED = 3

// Internal operations, used by the bridges which connect an end of a pair to a network socket or to an RPC session
export const kAcceptInternal = Symbol('plt.lavoratore.webSocket.acceptInternal')
export const kClose = Symbol('plt.lavoratore.webSocket.close')
export const kError = Symbol('plt.lavoratore.webSocket.error')
export const kOnClosed = Symbol('plt.lavoratore.webSocket.onClosed')
export const kSetConnection = Symbol('plt.lavoratore.webSocket.setConnection')
export const kHibernate = Symbol('plt.lavoratore.webSocket.hibernate')
export const kAccepted = Symbol('plt.lavoratore.webSocket.accepted')
export const kSendInternal = Symbol('plt.lavoratore.webSocket.sendInternal')

// As on Cloudflare
export const maxAttachmentBytes = 16 * 1024
const maxAutoResponseLength = 2048

const kReceiveMessage = Symbol('plt.lavoratore.webSocket.receiveMessage')
const kReceiveClose = Symbol('plt.lavoratore.webSocket.receiveClose')
const kReceiveError = Symbol('plt.lavoratore.webSocket.receiveError')
const kConstruct = Symbol('plt.lavoratore.webSocket.construct')

const maxReasonBytes = 123

// Hooks set by the Durable Objects runtime: accepted sockets are tracked by the instance accepting them, and messages
// sent by an instance wait for its output gate
const hooks = {
  accepted: null,
  outputGate: null,
  reportError: null
}

export function setWebSocketHooks ({ accepted, outputGate, reportError }) {
  if (accepted !== undefined) hooks.accepted = accepted
  if (outputGate !== undefined) hooks.outputGate = outputGate
  if (reportError !== undefined) hooks.reportError = reportError
}

function reportError (err) {
  if (hooks.reportError) {
    hooks.reportError(err)
  } else {
    process.emitWarning(err)
  }
}

// The attachment of a WebSocket, serialized with the structured clone algorithm and limited as on Cloudflare
function serializeAttachmentValue (value) {
  const serialized = serialize(value)

  if (serialized.length > maxAttachmentBytes) {
    throw new RangeError(`The serialized attachment is ${serialized.length} bytes, larger than the limit of ${maxAttachmentBytes} bytes.`)
  }

  return serialized
}

// As in workerd
function validateCloseCode (code) {
  if (!Number.isInteger(code) || code < 1000 || code >= 5000 || code === 1004 || code === 1005 || code === 1006 || code === 1015) {
    throw new TypeError(`Invalid WebSocket close code: ${code}.`)
  }
}

// Messages are delivered as strings or as ArrayBuffers, which are copied so that later changes by the sender are not
// visible to the receiver
function toMessage (data) {
  if (typeof data === 'string') {
    return data
  }

  if (data instanceof ArrayBuffer) {
    return data.slice(0)
  }

  if (ArrayBuffer.isView(data)) {
    return data.buffer.slice(data.byteOffset, data.byteOffset + data.byteLength)
  }

  throw new TypeError('WebSocket messages must be strings, ArrayBuffers or ArrayBuffer views.')
}

class WebSocketErrorEvent extends Event {
  #message
  #error

  constructor (type, { message = '', error } = {}) {
    super(type)
    this.#message = message
    this.#error = error
  }

  get message () {
    return this.#message
  }

  get error () {
    return this.#error
  }
}

function createCloseEvent (code, reason, wasClean) {
  return new CloseEvent('close', { code, reason, wasClean })
}

const handlerTypes = ['open', 'message', 'close', 'error']

// One end of a WebSocketPair. Each end delivers what is sent on it to the other end, which buffers the events until it
// is accepted, as in workerd.
export class WebSocket extends EventTarget {
  static CONNECTING = CONNECTING
  static OPEN = OPEN
  static CLOSING = CLOSING
  static CLOSED = CLOSED
  static READY_STATE_CONNECTING = CONNECTING
  static READY_STATE_OPEN = OPEN
  static READY_STATE_CLOSING = CLOSING
  static READY_STATE_CLOSED = CLOSED

  #peer = null
  #readyState = OPEN
  #accepted = false
  #internal = false
  #buffered = []
  #dispatch = null
  #closeRequested = false
  #closeSent = false
  #closeReceived = false
  #outgoing = null
  #handlers = new Map()
  #listeners = new WeakMap()
  #onClosed = []
  #url = null
  #protocol = ''
  #extensions = ''
  #attachment = null

  constructor (token) {
    if (token !== kConstruct) {
      throw new TypeError('Illegal constructor. Use WebSocketPair to create server-side WebSockets.')
    }

    super()
  }

  get readyState () {
    return this.#readyState
  }

  get url () {
    return this.#url
  }

  get protocol () {
    return this.#protocol
  }

  get extensions () {
    return this.#extensions
  }

  get CONNECTING () {
    return CONNECTING
  }

  get OPEN () {
    return OPEN
  }

  get CLOSING () {
    return CLOSING
  }

  get CLOSED () {
    return CLOSED
  }

  // Errors thrown by listeners are reported rather than becoming uncaught exceptions, which would stop the thread
  addEventListener (type, listener, options) {
    if (typeof listener !== 'function' && typeof listener?.handleEvent !== 'function') {
      return super.addEventListener(type, listener, options)
    }

    let wrapped = this.#listeners.get(listener)

    if (!wrapped) {
      wrapped = event => {
        try {
          const result = typeof listener === 'function' ? listener.call(this, event) : listener.handleEvent(event)

          if (typeof result?.then === 'function') {
            result.then(null, reportError)
          }
        } catch (err) {
          reportError(err)
        }
      }

      this.#listeners.set(listener, wrapped)
    }

    super.addEventListener(type, wrapped, options)
  }

  removeEventListener (type, listener, options) {
    super.removeEventListener(type, this.#listeners.get(listener) ?? listener, options)
  }

  // Values survive hibernation, since the WebSocket is kept by the host while the object is not active
  serializeAttachment (value) {
    this.#attachment = serializeAttachmentValue(value)
  }

  deserializeAttachment () {
    return this.#attachment === null ? null : deserialize(this.#attachment)
  }

  accept () {
    if (this.#accepted) {
      throw new TypeError('The WebSocket has already been accepted.')
    }

    this.#accepted = true

    // Listeners run in the async context of the call to accept(), i.e. inside the Durable Object which accepted it
    this.#dispatch = AsyncResource.bind(event => this.dispatchEvent(event))
    hooks.accepted?.(this)
    this.#flush()
  }

  send (data) {
    if (!this.#accepted) {
      throw new TypeError('You must call accept() on this WebSocket before sending messages.')
    }

    if (this.#closeRequested || this.#closeSent) {
      throw new TypeError("Can't call WebSocket send() after close().")
    }

    const message = toMessage(data)
    this.#transmit(() => this.#peer?.[kReceiveMessage](message))
  }

  close (code, reason) {
    if (!this.#accepted) {
      throw new TypeError('You must call accept() on this WebSocket before closing it.')
    }

    if (code !== undefined) {
      validateCloseCode(code)
    }

    reason = reason === undefined ? '' : String(reason)

    if (Buffer.byteLength(reason) > maxReasonBytes) {
      throw new TypeError(`The WebSocket close reason must be at most ${maxReasonBytes} bytes.`)
    }

    if (this.#closeRequested || this.#closeSent) {
      return
    }

    this.#closeRequested = true
    this.#transmit(() => this[kClose](code ?? 1005, reason, true))
  }

  // Accepts an end used by Lavoratore itself, which is not tracked by Durable Objects and not subject to output gates
  [kAcceptInternal] () {
    this.#internal = true
    this.#accepted = true
    this.#dispatch = event => this.dispatchEvent(event)
    this.#flush()
  }

  get [kAccepted] () {
    return this.#accepted
  }

  // Accepts a WebSocket for the Hibernation API: its events are passed to handler rather than to listeners
  [kHibernate] (handler) {
    this.#accepted = true
    this.#dispatch = handler
    this.#flush()
  }

  // Sends a message bypassing the output gate, used for automatic responses
  [kSendInternal] (data) {
    if (!this.#closeRequested && !this.#closeSent) {
      this.#peer?.[kReceiveMessage](toMessage(data))
    }
  }

  // Sends a close frame to the other end without validating it, i.e. to forward the close of a network socket
  [kClose] (code, reason, wasClean) {
    if (this.#closeSent) {
      return
    }

    this.#closeSent = true

    if (this.#readyState === OPEN) {
      this.#readyState = CLOSING
    }

    this.#peer?.[kReceiveClose](code, reason, wasClean)

    if (this.#closeReceived) {
      this.#setClosed()
    }
  }

  // Delivers an error event to the other end
  [kError] (message) {
    this.#peer?.[kReceiveError](message)
  }

  // Invoked once the socket is closed in both directions, or the other end closed abnormally
  [kOnClosed] (fn) {
    if (this.#readyState === CLOSED) {
      queueMicrotask(fn)
    } else {
      this.#onClosed.push(fn)
    }
  }

  [kSetConnection] ({ url, protocol, extensions }) {
    this.#url = url ?? null
    this.#protocol = protocol ?? ''
    this.#extensions = extensions ?? ''
  }

  [kReceiveMessage] (data) {
    if (!this.#closeReceived) {
      this.#enqueue(() => new MessageEvent('message', { data }))
    }
  }

  // Close frames are answered automatically, as browsers do and as workerd does with web_socket_auto_reply_to_close
  [kReceiveClose] (code, reason, wasClean) {
    if (this.#closeReceived) {
      return
    }

    this.#closeReceived = true

    this.#enqueue(() => {
      if (!this.#closeSent) {
        this[kClose](code, reason, wasClean)
      }

      this.#setClosed()
      return createCloseEvent(code, reason, wasClean)
    })
  }

  [kReceiveError] (message) {
    this.#enqueue(() => new WebSocketErrorEvent('error', { message, error: new Error(message) }))
  }

  #setClosed () {
    if (this.#readyState === CLOSED) {
      return
    }

    this.#readyState = CLOSED

    for (const fn of this.#onClosed.splice(0)) {
      queueMicrotask(fn)
    }
  }

  // Outgoing frames wait for the output gate of the Durable Object sending them, in order
  #transmit (fn) {
    const gate = this.#internal ? null : hooks.outputGate?.()

    if (!gate && !this.#outgoing) {
      fn()
      return
    }

    const outgoing = (this.#outgoing ?? Promise.resolve())
      .then(() => gate)
      .then(fn, () => {
        // The instance was reset, so the frame is never sent. Its sockets are closed.
      })
      .finally(() => {
        if (this.#outgoing === outgoing) {
          this.#outgoing = null
        }
      })

    this.#outgoing = outgoing
  }

  // Events are created when they are dispatched, so that state changes happen in order with them
  #enqueue (createEvent) {
    if (!this.#accepted) {
      this.#buffered.push(createEvent)
      return
    }

    queueMicrotask(() => this.#dispatch(createEvent()))
  }

  #flush () {
    for (const createEvent of this.#buffered.splice(0)) {
      queueMicrotask(() => this.#dispatch(createEvent()))
    }
  }

  static [kConstruct] (peer) {
    const socket = new WebSocket(kConstruct)

    if (peer) {
      socket.#peer = peer
      peer.#peer = socket
    }

    return socket
  }
}

for (const type of handlerTypes) {
  Object.defineProperty(WebSocket.prototype, `on${type}`, {
    configurable: true,
    enumerable: true,
    get () {
      return getHandler(this, type)
    },
    set (handler) {
      setHandler(this, type, handler)
    }
  })
}

const handlers = new WeakMap()

function getHandler (socket, type) {
  return handlers.get(socket)?.get(type)?.handler ?? null
}

function setHandler (socket, type, handler) {
  let map = handlers.get(socket)

  if (!map) {
    map = new Map()
    handlers.set(socket, map)
  }

  let entry = map.get(type)

  if (!entry) {
    entry = { handler: null }
    entry.listener = event => entry.handler?.call(socket, event)
    map.set(type, entry)
    socket.addEventListener(type, entry.listener)
  }

  entry.handler = typeof handler === 'function' ? handler : null
}

export class WebSocketPair {
  constructor () {
    const client = WebSocket[kConstruct]()
    const server = WebSocket[kConstruct](client)

    this[0] = client
    this[1] = server
  }

  * [Symbol.iterator] () {
    yield this[0]
    yield this[1]
  }
}

// The automatic response of the Hibernation API: messages equal to request are answered with response, without waking
// the object
export class WebSocketRequestResponsePair {
  #request
  #response

  constructor (request, response) {
    if (typeof request !== 'string' || typeof response !== 'string') {
      throw new TypeError('The request and the response of a WebSocketRequestResponsePair must be strings.')
    }

    if (request.length > maxAutoResponseLength || response.length > maxAutoResponseLength) {
      throw new RangeError(`The request and the response of a WebSocketRequestResponsePair must be at most ${maxAutoResponseLength} characters.`)
    }

    this.#request = request
    this.#response = response
  }

  get request () {
    return this.#request
  }

  get response () {
    return this.#response
  }
}

// Responses with status 101. Node.js rejects the status, so a 101 Response is created as a 200 one with an own status,
// and the socket is returned by the webSocket getter installed on the prototype.
const kOriginalResponse = Symbol.for('plt.lavoratore.OriginalResponse')
const OriginalResponse = globalThis[kOriginalResponse] ?? globalThis.Response
const webSockets = new WeakMap()

export function getWebSocket (response) {
  return response && typeof response === 'object' ? (webSockets.get(response) ?? null) : null
}

export function createWebSocketResponse (webSocket, { status, statusText, headers } = {}, newTarget = OriginalResponse) {
  if (status !== 101) {
    throw new RangeError('Responses with a WebSocket must have status 101.')
  }

  if (!(webSocket instanceof WebSocket)) {
    throw new TypeError('The webSocket of a Response must be an end of a WebSocketPair.')
  }

  const response = Reflect.construct(OriginalResponse, [null, { status: 200, statusText, headers }], newTarget)
  Object.defineProperties(response, {
    status: { value: 101, configurable: true },
    ok: { value: false, configurable: true }
  })

  webSockets.set(response, webSocket)
  return response
}

// A constructor sharing the prototype of the original Response, rather than a subclass: Cap'n Web recognizes Responses
// by their prototype, and so does code comparing it, so every Response must keep the original one
function Response (body, init) {
  if (!new.target) {
    throw new TypeError("Class constructor Response cannot be invoked without 'new'")
  }

  const newTarget = new.target === Response ? OriginalResponse : new.target
  const webSocket = init?.webSocket

  if (webSocket !== undefined && webSocket !== null) {
    if (body !== undefined && body !== null) {
      throw new TypeError('Responses with a WebSocket cannot have a body.')
    }

    return createWebSocketResponse(webSocket, init, newTarget)
  }

  const response = Reflect.construct(OriginalResponse, [body, init], newTarget)

  if (typeof body === 'string') {
    rememberBody(response, body)
  }

  return response
}

Response.prototype = OriginalResponse.prototype
Object.setPrototypeOf(Response, OriginalResponse)

// Response.json() of the original class does not go through the constructor above: this one does, so that its body is
// remembered too. The data is serialized once, here or by the original: an initializer the original has its own
// errors for is left to it before anything is serialized.
Response.json = function json (data, init = {}) {
  if (init === null || typeof init !== 'object') {
    return OriginalResponse.json(data, init)
  }

  const body = JSON.stringify(data)

  // As the original does for what has no JSON, i.e. undefined, a function or a symbol
  if (body === undefined) {
    throw new TypeError('Value is not JSON serializable')
  }

  const headers = new Headers(init.headers)

  if (!headers.has('content-type')) {
    headers.set('content-type', 'application/json')
  }

  // The members of a ResponseInit are read one by one, as the original does: the initializer can be a Response, whose
  // status and status text are getters of its prototype, which a spread would leave out
  return new Response(body, { status: init.status, statusText: init.statusText, headers, webSocket: init.webSocket })
}

// The WebSocket client of Node.js, whose messages wait for the output gate of the Durable Object sending them, in order,
// like those of the ends of a pair and fetch() requests
const OriginalWebSocket = globalThis[Symbol.for('plt.lavoratore.OriginalWebSocket')] ?? globalThis.WebSocket

function copyMessage (data) {
  if (data instanceof ArrayBuffer) {
    return data.slice(0)
  }

  if (ArrayBuffer.isView(data)) {
    return new Uint8Array(data.buffer.slice(data.byteOffset, data.byteOffset + data.byteLength))
  }

  return data
}

// The attachments of the clients, which are not hibernated: kept for the life of the socket
const clientAttachments = new WeakMap()

export class GatedWebSocket extends OriginalWebSocket {
  #outgoing = null

  // In workerd the clients and the ends of a pair are one class, so code can call
  // WebSocket.prototype.serializeAttachment.call(ws, value) on any socket: these methods accept the ends of a pair too
  serializeAttachment (value) {
    if (this instanceof WebSocket) {
      return this.serializeAttachment(value)
    }

    clientAttachments.set(this, serializeAttachmentValue(value))
  }

  deserializeAttachment () {
    if (this instanceof WebSocket) {
      return this.deserializeAttachment()
    }

    const serialized = clientAttachments.get(this)
    return serialized === undefined ? null : deserialize(serialized)
  }

  send (data) {
    // Sending while connecting throws, as usual
    if (this.readyState === OriginalWebSocket.CONNECTING) {
      return super.send(data)
    }

    const gate = hooks.outputGate?.()

    if (!gate && !this.#outgoing) {
      return super.send(data)
    }

    // The caller might change the buffer after send() returns
    const message = copyMessage(data)
    this.#queue(gate, () => super.send(message))
  }

  close (code, reason) {
    if (!this.#outgoing) {
      return super.close(code, reason)
    }

    this.#queue(null, () => super.close(code, reason))
  }

  #queue (gate, fn) {
    const outgoing = (this.#outgoing ?? Promise.resolve())
      .then(() => gate)
      .then(fn)
      .catch(reportError)
      .finally(() => {
        if (this.#outgoing === outgoing) {
          this.#outgoing = null
        }
      })

    this.#outgoing = outgoing
  }
}

Object.defineProperty(GatedWebSocket, 'name', { value: 'WebSocket' })

// Installs WebSocketPair, WebSocketRequestResponsePair and the Response constructor in the current thread. The global WebSocket stays the client of
// Node.js: it is replaced by a subclass whose messages wait for the output gate of Durable Objects.
export function installWebSocketGlobals () {
  if (globalThis[kOriginalResponse]) {
    return
  }

  globalThis[kOriginalResponse] = OriginalResponse
  globalThis[Symbol.for('plt.lavoratore.OriginalWebSocket')] = OriginalWebSocket
  globalThis.WebSocket = GatedWebSocket

  Object.defineProperty(OriginalResponse.prototype, 'webSocket', {
    configurable: true,
    enumerable: true,
    get () {
      return webSockets.get(this) ?? null
    }
  })

  globalThis.Response = Response
  globalThis.WebSocketPair = WebSocketPair
  globalThis.WebSocketRequestResponsePair = WebSocketRequestResponsePair
}
