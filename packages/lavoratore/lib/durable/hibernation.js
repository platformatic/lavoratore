// The WebSocket Hibernation API. The host keeps a record per object with hibernatable WebSockets, which outlives the
// instance: the sockets (whose attachments are stored on them), their tags, the automatic response and the event
// timeout. Events are delivered by the host through Instance.dispatch, activating the object again when needed.

import { kAccepted, kClose, kHibernate, kSendInternal, WebSocket, WebSocketRequestResponsePair } from '../shims/websocket.js'

// As on Cloudflare
export const maxWebSockets = 32768
const maxTags = 10
const maxTagLength = 256
const maxEventTimeout = 7 * 24 * 60 * 60 * 1000

export class HibernationRecord {
  #sockets
  #onEvent
  #onLost

  // Set by the host while the object is hibernated: the instance was evicted, and the host keeps its lease
  hibernated = false
  token = null
  // The ID of the lease the host keeps for the object, see LocalRegistry.acquireLease()
  leaseId = null
  leaseValidUntil = 0
  // The object was evicted without hibernatable WebSockets, and the host keeps its lease until dormantUntil, see
  // DurableObjectsHost: the record is then only what holds the lease
  dormant = false
  dormantUntil = 0
  releasing = null
  dropped = false
  autoResponse = null
  eventTimeout = null
  queue = Promise.resolve()

  constructor ({ objectKey, className, id, name, onEvent, onLost }) {
    this.objectKey = objectKey
    this.className = className
    this.id = id
    this.name = name
    this.#sockets = new Map()
    this.#onEvent = onEvent
    this.#onLost = onLost
  }

  get size () {
    return this.#sockets.size
  }

  // Used by the lease renewal of the host, like instances
  get closing () {
    return this.dropped
  }

  fail (err) {
    this.#onLost(this, err)
    return err
  }

  accept (ws, tags = []) {
    if (!(ws instanceof WebSocket)) {
      throw new TypeError('acceptWebSocket() expects the server end of a WebSocketPair.')
    }

    if (ws[kAccepted]) {
      throw new TypeError('The WebSocket has already been accepted.')
    }

    if (!Array.isArray(tags) || tags.some(tag => typeof tag !== 'string')) {
      throw new TypeError('The tags of a WebSocket must be an array of strings.')
    }

    if (tags.length > maxTags) {
      throw new RangeError(`A WebSocket can have at most ${maxTags} tags.`)
    }

    if (tags.some(tag => tag.length > maxTagLength)) {
      throw new RangeError(`The tags of a WebSocket must be at most ${maxTagLength} characters.`)
    }

    if (this.#sockets.size >= maxWebSockets) {
      throw new RangeError(`A Durable Object can accept at most ${maxWebSockets} WebSockets.`)
    }

    this.#sockets.set(ws, { tags: Array.from(new Set(tags)), autoResponseAt: null })
    ws[kHibernate](event => this.#receive(ws, event))
  }

  getWebSockets (tag) {
    const sockets = []

    for (const [ws, { tags }] of this.#sockets) {
      if (tag === undefined || tags.includes(tag)) {
        sockets.push(ws)
      }
    }

    return sockets
  }

  getTags (ws) {
    const entry = this.#sockets.get(ws)

    if (!entry) {
      throw new TypeError('getTags() can only be called on a WebSocket accepted with ctx.acceptWebSocket().')
    }

    return [...entry.tags]
  }

  setAutoResponse (pair) {
    if (pair !== undefined && pair !== null && !(pair instanceof WebSocketRequestResponsePair)) {
      throw new TypeError('setWebSocketAutoResponse() expects a WebSocketRequestResponsePair.')
    }

    this.autoResponse = pair ?? null
  }

  getAutoResponseTimestamp (ws) {
    return this.#sockets.get(ws)?.autoResponseAt ?? null
  }

  setEventTimeout (timeout) {
    if (timeout !== undefined && timeout !== null && (!Number.isInteger(timeout) || timeout < 0 || timeout > maxEventTimeout)) {
      throw new RangeError(`The hibernatable WebSocket event timeout must be an integer between 0 and ${maxEventTimeout} milliseconds.`)
    }

    this.eventTimeout = timeout || null
  }

  // Closes all the sockets, i.e. with 1012 when the host gives up the object. Their events are not delivered anymore.
  close (code, reason) {
    this.dropped = true

    for (const ws of this.#sockets.keys()) {
      ws[kClose](code, reason, true)
    }

    this.#sockets.clear()
  }

  #receive (ws, event) {
    if (this.dropped) {
      return
    }

    const entry = this.#sockets.get(ws)

    switch (event.type) {
      case 'message':
        // Automatic responses do not wake the object
        if (this.autoResponse && event.data === this.autoResponse.request && entry) {
          ws[kSendInternal](this.autoResponse.response)
          entry.autoResponseAt = new Date()
          return
        }

        this.#onEvent(this, ws, 'message', [event.data])
        break
      case 'close':
        this.#sockets.delete(ws)
        this.#onEvent(this, ws, 'close', [event.code, event.reason, event.wasClean])
        break
      case 'error':
        this.#onEvent(this, ws, 'error', [event.error ?? new Error(event.message)])
        break
    }
  }
}
