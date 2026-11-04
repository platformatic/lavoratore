// Connects the WebSockets of Workers to network sockets, with ws: upgrades received by the HTTP server of the
// application, and WebSockets opened by Workers with fetch()

import { STATUS_CODES } from 'node:http'
import { WebSocket as NodeWebSocket, WebSocketServer } from 'ws'
import {
  createWebSocketResponse,
  getWebSocket,
  kAcceptInternal,
  kClose,
  kError,
  kSetConnection,
  WebSocketPair
} from './shims/websocket.js'

export const maxPayload = 32 * 1024 * 1024

const kFetchUpgradeWrapped = Symbol.for('plt.lavoratore.fetchUpgradeWrapped')

// Headers which ws sets itself during the handshake
const handshakeHeaders = new Set([
  'connection',
  'upgrade',
  'host',
  'sec-websocket-accept',
  'sec-websocket-extensions',
  'sec-websocket-key',
  'sec-websocket-protocol',
  'sec-websocket-version',
  'content-length',
  'transfer-encoding'
])

// ws only sends the close codes which the protocol allows on the wire
function isValidWireCode (code) {
  return (code >= 1000 && code <= 1014 && code !== 1004 && code !== 1005 && code !== 1006) || (code >= 3000 && code <= 4999)
}

export function isWebSocketUpgrade (headers) {
  return headers.get('upgrade')?.toLowerCase() === 'websocket'
}

// Relays messages, closes and errors between a network socket and an end of a pair, which is accepted here
export function bridgeWebSocket (ws, end) {
  let closed = false

  end[kAcceptInternal]()

  end.addEventListener('message', ({ data }) => {
    if (ws.readyState === NodeWebSocket.OPEN) {
      ws.send(data)
    }
  })

  end.addEventListener('close', ({ code, reason, wasClean }) => {
    if (closed) {
      return
    }

    closed = true

    if (!wasClean || code === 1006) {
      ws.terminate()
    } else if (isValidWireCode(code)) {
      ws.close(code, reason)
    } else {
      ws.close()
    }
  })

  ws.on('message', (data, isBinary) => {
    if (closed) {
      return
    }

    try {
      end.send(isBinary ? data : data.toString())
    } catch {
      // The other end is closing
    }
  })

  ws.on('error', err => {
    end[kError](err.message)
  })

  ws.on('close', (code, reason) => {
    if (closed) {
      return
    }

    closed = true
    end[kClose](code, reason.toString(), code !== 1006)
  })
}

// Writes a response which is not an upgrade on a socket which received one, and closes it
export async function writeRawResponse (socket, response) {
  const body = response.body ? Buffer.from(await response.arrayBuffer()) : null
  const lines = [`HTTP/1.1 ${response.status} ${response.statusText || STATUS_CODES[response.status] || ''}`]

  for (const [name, value] of response.headers) {
    if (name !== 'set-cookie' && name !== 'connection' && name !== 'content-length' && name !== 'transfer-encoding') {
      lines.push(`${name}: ${value}`)
    }
  }

  for (const cookie of response.headers.getSetCookie()) {
    lines.push(`set-cookie: ${cookie}`)
  }

  lines.push(`content-length: ${body?.length ?? 0}`, 'connection: close', '', '')

  if (socket.destroyed) {
    return
  }

  socket.write(lines.join('\r\n'))
  socket.end(body ?? undefined)
}

export function writeRawError (socket, status) {
  const text = STATUS_CODES[status]

  if (!socket.destroyed) {
    socket.end(`HTTP/1.1 ${status} ${text}\r\ncontent-type: text/plain\r\ncontent-length: ${Buffer.byteLength(text)}\r\nconnection: close\r\n\r\n${text}`)
  }
}

// Completes the upgrades of the HTTP server of an application for which the Worker returned a 101 Response
export class UpgradeHandler {
  #wss
  #responses
  #sockets

  constructor () {
    this.#responses = new WeakMap()
    this.#sockets = new Set()

    this.#wss = new WebSocketServer({
      noServer: true,
      maxPayload,
      // The Worker selects the protocol, by setting the header in its Response
      handleProtocols: (_, req) => this.#responses.get(req)?.headers.get('sec-websocket-protocol') ?? false
    })

    // Other headers of the Response are sent with the handshake, i.e. cookies
    this.#wss.on('headers', (headers, req) => {
      const response = this.#responses.get(req)

      if (!response) {
        return
      }

      for (const [name, value] of response.headers) {
        if (!handshakeHeaders.has(name) && name !== 'set-cookie') {
          headers.push(`${name}: ${value}`)
        }
      }

      for (const cookie of response.headers.getSetCookie()) {
        headers.push(`set-cookie: ${cookie}`)
      }
    })
  }

  get size () {
    return this.#sockets.size
  }

  // Returns false if the response is not an upgrade
  upgrade (req, socket, head, response) {
    const end = getWebSocket(response)

    if (response.status !== 101 || !end) {
      return false
    }

    this.#responses.set(req, response)

    // ws answers invalid handshakes with an error, without invoking the callback: the end is closed abnormally
    let upgraded = false
    socket.once('close', () => {
      if (!upgraded) {
        end[kAcceptInternal]()
        end[kClose](1006, '', false)
      }
    })

    this.#wss.handleUpgrade(req, socket, head, ws => {
      upgraded = true
      this.#sockets.add(ws)
      ws.once('close', () => this.#sockets.delete(ws))
      bridgeWebSocket(ws, end)
    })

    return true
  }

  // Closes the open sockets with 1001 (going away), and terminates those which do not complete the close handshake
  async close (timeout = 1000) {
    const sockets = Array.from(this.#sockets)

    await Promise.all(
      sockets.map(ws => {
        if (ws.readyState === NodeWebSocket.CLOSED) {
          return null
        }

        const { promise, resolve } = Promise.withResolvers()
        const timer = setTimeout(() => {
          ws.terminate()
          resolve()
        }, timeout)

        ws.once('close', () => {
          clearTimeout(timer)
          resolve()
        })

        ws.close(1001, 'Going Away')
        return promise
      })
    )
  }
}

// Opens a WebSocket to a server, for fetch() with "Upgrade: websocket". As on Cloudflare, the response has status 101
// and its webSocket must be accepted by the caller.
export function connectWebSocket (request) {
  const url = new URL(request.url)

  if (url.protocol === 'http:') {
    url.protocol = 'ws:'
  } else if (url.protocol === 'https:') {
    url.protocol = 'wss:'
  } else if (url.protocol !== 'ws:' && url.protocol !== 'wss:') {
    return Promise.reject(new TypeError(`Fetch API cannot load: ${request.url}`))
  }

  const headers = {}

  for (const [name, value] of request.headers) {
    if (!handshakeHeaders.has(name)) {
      headers[name] = value
    }
  }

  const protocols = (request.headers.get('sec-websocket-protocol') ?? '')
    .split(',')
    .map(protocol => protocol.trim())
    .filter(Boolean)

  const { promise, resolve, reject } = Promise.withResolvers()
  const signal = request.signal

  if (signal?.aborted) {
    return Promise.reject(signal.reason)
  }

  const ws = new NodeWebSocket(url, protocols, { headers, maxPayload, followRedirects: false })
  let handshake = null

  const onAbort = () => {
    ws.terminate()
    reject(signal.reason)
  }

  signal?.addEventListener('abort', onAbort, { once: true })

  ws.once('upgrade', res => {
    handshake = res
  })

  ws.once('open', () => {
    signal?.removeEventListener('abort', onAbort)

    const [client, end] = new WebSocketPair()
    client[kSetConnection]({ url: url.href, protocol: ws.protocol, extensions: ws.extensions })
    bridgeWebSocket(ws, end)

    const responseHeaders = new Headers()

    for (const [name, value] of Object.entries(handshake?.headers ?? {})) {
      for (const item of Array.isArray(value) ? value : [value]) {
        responseHeaders.append(name, item)
      }
    }

    resolve(createWebSocketResponse(client, { status: 101, statusText: handshake?.statusMessage, headers: responseHeaders }))
  })

  // The server did not upgrade the connection: its response is returned as is
  ws.once('unexpected-response', (req, res) => {
    signal?.removeEventListener('abort', onAbort)

    const chunks = []
    res.on('data', chunk => chunks.push(chunk))
    res.once('error', err => reject(new TypeError('fetch failed', { cause: err })))
    res.once('end', () => {
      const responseHeaders = new Headers()

      for (let i = 0; i < res.rawHeaders.length; i += 2) {
        responseHeaders.append(res.rawHeaders[i], res.rawHeaders[i + 1])
      }

      const body = chunks.length > 0 && res.statusCode !== 204 && res.statusCode !== 304 ? Buffer.concat(chunks) : null
      resolve(new Response(body, { status: res.statusCode, statusText: res.statusMessage, headers: responseHeaders }))
      req.destroy()
    })
  })

  ws.once('error', err => {
    signal?.removeEventListener('abort', onAbort)
    reject(new TypeError('fetch failed', { cause: err }))
  })

  return promise
}

// Makes fetch() open a WebSocket when the request has "Upgrade: websocket", as on Cloudflare
export function wrapFetchForWebSockets () {
  if (globalThis[kFetchUpgradeWrapped]) {
    return
  }

  globalThis[kFetchUpgradeWrapped] = true
  const originalFetch = globalThis.fetch

  globalThis.fetch = function fetch (input, init) {
    // The headers of init replace those of the request. Only the headers are read, since creating a Request would
    // consume the body of the input.
    const headers = init?.headers ?? (input instanceof Request ? input.headers : null)

    if (headers) {
      let request = null

      try {
        if (isWebSocketUpgrade(headers instanceof Headers ? headers : new Headers(headers))) {
          request = new Request(input, init)
        }
      } catch (err) {
        return Promise.reject(err)
      }

      if (request) {
        return connectWebSocket(request)
      }
    }

    return originalFetch.apply(this, arguments)
  }
}
