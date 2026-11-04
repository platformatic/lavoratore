// WebSockets returned by the fetch handler of a Durable Object. Cap'n Web cannot carry a 101 Response, so the owner
// sends a tagged object instead, whose socket is an RpcTarget around the end of the pair returned by the object. The
// caller turns it back into a 101 Response with a local WebSocket wired to that RpcTarget. Every thread which forwards
// the object (i.e. between members) wraps the socket in a relay, which closes the caller side when its session to the
// owner breaks.

import { RpcTarget } from 'capnweb'
import {
  createWebSocketResponse,
  getWebSocket,
  kAcceptInternal,
  kClose,
  kError,
  WebSocketPair
} from '../shims/websocket.js'

const kTag = 'plt:lavoratore:webSocket'

// The listener calls of sockets being closed. Shutdown waits for them, so the callers see the close codes.
const pendingCloses = new Set()

function track (promise) {
  const tracked = Promise.resolve(promise)
    .catch(() => {})
    .finally(() => pendingCloses.delete(tracked))

  pendingCloses.add(tracked)
  return tracked
}

export function flushWebSocketCloses () {
  return Promise.allSettled(Array.from(pendingCloses))
}

function dispose (stub) {
  try {
    stub?.[Symbol.dispose]?.()
  } catch {
    // Already disposed or broken
  }
}

// Calls a method of a remote listener or socket, ignoring failures: a broken session is handled by onRpcBroken and by
// disposal
function notify (stub, method, ...args) {
  try {
    return Promise.resolve(stub[method](...args)).catch(() => {})
  } catch {
    return Promise.resolve()
  }
}

export function isWebSocketResult (value) {
  return value !== null && typeof value === 'object' && value[kTag] === true
}

// On the owner: the end of the pair returned by the object, exposed to the caller
class SocketBridge extends RpcTarget {
  #end
  #listener
  #closed

  constructor (end) {
    super()
    this.#end = end
    this.#listener = null
    this.#closed = false
  }

  subscribe (listener) {
    if (this.#listener || this.#closed) {
      throw new TypeError('The WebSocket already has a listener.')
    }

    // Stubs received as arguments are disposed when the call returns
    this.#listener = listener.dup()
    this.#listener.onRpcBroken?.(() => this.#lost())

    const end = this.#end

    end.addEventListener('message', ({ data }) => {
      if (!this.#closed) {
        notify(this.#listener, 'message', data)
      }
    })

    end.addEventListener('error', ({ message }) => {
      if (!this.#closed) {
        notify(this.#listener, 'error', message)
      }
    })

    end.addEventListener('close', ({ code, reason, wasClean }) => {
      if (this.#closed) {
        return
      }

      this.#closed = true
      const listener = this.#listener
      track(notify(listener, 'close', code, reason, wasClean).finally(() => dispose(listener)))
    })

    end[kAcceptInternal]()
  }

  send (data) {
    if (!this.#closed) {
      try {
        this.#end.send(data)
      } catch {
        // The object closed the socket
      }
    }
  }

  close (code, reason, wasClean) {
    if (this.#closed) {
      return
    }

    this.#closed = true
    this.#end[kClose](code, reason, wasClean)
    dispose(this.#listener)
  }

  error (message) {
    if (!this.#closed) {
      this.#end[kError](message)
    }
  }

  // The caller disposed its stub, or its session broke
  [Symbol.dispose] () {
    this.#lost()
  }

  #lost () {
    if (!this.#closed) {
      this.#closed = true
      this.#end[kAcceptInternal]?.()
      this.#end[kClose](1006, '', false)
    }

    dispose(this.#listener)
  }
}

// On a thread forwarding the result of the owner: closes the caller side with 1006 when the session to the owner breaks,
// which Cap'n Web does not propagate through intermediaries
class SocketRelay extends RpcTarget {
  #inner
  #listener
  #closed

  constructor (inner) {
    super()
    this.#inner = inner
    this.#listener = null
    this.#closed = false
    inner.onRpcBroken?.(() => this.#lost())
  }

  subscribe (listener) {
    this.#listener = typeof listener.dup === 'function' ? listener.dup() : listener
    return this.#inner.subscribe(this.#listener)
  }

  send (data) {
    return this.#inner.send(data)
  }

  close (code, reason, wasClean) {
    this.#closed = true
    return this.#inner.close(code, reason, wasClean)
  }

  error (message) {
    return this.#inner.error(message)
  }

  [Symbol.dispose] () {
    this.#closed = true
    dispose(this.#inner)
    dispose(this.#listener)
  }

  #lost () {
    if (this.#closed) {
      return
    }

    this.#closed = true
    const listener = this.#listener

    if (listener) {
      track(notify(listener, 'close', 1006, '', false).finally(() => dispose(listener)))
    }
  }
}

// On the owner: converts a 101 Response returned by the fetch handler of an object, which Cap'n Web cannot carry
export function toRpcResult (response) {
  const end = getWebSocket(response)

  if (!end || response.status !== 101) {
    return response
  }

  return {
    [kTag]: true,
    status: 101,
    statusText: response.statusText,
    headers: Array.from(response.headers),
    socket: new SocketBridge(end)
  }
}

// On every thread receiving the result from another thread, see SocketRelay
export function relayResult (result) {
  if (!isWebSocketResult(result)) {
    return result
  }

  return {
    [kTag]: true,
    status: result.status,
    statusText: result.statusText,
    headers: result.headers,
    socket: new SocketRelay(result.socket)
  }
}

// On the caller: returns a 101 Response whose webSocket is connected to the socket of the owner
export function fromRpcResult (result) {
  if (!isWebSocketResult(result)) {
    return result
  }

  const remote = result.socket
  const [client, local] = new WebSocketPair()
  let closed = false

  const close = (code, reason, wasClean) => {
    if (!closed) {
      closed = true
      local[kClose](code, reason, wasClean)
    }
  }

  // The owner delivers the events of its end through this listener
  class Listener extends RpcTarget {
    message (data) {
      if (!closed) {
        try {
          local.send(data)
        } catch {
          // Closing
        }
      }
    }

    close (code, reason, wasClean) {
      close(code, reason, wasClean)
      dispose(remote)
    }

    error (message) {
      if (!closed) {
        local[kError](message)
      }
    }

    // The owner disposed it, or the session to the owner broke
    [Symbol.dispose] () {
      close(1006, '', false)
    }
  }

  local.addEventListener('message', ({ data }) => {
    if (!closed) {
      notify(remote, 'send', data)
    }
  })

  local.addEventListener('close', ({ code, reason, wasClean }) => {
    if (closed) {
      return
    }

    closed = true
    notify(remote, 'close', code, reason, wasClean).finally(() => dispose(remote))
  })

  local[kAcceptInternal]()

  Promise.resolve()
    .then(() => remote.subscribe(new Listener()))
    .catch(() => close(1006, '', false))

  return createWebSocketResponse(client, { status: 101, statusText: result.statusText, headers: result.headers })
}
