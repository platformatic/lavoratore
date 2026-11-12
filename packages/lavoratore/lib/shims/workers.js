// Minimal implementation of the "cloudflare:workers" module, provided to Workers running inside a Watt thread.

import { RpcTarget } from 'capnweb'
import { WebSocketPair, WebSocketRequestResponsePair } from './websocket.js'

export { RpcTarget, WebSocketPair, WebSocketRequestResponsePair }

const pending = new Set()

export const env = {}

// The loopback bindings of the Worker, one factory per class entrypoint, the same object as ctx.exports. Filled by the
// runtime once the Worker module is loaded.
export const exports = {}

export function waitUntil (promise) {
  const tracked = Promise.resolve(promise)
    .catch(() => {})
    .finally(() => pending.delete(tracked))

  pending.add(tracked)
}

export function drainWaitUntil () {
  return Promise.allSettled(Array.from(pending))
}

export function createExecutionContext ({ props, exports } = {}) {
  return {
    props: props ?? {},
    exports: exports ?? {},
    waitUntil,
    passThroughOnException () {}
  }
}

export class WorkerEntrypoint extends RpcTarget {
  constructor (ctx, env) {
    super()
    this.ctx = ctx
    this.env = env
  }
}

export class DurableObject extends RpcTarget {
  constructor (ctx, env) {
    super()
    this.ctx = ctx
    this.env = env
  }
}

export class WorkflowEntrypoint extends RpcTarget {
  constructor (ctx, env) {
    super()
    this.ctx = ctx
    this.env = env
  }
}
