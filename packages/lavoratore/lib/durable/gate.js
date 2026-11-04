import { AsyncLocalStorage } from 'node:async_hooks'

// The Durable Object instance running the current code, used by the output gate
export const instanceStorage = new AsyncLocalStorage()

// The output gate of the calls which leave an instance: outgoing fetch() requests, calls to other Durable Objects and
// calls through service bindings. Writes the instance made before the call must be durable before the call is sent.
//
// Commits the pending writes, which throws if the storage failed, and returns null when the call can leave right away,
// or a promise which resolves once the writes are replicated. Outside of an instance, it does nothing.
export function outputGate () {
  return instanceStorage.getStore()?.outputGate() ?? null
}

// Invokes fn once the output gate opens. The result is the result of fn when the gate is open, so RPC promises keep
// their pipelining with local storage, or a promise otherwise.
export function afterOutputGate (fn) {
  let gate

  try {
    gate = outputGate()
  } catch (err) {
    return Promise.reject(err)
  }

  return gate === null ? fn() : gate.then(fn)
}
