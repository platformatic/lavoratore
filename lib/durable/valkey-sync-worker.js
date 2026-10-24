import { workerData } from 'node:worker_threads'
import { ValkeyRegistry } from './valkey.js'

// Renews leases on behalf of a host thread which waits synchronously for the result, see SyncLeaseRenewer
const { port, signal, options } = workerData
const noop = () => {}
const registry = new ValkeyRegistry({ ...options, logger: { warn: noop, debug: noop } })

port.on('message', async ({ id, owner, ttl, objectKeys }) => {
  try {
    const owned = await registry.renewLeases(owner, ttl, objectKeys)
    port.postMessage({ id, owned: Array.from(owned) })
  } catch (err) {
    port.postMessage({ id, error: err.message })
  }

  // The response is already in the port queue when the host wakes up
  Atomics.store(signal, 0, 1)
  Atomics.notify(signal, 0)
})
