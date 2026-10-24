import { MessageChannel, receiveMessageOnPort, Worker } from 'node:worker_threads'

// Renews leases synchronously, by blocking the thread until a helper thread gets the answer from Valkey. A host thread
// whose event loop was blocked can miss its periodic renewals, and writes cannot wait for an asynchronous one, so they
// use this instead when the lease is close to its deadline.
export class SyncLeaseRenewer {
  #worker
  #port
  #signal
  #timeout
  #nextId

  constructor ({ url, keyPrefix, application, timeout }) {
    const { port1, port2 } = new MessageChannel()

    this.#port = port1
    this.#signal = new Int32Array(new SharedArrayBuffer(4))
    this.#timeout = timeout
    this.#nextId = 0

    this.#worker = new Worker(new URL('./valkey-sync-worker.js', import.meta.url), {
      workerData: {
        port: port2,
        signal: this.#signal,
        options: { url, keyPrefix, application, strategy: 'random', commandTimeout: timeout }
      },
      transferList: [port2]
    })

    this.#worker.unref()
    this.#port.unref()
  }

  // Returns the keys of the objects whose lease the owner still holds
  renewLeases (owner, ttl, objectKeys) {
    const id = ++this.#nextId
    const deadline = Date.now() + this.#timeout

    this.#port.postMessage({ id, owner, ttl, objectKeys })

    while (true) {
      // Reset the signal before reading, so that a response arriving after the read wakes the wait below
      Atomics.store(this.#signal, 0, 0)

      // Responses to requests which timed out earlier are discarded
      let message = receiveMessageOnPort(this.#port)

      while (message && message.message.id !== id) {
        message = receiveMessageOnPort(this.#port)
      }

      if (message) {
        if (message.message.error) {
          throw new Error(`Cannot renew the leases: ${message.message.error}`)
        }

        return new Set(message.message.owned)
      }

      const remaining = deadline - Date.now()

      if (remaining <= 0 || Atomics.wait(this.#signal, 0, 0, remaining) === 'timed-out') {
        throw new Error('Cannot renew the leases: the request timed out.')
      }
    }
  }

  close () {
    return this.#worker.terminate()
  }
}
