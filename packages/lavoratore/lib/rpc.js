import { ensureLoggableError } from '@platformatic/foundation'
import { getMessaging } from '@platformatic/globals'
import { newMessagePortRpcSession, RpcPromise } from 'capnweb'
import { MessageChannel } from 'node:worker_threads'
import { outputGate } from './durable/gate.js'
import { toApplicationUrl, toFetchInit } from './http.js'
import { pipelined } from './pipelining.js'
import { PortAdapter } from './port.js'

export const kRpcMessage = 'plt:lavoratore:rpc'

const serviceBindings = new WeakMap()

// Returns the fetch and RPC stub getter of a service binding created by createBinding, if the value is one
export function getServiceBinding (value) {
  return value && typeof value === 'object' ? serviceBindings.get(value) : undefined
}

// Output gate: the calls a Durable Object makes through a service binding wait until the writes it made before them are
// durable. When nothing waits for replication, the call is the call of Cap'n Web, with its pipelining. Otherwise it is
// issued once the writes are replicated, and its result is pipelined like the results of Durable Object stubs.
function gated (stub) {
  return new Proxy(stub, {
    get (target, property) {
      const value = Reflect.get(target, property)

      // Properties of the RPC stub itself, e.g. then, rather than of the remote object
      if (typeof property !== 'string' || property in RpcPromise.prototype || typeof value !== 'function') {
        return value
      }

      return gated(value)
    },
    apply (target, thisArg, args) {
      let gate

      try {
        gate = outputGate()
      } catch (err) {
        return Promise.reject(err)
      }

      if (gate === null) {
        return Reflect.apply(target, thisArg, args)
      }

      return pipelined(gate.then(() => Reflect.apply(target, thisArg, args)))
    }
  })
}

export class RpcManager {
  #logger
  #ports

  constructor (logger) {
    this.#logger = logger
    this.#ports = new Set()
  }

  // Accepts RPC sessions from other applications. createMain returns the object exposed to the caller.
  serve (createMain) {
    const messaging = getMessaging({ throwOnMissing: false })

    /* c8 ignore next 3 */
    if (!messaging) {
      return
    }

    messaging.handle(kRpcMessage, ({ port, entrypoint }) => {
      let main

      try {
        main = createMain(entrypoint)
      } catch (err) {
        port.close()
        throw err
      }

      this.#track(port)
      newMessagePortRpcSession(new PortAdapter(port), main)
    })
  }

  // Creates a service binding: fetch goes through the mesh network, any other property is a capnweb RPC call
  createBinding ({ service, entrypoint }) {
    let session = null

    const connect = () => {
      if (session && !session.broken) {
        return session.stub
      }

      const { port1, port2 } = new MessageChannel()
      const current = { stub: newMessagePortRpcSession(new PortAdapter(port1)), broken: false }
      current.stub.onRpcBroken(() => {
        current.broken = true
      })

      this.#track(port1)

      // MessagePorts buffer messages, so calls can be issued before the remote side has received the port
      getMessaging()
        .send(service, kRpcMessage, { port: port2, entrypoint }, { transferList: [port2] })
        .catch(err => {
          this.#logger.error(
            { err: ensureLoggableError(err) },
            `Cannot establish an RPC session with the application "${service}".`
          )
          port1.close()
        })

      session = current
      return current.stub
    }

    function fetchViaMesh (input, init) {
      const request = new Request(input, init)

      // The mesh network carries HTTP requests only
      if (request.headers.get('upgrade')?.toLowerCase() === 'websocket') {
        return Promise.reject(new TypeError('WebSocket upgrades through service bindings are not supported by Lavoratore.'))
      }

      return fetch(toApplicationUrl(request.url, service), toFetchInit(request))
    }

    const binding = new Proxy(
      {},
      {
        get (_, property) {
          if (property === 'fetch') {
            return fetchViaMesh
          }

          // Never look like a thenable, otherwise awaiting the binding would trigger a RPC call
          if (property === 'then' || typeof property === 'symbol') {
            return undefined
          }

          return gated(connect()[property])
        }
      }
    )

    serviceBindings.set(binding, { fetch: fetchViaMesh, connect })
    return binding
  }

  close () {
    for (const port of this.#ports) {
      port.close()
    }

    this.#ports.clear()
  }

  #track (port) {
    port.unref()
    this.#ports.add(port)
    port.once('close', () => this.#ports.delete(port))
  }
}
