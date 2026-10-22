import { ensureLoggableError } from '@platformatic/foundation'
import { getMessaging } from '@platformatic/globals'
import { newMessagePortRpcSession } from 'capnweb'
import { MessageChannel } from 'node:worker_threads'
import { toApplicationUrl, toFetchInit } from './http.js'

export const kRpcMessage = 'plt:lavoratore:rpc'

// capnweb only detects a dead peer when it receives a null message. Node.js MessagePorts emit "close" when either
// side goes away (i.e. the other thread is restarted), so translate it into the message capnweb expects.
class PortAdapter extends EventTarget {
  #port

  constructor (port) {
    super()
    this.#port = port

    port.on('message', data => this.dispatchEvent(new MessageEvent('message', { data })))
    port.on('messageerror', () => this.dispatchEvent(new Event('messageerror')))
    port.once('close', () => this.dispatchEvent(new MessageEvent('message', { data: null })))
  }

  start () {
    // Node.js MessagePorts start automatically when a "message" listener is added
  }

  postMessage (data) {
    this.#port.postMessage(data)
  }

  close () {
    this.#port.close()
  }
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
      return fetch(toApplicationUrl(request.url, service), toFetchInit(request))
    }

    return new Proxy(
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

          return connect()[property]
        }
      }
    )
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
