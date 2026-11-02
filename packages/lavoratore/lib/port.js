// capnweb only detects a dead peer when it receives a null message. Node.js MessagePorts emit "close" when either
// side goes away (i.e. the other thread is restarted), so translate it into the message capnweb expects.
export class PortAdapter extends EventTarget {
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
