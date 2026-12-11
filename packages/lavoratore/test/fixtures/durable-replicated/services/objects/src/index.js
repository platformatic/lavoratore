import { DurableObject } from 'cloudflare:workers'
import { threadId } from 'node:worker_threads'

const member = process.env.PLT_TESTS_MEMBER_ID

export class Counter extends DurableObject {
  constructor (ctx, env) {
    super(ctx, env)
    this.activation = crypto.randomUUID()
  }

  increment () {
    const value = (this.ctx.storage.kv.get('value') ?? 0) + 1
    this.ctx.storage.kv.put('value', value)
    return { value, member, thread: threadId, activation: this.activation, id: this.ctx.id.toString() }
  }

  read () {
    return { value: this.ctx.storage.kv.get('value') ?? 0, member, activation: this.activation, id: this.ctx.id.toString() }
  }

  // Keeps the thread busy for a while, i.e. uses CPU time, without writing
  burn (ms) {
    const until = Date.now() + ms
    let turns = 0

    while (Date.now() < until) {
      turns++
    }

    return { turns, member }
  }

  // An event in flight for a while, which writes at its end
  async slow (ms) {
    await new Promise(resolve => setTimeout(resolve, ms))
    return this.increment()
  }

  // An event in flight until open() is called, which writes at its end
  async gated () {
    await new Promise(resolve => {
      this.gate = resolve
    })

    return this.increment()
  }

  open () {
    this.gate?.()
    return { opened: this.gate !== undefined }
  }

  // Echoes the messages of a WebSocket with the member owning the object, and records its close. With ?hibernate=1,
  // the socket is hibernatable: the object hibernates when idle, and wakes up with its messages.
  fetch (request) {
    const [client, server] = Object.values(new WebSocketPair())

    if (new URL(request.url).searchParams.get('hibernate') === '1') {
      this.ctx.acceptWebSocket(server)
      return new Response(null, { status: 101, webSocket: client })
    }

    server.accept()
    server.addEventListener('message', ({ data }) => server.send(JSON.stringify({ data, member, activation: this.activation })))
    server.addEventListener('close', ({ code, wasClean }) => this.#recordClose(code, wasClean))

    return new Response(null, { status: 101, webSocket: client })
  }

  webSocketMessage (ws, data) {
    ws.send(JSON.stringify({ data, member, activation: this.activation }))
  }

  webSocketClose (ws, code, reason, wasClean) {
    this.#recordClose(code, wasClean)
  }

  #recordClose (code, wasClean) {
    this.ctx.storage.kv.put('closes', [...(this.ctx.storage.kv.get('closes') ?? []), { code, wasClean }])
  }

  closes () {
    return { closes: this.ctx.storage.kv.get('closes') ?? [], member }
  }

  // Blocks the thread past the lease validity, before or after writing
  stall (ms, writeFirst) {
    if (writeFirst) {
      this.increment()
    }

    const end = Date.now() + ms

    while (Date.now() < end) {
      // Busy wait
    }

    return writeFirst ? this.read() : this.increment()
  }
}

export class Alarmed extends DurableObject {
  async schedule (delay = 200) {
    await this.ctx.storage.setAlarm(Date.now() + delay)
    return { member }
  }

  async status () {
    return { runs: this.ctx.storage.kv.get('runs') ?? [], alarm: await this.ctx.storage.getAlarm() }
  }

  alarm ({ retryCount }) {
    this.ctx.storage.kv.put('runs', [...(this.ctx.storage.kv.get('runs') ?? []), { member, retryCount }])
  }
}

export default {
  fetch () {
    return new Response('Not Found', { status: 404 })
  }
}
