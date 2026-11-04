import { DurableObject } from 'cloudflare:workers'
import { threadId } from 'node:worker_threads'

export class Echo extends DurableObject {
  constructor (ctx, env) {
    super(ctx, env)
    this.activation = crypto.randomUUID()
    this.sockets = 0
  }

  fetch (request) {
    const [client, server] = Object.values(new WebSocketPair())

    server.accept()
    this.sockets++

    server.addEventListener('message', ({ data }) => {
      if (data === 'abort') {
        this.ctx.abort('aborted by the test')
        return
      }

      // Writes made by listeners go through the output gate
      const count = (this.ctx.storage.kv.get('count') ?? 0) + 1
      this.ctx.storage.kv.put('count', count)
      server.send(JSON.stringify({ data, count, thread: threadId, activation: this.activation }))
    })

    server.addEventListener('close', ({ code, reason, wasClean }) => {
      this.sockets--
      const closes = this.ctx.storage.kv.get('closes') ?? []
      closes.push({ code, reason, wasClean })
      this.ctx.storage.kv.put('closes', closes)
    })

    return new Response(null, { status: 101, webSocket: client })
  }

  status () {
    return {
      activation: this.activation,
      sockets: this.sockets,
      thread: threadId,
      count: this.ctx.storage.kv.get('count') ?? 0,
      closes: this.ctx.storage.kv.get('closes') ?? []
    }
  }
}

export default {
  fetch () {
    return new Response('objects')
  }
}
