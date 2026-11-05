// A chat room using the WebSocket Hibernation API: the object can be evicted while its users stay connected, and is
// activated again by their next message
import { DurableObject } from 'cloudflare:workers'

export class ChatRoom extends DurableObject {
  constructor (ctx, env) {
    super(ctx, env)

    this.activation = crypto.randomUUID()
    ctx.storage.kv.put('activations', (ctx.storage.kv.get('activations') ?? 0) + 1)

    // Answered without activating the object
    ctx.setWebSocketAutoResponse(new WebSocketRequestResponsePair('ping', 'pong'))
  }

  fetch (request) {
    const name = new URL(request.url).searchParams.get('name') ?? 'anonymous'
    const [client, server] = Object.values(new WebSocketPair())

    this.ctx.acceptWebSocket(server, [`user:${name}`])
    server.serializeAttachment({ name })

    return new Response(null, { status: 101, webSocket: client })
  }

  webSocketMessage (ws, message) {
    const { name } = ws.deserializeAttachment()

    if (message === 'whoami') {
      ws.send(
        JSON.stringify({
          name,
          tags: this.ctx.getTags(ws),
          activation: this.activation,
          users: this.ctx.getWebSockets().length,
          autoResponseAt: this.ctx.getWebSocketAutoResponseTimestamp(ws)?.getTime() ?? null
        })
      )
      return
    }

    // Broadcast to everybody, including the sender
    for (const socket of this.ctx.getWebSockets()) {
      socket.send(JSON.stringify({ from: name, text: message }))
    }
  }

  webSocketClose (ws, code, reason, wasClean) {
    const { name } = ws.deserializeAttachment()
    this.ctx.storage.kv.put('closes', [...(this.ctx.storage.kv.get('closes') ?? []), { name, code, reason, wasClean }])
    ws.close(code, reason)
  }

  status () {
    return {
      activations: this.ctx.storage.kv.get('activations'),
      closes: this.ctx.storage.kv.get('closes') ?? [],
      users: this.ctx.getWebSockets().length
    }
  }

  limits () {
    const errors = {}
    const capture = (key, fn) => {
      try {
        fn()
        errors[key] = null
      } catch (err) {
        errors[key] = `${err.name}: ${err.message}`
      }
    }

    capture('tags', () => this.ctx.acceptWebSocket(new WebSocketPair()[1], Array.from({ length: 11 }, (_, i) => `t${i}`)))
    capture('tagLength', () => this.ctx.acceptWebSocket(new WebSocketPair()[1], ['x'.repeat(257)]))
    capture('accepted', () => {
      const ws = new WebSocketPair()[1]
      ws.accept()
      this.ctx.acceptWebSocket(ws)
    })
    capture('attachment', () => new WebSocketPair()[1].serializeAttachment('x'.repeat(20000)))
    capture('getTags', () => this.ctx.getTags(new WebSocketPair()[1]))
    capture('timeout', () => this.ctx.setHibernatableWebSocketEventTimeout(-1))
    capture('autoResponse', () => this.ctx.setWebSocketAutoResponse('ping'))

    return errors
  }
}

export default {
  fetch () {
    return new Response('chat')
  }
}
