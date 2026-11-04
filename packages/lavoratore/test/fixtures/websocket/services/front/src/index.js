// Worker WebSockets: echo, protocols, non-101 responses, errors, outbound sockets and Durable Object sockets
const closes = []

function echo (request, init = {}) {
  const [client, server] = Object.values(new WebSocketPair())
  const url = new URL(request.url)

  server.accept()
  server.addEventListener('message', ({ data }) => {
    if (data === 'close') {
      server.close(4001, 'bye')
    } else if (typeof data === 'string') {
      server.send(`echo:${data}`)
    } else {
      server.send(new Uint8Array(data).reverse())
    }
  })

  server.addEventListener('close', ({ code, reason, wasClean }) => {
    closes.push({ path: url.pathname, code, reason, wasClean })
  })

  return new Response(null, { status: 101, webSocket: client, ...init })
}

// Opens a socket to url, sends a message and returns the first message received
async function outbound (target) {
  const response = await fetch(target, { headers: { Upgrade: 'websocket' } })

  if (response.status !== 101) {
    return Response.json({ status: response.status, body: await response.text() })
  }

  const ws = response.webSocket
  ws.accept()

  const message = new Promise(resolve => ws.addEventListener('message', ({ data }) => resolve(data), { once: true }))
  ws.send('ping')
  const data = await message
  ws.close(1000, 'done')

  return Response.json({ status: response.status, data, protocol: ws.protocol, header: response.headers.get('x-server') })
}

// Connects with the WebSocket client of Node.js, sends two messages and returns the replies
export async function nodeClient (target) {
  const ws = new WebSocket(target)
  ws.binaryType = 'arraybuffer'
  const replies = []

  await new Promise((resolve, reject) => {
    ws.addEventListener('open', resolve, { once: true })
    ws.addEventListener('error', () => reject(new Error(`Cannot connect to ${target}`)), { once: true })
  })

  const done = new Promise(resolve => {
    ws.addEventListener('message', ({ data }) => {
      replies.push(typeof data === 'string' ? data : Array.from(new Uint8Array(data)))

      if (replies.length === 2) {
        resolve()
      }
    })
  })

  ws.send('one')
  ws.send(new Uint8Array([1, 2]))
  await done

  const closed = new Promise(resolve => ws.addEventListener('close', ({ code }) => resolve(code), { once: true }))
  ws.close(1000)

  return { replies, code: await closed }
}

export default {
  async fetch (request, env) {
    const url = new URL(request.url)
    const [, kind, name, action] = url.pathname.split('/')
    const upgrade = request.headers.get('upgrade') === 'websocket'

    switch (kind) {
      case 'echo':
        return echo(request)
      case 'protocol':
        return echo(request, { headers: { 'Sec-WebSocket-Protocol': 'chat', 'x-custom': 'yes' } })
      case 'forbidden':
        return new Response('Forbidden', { status: 403, headers: { 'x-reason': 'test' } })
      case 'throw':
        throw new Error('kaboom')
      case 'closes':
        return Response.json(closes)
      case 'node-client':
        return Response.json(await nodeClient(url.searchParams.get('url')))
      case 'outbound':
        return outbound(url.searchParams.get('url'))
      case 'service':
        return env.OBJECTS.fetch(request)
      case 'response':
        return Response.json({
          ok: new Response(null, { status: 101, webSocket: new WebSocketPair()[0] }).webSocket !== null,
          plain: new Response('x').webSocket,
          instance: new Response(null, { status: 101, webSocket: new WebSocketPair()[0] }) instanceof Response,
          invalid: (() => {
            try {
              return new Response(null, { status: 200, webSocket: new WebSocketPair()[0] })
            } catch (err) {
              return err.name
            }
          })()
        })
      case 'do': {
        const stub = env.ECHO.getByName(name)

        if (upgrade) {
          return stub.fetch(request)
        }

        if (action === 'client') {
          return Response.json(await stub.client(url.searchParams.get('url')))
        }

        return Response.json(await stub[action]())
      }
      default:
        return new Response('Not Found', { status: 404 })
    }
  }
}
