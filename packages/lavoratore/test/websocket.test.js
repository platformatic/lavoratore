import { deepStrictEqual, ok, strictEqual } from 'node:assert'
import { once } from 'node:events'
import { mkdtemp, rm } from 'node:fs/promises'
import { createServer } from 'node:http'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { test } from 'node:test'
import { setTimeout as sleep } from 'node:timers/promises'
import { request } from 'undici'
import { WebSocket as WsClient, WebSocketServer } from 'ws'
import { connectWebSocket as connect, createRuntime } from './helper.js'

async function createWebSocketRuntime (t) {
  const storage = await mkdtemp(join(tmpdir(), 'lavoratore-ws-'))
  process.env.PLT_TESTS_DO_STORAGE = storage

  const result = await createRuntime(t, 'websocket')
  t.after(() => rm(storage, { recursive: true, force: true, maxRetries: 10 }))
  return result
}

// Sends an upgrade request without completing the handshake, and returns the raw response
async function rawUpgrade (url, path) {
  const { hostname, port } = new URL(url)
  const { connect: connectTcp } = await import('node:net')
  const socket = connectTcp(Number(port), hostname)
  await once(socket, 'connect')

  socket.write(
    `GET ${path} HTTP/1.1\r\nHost: ${hostname}\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n`
  )

  // Successful handshakes keep the connection open
  let data = ''
  const { promise, resolve } = Promise.withResolvers()

  socket.on('data', chunk => {
    data += chunk

    if (data.startsWith('HTTP/1.1 101') && data.includes('\r\n\r\n')) {
      socket.destroy()
    }
  })

  socket.on('close', resolve)
  await promise
  return data
}

async function getJSON (url, path) {
  const { statusCode, body } = await request(url + path)
  const payload = await body.json()
  strictEqual(statusCode, 200, JSON.stringify(payload))
  return payload
}

async function waitFor (fn, timeout = 10000) {
  const deadline = Date.now() + timeout

  while (true) {
    const result = await fn()

    if (result || Date.now() > deadline) {
      return result
    }

    await sleep(50)
  }
}

test('Workers accept WebSockets and echo text and binary messages', async t => {
  const { url } = await createWebSocketRuntime(t)
  const socket = await connect(t, url + '/echo')

  socket.ws.send('hello')
  strictEqual(await socket.next(), 'echo:hello')

  socket.ws.send(new Uint8Array([1, 2, 3]))
  const binary = await socket.next()
  ok(binary instanceof ArrayBuffer)
  deepStrictEqual(Array.from(new Uint8Array(binary)), [3, 2, 1])

  // The server closes with a code and a reason
  socket.ws.send('close')
  deepStrictEqual(await socket.closed, { code: 4001, reason: 'bye', wasClean: true })

  // The client closes with a code and a reason
  const other = await connect(t, url + '/echo')
  other.ws.close(4002, 'client bye')
  deepStrictEqual(await other.closed, { code: 4002, reason: 'client bye', wasClean: true })

  const closes = await waitFor(async () => {
    const closes = await getJSON(url, '/closes')
    return closes.length === 2 ? closes : null
  })

  deepStrictEqual(closes, [
    { path: '/echo', code: 4001, reason: 'bye', wasClean: true },
    { path: '/echo', code: 4002, reason: 'client bye', wasClean: true }
  ])
})

test('Responses with status 101 carry a WebSocket', async t => {
  const { url } = await createWebSocketRuntime(t)

  deepStrictEqual(await getJSON(url, '/response'), { ok: true, plain: null, instance: true, invalid: 'RangeError' })
})

test('Workers select the WebSocket protocol and can refuse or fail upgrades', async t => {
  const { url } = await createWebSocketRuntime(t)

  const socket = await connect(t, url + '/protocol', ['other', 'chat'])
  strictEqual(socket.ws.protocol, 'chat')
  socket.ws.send('x')
  strictEqual(await socket.next(), 'echo:x')

  // Responses other than 101 are sent as is
  const forbidden = await rawUpgrade(url, '/forbidden')
  ok(forbidden.startsWith('HTTP/1.1 403 Forbidden\r\n'), forbidden)
  ok(forbidden.includes('x-reason: test\r\n'), forbidden)
  ok(forbidden.endsWith('\r\n\r\nForbidden'), forbidden)

  const failed = await rawUpgrade(url, '/throw')
  ok(failed.startsWith('HTTP/1.1 500 Internal Server Error\r\n'), failed)

  // Upgrades through service bindings are not supported
  const service = await rawUpgrade(url, '/service')
  ok(service.startsWith('HTTP/1.1 500 Internal Server Error\r\n'), service)

  // The 101 response has the other headers set by the Worker
  const handshake = await rawUpgrade(url, '/protocol')
  ok(handshake.startsWith('HTTP/1.1 101 Switching Protocols\r\n'), handshake)
  ok(handshake.includes('x-custom: yes\r\n'), handshake)
})

test('Workers open WebSockets with fetch', async t => {
  const { url } = await createWebSocketRuntime(t)

  const server = createServer((_, res) => {
    res.writeHead(418, { 'content-type': 'text/plain' })
    res.end('teapot')
  })

  const wss = new WebSocketServer({ noServer: true, handleProtocols: () => false })
  wss.on('headers', headers => headers.push('x-server: remote'))

  server.on('upgrade', (req, socket, head) => {
    if (req.url === '/refuse') {
      socket.end('HTTP/1.1 418 I\'m a Teapot\r\nContent-Length: 6\r\nConnection: close\r\n\r\nteapot')
      return
    }

    wss.handleUpgrade(req, socket, head, ws => {
      ws.on('message', data => ws.send(`pong:${data}`))
    })
  })

  server.listen(0, '127.0.0.1')
  await once(server, 'listening')
  t.after(() => server.close())
  t.after(() => wss.close())

  const target = `http://127.0.0.1:${server.address().port}`

  deepStrictEqual(await getJSON(url, `/outbound?url=${encodeURIComponent(target + '/socket')}`), {
    status: 101,
    data: 'pong:ping',
    protocol: '',
    header: 'remote'
  })

  deepStrictEqual(await getJSON(url, `/outbound?url=${encodeURIComponent(target + '/refuse')}`), { status: 418, body: 'teapot' })
})

test('Durable Objects accept WebSockets through stubs from other threads', async t => {
  const { url } = await createWebSocketRuntime(t)

  const socket = await connect(t, url + '/do/room')
  const first = await socket.json('one')
  strictEqual(first.data, 'one')
  strictEqual(first.count, 1)

  // An open WebSocket keeps the object active past its idle timeout
  await sleep(1000)
  const second = await socket.json('two')
  strictEqual(second.count, 2)
  strictEqual(second.activation, first.activation)

  const status = await getJSON(url, '/do/room/status')
  strictEqual(status.activation, first.activation)
  strictEqual(status.sockets, 1)

  // The client closes, and the object receives the close
  socket.ws.close(4000, 'leaving')
  deepStrictEqual(await socket.closed, { code: 4000, reason: 'leaving', wasClean: true })

  const closed = await waitFor(async () => {
    const status = await getJSON(url, '/do/room/status')
    return status.closes.length === 1 ? status : null
  })

  deepStrictEqual(closed.closes, [{ code: 4000, reason: 'leaving', wasClean: true }])

  // Without open sockets, the object is evicted when idle
  await sleep(1000)
  ok((await getJSON(url, '/do/room/status')).activation !== first.activation)

  // A client which goes away without closing is reported with 1006. The WebSocket client of Node.js cannot drop the
  // connection, ws can.
  const dropped = new WsClient(url.replace(/^http/, 'ws') + '/do/dropped')
  t.after(() => dropped.terminate())
  await once(dropped, 'open')
  dropped.send('x')
  await once(dropped, 'message')
  const { activation } = await getJSON(url, '/do/dropped/status')
  dropped.terminate()

  const abnormal = await waitFor(async () => {
    const status = await getJSON(url, '/do/dropped/status')
    return status.closes.length === 1 ? status : null
  })

  strictEqual(abnormal.activation, activation)
  deepStrictEqual(abnormal.closes, [{ code: 1006, reason: '', wasClean: false }])
})

test('Durable Objects close their WebSockets with 1012 when they are reset', async t => {
  const { url } = await createWebSocketRuntime(t)

  const socket = await connect(t, url + '/do/reset')
  await socket.json('x')

  socket.ws.send('abort')
  deepStrictEqual(await socket.closed, { code: 1012, reason: 'Durable Object reset', wasClean: true })
})

test('WebSockets are closed with 1001 when the application stops', async t => {
  const { runtime, url } = await createWebSocketRuntime(t)

  const socket = await connect(t, url + '/echo')
  socket.ws.send('a')
  strictEqual(await socket.next(), 'echo:a')

  const closing = runtime.close()
  deepStrictEqual(await socket.closed, { code: 1001, reason: 'Going Away', wasClean: true })
  await closing
})

test('Durable Objects close their WebSockets with 1012 when their application restarts', async t => {
  const { runtime, url } = await createWebSocketRuntime(t)

  const socket = await connect(t, url + '/do/restart')
  await socket.json('x')

  await runtime.restartApplication('objects')
  deepStrictEqual(await socket.closed, { code: 1012, reason: 'Durable Object reset', wasClean: true })
})

test('Workers and Durable Objects connect with the WebSocket client of Node.js', async t => {
  const { url } = await createWebSocketRuntime(t)

  const wss = new WebSocketServer({ host: '127.0.0.1', port: 0 })
  await once(wss, 'listening')
  t.after(() => wss.close())

  const received = []
  wss.on('connection', ws => {
    ws.on('message', (data, isBinary) => {
      received.push(isBinary ? Array.from(data) : data.toString())
      ws.send(isBinary ? Buffer.from(data).reverse() : `pong:${data}`)
    })
  })

  const target = encodeURIComponent(`ws://127.0.0.1:${wss.address().port}`)

  deepStrictEqual(await getJSON(url, `/node-client?url=${target}`), { replies: ['pong:one', [2, 1]], code: 1000 })
  deepStrictEqual(received, ['one', [1, 2]])

  // From a Durable Object, each message follows a write
  received.length = 0
  const { replies } = await getJSON(url, `/do/client/client?url=${target}`)
  deepStrictEqual(replies, ['pong:{"data":"one","count":1}', 'pong:{"data":"two","count":2}'])
  strictEqual((await getJSON(url, '/do/client/status')).count, 2)
})
