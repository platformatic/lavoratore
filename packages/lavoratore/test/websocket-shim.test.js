import { deepStrictEqual, ok, strictEqual, throws } from 'node:assert'
import { once } from 'node:events'
import { test } from 'node:test'
import { setTimeout as sleep } from 'node:timers/promises'
import { WebSocketServer } from 'ws'
import {
  createWebSocketResponse,
  GatedWebSocket,
  getWebSocket,
  installWebSocketGlobals,
  setWebSocketHooks,
  WebSocket,
  WebSocketPair
} from '../lib/shims/websocket.js'

test('WebSocketPair ends deliver messages after accept()', async () => {
  const pair = new WebSocketPair()
  const [client, server] = pair

  strictEqual(pair[0], client)
  strictEqual(pair[1], server)
  deepStrictEqual(Object.values(pair), [client, server])
  ok(client instanceof WebSocket)
  strictEqual(server.readyState, WebSocket.OPEN)
  throws(() => new WebSocket(), TypeError)

  // Sending requires accept(), and events received before it are buffered
  throws(() => client.send('x'), { message: 'You must call accept() on this WebSocket before sending messages.' })
  client.accept()
  client.send('early')
  client.send(new Uint8Array([1, 2]))

  const received = []
  server.onmessage = ({ data }) => received.push(data)
  await new Promise(resolve => setImmediate(resolve))
  deepStrictEqual(received, [])

  server.accept()
  await new Promise(resolve => setImmediate(resolve))
  strictEqual(received[0], 'early')
  ok(received[1] instanceof ArrayBuffer)
  deepStrictEqual(Array.from(new Uint8Array(received[1])), [1, 2])
  throws(() => server.accept(), TypeError)
  throws(() => server.send({}), TypeError)
})

test('WebSocket close codes are validated and closes are answered', async t => {
  const [client, server] = new WebSocketPair()
  client.accept()
  server.accept()

  for (const code of [999, 1004, 1005, 1006, 1015, 5000, 1000.5]) {
    throws(() => server.close(code), { name: 'TypeError', message: `Invalid WebSocket close code: ${code}.` })
  }

  throws(() => server.close(1000, 'x'.repeat(124)), TypeError)

  // Errors thrown by listeners do not become uncaught exceptions
  client.addEventListener('close', () => {
    throw new Error('ignored')
  })

  const reported = Promise.withResolvers()
  setWebSocketHooks({ reportError: reported.resolve })
  t.after(() => setWebSocketHooks({ reportError: null }))

  const clientClosed = once(client, 'close')
  const serverClosed = once(server, 'close')
  server.close(4000, 'bye')
  throws(() => server.send('x'), { message: "Can't call WebSocket send() after close()." })

  const [clientEvent] = await clientClosed
  const [serverEvent] = await serverClosed
  deepStrictEqual([clientEvent.code, clientEvent.reason, clientEvent.wasClean], [4000, 'bye', true])
  deepStrictEqual([serverEvent.code, serverEvent.reason], [4000, 'bye'])
  strictEqual(client.readyState, WebSocket.CLOSED)
  strictEqual(server.readyState, WebSocket.CLOSED)
  strictEqual((await reported.promise).message, 'ignored')

  // Closing again is a no-op
  server.close()
})

test('Responses carry WebSockets only with status 101', () => {
  installWebSocketGlobals()

  const [client] = new WebSocketPair()
  const response = new Response(null, { status: 101, webSocket: client, headers: { 'x-a': 'b' } })

  strictEqual(response.status, 101)
  strictEqual(response.ok, false)
  strictEqual(response.webSocket, client)
  strictEqual(getWebSocket(response), client)
  strictEqual(response.headers.get('x-a'), 'b')
  strictEqual(Object.getPrototypeOf(response), Response.prototype)
  strictEqual(new Response('x').webSocket, null)
  strictEqual(Response.json({}).webSocket, null)

  throws(() => new Response(null, { status: 101 }), RangeError)
  throws(() => new Response(null, { status: 200, webSocket: client }), RangeError)
  throws(() => new Response('body', { status: 101, webSocket: client }), TypeError)
  throws(() => createWebSocketResponse({}, { status: 101 }), TypeError)

  class Custom extends Response {}
  ok(new Custom('x') instanceof Custom)
})

test('Messages of the WebSocket client of Node.js wait for the output gate, in order', async t => {
  const wss = new WebSocketServer({ host: '127.0.0.1', port: 0 })
  await once(wss, 'listening')
  t.after(() => wss.close())

  const received = []
  const closed = Promise.withResolvers()
  wss.on('connection', ws => {
    ws.on('message', data => received.push(data.toString()))
    ws.on('close', code => closed.resolve(code))
  })

  const ws = new GatedWebSocket(`ws://127.0.0.1:${wss.address().port}`)
  ok(ws instanceof globalThis[Symbol.for('plt.lavoratore.OriginalWebSocket')])
  await once(ws, 'open')

  // The first message waits for the gate, and the following ones wait for it
  const gate = Promise.withResolvers()
  let gated = true
  setWebSocketHooks({ outputGate: () => (gated ? gate.promise : null) })
  t.after(() => setWebSocketHooks({ outputGate: null }))

  const buffer = new Uint8Array([97])
  ws.send(buffer)
  buffer[0] = 98
  gated = false
  ws.send('second')
  ws.close(4000)

  await sleep(100)
  deepStrictEqual(received, [])

  gate.resolve()
  strictEqual(await closed.promise, 4000)
  deepStrictEqual(received, ['a', 'second'])
})

test('the global WebSocket has serializeAttachment() and deserializeAttachment(), for the clients and the ends of a pair', async t => {
  const wss = new WebSocketServer({ host: '127.0.0.1', port: 0 })
  await once(wss, 'listening')
  t.after(() => wss.close())

  const ws = new GatedWebSocket(`ws://127.0.0.1:${wss.address().port}`)
  await once(ws, 'open')
  t.after(() => ws.close())

  strictEqual(ws.deserializeAttachment(), null)
  ws.serializeAttachment({ name: 'client' })
  deepStrictEqual(ws.deserializeAttachment(), { name: 'client' })
  throws(() => ws.serializeAttachment('x'.repeat(16 * 1024)), RangeError)
  deepStrictEqual(ws.deserializeAttachment(), { name: 'client' })

  // Code written for workerd, where every WebSocket is of the same class, calls the methods of the global on the ends
  // of a pair: they must reach the attachment of the end
  const [, server] = Object.values(new WebSocketPair())
  strictEqual(GatedWebSocket.prototype.deserializeAttachment.call(server), null)
  GatedWebSocket.prototype.serializeAttachment.call(server, { room: 'lobby' })
  deepStrictEqual(server.deserializeAttachment(), { room: 'lobby' })
  deepStrictEqual(GatedWebSocket.prototype.deserializeAttachment.call(server), { room: 'lobby' })
})
