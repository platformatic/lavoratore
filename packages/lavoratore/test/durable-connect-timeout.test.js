import { namespaceKeyId } from '@platformatic/lavoratore/durable'
import { deepStrictEqual, ok, strictEqual } from 'node:assert'
import { createHash } from 'node:crypto'
import { once } from 'node:events'
import { connect, createServer } from 'node:net'
import { test } from 'node:test'
import { ClusterNode } from '../lib/durable/cluster.js'
import { isRetryable } from '../lib/durable/errors.js'
import { getFreePort } from './cluster.js'

const noop = () => {}
const logger = { debug: noop, info: noop, warn: noop, error: noop }
const key = Buffer.from('secret')

// Members listen with reusePort, which only Linux supports
const linuxOnly = process.platform !== 'linux' ? 'Linux only' : false

function createNode (t, { memberId = 'caller', connectTimeout = 300, listen, router = {}, join } = {}) {
  const node = new ClusterNode({
    application: 'app',
    placement: { memberId, connectTimeout, listen },
    registry: {},
    router,
    logger,
    metrics: { routed: noop },
    key,
    join
  })

  t.after(() => {
    node.stop()
    node.close()
  })

  return node
}

async function invoke (node, owner) {
  const start = Date.now()

  try {
    const result = await node.invoke(owner, 'app/ns/id', 'Counter', 'id', 'name', 'increment', [1])
    return { result, elapsed: Date.now() - start }
  } catch (error) {
    return { error, elapsed: Date.now() - start }
  }
}

// Accepts TCP connections. The first "stalled" ones are held without an answer, as a host which went away behind a
// load balancer would; the others are piped to the target.
async function createProxy (t, target, stalled) {
  const sockets = new Set()
  let accepted = 0

  const server = createServer(socket => {
    sockets.add(socket)
    socket.on('error', noop)

    if (++accepted <= stalled) {
      return
    }

    const upstream = connect(target, '127.0.0.1')
    sockets.add(upstream)
    upstream.on('error', noop)
    socket.pipe(upstream).pipe(socket)
  }).listen(0, '127.0.0.1')

  await once(server, 'listening')

  t.after(() => {
    for (const socket of sockets) socket.destroy()
    server.close()
  })

  return { port: server.address().port, accepted: () => accepted }
}

function assertConnectionError (error, elapsed) {
  ok(error, 'The call did not fail')
  ok(error.message.startsWith('Cannot connect to the member "owner"'), error.message)
  strictEqual(error.notStarted, true)
  ok(isRetryable(error), 'The error is not retryable')
  ok(elapsed < 2000, `The call failed after ${elapsed} ms`)
}

test('calls to a member which does not complete the WebSocket handshake fail after placement.connectTimeout', async t => {
  const proxy = await createProxy(t, 0, Infinity)
  const node = createNode(t)

  const { error, elapsed } = await invoke(node, { memberId: 'owner', address: `ws://127.0.0.1:${proxy.port}` })

  assertConnectionError(error, elapsed)
  ok(error.message.includes('timed out'), error.message)
  ok(elapsed >= 250, `The call failed after ${elapsed} ms`)
})

test('calls to a member whose host does not answer the TCP connection fail after placement.connectTimeout', async t => {
  // 192.0.2.0/24 is reserved for documentation (RFC 5737) and never routed: the connection attempt is dropped, as
  // when the pod of a member is gone, or rejected right away by a host without a route to it
  const node = createNode(t)

  const { error, elapsed } = await invoke(node, { memberId: 'owner', address: 'ws://192.0.2.1:3043' })

  assertConnectionError(error, elapsed)

  // Without a route to the address, the connection is rejected before the timeout can apply, so the test does not
  // cover it
  if (!error.message.includes('timed out')) {
    t.skip(`The connection was rejected without waiting: ${error.message}`)
    return
  }

  ok(elapsed >= 250, `The call failed after ${elapsed} ms`)
})

test('a call which timed out connecting succeeds when retried', { skip: linuxOnly }, async t => {
  const port = await getFreePort()
  const calls = []

  // The member owning the object, which answers the calls forwarded to it
  const owner = createNode(t, {
    memberId: 'owner',
    listen: { host: '127.0.0.1', port },
    router: {
      invoke (application, className, id, name, method, args, forwarded) {
        calls.push({ application, className, id, name, method, args, forwarded })
        return { value: 42 }
      }
    },
    join: async () => {}
  })
  await owner.start()

  // The first connection stalls, the next ones reach the owner
  const proxy = await createProxy(t, port, 1)
  const node = createNode(t)
  const address = { memberId: 'owner', address: `ws://127.0.0.1:${proxy.port}` }

  const first = await invoke(node, address)
  assertConnectionError(first.error, first.elapsed)
  ok(first.error.message.includes('timed out'), first.error.message)

  // The router retries the calls whose error is retryable: the failed session is not reused, a new one is opened
  const second = await invoke(node, address)
  strictEqual(second.error, undefined, second.error?.message)
  deepStrictEqual(second.result, { value: 42 })
  strictEqual(proxy.accepted(), 2)
  deepStrictEqual(calls, [{ application: 'app', className: 'Counter', id: 'id', name: 'name', method: 'increment', args: [1], forwarded: true }])
})

test('namespaceKeyId is exported for the tools listing the placed objects', () => {
  const expected = createHash('sha256').update('lavoratore-demo/Counter').digest('hex').slice(0, 16)
  strictEqual(namespaceKeyId('lavoratore-demo', 'Counter'), expected)
})
