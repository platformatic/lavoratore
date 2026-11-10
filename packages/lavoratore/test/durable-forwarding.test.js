import { newWebSocketRpcSession, RpcTarget } from 'capnweb'
import { deepStrictEqual, rejects } from 'node:assert'
import { once } from 'node:events'
import { test } from 'node:test'
import { WebSocketServer } from 'ws'
import { catalogKeyId } from '../lib/durable/catalog.js'
import { ClusterNode } from '../lib/durable/cluster.js'
import { namespaceKeyId } from '../lib/durable/ids.js'

const noop = () => {}
const logger = { debug: noop, info: noop, warn: noop, error: noop }

// A member running a version of Lavoratore without namespace forwarding: its gateway has invoke and alarm only, by
// class name
class LegacyGateway extends RpcTarget {
  constructor (calls) {
    super()
    this.calls = calls
  }

  invoke (className, id) {
    this.calls.push({ className, id })
  }

  alarm (className, id) {
    this.calls.push({ className, id })
  }
}

test('members without namespace forwarding receive no forwarded call', async t => {
  const calls = []
  const server = new WebSocketServer({ host: '127.0.0.1', port: 0 })
  await once(server, 'listening')
  server.on('connection', ws => newWebSocketRpcSession(ws, new LegacyGateway(calls)))
  t.after(() => server.close())

  const node = new ClusterNode({
    application: 'app',
    placement: { memberId: 'caller', connectTimeout: 2000 },
    registry: {},
    router: {},
    logger,
    metrics: { routed: noop },
    key: Buffer.from('secret')
  })
  t.after(() => node.close())

  const owner = { memberId: 'legacy', address: `ws://127.0.0.1:${server.address().port}` }
  const refused = /runs a version of Lavoratore without namespace forwarding/

  // By name, that member could reach another namespace: a class renamed, or created again
  await rejects(node.invoke(owner, `app/${namespaceKeyId('app', 'ChatRoom')}/id1`, 'Room', 'id1', 'a', 'read', []), refused)
  await rejects(node.invoke(owner, `app/${catalogKeyId('app', 'Counter', 2)}/id2`, 'Counter', 'id2', 'b', 'read', []), refused)
  await rejects(node.alarm(owner, `app/${namespaceKeyId('app', 'Counter')}/id3`, 'Counter', 'id3', 1000, 0), { notStarted: true })

  deepStrictEqual(calls, [])
})
