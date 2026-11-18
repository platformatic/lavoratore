import { backends } from '@platformatic/lavoratore-replication/test/backends.js'
import { deepStrictEqual, notStrictEqual, ok, strictEqual } from 'node:assert'
import { createHmac, randomUUID } from 'node:crypto'
import { test } from 'node:test'
import { setTimeout as sleep } from 'node:timers/promises'
import { Redis } from 'iovalkey'
import { ClusterNode } from '../lib/durable/cluster.js'
import { defaultSecret, namespaceKeyId } from '../lib/durable/ids.js'
import { ValkeyRegistry } from '../lib/durable/valkey.js'
import { call, createCluster, getJSON, sendCommand, valkeyUrl, waitFor } from './cluster.js'
import { connectWebSocket } from './helper.js'

// Replicas outlive the tests, and their prefix is derived from the name of the object
const run = randomUUID().slice(0, 8)
const linuxOnly = process.platform !== 'linux' ? 'Linux only' : false
const skipCluster = !valkeyUrl ? 'PLT_TESTS_VALKEY_URL is not set' : linuxOnly
const logger = { warn () {}, debug () {} }

const counterKeyId = namespaceKeyId('objects', 'Counter')

function objectKeyOf (id) {
  return `objects/${counterKeyId}/${id}`
}

// Activates counters until one is placed on the owner, and returns it
async function findOwned (via, owner, prefix) {
  for (let i = 0; i < 40; i++) {
    const name = `${prefix}-${run}-${i}`
    const result = await getJSON(via, `/counter/${name}/increment`)

    if (result.member === owner.memberId) {
      return { name, ...result }
    }
  }

  throw new Error(`No object was placed on the member ${owner.memberId}`)
}

function location ({ value, member }) {
  return { value, member }
}

// Resolves with the time of the next renewal of a lease, which extends its expiry
async function nextRenewal (redis, leaseKey) {
  let previous = await redis.pttl(leaseKey)

  while (true) {
    await sleep(10)
    const current = await redis.pttl(leaseKey)

    if (current > previous) {
      return Date.now()
    }

    previous = current
  }
}

function createRegistry (t, cluster) {
  const registry = new ValkeyRegistry({ url: valkeyUrl, keyPrefix: cluster.keyPrefix, application: 'objects', commandTimeout: 1000, logger })
  t.after(() => registry.close())
  return registry
}

// A node connecting to the members of the fixture as another member would, with the key derived from the default
// secret of the application
function createNode (t) {
  const node = new ClusterNode({
    application: 'objects',
    placement: { memberId: `tester-${run}`, connectTimeout: 2000 },
    registry: {},
    router: {},
    logger,
    metrics: { routed () {} },
    key: createHmac('sha256', defaultSecret('objects')).update('cluster/objects').digest()
  })

  t.after(() => node.close())
  return node
}

// Marks a member as draining, or not, as the registry does: the flag follows its marker, drainingAt, which the heartbeats
// of the member enforce
async function drainingFlag (redis, cluster, member, draining) {
  const key = `${cluster.keyPrefix}:objects:member:${member.memberId}`
  return draining ? redis.hset(key, 'drainingAt', String(Date.now()), 'draining', '1') : redis.hdel(key, 'drainingAt', 'draining')
}

test('Durable Objects cannot be moved without a replica', { skip: skipCluster }, async t => {
  const cluster = await createCluster(t)
  const [a, b] = await Promise.all([cluster.start(), cluster.start()])

  const { statusCode, payload } = await call(a, `/move/unreplicated-${run}?to=${b.memberId}`)
  strictEqual(statusCode, 400)
  ok(payload.message.includes('requires the "storage.replica" option'), payload.message)
})

for (const backend of backends) {
  const { name } = backend
  const skip = backend.skip || skipCluster

  // Cluster members are child processes, which read the replica URL from the environment
  async function createReplicatedCluster (t) {
    process.env.PLT_TESTS_REPLICA_URL = await backend.isolate(t, backend.url, `move-${name}-${run}`)
    return createCluster(t, 'durable-replicated')
  }

  test(`Durable Objects move between members with their data, and are activated on their new member (${name})`, { skip }, async t => {
    const cluster = await createReplicatedCluster(t)
    const [a, b, c] = await Promise.all([cluster.start(), cluster.start(), cluster.start()])
    const object = await findOwned(c, a, 'move')
    strictEqual((await getJSON(c, `/counter/${object.name}/increment`)).value, 2)

    // Moved by a third member: the previous member stops the object, the new one activates it
    deepStrictEqual(await getJSON(c, `/move/${object.name}?to=${b.memberId}`), {
      outcome: 'moved',
      objectKey: objectKeyOf(object.id),
      from: a.memberId,
      to: b.memberId,
      evicted: true,
      prepared: true
    })

    // The object serves on its new member, with its data, from the activation of the move
    const read = await getJSON(a, `/counter/${object.name}/read`)
    deepStrictEqual(location(read), { value: 2, member: b.memberId })
    notStrictEqual(read.activation, object.activation)
    strictEqual((await getJSON(a, `/counter/${object.name}/increment`)).activation, read.activation)
    deepStrictEqual(location(await getJSON(b, `/counter/${object.name}/read`)), { value: 3, member: b.memberId })

    // Moving an object to the member it is on changes nothing. Moved by its new member, and then by its previous one,
    // the steps run locally on one side.
    deepStrictEqual(await getJSON(c, `/move/${object.name}?to=${b.memberId}`), { outcome: 'unchanged', objectKey: objectKeyOf(object.id), member: b.memberId })
    strictEqual((await getJSON(a, `/move/${object.name}?to=${a.memberId}`)).outcome, 'moved')
    deepStrictEqual(location(await getJSON(b, `/counter/${object.name}/read`)), { value: 3, member: a.memberId })
    strictEqual((await getJSON(a, `/move/${object.name}?to=${c.memberId}`)).outcome, 'moved')
    deepStrictEqual(location(await getJSON(b, `/counter/${object.name}/increment`)), { value: 4, member: c.memberId })

    // Objects owned by other threads of the moving members are moved too
    const own = await Promise.all(Array.from({ length: 4 }, (_, i) => findOwned(a, a, `own-${i}`)))

    for (const object of own) {
      deepStrictEqual(await getJSON(a, `/move/${object.name}?to=${b.memberId}`), { outcome: 'moved', objectKey: objectKeyOf(object.id), from: a.memberId, to: b.memberId, evicted: true, prepared: true })
      deepStrictEqual(await getJSON(b, `/move/${object.name}?to=${a.memberId}`), { outcome: 'moved', objectKey: objectKeyOf(object.id), from: b.memberId, to: a.memberId, evicted: true, prepared: true })
      deepStrictEqual(location(await getJSON(c, `/counter/${object.name}/read`)), { value: 1, member: a.memberId })
    }
  })

  test(`a moved Durable Object which is not called again is evicted when idle (${name})`, { skip }, async t => {
    const cluster = await createReplicatedCluster(t)
    const [a, b] = await Promise.all([cluster.start({ idleTimeout: 500 }), cluster.start({ idleTimeout: 500 })])
    const object = await findOwned(b, a, 'idle')

    // Activated on its new member by the move, with no call
    const moved = await getJSON(b, `/move/${object.name}?to=${b.memberId}`)
    strictEqual(moved.outcome, 'moved')
    strictEqual(moved.prepared, true)

    const held = async () => (await sendCommand(b, 'objects', 'plt:lavoratore:objects', {})).objects.filter(candidate => candidate.id === object.id).length
    ok(await waitFor(async () => (await held()) === 0), 'The moved object stays in memory')

    // It is activated again by its next call, with its data
    deepStrictEqual(location(await getJSON(a, `/counter/${object.name}/read`)), { value: 1, member: b.memberId })
  })

  test(`alarms of a moved Durable Object are delivered to its new member (${name})`, { skip }, async t => {
    const cluster = await createReplicatedCluster(t)
    const members = await Promise.all([cluster.start(), cluster.start()])
    const alarm = `alarm-${run}`

    const { member } = await getJSON(members[0], `/alarm/${alarm}/schedule?delay=3000`)
    const other = members.find(candidate => candidate.memberId !== member)

    strictEqual((await getJSON(other, `/move/${alarm}?to=${other.memberId}&class=Alarmed`)).outcome, 'moved')

    const status = await waitFor(async () => {
      const status = await getJSON(members[0], `/alarm/${alarm}/status`)
      return status.runs.length === 1 ? status : null
    })

    ok(status, 'The alarm did not run')
    deepStrictEqual(status.runs, [{ member: other.memberId, retryCount: 0 }])
  })

  test(`WebSockets of a moved Durable Object are closed with 1012, and reconnect to its new member (${name})`, { skip }, async t => {
    const cluster = await createReplicatedCluster(t)
    const [a, b] = await Promise.all([cluster.start(), cluster.start()])
    const object = await findOwned(a, a, 'socket')

    // Served by a, through b
    const ws = await connectWebSocket(t, `${b.url}/socket/${object.name}`)
    deepStrictEqual(await ws.json('hello'), { data: 'hello', member: a.memberId, activation: object.activation })

    strictEqual((await getJSON(b, `/move/${object.name}?to=${b.memberId}`)).outcome, 'moved')
    strictEqual((await ws.closed).code, 1012)

    const again = await connectWebSocket(t, `${a.url}/socket/${object.name}`)
    strictEqual((await again.json('again')).member, b.memberId)
    deepStrictEqual(location(await getJSON(a, `/counter/${object.name}/read`)), { value: 1, member: b.memberId })
  })

  test(`moves are refused when the target is not eligible, or the object moved meanwhile (${name})`, { skip }, async t => {
    const cluster = await createReplicatedCluster(t)
    const [a, b] = await Promise.all([cluster.start(), cluster.start()])
    const redis = new Redis(valkeyUrl)
    t.after(() => redis.quit())

    const object = await findOwned(a, a, 'refused')
    const objectKey = objectKeyOf(object.id)

    deepStrictEqual(await getJSON(b, `/move/${object.name}?to=missing`), { outcome: 'refused', objectKey, to: 'missing', reason: 'dead' })

    // A draining member receives no objects
    await drainingFlag(redis, cluster, b, true)
    deepStrictEqual(await getJSON(a, `/move/${object.name}?to=${b.memberId}`), { outcome: 'refused', objectKey, to: b.memberId, reason: 'draining' })
    await drainingFlag(redis, cluster, b, false)
    deepStrictEqual(location(await getJSON(b, `/counter/${object.name}/read`)), { value: 1, member: a.memberId })

    // An object which was never activated has no member to move it from
    strictEqual((await getJSON(a, `/move/never-${run}?to=${b.memberId}`)).reason, 'unplaced')

    // Concurrent moves of the same object: the placement is rebound once
    const results = await Promise.all([getJSON(a, `/move/${object.name}?to=${b.memberId}`), getJSON(b, `/move/${object.name}?to=${b.memberId}`)])
    strictEqual(results.filter(result => result.outcome === 'moved').length, 1, JSON.stringify(results))
    ok(results.every(result => result.outcome !== 'refused' || result.reason === 'moved'), JSON.stringify(results))
    deepStrictEqual(location(await getJSON(a, `/counter/${object.name}/read`)), { value: 1, member: b.memberId })

    // Without the activation on the new member, the next event activates the object there
    const back = await getJSON(b, `/move/${object.name}?to=${a.memberId}&prepare=false`)
    deepStrictEqual({ outcome: back.outcome, evicted: back.evicted, prepared: back.prepared }, { outcome: 'moved', evicted: true, prepared: false })
    deepStrictEqual(location(await getJSON(b, `/counter/${object.name}/increment`)), { value: 2, member: a.memberId })
  })

  test(`a move waits for the events in flight on the previous member (${name})`, { skip }, async t => {
    const cluster = await createReplicatedCluster(t)
    const [a, b, c] = await Promise.all([cluster.start(), cluster.start(), cluster.start()])
    const object = await findOwned(a, a, 'pending')

    // The event in flight ends before the validity of the lease, which is at least leaseTtl - leaseTtl / 5 - leaseTtl / 3
    // (leaseTtl is 5000 milliseconds) after the rebinding, and its write at the end is acknowledged
    const slow = call(a, `/counter/${object.name}/slow?ms=1500`)
    await sleep(200)
    const started = Date.now()
    const move = await getJSON(c, `/move/${object.name}?to=${b.memberId}`)
    deepStrictEqual({ outcome: move.outcome, evicted: move.evicted, prepared: move.prepared }, { outcome: 'moved', evicted: true, prepared: true })
    ok(Date.now() - started >= 1000, `The move did not wait for the event in flight: ${Date.now() - started} milliseconds`)

    const { statusCode, payload } = await slow
    strictEqual(statusCode, 200, JSON.stringify(payload))
    deepStrictEqual(location(payload), { value: 2, member: a.memberId })
    ok(!a.logs.some(({ line }) => line.includes('Resetting a Durable Object')), 'The previous member reset the object')

    deepStrictEqual(location(await getJSON(a, `/counter/${object.name}/read`)), { value: 2, member: b.memberId })
  })

  test(`a move interrupted after rebinding the placement completes on its own, and the previous member acknowledges no write after its lease expires (${name})`, { skip }, async t => {
    const cluster = await createReplicatedCluster(t)
    const [a, b] = await Promise.all([cluster.start(), cluster.start()])
    const object = await findOwned(a, a, 'interrupted')
    const registry = createRegistry(t, cluster)

    // An event outliving the lease is in flight on the previous member when the placement is rebound, as by a mover
    // which died right after. The previous member learns the move from its refused lease renewal, and stops the
    // object once the lease expires: the write at the end of the event is rejected.
    const objectKey = objectKeyOf(object.id)
    const slow = call(a, `/counter/${object.name}/slow?ms=6000`)
    await sleep(200)
    strictEqual((await registry.rebindDestination(objectKey, a.memberId, b.memberId)).outcome, 'rebound')
    const rebound = Date.now()

    // A write right after the rebinding is acknowledged if the lease was still valid, and preserved in that case
    const during = await call(a, `/counter/${object.name}/increment`)

    // The previous member released the lease within leaseTtl (5000 milliseconds) of the rebinding, while the event
    // was still running
    const released = await waitFor(async () => {
      const lease = await registry.getLease(objectKey)
      return lease?.owner.startsWith(`${a.memberId}#`) ? null : Date.now()
    })

    ok(released - rebound < 5000, `The lease was released after ${released - rebound} milliseconds`)

    const { statusCode, payload } = await slow
    strictEqual(statusCode, 503, JSON.stringify(payload))
    strictEqual(payload.code, 'PLT_LAVORATORE_DO_OWNERSHIP_LOST')

    // The new member serves the object with the acknowledged writes only
    const result = await waitFor(async () => {
      const { statusCode, payload } = await call(b, `/counter/${object.name}/read`)
      return statusCode === 200 && payload.member === b.memberId ? payload : null
    })

    ok(result, 'The object was not activated on its new member')
    strictEqual(result.value, during.statusCode === 200 ? 2 : 1, JSON.stringify({ during, result }))
    deepStrictEqual(location(await getJSON(a, `/counter/${object.name}/increment`)), { value: result.value + 1, member: b.memberId })
  })

  test(`a hibernated object which wakes up while its refused lease renewal is pending is stopped by the token of its lease (${name})`, { skip }, async t => {
    const cluster = await createReplicatedCluster(t)
    const [a, b] = await Promise.all([cluster.start({ idleTimeout: 300 }), cluster.start({ idleTimeout: 300 })])
    const registry = createRegistry(t, cluster)
    const redis = new Redis(valkeyUrl)
    t.after(() => redis.quit())

    const object = await findOwned(a, a, 'hibernated')
    const objectKey = objectKeyOf(object.id)
    const ws = await connectWebSocket(t, `${b.url}/socket/${object.name}?hibernate=1`)
    deepStrictEqual(await ws.json('hello'), { data: 'hello', member: a.memberId, activation: object.activation })

    // The object hibernates, keeping its lease, which a renews every leaseTtl / 3 (leaseTtl is 5000 milliseconds),
    // checked every leaseTtl / 10: the renewal after the next one is due 2000 milliseconds after it. The placement is
    // rebound in between without reaching a, as by a mover which died.
    const renewal = await nextRenewal(redis, `${cluster.keyPrefix}:objects:do:lease:${objectKey}`)
    strictEqual((await registry.rebindDestination(objectKey, a.memberId, b.memberId)).outcome, 'rebound')

    // Valkey stops answering writes around that renewal, for less than the command timeout (leaseTtl / 5): the
    // renewal, which captured the hibernated object, is pending when a message wakes the object up. The activation
    // is refused, since the object is placed on b, and the renewal then reports the object as moved.
    await sleep(renewal + 1900 - Date.now())
    await redis.client('PAUSE', 900, 'WRITE')
    await sleep(renewal + 2200 - Date.now())
    ws.ws.send('wake')
    strictEqual((await ws.closed).code, 1012)

    // The object is served by b with its data, and a is unharmed
    const result = await waitFor(async () => {
      const { statusCode, payload } = await call(b, `/counter/${object.name}/read`)
      return statusCode === 200 && payload.member === b.memberId ? payload : null
    })

    ok(result, 'The object was not activated on its new member')
    deepStrictEqual(location(result), { value: 1, member: b.memberId })
    deepStrictEqual(location(await getJSON(a, `/counter/${object.name}/increment`)), { value: 2, member: b.memberId })
    const other = await findOwned(a, a, 'unharmed')
    strictEqual((await getJSON(a, `/counter/${other.name}/read`)).member, a.memberId)
    deepStrictEqual(a.logs.filter(({ line }) => /is not a function|unhandled|Cannot stop a moved Durable Object/i.test(line)), [])
  })

  test(`an eviction delivered after the object moved back does not stop its new activation (${name})`, { skip }, async t => {
    const cluster = await createReplicatedCluster(t)
    const [a, b] = await Promise.all([cluster.start(), cluster.start()])
    const registry = createRegistry(t, cluster)
    const object = await findOwned(a, a, 'stale')
    const objectKey = objectKeyOf(object.id)
    const first = await registry.getLease(objectKey)

    // The object moves to b and back to a, which activates it again with a new lease
    strictEqual((await getJSON(b, `/move/${object.name}?to=${b.memberId}`)).outcome, 'moved')
    strictEqual((await getJSON(b, `/move/${object.name}?to=${a.memberId}`)).outcome, 'moved')
    const again = await getJSON(b, `/counter/${object.name}/read`)
    deepStrictEqual(location(again), { value: 1, member: a.memberId })
    notStrictEqual(again.activation, object.activation)
    const current = await registry.getLease(objectKey)
    notStrictEqual(current.token, first.token)

    const ws = await connectWebSocket(t, `${b.url}/socket/${object.name}`)
    deepStrictEqual(await ws.json('hello'), { data: 'hello', member: a.memberId, activation: again.activation })

    // The eviction of the first move reaches a only now: it names the lease of the first activation, which is gone
    const node = createNode(t)
    const member = await registry.getMember(a.memberId)
    deepStrictEqual(await node.evict(member, objectKey, first.token), { evicted: false })
    deepStrictEqual(await ws.json('still'), { data: 'still', member: a.memberId, activation: again.activation })
    strictEqual((await getJSON(b, `/counter/${object.name}/read`)).activation, again.activation)

    // The eviction of the current activation stops it, as the next move will
    deepStrictEqual(await node.evict(member, objectKey, current.token), { evicted: true })
    strictEqual((await ws.closed).code, 1012)
    strictEqual(await registry.getLease(objectKey), null)
    deepStrictEqual(location(await getJSON(b, `/counter/${object.name}/read`)), { value: 1, member: a.memberId })
  })
}
