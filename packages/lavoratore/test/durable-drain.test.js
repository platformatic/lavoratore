import { backends } from '@platformatic/lavoratore-replication/test/backends.js'
import { deepStrictEqual, notStrictEqual, ok, strictEqual } from 'node:assert'
import { randomUUID } from 'node:crypto'
import { test } from 'node:test'
import { setTimeout as sleep } from 'node:timers/promises'
import { parseReplicaUrl } from '@platformatic/lavoratore-replication'
import { createHmac } from 'node:crypto'
import { Redis } from 'iovalkey'
import postgres from 'postgres'
import { ClusterNode } from '../lib/durable/cluster.js'
import { createApplicationKey, defaultSecret, idFromName, namespaceKeyId } from '../lib/durable/ids.js'
import { ValkeyRegistry } from '../lib/durable/valkey.js'
import { call, createCluster, getJSON, valkeyUrl, waitFor } from './cluster.js'
import { connectWebSocket } from './helper.js'

// Replicas outlive the tests, and their prefix is derived from the name of the object
const run = randomUUID().slice(0, 8)
const linuxOnly = process.platform !== 'linux' ? 'Linux only' : false
const backend = backends.find(backend => !backend.skip) ?? null
const skip = !valkeyUrl ? 'PLT_TESTS_VALKEY_URL is not set' : backend === null ? 'No replica backend is configured' : linuxOnly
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

// Activates counters until count of them are placed on the owner, on more than one of its threads, and returns them
async function findSpread (via, owner, prefix, count) {
  const own = []

  for (let i = 0; own.length < count || new Set(own.map(object => object.thread)).size < 2; i++) {
    if (i === 60) {
      throw new Error(`The objects placed on the member ${owner.memberId} are not spread over its threads`)
    }

    const name = `${prefix}-${run}-${i}`
    const result = await getJSON(via, `/counter/${name}/increment`)

    if (result.member === owner.memberId) {
      own.push({ name, ...result })
    }
  }

  return own
}

function location ({ value, member }) {
  return { value, member }
}

async function createReplicatedCluster (t, name) {
  process.env.PLT_TESTS_REPLICA_URL = await backend.isolate(t, backend.url, `drain-${name}-${run}`)
  const cluster = await createCluster(t, 'durable-replicated')
  const registry = new ValkeyRegistry({ url: valkeyUrl, keyPrefix: cluster.keyPrefix, application: 'objects', commandTimeout: 1000, logger })
  t.after(() => registry.close())
  return { cluster, registry }
}

test('a stopping member moves its Durable Objects to the other members, which serve them at once', { skip }, async t => {
  const { cluster, registry } = await createReplicatedCluster(t, 'stop')
  const [a, b] = await Promise.all([cluster.start(), cluster.start()])
  const own = await Promise.all(Array.from({ length: 3 }, (_, i) => findOwned(a, a, `stop-${i}`)))

  // An active object with a WebSocket, an active one, and an idle one: evicted for the test by moving it back and forth
  // without the activation on its new member
  const ws = await connectWebSocket(t, `${b.url}/socket/${own[0].name}`)
  deepStrictEqual(await ws.json('hello'), { data: 'hello', member: a.memberId, activation: own[0].activation })
  strictEqual((await getJSON(b, `/move/${own[2].name}?to=${b.memberId}&prepare=false`)).outcome, 'moved')
  strictEqual((await getJSON(b, `/move/${own[2].name}?to=${a.memberId}&prepare=false`)).outcome, 'moved')
  strictEqual(await registry.getLease(objectKeyOf(own[2].id)), null)

  const stopped = Date.now()
  await a.close()
  const elapsed = Date.now() - stopped

  // The objects are on b before a stopped: no wait for the record of a to expire (its TTL is 10 seconds)
  for (const object of own) {
    strictEqual((await registry.getDestination(objectKeyOf(object.id))).memberId, b.memberId)
  }

  strictEqual((await ws.closed).code, 1012)
  const first = await getJSON(b, `/counter/${own[0].name}/read`)
  deepStrictEqual(location(first), { value: 1, member: b.memberId })
  notStrictEqual(first.activation, own[0].activation)
  deepStrictEqual(location(await getJSON(b, `/counter/${own[1].name}/increment`)), { value: 2, member: b.memberId })
  deepStrictEqual(location(await getJSON(b, `/counter/${own[2].name}/read`)), { value: 1, member: b.memberId })
  ok(elapsed < 10000, `The member stopped in ${elapsed} milliseconds`)

  // Drains which leave objects behind are logged as warnings
  ok(a.logs.every(({ line }) => !line.includes('were not moved away')), 'Some objects were not moved')
})

test('a member drained on request receives no new Durable Objects until it restarts', { skip }, async t => {
  const { cluster, registry } = await createReplicatedCluster(t, 'request')
  const [a, b] = await Promise.all([cluster.start(), cluster.start()])
  const own = await Promise.all(Array.from({ length: 3 }, (_, i) => findOwned(b, a, `request-${i}`)))

  // The request is served by any thread of the member, which moves the objects of all its threads
  const result = await getJSON(a, '/drain')
  deepStrictEqual(result, { status: 'drained', moved: 3, rebound: 0, failed: 0, blocked: 0, restoring: 0, remaining: 0, held: 0, namespaces: [] })
  strictEqual((await registry.getMember(a.memberId)).draining, true)

  for (const object of own) {
    deepStrictEqual(location(await getJSON(a, `/counter/${object.name}/read`)), { value: 1, member: b.memberId })
  }

  // Nothing is placed on a anymore, and nothing moves to it, while it keeps forwarding the calls
  for (let i = 0; i < 10; i++) {
    strictEqual((await getJSON(a, `/counter/placed-${run}-${i}/increment`)).member, b.memberId)
  }

  deepStrictEqual(await getJSON(b, `/move/${own[0].name}?to=${a.memberId}`), { outcome: 'refused', objectKey: objectKeyOf(own[0].id), to: a.memberId, reason: 'draining' })

  // Draining again finds nothing to do
  deepStrictEqual(await getJSON(a, '/drain'), { status: 'drained', moved: 0, rebound: 0, failed: 0, blocked: 0, restoring: 0, remaining: 0, held: 0, namespaces: [] })

  // A poller, such as ICC, does not wait: it gets the result of the last drain of the thread it reached, or "draining"
  // while one runs. Every thread answers, so the first answers of a member can still be "draining".
  deepStrictEqual(await getJSON(a, '/drain?wait=false'), { status: 'drained', moved: 0, rebound: 0, failed: 0, blocked: 0, restoring: 0, remaining: 0, held: 0, namespaces: [] })
  deepStrictEqual(await getJSON(a, '/drain?wait=false'), { status: 'drained', moved: 0, rebound: 0, failed: 0, blocked: 0, restoring: 0, remaining: 0, held: 0, namespaces: [] })

  // The member restarted with its identity receives objects again
  await a.close()
  const restarted = await cluster.start({ memberId: a.memberId, port: a.port, storage: a.storage })
  strictEqual((await registry.getMember(a.memberId)).draining, false)
  await findOwned(b, restarted, 'again')
})

test('a drain reports drained only once every thread of the member released its leases', { skip }, async t => {
  const { cluster, registry } = await createReplicatedCluster(t, 'held')
  const [a, b] = await Promise.all([cluster.start(), cluster.start()])
  const object = await findOwned(b, a, 'held')
  const objectKey = objectKeyOf(object.id)

  // An event in flight on the object delays its eviction: a drain requested meanwhile, served by any thread, waits for
  // the lease of the object to be released, whether it joins the first drain or finds the placement rebound already
  const slow = call(a, `/counter/${object.name}/slow?ms=2000`)
  await sleep(200)
  const started = Date.now()
  const first = call(a, '/drain')
  await sleep(300)
  const second = call(a, '/drain')
  const results = await Promise.all([first, second])
  const elapsed = Date.now() - started

  for (const { statusCode, payload } of results) {
    strictEqual(statusCode, 200, JSON.stringify(payload))
    strictEqual(payload.status, 'drained', JSON.stringify(payload))
    strictEqual(payload.held, 0)
  }

  ok(elapsed >= 1500, `The drains returned after ${elapsed} milliseconds, before the event in flight completed`)

  // The lease of a was released: b holds the one of its activation
  const lease = await registry.getLease(objectKey)
  ok(!lease?.owner.startsWith(`${a.memberId}#`), JSON.stringify(lease))
  const { statusCode, payload } = await slow
  strictEqual(statusCode, 200, JSON.stringify(payload))
  deepStrictEqual(location(payload), { value: 2, member: a.memberId })
  deepStrictEqual(location(await getJSON(a, `/counter/${object.name}/read`)), { value: 2, member: b.memberId })
})

test('the drain of a stopping member is bounded by placement.drainTimeout', { skip }, async t => {
  const { cluster, registry } = await createReplicatedCluster(t, 'timeout')
  const [a, b] = await Promise.all([cluster.start({ drainTimeout: 1000 }), cluster.start()])
  const object = await findOwned(b, a, 'timeout')
  const other = await findOwned(b, a, 'timeout-other')

  // An event in flight outlives the timeout: the member stops without waiting for it, and the object follows later
  // The connection of the call is not kept alive: the stop is measured, not the time the client takes to drop it
  const slow = call(a, `/counter/${object.name}/slow?ms=4000`, { keepAlive: false }).catch(() => null)
  await sleep(200)
  const stopped = Date.now()
  await a.close()
  const elapsed = Date.now() - stopped
  ok(elapsed < 8000, `The member stopped in ${elapsed} milliseconds`)
  await slow

  // The other object moved in time; the one with the event in flight is served by b with its acknowledged writes
  strictEqual((await registry.getDestination(objectKeyOf(other.id))).memberId, b.memberId)
  const result = await waitFor(async () => {
    const { statusCode, payload } = await call(b, `/counter/${object.name}/read`)
    return statusCode === 200 && payload.member === b.memberId ? payload : null
  }, 30000)
  ok(result, 'The object was not served by the other member')
  ok(result.value === 1 || result.value === 2, `The object has ${result.value}`)
})

test('an object placed on a draining member after its drain is moved before its activation', { skip }, async t => {
  const { cluster, registry } = await createReplicatedCluster(t, 'late')
  const [a, b] = await Promise.all([cluster.start(), cluster.start()])
  const redis = new Redis(valkeyUrl)
  t.after(() => redis.quit())

  deepStrictEqual((await getJSON(a, '/drain')).status, 'drained')

  // A placement committed by a member which chose a before seeing the flag: written as the coordinator would
  const name = `late-${run}`
  const id = idFromName(createApplicationKey(defaultSecret('objects'), 'objects'), name)
  await redis.sadd(`${cluster.keyPrefix}:objects:destination:${objectKeyOf(id)}`, a.memberId)
  await sleep(1100)

  // The first call finds the object on a, which moves it to b instead of activating it
  deepStrictEqual(location(await getJSON(a, `/counter/${name}/increment`)), { value: 1, member: b.memberId })
  strictEqual((await registry.getDestination(objectKeyOf(id))).memberId, b.memberId)
  deepStrictEqual(location(await getJSON(b, `/counter/${name}/increment`)), { value: 2, member: b.memberId })

  // Another member resolving such an object moves it too, without reaching a
  const other = `late-other-${run}`
  const otherId = idFromName(createApplicationKey(defaultSecret('objects'), 'objects'), other)
  await redis.sadd(`${cluster.keyPrefix}:objects:destination:${objectKeyOf(otherId)}`, a.memberId)
  deepStrictEqual(location(await getJSON(b, `/counter/${other}/increment`)), { value: 1, member: b.memberId })
  strictEqual((await registry.getDestination(objectKeyOf(otherId))).memberId, b.memberId)
})

test('removing a worker while the Watt instance runs keeps its objects on the member', { skip }, async t => {
  const { cluster, registry } = await createReplicatedCluster(t, 'worker')
  const [a, b] = await Promise.all([cluster.start(), cluster.start()])
  const own = await findSpread(b, a, 'worker', 4)

  // One of the two workers stops: the member is not draining, and its objects are served by the remaining thread
  await a.setWorkers(1)
  strictEqual((await registry.getMember(a.memberId)).draining, false)

  for (const object of own) {
    const result = await waitFor(async () => {
      const { statusCode, payload } = await call(b, `/counter/${object.name}/read`)
      return statusCode === 200 ? payload : null
    })

    ok(result, `${object.name} was not served`)
    deepStrictEqual(location(result), { value: 1, member: a.memberId })
  }

  strictEqual(new Set((await Promise.all(own.map(object => getJSON(b, `/counter/${object.name}/read`)))).map(result => result.thread)).size, 1)

  // New objects are still placed on the member
  await findOwned(b, a, 'still')
})

test('the work of a stopped thread stays reported while its uploads run past the shutdown wait', { skip: skip || (backend?.name !== 'postgres' ? 'Postgres only' : false) }, async t => {
  const { cluster, registry } = await createReplicatedCluster(t, 'uploads')
  const [a, b] = await Promise.all([cluster.start(), cluster.start()])
  const own = await findSpread(b, a, 'uploads', 4)

  // The files table of the replica, which every upload writes, is locked: the uploads of the writes made from now on
  // block in the replication application until the lock is released, past the wait of a stopping thread (leaseTtl is
  // 5000 milliseconds). The lock is released before the cleanup of the test, which stops the members.
  const { connection, schema } = parseReplicaUrl(process.env.PLT_TESTS_REPLICA_URL)
  const tablePrefix = new URL(process.env.PLT_TESTS_REPLICA_URL).searchParams.get('tablePrefix')
  const sql = postgres(connection, { onnotice () {} })
  let unlock
  const unlocked = new Promise(resolve => { unlock = resolve })
  const locked = sql.begin(async tx => {
    await tx`LOCK TABLE ${tx(`${schema}.${tablePrefix}_files`)} IN ACCESS EXCLUSIVE MODE`
    await unlocked
  })
  t.after(async () => {
    unlock()
    await Promise.race([locked.catch(() => {}), sleep(5000)])
    await sql.end({ timeout: 1 })
  })
  await sleep(200)

  // A write on every object: each waits for its upload, at the output gate
  const writes = own.map(object => call(a, `/counter/${object.name}/increment`).catch(() => null))
  await sleep(500)

  // One of the two workers stops: it gives up on its events in flight after leaseTtl, and goes, while its uploads
  // keep running in the replication application
  await a.setWorkers(1)

  // The remaining thread counts the leases of its objects, and all the uploads in flight, including those of the
  // stopped thread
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
  const member = await registry.getMember(a.memberId)
  const pending = await node.pending(member)
  ok(pending > own.length, `${pending} pending with ${own.length} uploads in flight`)

  // Once the uploads complete, only the leases of the remaining thread are pending
  unlock()
  await locked
  await Promise.all(writes)
  ok(await waitFor(async () => (await node.pending(member)) <= own.length, 30000), 'The uploads are still pending')

  for (const object of own) {
    const { value, member: served } = await getJSON(b, `/counter/${object.name}/read`)
    strictEqual(served, a.memberId)
    ok(value === 1 || value === 2, `${object.name} has ${value}`)
  }
})

test('a drain is blocked when no other member can receive the Durable Objects', { skip }, async t => {
  const { cluster, registry } = await createReplicatedCluster(t, 'blocked')
  const a = await cluster.start()
  const names = Array.from({ length: 2 }, (_, i) => `blocked-${run}-${i}`)

  for (const name of names) {
    strictEqual((await getJSON(a, `/counter/${name}/increment`)).member, a.memberId)
  }

  const result = await getJSON(a, '/drain')
  deepStrictEqual(result, { status: 'blocked', moved: 0, rebound: 0, failed: 0, blocked: 2, restoring: 0, remaining: 2, held: 0, namespaces: [counterKeyId] })
  strictEqual((await registry.getMember(a.memberId)).draining, true)

  // The objects keep being served by the member, but new ones have no member to go to until another one joins
  for (const name of names) {
    deepStrictEqual(location(await getJSON(a, `/counter/${name}/increment`)), { value: 2, member: a.memberId })
  }

  const { statusCode, payload } = await call(a, `/counter/only-${run}/increment`)
  strictEqual(statusCode, 503, JSON.stringify(payload))
  strictEqual(payload.code, 'PLT_LAVORATORE_DO_UNAVAILABLE')

  // Once another member joins, new objects go there, and the drain completes
  const b = await cluster.start()
  await sleep(1100)
  strictEqual((await getJSON(a, `/counter/only-${run}/increment`)).member, b.memberId)
  const again = await getJSON(a, '/drain')
  deepStrictEqual({ status: again.status, remaining: again.remaining, blocked: again.blocked }, { status: 'drained', remaining: 0, blocked: 0 })
  strictEqual(again.moved + again.rebound, 2)

  for (const name of names) {
    deepStrictEqual(location(await getJSON(a, `/counter/${name}/read`)), { value: 2, member: b.memberId })
  }

  // Stopping the last member leaves its objects: they restart from the replica when a member returns
  const stopped = await getJSON(b, '/drain')
  strictEqual(stopped.status, 'blocked')
  await b.close()
  const c = await cluster.start()
  deepStrictEqual(location(await waitFor(async () => {
    const { statusCode, payload } = await call(c, `/counter/${names[0]}/read`)
    return statusCode === 200 ? payload : null
  }, 30000)), { value: 2, member: c.memberId })
})

test('a member killed while draining leaves its objects to the orphan policy', { skip }, async t => {
  const { cluster } = await createReplicatedCluster(t, 'killed')
  const [a, b] = await Promise.all([cluster.start(), cluster.start()])
  const own = await Promise.all(Array.from({ length: 4 }, (_, i) => findOwned(b, a, `killed-${i}`)))

  // An event in flight delays the move of its object, so that the drain is still running when the member dies
  const slow = call(a, `/counter/${own[0].name}/slow?ms=3000`).catch(() => null)
  await sleep(200)
  const drain = call(a, '/drain').catch(() => null)
  await sleep(500)
  await a.kill()
  await Promise.all([slow, drain])

  // The objects moved before the kill are served by b at once, the others once the record of a expires (10 seconds):
  // nothing is lost either way
  for (const object of own) {
    const result = await waitFor(async () => {
      const { statusCode, payload } = await call(b, `/counter/${object.name}/read`)
      return statusCode === 200 ? payload : null
    }, 30000)

    ok(result, `${object.name} was not served`)
    deepStrictEqual(location(result), { value: 1, member: b.memberId })
  }
})

test('the draining flag of a member survives the expiry of its record', { skip }, async t => {
  const { cluster, registry } = await createReplicatedCluster(t, 'expiry')
  const [a, b] = await Promise.all([cluster.start(), cluster.start()])
  const redis = new Redis(valkeyUrl)
  t.after(() => redis.quit())
  const record = member => `${cluster.keyPrefix}:objects:member:${member.memberId}`

  // Drained on request: the record, deleted as if it expired, is written again by a heartbeat (every ttl / 3, 10 seconds),
  // with the flag, once every thread learned of the drain at its own heartbeat
  deepStrictEqual((await getJSON(a, '/drain')).status, 'drained')
  await redis.del(record(a))
  ok(await waitFor(async () => (await registry.getMember(a.memberId))?.draining === true, 10000), 'The record of a was not written again as draining')

  // Drained by the command, which writes the flag from outside the member: its threads learn it at their next heartbeat
  await registry.setMemberDraining(b.memberId, true)
  await sleep(4000)
  await redis.del(record(b))
  ok(await waitFor(async () => (await registry.getMember(b.memberId)) !== null, 10000), 'The record of b was not written again')
  strictEqual((await registry.getMember(b.memberId)).draining, true)
  deepStrictEqual((await registry.listLiveMembers()).map(member => member.draining), [true, true])
})
