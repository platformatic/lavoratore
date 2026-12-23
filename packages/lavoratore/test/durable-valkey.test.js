import { deepStrictEqual, ok, strictEqual } from 'node:assert'
import { randomUUID } from 'node:crypto'
import { test } from 'node:test'
import { setTimeout as sleep } from 'node:timers/promises'
import { Redis } from 'iovalkey'
import { ValkeyRegistry } from '../lib/durable/valkey.js'

const url = process.env.PLT_TESTS_VALKEY_URL
const skip = url ? false : 'PLT_TESTS_VALKEY_URL is not set'
const logger = { warn () {}, debug () {} }

function createRegistry (t, options = {}) {
  const registry = new ValkeyRegistry({
    url,
    keyPrefix: `lavoratore-test-${randomUUID()}`,
    application: 'app',
    strategy: 'least-loaded',
    commandTimeout: 1000,
    logger,
    ...options
  })

  t.after(() => registry.close())
  return registry
}

test('Valkey leases are exclusive and fenced', { skip }, async t => {
  const registry = createRegistry(t)

  deepStrictEqual(await registry.acquireLease('object', 'a', 1000), { token: 1 })
  deepStrictEqual(await registry.acquireLease('object', 'a', 1000), { token: 1 })

  const rejected = await registry.acquireLease('object', 'b', 1000)
  strictEqual(rejected.owner, 'a')
  ok(rejected.expiresAt > Date.now())

  // Only the owner can release the lease, and the next owner gets a new token
  await registry.releaseLease('object', 'b')
  strictEqual((await registry.acquireLease('object', 'b', 1000)).owner, 'a')
  await registry.releaseLease('object', 'a')
  deepStrictEqual(await registry.acquireLease('object', 'b', 50), { token: 2 })

  // Expired leases can be taken over
  await sleep(100)
  deepStrictEqual(await registry.acquireLease('object', 'a', 1000), { token: 3 })

  // Renewals report the leases the owner still holds
  await registry.acquireLease('other', 'a', 1000)
  deepStrictEqual(await registry.renewLeases('a', 1000, ['object', 'other', 'missing']), { renewed: new Set(['object', 'other']), moved: new Set() })
  deepStrictEqual(await registry.renewLeases('b', 1000, ['object']), { renewed: new Set(), moved: new Set() })

  // The fencing counter can be moved past a token found in a database, by the owner only
  strictEqual(await registry.raiseFence('object', 'b', 10), null)
  strictEqual(await registry.raiseFence('object', 'a', 10), 10)
  strictEqual(await registry.raiseFence('object', 'a', 5), 11)
  await registry.releaseLease('object', 'a')
  deepStrictEqual(await registry.acquireLease('object', 'b', 1000), { token: 12 })
})

test('Valkey alarms are claimed once and retried', { skip }, async t => {
  const registry = createRegistry(t)
  const now = Date.now()

  // The alarms are set by the owners of the objects, which hold their leases
  async function lease (objectKey) {
    const { token } = await registry.acquireLease(objectKey, 'owner', 60000)
    return { owner: 'owner', token }
  }

  const alarm = { objectKey: 'app/ns/1', application: 'app', namespace: 'Counter', id: '1', ...(await lease('app/ns/1')) }

  strictEqual(await registry.setAlarm(alarm, now - 10), true)
  strictEqual(await registry.setAlarm({ ...alarm, objectKey: 'app/ns/2', id: '2', ...(await lease('app/ns/2')) }, now + 60000), true)
  strictEqual(await registry.setAlarm({ ...alarm, objectKey: 'app/other/3', namespace: 'Other', id: '3', ...(await lease('app/other/3')) }, now + 60000), true)

  // Only the owner holding the lease, with its token, changes the index: a delayed update of a former owner does not
  strictEqual(await registry.setAlarm({ ...alarm, owner: 'former' }, now), false)
  strictEqual(await registry.setAlarm({ ...alarm, token: alarm.token - 1 }, now), false)
  strictEqual(await registry.deleteAlarm('app/ns/1', { owner: 'former', token: alarm.token }), false)
  deepStrictEqual(await registry.getAlarm('app/ns/1'), { time: now - 10, retry: 0 })

  deepStrictEqual(await registry.claimDueAlarms('app', 1000), [
    { objectKey: 'app/ns/1', namespace: 'Counter', id: '1', time: now - 10, retry: 0 }
  ])

  // Claimed alarms are not delivered again until the claim expires
  deepStrictEqual(await registry.claimDueAlarms('app', 1000), [])
  ok((await registry.nextAlarmTime()) > now)

  // Retries keep the scheduled time and move the next attempt
  await registry.retryAlarm('app/ns/1', now - 5, 1)
  deepStrictEqual(await registry.claimDueAlarms('app', 1000), [
    { objectKey: 'app/ns/1', namespace: 'Counter', id: '1', time: now - 10, retry: 1 }
  ])
  deepStrictEqual(await registry.getAlarm('app/ns/1'), { time: now - 10, retry: 1 })

  // Setting the alarm again resets retries and claims
  await registry.setAlarm(alarm, now - 1)
  strictEqual((await registry.claimDueAlarms('app', 1000))[0].retry, 0)

  // Retrying a deleted alarm does not recreate it
  strictEqual(await registry.deleteAlarm('app/ns/1', { owner: alarm.owner, token: alarm.token }), true)
  await registry.retryAlarm('app/ns/1', now, 1)
  strictEqual(await registry.getAlarm('app/ns/1'), undefined)

  await registry.deleteAlarms('app/ns/')
  strictEqual(await registry.getAlarm('app/ns/2'), undefined)
  deepStrictEqual(await registry.getAlarm('app/other/3'), { time: now + 60000, retry: 0 })
  strictEqual(await registry.nextAlarmTime(), now + 60000)
})

test('Valkey destinations have a single owner', { skip }, async t => {
  const keyPrefix = `lavoratore-test-${randomUUID()}`
  const registries = Array.from({ length: 3 }, () => createRegistry(t, { keyPrefix }))
  const [a, b, c] = registries

  strictEqual(await a.resolve('object', false), null)

  await a.member({ memberId: 'a', address: 'ws://a', ttl: 1, getLoad: () => 5 }).heartbeat()
  await b.member({ memberId: 'b', address: 'ws://b', ttl: 60, getLoad: () => 0 }).heartbeat()
  await c.member({ memberId: 'c', address: 'ws://c', ttl: 60, getLoad: () => 0 }).heartbeat()

  deepStrictEqual(
    (await a.listLiveMembers()).sort((x, y) => x.memberId.localeCompare(y.memberId)),
    [
      { memberId: 'a', address: 'ws://a', load: 5, draining: false },
      { memberId: 'b', address: 'ws://b', load: 0, draining: false },
      { memberId: 'c', address: 'ws://c', load: 0, draining: false }
    ]
  )

  // Racing first touches from all the members agree on a single owner, among the least loaded members
  const owners = await Promise.all(registries.flatMap(registry => [registry.resolve('object', false), registry.resolve('object', false)]))
  strictEqual(new Set(owners.map(owner => owner.memberId)).size, 1)
  ok(['b', 'c'].includes(owners[0].memberId))

  // A released object is placed again
  await a.releaseDestination('object', owners[0].memberId)
  ok(['b', 'c'].includes((await a.resolve('object', false)).memberId))
})

test('Valkey releases the placement of an object for the member releasing it only', { skip }, async t => {
  const keyPrefix = `lavoratore-test-${randomUUID()}`
  const registry = createRegistry(t, { keyPrefix })
  const redis = new Redis(url)
  t.after(() => redis.quit())
  const destination = `${keyPrefix}:app:destination:object`

  for (const memberId of ['a', 'b']) {
    await registry.member({ memberId, address: `ws://${memberId}`, ttl: 60, getLoad: () => 0 }).heartbeat()
  }

  await redis.sadd(destination, 'a')
  strictEqual((await registry.resolve('object', false)).memberId, 'a')

  // The member, which does not host the object, releases it, and a retry places the object on the other member
  await registry.releaseDestination('object', 'a')
  deepStrictEqual(await redis.smembers(destination), [])
  await redis.sadd(destination, 'b')

  // A second release of the first member, delayed past the new placement, leaves it in place
  await registry.releaseDestination('object', 'a')
  strictEqual((await registry.resolve('object', false)).memberId, 'b')

  await registry.releaseDestination('object', 'b')
  deepStrictEqual(await redis.smembers(destination), [])
})

test('Valkey places new objects on the members hosting their namespace', { skip }, async t => {
  const keyPrefix = `lavoratore-test-${randomUUID()}`
  const registry = createRegistry(t, { keyPrefix })

  // a hosts ns1, b hosts nothing yet (its deployment was not applied), c advertises nothing (an older version)
  await registry.setMemberNamespaces('a', ['ns1'])
  await registry.member({ memberId: 'a', address: 'ws://a', ttl: 60, getLoad: () => 0 }).heartbeat()
  await registry.setMemberNamespaces('b', [])
  await registry.member({ memberId: 'b', address: 'ws://b', ttl: 60, getLoad: () => 0 }).heartbeat()
  await registry.member({ memberId: 'c', address: 'ws://c', ttl: 60, getLoad: () => 0 }).heartbeat()

  for (let i = 0; i < 6; i++) {
    ok(['a', 'c'].includes((await registry.resolve(`app/ns1/${i}`, false)).memberId), 'An object was placed on a member not hosting its namespace')
    strictEqual((await registry.resolve(`app/ns2/${i}`, false)).memberId, 'c')
  }

  // A member which joined since the namespaces were read is not eligible until they are read again
  await registry.setMemberNamespaces('d', ['ns1', 'ns2'])
  await registry.member({ memberId: 'd', address: 'ws://d', ttl: 60, getLoad: () => 0 }).heartbeat()

  for (let i = 0; i < 6; i++) {
    strictEqual((await registry.resolve(`app/ns2/late-${i}`, false)).memberId, 'c')
  }

  await sleep(1100)
  const members = new Set()

  // d, which has no object, catches up with c first
  for (let i = 0; i < 40; i++) {
    members.add((await registry.resolve(`app/ns2/later-${i}`, false)).memberId)
  }

  deepStrictEqual([...members].sort(), ['c', 'd'])

  // No live member hosts the namespace
  await registry.setMemberNamespaces('c', [])
  await sleep(1100)
  strictEqual(await registry.resolve('app/ns3/1', false), null)
})

test('Valkey destinations of dead members are reassigned only on request', { skip }, async t => {
  const keyPrefix = `lavoratore-test-${randomUUID()}`
  const [a, b] = [createRegistry(t, { keyPrefix }), createRegistry(t, { keyPrefix })]

  // The only live member claims the object
  await a.member({ memberId: 'a', address: 'ws://a', ttl: 1, getLoad: () => 0 }).heartbeat()
  deepStrictEqual(await b.resolve('object', false), { memberId: 'a', address: 'ws://a', reassigned: false, previous: null })

  await b.member({ memberId: 'b', address: 'ws://b', ttl: 60, getLoad: () => 0 }).heartbeat()
  strictEqual((await b.resolve('object', false)).memberId, 'a')

  // Once the record of the member expires, the object is unavailable
  await sleep(1500)
  strictEqual(await b.resolve('object', false), null)

  deepStrictEqual(await b.resolve('object', true), { memberId: 'b', address: 'ws://b', reassigned: true, previous: ['a'] })
  deepStrictEqual(await a.resolve('object', false), { memberId: 'b', address: 'ws://b', reassigned: false, previous: null })
})

test('Valkey moves the placement of an object to an eligible member only, and only from its current member', { skip }, async t => {
  const keyPrefix = `lavoratore-test-${randomUUID()}`
  const registry = createRegistry(t, { keyPrefix })
  const redis = new Redis(url)
  t.after(() => redis.quit())

  // a and b host ns1, c advertises nothing (an older version), d hosts ns2 only, e is draining
  for (const [memberId, namespaces] of [['a', ['ns1']], ['b', ['ns1']], ['c', null], ['d', ['ns2']], ['e', ['ns1']]]) {
    if (namespaces) {
      await registry.setMemberNamespaces(memberId, namespaces)
    }

    await registry.member({ memberId, address: `ws://${memberId}`, ttl: 60, getLoad: () => 0 }).heartbeat()
  }

  await redis.hset(`${keyPrefix}:app:member:e`, 'draining', '1')

  strictEqual(await registry.getDestination('app/ns1/1'), null)
  deepStrictEqual(await registry.rebindDestination('app/ns1/1', 'a', 'b'), { outcome: 'moved', token: null, lease: null })

  await redis.sadd(`${keyPrefix}:app:destination:app/ns1/1`, 'a')
  deepStrictEqual(await registry.getDestination('app/ns1/1'), { memberId: 'a', address: 'ws://a' })
  deepStrictEqual(await registry.getMember('b'), { memberId: 'b', address: 'ws://b', namespaces: ['ns1'], draining: false, features: ['owned-index'], deployment: null, promoted: true, utilization: null })
  deepStrictEqual(await registry.getMember('e'), { memberId: 'e', address: 'ws://e', namespaces: ['ns1'], draining: true, features: ['owned-index'], deployment: null, promoted: true, utilization: null })
  strictEqual(await registry.getMember('missing'), null)

  strictEqual((await registry.rebindDestination('app/ns1/1', 'b', 'c')).outcome, 'moved')
  strictEqual((await registry.rebindDestination('app/ns1/1', 'a', 'missing')).outcome, 'dead')
  strictEqual((await registry.rebindDestination('app/ns1/1', 'a', 'd')).outcome, 'unhosted')
  strictEqual((await registry.rebindDestination('app/ns1/1', 'a', 'e')).outcome, 'draining')

  // A staged deployment receives no moved object until it is promoted, whatever its threads advertise meanwhile, and
  // advertises its deployment
  await registry.setMemberIncarnation('c', { pid: 1, started: 1 }, { promoted: false })
  await registry.setMemberNamespaces('c', ['ns1'], { deployment: { id: 'd1', admission: 2 } })
  deepStrictEqual((await registry.getMember('c')).deployment, { id: 'd1', admission: 2 })
  strictEqual((await registry.getMember('c')).promoted, false)
  strictEqual((await registry.rebindDestination('app/ns1/1', 'a', 'c')).outcome, 'unpromoted')
  await registry.setMemberPromoted('c')
  await registry.setMemberNamespaces('c', ['ns1'])
  strictEqual((await registry.getMember('c')).promoted, true)
  await registry.setMemberIncarnation('c', { pid: 2, started: 2 }, { promoted: false })
  strictEqual((await registry.getMember('c')).promoted, false)
  await registry.setMemberIncarnation('c', { pid: 3, started: 3 })
  strictEqual((await registry.getMember('c')).promoted, true)

  // The build of the index removes the stale entries atomically with their check, and the rebalancing claim is renewed
  // by its owner only, who is the only one to hold it
  strictEqual(await registry.claimRebalance('me', 5000), true)
  strictEqual(await registry.claimRebalance('other', 5000), false)
  strictEqual(await registry.renewRebalance('other', 5000), false)
  strictEqual(await registry.renewRebalance('me', 5000), true)
  strictEqual(await registry.rebalanceHeldBy('me'), true)
  strictEqual(await registry.rebalanceHeldBy('other'), false)
  deepStrictEqual(await registry.getDestination('app/ns1/1'), { memberId: 'a', address: 'ws://a' })

  // The token of the lease held when the placement is rebound identifies the activation to stop
  deepStrictEqual(await registry.rebindDestination('app/ns1/1', 'a', 'b'), { outcome: 'rebound', token: null, lease: null })
  deepStrictEqual(await registry.getDestination('app/ns1/1'), { memberId: 'b', address: 'ws://b' })
  deepStrictEqual(await registry.acquireLease('app/ns1/1', 'b#0#1#1', 1000), { token: 1 })
  deepStrictEqual(await registry.rebindDestination('app/ns1/1', 'b', 'c'), { outcome: 'rebound', token: 1, lease: null })
  strictEqual((await registry.resolve('app/ns1/1', false)).memberId, 'c')
  await registry.releaseLease('app/ns1/1', 'b#0#1#1')

  // Draining members receive no new objects
  await registry.setMemberNamespaces('a', [])
  await registry.setMemberNamespaces('b', [])
  await sleep(1100)

  for (let i = 0; i < 6; i++) {
    strictEqual((await registry.resolve(`app/ns1/new-${i}`, false)).memberId, 'c')
  }
})

test('Valkey members which are not promoted are never live as promoted', { skip }, async t => {
  const keyPrefix = `lavoratore-test-${randomUUID()}`
  const redis = new Redis(url)
  t.after(() => redis.quit())
  const record = `${keyPrefix}:app:member:s`

  // Two threads of a staged member: the first heartbeat makes the record live with the flag, so there is no moment in
  // which the member is live without it
  const first = createRegistry(t, { keyPrefix })
  const second = createRegistry(t, { keyPrefix })
  await first.setMemberNamespaces('s', ['ns1'])
  first.member({ memberId: 's', address: 'ws://s', ttl: 60, getLoad: () => 0, promoted: false })
  second.member({ memberId: 's', address: 'ws://s', ttl: 60, getLoad: () => 0, promoted: false })
  await first.heartbeat()
  deepStrictEqual(await redis.hmget(record, 'address', 'promoted', 'pid'), ['ws://s', '0', String(process.pid)])
  strictEqual((await first.getMember('s')).promoted, false)
  await second.heartbeat()
  strictEqual((await first.getMember('s')).promoted, false)

  // The record expired: the heartbeat of either thread writes it again unpromoted
  await redis.del(record)
  await second.heartbeat()
  deepStrictEqual(await redis.hmget(record, 'promoted', 'pid'), ['0', String(process.pid)])
  strictEqual((await first.getMember('s')).promoted, false)

  // Promoted from outside, as by the command or another thread: the threads learn it at their next heartbeat, and a
  // record which expires afterwards is not written unpromoted again by any of them
  await first.setMemberPromoted('s')
  strictEqual((await first.getMember('s')).promoted, true)
  await first.heartbeat()
  await second.heartbeat()
  await redis.del(record)
  await second.heartbeat()
  await first.heartbeat()
  strictEqual((await first.getMember('s')).promoted, true)

  // A promotion written while the expired record is written again stands
  await redis.del(record)
  const third = createRegistry(t, { keyPrefix })
  third.member({ memberId: 's', address: 'ws://s', ttl: 60, getLoad: () => 0, promoted: false })
  await third.setMemberPromoted('s')
  await third.setMemberIncarnation('s', { pid: process.pid, started: Date.now() }, { promoted: false, expired: true })
  strictEqual(await redis.hget(record, 'promoted'), '1')

  // A record of a previous process is taken over with the configuration of the new one
  await redis.hset(record, 'pid', '1', 'started', '1', 'draining', '1')
  const fourth = createRegistry(t, { keyPrefix })
  fourth.member({ memberId: 's', address: 'ws://s', ttl: 60, getLoad: () => 0, promoted: false })
  await fourth.heartbeat()
  deepStrictEqual(await redis.hmget(record, 'promoted', 'draining', 'pid'), ['0', null, String(process.pid)])
  strictEqual((await fourth.getMember('s')).promoted, false)
})

test('Valkey leases follow the placement of the objects', { skip }, async t => {
  const keyPrefix = `lavoratore-test-${randomUUID()}`
  const registry = createRegistry(t, { keyPrefix })
  const redis = new Redis(url)
  t.after(() => redis.quit())

  for (const memberId of ['a', 'b']) {
    await registry.member({ memberId, address: `ws://${memberId}`, ttl: 60, getLoad: () => 0 }).heartbeat()
  }

  // An object which is not placed can be leased by anyone, as with the local placement
  deepStrictEqual(await registry.acquireLease('app/ns1/free', 'a#0#1#1', 1000), { token: 1 })

  await redis.sadd(`${keyPrefix}:app:destination:app/ns1/1`, 'a')
  deepStrictEqual(await registry.acquireLease('app/ns1/1', 'b#0#1#1', 1000), { misrouted: true })
  deepStrictEqual(await registry.acquireLease('app/ns1/1', 'a#0#1#1', 1000), { token: 1 })
  deepStrictEqual(await registry.renewLeases('a#0#1#1', 1000, ['app/ns1/1', 'app/ns1/free']), { renewed: new Set(['app/ns1/1', 'app/ns1/free']), moved: new Set() })

  // Once the object moves, the lease is not extended, but reported as moved and kept until its owner releases it: the
  // new member waits for the release, or for the expiry
  deepStrictEqual(await registry.rebindDestination('app/ns1/1', 'a', 'b'), { outcome: 'rebound', token: 1, lease: null })
  deepStrictEqual(await registry.renewLeases('a#0#1#1', 1000, ['app/ns1/1', 'app/ns1/free']), { renewed: new Set(['app/ns1/free']), moved: new Set(['app/ns1/1']) })
  deepStrictEqual(await registry.acquireLease('app/ns1/1', 'a#0#1#1', 1000), { misrouted: true })
  strictEqual((await registry.acquireLease('app/ns1/1', 'b#0#1#1', 1000)).owner, 'a#0#1#1')
  deepStrictEqual(await registry.getLease('app/ns1/1'), { owner: 'a#0#1#1', token: 1 })
  deepStrictEqual(await registry.renewLeases('b#0#1#1', 1000, ['app/ns1/1']), { renewed: new Set(), moved: new Set() })

  await registry.releaseLease('app/ns1/1', 'a#0#1#1')
  strictEqual(await registry.getLease('app/ns1/1'), null)
  deepStrictEqual(await registry.acquireLease('app/ns1/1', 'b#0#1#1', 1000), { token: 2 })

  // The member is given explicitly by the hosts, and derived from the owner otherwise
  deepStrictEqual(await registry.acquireLease('app/ns1/1', 'b#0#1#1', 1000, 'b'), { token: 2 })
  deepStrictEqual(await registry.acquireLease('app/ns1/1', 'b#0#1#1', 1000, 'a'), { misrouted: true })
})

test('the threads of a member tell the room of their objects, which the rebalancer reads for the member', { skip }, async t => {
  const keyPrefix = `lavoratore-test-${randomUUID()}`
  const [a, b] = [createRegistry(t, { keyPrefix }), createRegistry(t, { keyPrefix })]
  const now = Date.now()

  // A member which tells nothing, as one of a version before
  strictEqual(await a.getPressure('m'), null)

  // Each thread writes its own, from its own connection
  await a.setPressure('m', 1, { give: {}, room: 30 }, now)
  await b.setPressure('m', 2, { give: {}, room: 12 }, now)
  deepStrictEqual(await a.getPressure('m', now), { give: {}, room: 24 })
  strictEqual(await a.getPressure('other', now), null)

  // A saturated thread makes the member one which gives, with no room
  await b.setPressure('m', 2, { give: { ns: 7 }, room: 0 }, now + 1000)
  deepStrictEqual(await a.getPressure('m', now + 1000), { give: { ns: 7 }, room: 0 })

  // What a thread told long ago is not counted, e.g. one which stopped
  deepStrictEqual(await a.getPressure('m', now + 20500), { give: { ns: 7 }, room: 0 })
  strictEqual(await a.getPressure('m', now + 60000), null)
})

test('Valkey indexes the objects placed on each member', { skip }, async t => {
  const keyPrefix = `lavoratore-test-${randomUUID()}`
  const [a, b] = [createRegistry(t, { keyPrefix }), createRegistry(t, { keyPrefix })]
  const redis = new Redis(url)
  t.after(() => redis.quit())
  const owned = async memberId => (await redis.smembers(`${keyPrefix}:app:owned:${memberId}`)).sort()

  // The members advertise the feature with their namespaces
  for (const [registry, memberId] of [[a, 'a'], [b, 'b']]) {
    await registry.setMemberNamespaces(memberId, ['ns'])
    await registry.member({ memberId, address: `ws://${memberId}`, ttl: 60, getLoad: () => 0 }).heartbeat()
  }

  strictEqual(await a.indexSupported(), true)
  strictEqual(await a.indexReady(), false)

  // Placements, moves, releases and deletions maintain the owned sets
  const owner = await a.resolve('app/ns/1', false)
  const other = owner.memberId === 'a' ? 'b' : 'a'
  deepStrictEqual(await owned(owner.memberId), ['app/ns/1'])
  strictEqual((await a.rebindDestination('app/ns/1', owner.memberId, other)).outcome, 'rebound')
  deepStrictEqual(await owned(owner.memberId), [])
  deepStrictEqual(await owned(other), ['app/ns/1'])
  deepStrictEqual(await a.listOwned(other), ['app/ns/1'])
  await a.releaseDestination('app/ns/1', other)
  deepStrictEqual(await owned(other), [])

  const second = await a.resolve('app/ns/2', false)
  deepStrictEqual(await owned(second.memberId), ['app/ns/2'])
  await a.deleteObjects('app/ns/')
  deepStrictEqual(await owned(second.memberId), [])
  strictEqual(await a.getDestination('app/ns/2'), null)

  // Placements made without the index, and stale entries, are fixed by the build, which one builder runs at a time
  await redis.sadd(`${keyPrefix}:app:destination:app/ns/3`, 'a')
  await redis.sadd(`${keyPrefix}:app:destination:app/ns/4`, 'b')
  await redis.sadd(`${keyPrefix}:app:owned:a`, 'app/ns/4', 'app/ns/gone')
  deepStrictEqual(await a.placedOn('a'), ['app/ns/3'])

  await redis.set(`${keyPrefix}:app:owned-index:claim`, 'other', 'PX', 5000)
  deepStrictEqual(await a.rebuildIndex(), { status: 'claimed', destinations: 0, removed: 0 })
  strictEqual(await a.indexReady(), false)
  await redis.del(`${keyPrefix}:app:owned-index:claim`)

  deepStrictEqual(await b.rebuildIndex(), { status: 'built', destinations: 2, removed: 1 })
  strictEqual(await a.indexReady(), true)
  deepStrictEqual(await owned('a'), ['app/ns/3'])
  deepStrictEqual(await owned('b'), ['app/ns/4'])
  deepStrictEqual(await a.placedOn('a'), ['app/ns/3'])
  strictEqual(await a.countOwned('b'), 1)

  // A live member running a version without the index prevents the build
  await redis.hset(`${keyPrefix}:app:member:legacy`, 'address', 'ws://legacy', 'load', '0')
  await redis.sadd(`${keyPrefix}:app:members`, 'legacy')
  strictEqual(await a.indexSupported(), false)
})

test('Valkey members follow the draining marker, across stale flags, record expiry and resumes', { skip }, async t => {
  const keyPrefix = `lavoratore-test-${randomUUID()}`
  const redis = new Redis(url)
  t.after(() => redis.quit())
  const record = `${keyPrefix}:app:member:d`
  const first = createRegistry(t, { keyPrefix })
  const second = createRegistry(t, { keyPrefix })
  const resumed = { first: 0, second: 0 }
  first.onResume(() => { resumed.first++ })
  second.onResume(() => { resumed.second++ })
  first.member({ memberId: 'd', address: 'ws://d', ttl: 60, getLoad: () => 0 })
  second.member({ memberId: 'd', address: 'ws://d', ttl: 60, getLoad: () => 0 })
  await first.heartbeat()
  await second.heartbeat()

  // One thread drains: the other learns the marker at its heartbeat
  await first.setMemberDraining('d', true)
  await second.heartbeat()
  strictEqual((await first.getMember('d')).draining, true)

  // The record expires and the thread which did not start the drain writes it again: either thread restores the marker
  await redis.del(record)
  await second.heartbeat()
  strictEqual((await first.getMember('d')).draining, true)
  await redis.del(record)
  await first.heartbeat()
  strictEqual((await first.getMember('d')).draining, true)
  deepStrictEqual(resumed, { first: 0, second: 0 })

  // A flag written without the marker is removed, and a marker without the flag repaired
  await first.setDrainResult('d', { status: 'drained' })
  await first.setMemberDraining('d', false)
  strictEqual(await first.getDrainResult('d'), null)
  await redis.hset(record, 'draining', '1')
  await first.heartbeat()
  deepStrictEqual(await redis.hmget(record, 'draining', 'drainingAt'), [null, null])
  deepStrictEqual(resumed, { first: 0, second: 0 })

  // The other thread still knows the drain: it resumes, and does not bring the drain back when the record expired
  // before it learned of the resume
  await redis.del(record)
  await second.heartbeat()
  deepStrictEqual(resumed, { first: 0, second: 1 })
  strictEqual((await first.getMember('d')).draining, false)
  await second.heartbeat()
  deepStrictEqual(resumed, { first: 0, second: 1 })

  // A new drain after the resume is restored again
  await sleep(5)
  await second.setMemberDraining('d', true)
  await redis.del(record)
  await second.heartbeat()
  strictEqual((await first.getMember('d')).draining, true)

  // The result of a drain belongs to the process which ran it: one left by a previous process, whose record expired
  // before the restart, is not reported
  await redis.set(`${keyPrefix}:app:do:drain:d`, JSON.stringify({ result: { status: 'drained' }, incarnation: { pid: 1, started: 1 } }))
  strictEqual(await first.getDrainResult('d'), null)
  await first.setDrainResult('d', { status: 'drained' })
  deepStrictEqual(await first.getDrainResult('d'), { status: 'drained' })

  // A restart clears the marker and the result of the drain
  await first.setDrainResult('d', { status: 'drained' })
  await first.setMemberIncarnation('d', { pid: 1, started: 1 })
  deepStrictEqual(await redis.hmget(record, 'draining', 'drainingAt'), [null, null])
  strictEqual(await first.getDrainResult('d'), null)
})

test('Valkey does not write the draining marker in the record of a member which expired', { skip }, async t => {
  const keyPrefix = `lavoratore-test-${randomUUID()}`
  const redis = new Redis(url)
  t.after(() => redis.quit())
  const record = `${keyPrefix}:app:member:d`
  const owner = createRegistry(t, { keyPrefix })
  const thread = createRegistry(t, { keyPrefix })
  owner.member({ memberId: 'd', address: 'ws://d', ttl: 60, getLoad: () => 0 })
  await owner.heartbeat()

  // A thread without the Member of the record, as with lavoratore-caposquadra, drains after the record expired
  await redis.del(record)
  await thread.setMemberDraining('d', true)
  strictEqual(await redis.exists(record), 0)
  strictEqual(await thread.getMember('d'), null)

  // The thread which writes the record drains after it expired too: its next heartbeat writes the marker with the record
  await owner.setMemberDraining('d', true)
  strictEqual(await redis.exists(record), 0)
  await owner.heartbeat()
  strictEqual((await owner.getMember('d')).draining, true)
  ok(await redis.ttl(record) > 0)

  // In a record which is there the marker is written at once, and the record keeps its expiry
  await owner.setMemberDraining('d', false)
  await thread.setMemberDraining('d', true)
  deepStrictEqual(await redis.hget(record, 'draining'), '1')
  ok(await redis.ttl(record) > 0)
})

test('the record of a member has the features of its application and the utilization it publishes, which the moves read', { skip }, async t => {
  const keyPrefix = `lavoratore-test-${randomUUID()}`
  const utilization = { a: 0.9, b: 0.2, c: null }
  const registries = {}

  // Each member writes its own record: a and b tell their features, c is an application of the version before
  for (const memberId of ['a', 'b', 'c']) {
    const registry = createRegistry(t, { keyPrefix, busyUtilization: 0.8 })
    registries[memberId] = registry
    await registry.setMemberNamespaces(memberId, ['ns1'], memberId === 'c' ? {} : { features: ['owned-index', 'inactive-moves'] })
    registry.member({ memberId, address: `ws://${memberId}`, ttl: 60, getLoad: () => 0, getUtilization: () => utilization[memberId] })
    await registry.heartbeat()
  }

  const registry = registries.a
  const records = await Promise.all(['a', 'b', 'c'].map(memberId => registry.getMember(memberId)))
  deepStrictEqual(records.map(record => record.utilization), [0.9, 0.2, null])
  deepStrictEqual(records.map(record => record.features), [['owned-index', 'inactive-moves'], ['owned-index', 'inactive-moves'], ['owned-index']])

  // An object which moves goes to b, the only member which is neither busy nor of unknown utilization
  const reader = createRegistry(t, { keyPrefix, busyUtilization: 0.8 })
  deepStrictEqual(await reader.pickMember('app/ns1/1', []).then(member => [member.memberId, member.restricted]), ['b', false])
  // When b would not take it, the busy member before the one whose utilization is not known
  deepStrictEqual(await reader.pickMember('app/ns1/1', [], { refused: ['b'] }).then(member => [member.memberId, member.restricted]), ['a', true])
  deepStrictEqual(await reader.pickMember('app/ns1/1', [], { refused: ['b', 'a'] }).then(member => [member.memberId, member.restricted]), ['c', true])
  strictEqual(await reader.pickMember('app/ns1/1', [], { restrictedOnly: true }).then(member => member.memberId), 'a')
  strictEqual(await reader.isMemberRestricted('b'), false)
  strictEqual(await reader.isMemberRestricted('c'), true)

  // With another threshold, as the command reads it from the configuration, b is busy too
  const strict = createRegistry(t, { keyPrefix, busyUtilization: 0.1 })
  strictEqual((await strict.pickMember('app/ns1/1', [])).restricted, true)

  // A member whose threads stopped reporting publishes that it is not known, and its record is refreshed all the same
  utilization.b = null
  await registries.b.heartbeat()
  strictEqual((await registry.getMember('b')).utilization, null)
  ok((await registry.getMember('b')).address)

  // A value which is not a number is not known either, so the member is restricted
  const redis = new Redis(url)
  t.after(() => redis.quit())
  await redis.hset(`${keyPrefix}:app:member:a`, 'utilization', 'garbage')
  strictEqual((await registry.getMember('a')).utilization, null)
  const fresh = createRegistry(t, { keyPrefix, busyUtilization: 0.8 })
  strictEqual(await fresh.isMemberRestricted('a'), true)
})

test('the objects placed on a member count in its load at once, for every sender, and those not in memory go by the objects placed', { skip }, async t => {
  const keyPrefix = `lavoratore-test-${randomUUID()}`
  const redis = new Redis(url)
  t.after(() => redis.quit())
  const loadOf = async memberId => Number(await redis.hget(`${keyPrefix}:app:member:${memberId}`, 'load'))

  // The loads as the last heartbeats wrote them: a just started, with no object, and no heartbeat follows
  const loads = { a: 0, b: 100, c: 100, d: 0 }
  const utilization = { a: 0.2, b: 0.2, c: 0.2, d: null }
  const registries = {}

  const join = async memberId => {
    const registry = createRegistry(t, { keyPrefix })
    registries[memberId] = registry
    await registry.setMemberNamespaces(memberId, ['ns1'])
    registry.member({ memberId, address: `ws://${memberId}`, ttl: 60, getLoad: () => loads[memberId], getUtilization: () => utilization[memberId] })
    await registry.heartbeat()
  }

  for (const memberId of ['a', 'b', 'c']) {
    await join(memberId)
  }

  // Twelve threads place 1200 new objects, each knowing only what it placed: a catches up with the others, then they
  // share. Without the count a would take them all, see countPlacementScript.
  const senders = Array.from({ length: 12 }, () => createRegistry(t, { keyPrefix }))
  const placed = { a: 0, b: 0, c: 0 }

  for (let i = 0; i < 100; i++) {
    const owners = await Promise.all(senders.map((sender, s) => sender.resolve(`app/ns1/${i}-${s}`, false)))

    for (const { memberId } of owners) {
      placed[memberId]++
    }
  }

  ok(placed.a >= 440 && placed.a <= 500, JSON.stringify(placed))
  ok(placed.b >= 330 && placed.b <= 390 && placed.c >= 330 && placed.c <= 390, JSON.stringify(placed))
  // The count of a placement is not awaited by its sender
  ok(await waitUntil(async () => (await loadOf('a')) === placed.a && (await loadOf('b')) === 100 + placed.b), 'The loads do not count the objects placed')

  // An object which was placed already is not counted again
  strictEqual((await senders[0].resolve('app/ns1/0-0', false)).memberId, (await senders[1].resolve('app/ns1/0-0', false)).memberId)
  strictEqual((await loadOf('a')) + (await loadOf('b')) + (await loadOf('c')), 1400)

  // The heartbeat of a member writes its real load: the objects of a which are in memory by now
  loads.a = 40
  await registries.a.heartbeat()
  strictEqual(await loadOf('a'), 40)

  // d just started: its utilization is not known. An object in memory which moves avoids it, one which is not in
  // memory does not, and goes to the member with the fewest objects placed.
  await join('d')
  await sleep(1100)
  await senders[0].rebuildIndex()
  strictEqual(await senders[0].indexReady(), true)
  ok(['b', 'c'].includes((await senders[0].pickMember('app/ns1/0-0', ['a'])).memberId))
  deepStrictEqual(await senders[0].pickMember('app/ns1/0-0', ['a'], { inactive: true }).then(member => [member.memberId, member.restricted]), ['d', true])

  // a is emptied by twelve threads, none of its objects being in memory: d takes them until it has as many as the
  // others, then the three share, although the load of d never counted any
  const owned = await senders[0].listOwned('a')
  strictEqual(owned.length, placed.a)

  for (let i = 0; i < owned.length; i += senders.length) {
    await Promise.all(owned.slice(i, i + senders.length).map(async (objectKey, s) => {
      const target = await senders[s].pickMember(objectKey, ['a'], { inactive: true })
      strictEqual((await senders[s].rebindDestination(objectKey, 'a', target.memberId)).outcome, 'rebound')
    }))
  }

  const counts = await Promise.all(['a', 'b', 'c', 'd'].map(memberId => senders[0].countOwned(memberId)))
  strictEqual(counts[0], 0)

  for (const count of counts.slice(1)) {
    ok(Math.abs(count - 400) <= 15, JSON.stringify(counts))
  }
})

async function waitUntil (fn, timeout = 5000) {
  const deadline = Date.now() + timeout

  while (Date.now() < deadline) {
    if (await fn()) {
      return true
    }

    await sleep(50)
  }

  return false
}
