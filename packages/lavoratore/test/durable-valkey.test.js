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
  deepStrictEqual(await registry.renewLeases('a', 1000, ['object', 'other', 'missing']), new Set(['object', 'other']))
  deepStrictEqual(await registry.renewLeases('b', 1000, ['object']), new Set())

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
      { memberId: 'a', address: 'ws://a', load: 5 },
      { memberId: 'b', address: 'ws://b', load: 0 },
      { memberId: 'c', address: 'ws://c', load: 0 }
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

  for (let i = 0; i < 12; i++) {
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
