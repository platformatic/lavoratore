import { deepStrictEqual, match, ok, strictEqual } from 'node:assert'
import { randomUUID } from 'node:crypto'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { test } from 'node:test'
import { setTimeout as sleep } from 'node:timers/promises'
import { Redis } from 'iovalkey'
import { indexUpdatesOf } from '../lib/durable/objects-index.js'
import { featuresOf, ValkeyRegistry } from '../lib/durable/valkey.js'
import { createCluster, getJSON, runCommand, sendCommand, valkeyUrl, waitFor } from './cluster.js'
import { createRuntime } from './helper.js'

const skip = valkeyUrl ? false : 'PLT_TESTS_VALKEY_URL is not set'
const logger = { warn () {}, debug () {} }
const run = randomUUID().slice(0, 8)
const indexMessage = 'plt:lavoratore:objects:index'

function createRegistry (t, options = {}) {
  const registry = new ValkeyRegistry({ url: valkeyUrl, keyPrefix: `lavoratore-test-${randomUUID()}`, application: 'app', strategy: 'least-loaded', commandTimeout: 1000, logger, objectsIndex: true, ...options })
  t.after(() => registry.close())
  return registry
}

// IDs are 64 characters, as the index expects
function idOf (n) {
  return String(n).padStart(64, '0')
}

function keyOf (n, keyId = 'ns') {
  return `app/${keyId}/${idOf(n)}`
}

test('the leases write the index of the objects, which lists them by name, by prefix and in memory', { skip }, async t => {
  const registry = createRegistry(t)
  const names = ['cart-2', 'cart-1', 'user-1', null]

  for (let i = 0; i < names.length; i++) {
    deepStrictEqual(await registry.acquireLease(keyOf(i), 'a#0', 60000, 'a', { name: names[i] }), { token: 1 })
    await sleep(2)
  }

  // By name, the object without a name first
  let page = await registry.listIndex({ keyId: 'ns' })
  deepStrictEqual({ total: page.total, inMemory: page.inMemory, truncated: page.truncated }, { total: 4, inMemory: 4, truncated: false })
  deepStrictEqual(page.objects.map(object => object.name), [null, 'cart-1', 'cart-2', 'user-1'])
  deepStrictEqual(page.objects.map(object => object.id), [idOf(3), idOf(1), idOf(0), idOf(2)])
  ok(page.objects.every(object => object.state === 'active' && object.activatedAt > 0 && object.evictedAt === null && object.storageBytes === null && object.memberId === null))

  // By prefix, and in pages
  page = await registry.listIndex({ keyId: 'ns', prefix: 'cart-' })
  strictEqual(page.total, 2)
  deepStrictEqual(page.objects.map(object => object.name), ['cart-1', 'cart-2'])
  deepStrictEqual((await registry.listIndex({ keyId: 'ns', offset: 1, limit: 2 })).objects.map(object => object.name), ['cart-1', 'cart-2'])
  deepStrictEqual((await registry.listIndex({ keyId: 'ns', prefix: 'nobody' })), { total: 0, inMemory: 4, truncated: false, nextOffset: null, objects: [] })

  // One object, by its ID
  page = await registry.listIndex({ keyId: 'ns', id: idOf(2) })
  deepStrictEqual([page.total, page.objects[0].name], [1, 'user-1'])
  strictEqual((await registry.listIndex({ keyId: 'ns', id: idOf(99) })).total, 0)

  // The renewal carries what changed, for the leases the owner holds only
  await registry.renewLeases('a#0', 60000, [keyOf(0), keyOf(1)], 'a', [
    { objectKey: keyOf(0), state: 'active', storageBytes: 8192, webSockets: 2 },
    { objectKey: keyOf(1), state: 'hibernated', storageBytes: null, webSockets: 1 }
  ])
  await registry.renewLeases('b#0', 60000, [keyOf(2)], 'b', [{ objectKey: keyOf(2), state: 'active', storageBytes: 1, webSockets: 9 }])

  page = await registry.listIndex({ keyId: 'ns', prefix: 'cart-' })
  deepStrictEqual(page.objects.map(({ state, storageBytes, webSockets }) => ({ state, storageBytes, webSockets })), [
    { state: 'hibernated', storageBytes: null, webSockets: 1 },
    { state: 'active', storageBytes: 8192, webSockets: 2 }
  ])
  strictEqual((await registry.listIndex({ keyId: 'ns', id: idOf(2) })).objects[0].webSockets, 0)

  // A released object is idle, and stays in the list with the size it had
  await registry.releaseLease(keyOf(0), 'a#0', { storageBytes: 12288 })
  await registry.releaseLease(keyOf(2), 'b#0')
  page = await registry.listIndex({ keyId: 'ns', id: idOf(0) })
  deepStrictEqual({ ...page.objects[0], activatedAt: 0, evictedAt: page.objects[0].evictedAt > 0 }, { id: idOf(0), name: 'cart-2', memberId: null, state: 'idle', storageBytes: 12288, webSockets: 0, activatedAt: 0, evictedAt: true })
  strictEqual((await registry.listIndex({ keyId: 'ns', id: idOf(2) })).objects[0].state, 'active')

  // In memory, the newest activation first
  page = await registry.listIndex({ keyId: 'ns', inMemory: true })
  deepStrictEqual([page.total, page.inMemory], [3, 3])
  deepStrictEqual(page.objects.map(object => object.id), [idOf(3), idOf(2), idOf(1)])
  page = await registry.listIndex({ keyId: 'ns', inMemory: true, prefix: 'cart-' })
  deepStrictEqual([page.total, page.objects.map(object => object.name)], [1, ['cart-1']])

  // An object first reached by its ID learns its name from the first lease which has it
  await registry.releaseLease(keyOf(3), 'a#0')
  await registry.acquireLease(keyOf(3), 'a#0', 60000, 'a', { name: 'late' })
  deepStrictEqual((await registry.listIndex({ keyId: 'ns' })).objects.map(object => object.name), ['cart-1', 'cart-2', 'late', 'user-1'])
  await registry.releaseLease(keyOf(3), 'a#0')
  await registry.acquireLease(keyOf(3), 'a#0', 60000, 'a')
  strictEqual((await registry.listIndex({ keyId: 'ns', id: idOf(3) })).objects[0].name, 'late')

  // The objects of another namespace are not listed, and the deletion of a namespace deletes its index
  await registry.acquireLease(keyOf(0, 'other'), 'a#0', 60000, 'a', { name: 'elsewhere' })
  strictEqual((await registry.listIndex({ keyId: 'ns' })).total, 4)
  await registry.deleteObjects('app/ns/')
  deepStrictEqual(await registry.listIndex({ keyId: 'ns' }), { total: 0, inMemory: 0, truncated: false, nextOffset: null, objects: [] })
  strictEqual((await registry.listIndex({ keyId: 'ns', id: idOf(0) })).total, 0)
  strictEqual((await registry.listIndex({ keyId: 'other' })).total, 1)
})

test('an object left in memory by an owner which died is listed as idle, and a registry without the index writes none', { skip }, async t => {
  const keyPrefix = `lavoratore-test-${randomUUID()}`
  const registry = createRegistry(t, { keyPrefix })
  const plain = createRegistry(t, { keyPrefix, objectsIndex: false })
  const redis = new Redis(valkeyUrl)
  t.after(() => redis.quit())

  await registry.acquireLease(keyOf(1), 'a#0', 50, 'a', { name: 'dead' })
  await registry.acquireLease(keyOf(2), 'a#0', 60000, 'a', { name: 'live' })
  await sleep(100)

  // The lease expired: the object is still in memory by the index, until somebody reads it. Read by name, it is
  // returned as idle, and repaired
  await registry.acquireLease(keyOf(4), 'a#0', 50, 'a', { name: 'gone' })
  await sleep(100)
  let page = await registry.listIndex({ keyId: 'ns', prefix: 'dead' })
  deepStrictEqual([page.inMemory, page.objects.map(({ name, state }) => `${name} ${state}`)], [3, ['dead idle']])
  strictEqual((await registry.listIndex({ keyId: 'ns' })).inMemory, 2)

  // Read among the objects in memory, it is repaired and left out: the pages hold the objects which are in memory,
  // and the next page starts where the one before ends
  for (let i = 10; i < 14; i++) {
    await registry.acquireLease(keyOf(i), 'a#0', i % 2 === 0 ? 50 : 60000, 'a', { name: `page-${i}` })
    await sleep(2)
  }

  await sleep(100)
  page = await registry.listIndex({ keyId: 'ns', inMemory: true, limit: 2 })
  deepStrictEqual([page.total, page.inMemory, page.objects.map(({ name, state }) => `${name} ${state}`)], [4, 4, ['page-13 active', 'page-11 active']])
  strictEqual(page.nextOffset, 2)
  page = await registry.listIndex({ keyId: 'ns', inMemory: true, limit: 2, offset: page.nextOffset })
  deepStrictEqual([page.total, page.nextOffset, page.objects.map(object => object.name)], [3, null, ['live']])

  // More dead objects ahead of a live one than the times a page is read again: the page comes back short, and the
  // offset it gives leads to the live one
  await registry.deleteObjects('app/ns/')
  await registry.acquireLease(keyOf(20), 'a#0', 60000, 'a', { name: 'survivor' })

  for (let i = 21; i < 27; i++) {
    await sleep(2)
    await registry.acquireLease(keyOf(i), 'a#0', 50, 'a', { name: `expired-${i}` })
  }

  await sleep(100)
  const seen = []
  let offset = 0

  for (let reads = 0; reads < 10; reads++) {
    page = await registry.listIndex({ keyId: 'ns', inMemory: true, limit: 1, offset })
    ok(page.objects.every(object => object.state === 'active'))
    seen.push(...page.objects.map(object => object.name))

    if (page.nextOffset === null) {
      break
    }

    offset = page.nextOffset
  }

  deepStrictEqual([seen, page.total, page.inMemory], [['survivor'], 1, 1])

  // With a prefix too, the objects a dead owner left are neither listed nor counted
  await registry.acquireLease(keyOf(30), 'a#0', 50, 'a', { name: 'survivor-dead' })
  await sleep(100)
  page = await registry.listIndex({ keyId: 'ns', inMemory: true, prefix: 'survivor' })
  deepStrictEqual([page.total, page.nextOffset, page.objects.map(({ name, state }) => `${name} ${state}`)], [1, null, ['survivor active']])
  strictEqual((await registry.listIndex({ keyId: 'ns' })).inMemory, 1)
  await registry.deleteObjects('app/ns/')
  await registry.acquireLease(keyOf(1), 'a#0', 60000, 'a', { name: 'dead' })
  await registry.releaseLease(keyOf(1), 'a#0')
  await registry.acquireLease(keyOf(2), 'a#0', 60000, 'a', { name: 'live' })

  // An owner without the index holds a lease: the object is in memory, whatever its hash says
  await plain.acquireLease(keyOf(1), 'b#0', 60000, 'b', { name: 'dead' })
  await plain.acquireLease(keyOf(3), 'b#0', 60000, 'b', { name: 'unlisted' })
  page = await registry.listIndex({ keyId: 'ns' })
  deepStrictEqual(page.objects.map(({ name, state }) => `${name} ${state}`), ['dead active', 'live active'])
  await plain.releaseLease(keyOf(1), 'b#0')
  strictEqual((await registry.listIndex({ keyId: 'ns', id: idOf(1) })).objects[0].state, 'idle')

  // The features follow the setting, and the index is complete once every live member writes it
  deepStrictEqual([featuresOf({ objectsIndex: true }).includes('objects-index'), featuresOf({ objectsIndex: false }).includes('objects-index')], [true, false])
  strictEqual(await registry.objectsIndexComplete(), false)

  for (const [memberId, placement] of [['a', { objectsIndex: true }], ['b', { objectsIndex: false }]]) {
    await registry.setMemberNamespaces(memberId, ['ns'], { features: featuresOf(placement) })
    await registry.member({ memberId, address: `ws://${memberId}`, ttl: 60, getLoad: () => 3 }).heartbeat()
  }

  strictEqual(await registry.objectsIndexComplete(), false)
  await registry.setMemberNamespaces('b', ['ns'], { features: featuresOf({}) })
  strictEqual(await registry.objectsIndexComplete(), true)

  // The members, with what is placed on each
  const placed = await registry.resolve(keyOf(7), false)
  const members = await registry.membersStatus()
  deepStrictEqual(members.map(({ memberId, placed, promoted, draining, room, giving }) => ({ memberId, placed, promoted, draining, room, giving })), [
    { memberId: 'a', placed: placed.memberId === 'a' ? 1 : 0, promoted: true, draining: false, room: null, giving: 0 },
    { memberId: 'b', placed: placed.memberId === 'b' ? 1 : 0, promoted: true, draining: false, room: null, giving: 0 }
  ])
  ok(members.every(member => member.inMemory >= 3 && member.saturation === null && member.placedByNamespace === undefined))
  ok((await registry.ping()) >= 0)

  // The saturation of a member is the one of its fullest thread, and one member is asked for its objects by namespace
  await registry.setPressure('a', 1, { give: {}, room: 4, saturation: 0.25 })
  await registry.setPressure('a', 2, { give: { ns: 2 }, room: 0, saturation: 0.9 })
  await redis.sadd(`${keyPrefix}:app:owned:a`, 'app/other/x', 'app/other/y')
  const [only, ...rest] = await registry.membersStatus({ memberId: 'a' })
  deepStrictEqual(rest, [])
  deepStrictEqual({ memberId: only.memberId, saturation: only.saturation, room: only.room, giving: only.giving }, { memberId: 'a', saturation: 0.9, room: 0, giving: 2 })
  deepStrictEqual(only.placedByNamespace, { other: 2, ...(placed.memberId === 'a' ? { ns: 1 } : {}) })
  strictEqual(only.placedPartial, false)
  deepStrictEqual(await registry.membersStatus({ memberId: 'nobody' }), [])
})

test('the objects of a namespace placed on a member are listed by ID, in memory or not', { skip }, async t => {
  const keyPrefix = `lavoratore-test-${randomUUID()}`
  const registry = createRegistry(t, { keyPrefix })
  const redis = new Redis(valkeyUrl)
  t.after(() => redis.quit())

  const place = async (n, memberId, keyId = 'ns') => {
    await redis.sadd(`${keyPrefix}:app:destination:${keyOf(n, keyId)}`, memberId)
    await redis.sadd(`${keyPrefix}:app:owned:${memberId}`, keyOf(n, keyId))
    await registry.acquireLease(keyOf(n, keyId), `${memberId}#0`, 60000, memberId, { name: `object-${9 - n}` })
  }

  for (const n of [3, 1, 5]) {
    await place(n, 'a')
  }

  await place(2, 'b')
  await place(4, 'a', 'other')
  await registry.releaseLease(keyOf(3), 'a#0')

  let page = await registry.listIndex({ keyId: 'ns', memberId: 'a' })
  deepStrictEqual({ total: page.total, inMemory: page.inMemory, truncated: page.truncated }, { total: 3, inMemory: 3, truncated: false })
  deepStrictEqual(page.objects.map(({ id, name, state, memberId }) => ({ id, name, state, memberId })), [
    { id: idOf(1), name: 'object-8', state: 'active', memberId: 'a' },
    { id: idOf(3), name: 'object-6', state: 'idle', memberId: 'a' },
    { id: idOf(5), name: 'object-4', state: 'active', memberId: 'a' }
  ])
  deepStrictEqual((await registry.listIndex({ keyId: 'ns', memberId: 'a', offset: 1, limit: 1 })).objects.map(object => object.id), [idOf(3)])
  deepStrictEqual((await registry.listIndex({ keyId: 'ns', memberId: 'b' })).objects.map(object => object.id), [idOf(2)])
  strictEqual((await registry.listIndex({ keyId: 'ns', memberId: 'nobody' })).total, 0)

  // One object, when it is placed on the member
  strictEqual((await registry.listIndex({ keyId: 'ns', memberId: 'a', id: idOf(1) })).total, 1)
  strictEqual((await registry.listIndex({ keyId: 'ns', memberId: 'b', id: idOf(1) })).total, 0)

  // An object placed and never activated, as when its first activation is refused before the lease: it has nothing
  // in the index, and is listed with what is known of it
  await redis.sadd(`${keyPrefix}:app:destination:${keyOf(7)}`, 'b')
  await redis.sadd(`${keyPrefix}:app:owned:b`, keyOf(7))
  page = await registry.listIndex({ keyId: 'ns', memberId: 'b' })
  deepStrictEqual([page.total, page.truncated, page.nextOffset], [2, false, null])

  // And it is found there by its ID, as it is listed; an ID nobody placed is not
  page = await registry.listIndex({ keyId: 'ns', memberId: 'b', id: idOf(7) })
  deepStrictEqual([page.total, page.objects.map(({ id, name, state, memberId }) => ({ id, name, state, memberId }))], [1, [{ id: idOf(7), name: null, state: 'idle', memberId: 'b' }]])
  strictEqual((await registry.listIndex({ keyId: 'ns', memberId: 'a', id: idOf(7) })).total, 0)
  strictEqual((await registry.listIndex({ keyId: 'ns', memberId: 'b', id: idOf(99) })).total, 0)
  strictEqual((await registry.listIndex({ keyId: 'ns', id: idOf(7) })).total, 0)
  page = await registry.listIndex({ keyId: 'ns', memberId: 'b' })
  deepStrictEqual(page.objects.map(({ id, name, state, memberId, storageBytes, activatedAt }) => ({ id, name, state, memberId, storageBytes, activatedAt: activatedAt !== null })), [
    { id: idOf(2), name: 'object-7', state: 'active', memberId: 'b', storageBytes: null, activatedAt: true },
    { id: idOf(7), name: null, state: 'idle', memberId: 'b', storageBytes: null, activatedAt: false }
  ])

  // An object which moved to another member after the set of this one was read, i.e. which is still in the set of
  // the member it left: it is not listed there, and the total counts the set
  await redis.sadd(`${keyPrefix}:app:owned:b`, keyOf(5), 'app/ns/' + idOf(8))
  page = await registry.listIndex({ keyId: 'ns', memberId: 'b' })
  deepStrictEqual([page.total, page.objects.map(object => object.id)], [4, [idOf(2), idOf(7)]])
  ok(page.objects.every(object => object.memberId === 'b'))

  // A page which holds only an object which moved comes back empty, and still leads to the page after it: the
  // object which stayed is not missed, and the total is the same on both pages
  await redis.sadd(`${keyPrefix}:app:destination:${keyOf(40)}`, 'a')
  await redis.sadd(`${keyPrefix}:app:destination:${keyOf(41)}`, 'c')
  await redis.sadd(`${keyPrefix}:app:owned:c`, keyOf(40), keyOf(41))
  page = await registry.listIndex({ keyId: 'ns', memberId: 'c', limit: 1 })
  deepStrictEqual([page.objects, page.total, page.nextOffset], [[], 2, 1])
  page = await registry.listIndex({ keyId: 'ns', memberId: 'c', limit: 1, offset: page.nextOffset })
  deepStrictEqual([page.objects.map(object => object.id), page.total, page.nextOffset], [[idOf(41)], 2, null])
})

test('the build of the index adds the objects placed before it, and repairs those of the owners which died', { skip }, async t => {
  const keyPrefix = `lavoratore-test-${randomUUID()}`
  const registry = createRegistry(t, { keyPrefix })
  const redis = new Redis(valkeyUrl)
  t.after(() => redis.quit())

  // Placed by a version without the index, one of them active
  await redis.sadd(`${keyPrefix}:app:destination:${keyOf(1)}`, 'a')
  await redis.sadd(`${keyPrefix}:app:destination:${keyOf(2)}`, 'a')
  await createRegistry(t, { keyPrefix, objectsIndex: false }).acquireLease(keyOf(2), 'a#0', 60000, 'a')
  // Indexed, and left in memory by an owner which died
  await redis.sadd(`${keyPrefix}:app:destination:${keyOf(3)}`, 'a')
  await registry.acquireLease(keyOf(3), 'a#0', 20, 'a', { name: 'known' })
  await sleep(50)

  deepStrictEqual(await registry.rebuildIndex({ claim: false, objects: true }), { status: 'built', destinations: 3, removed: 0, objects: 2, repaired: 1 })
  deepStrictEqual(await registry.rebuildIndex({ claim: false, objects: true }), { status: 'built', destinations: 3, removed: 0, objects: 0, repaired: 0 })
  deepStrictEqual(await registry.rebuildIndex({ claim: false }), { status: 'built', destinations: 3, removed: 0 })

  const page = await registry.listIndex({ keyId: 'ns' })
  deepStrictEqual([page.total, page.inMemory], [3, 0])
  deepStrictEqual(page.objects.map(({ id, name, state, memberId }) => ({ id, name, state, memberId })), [
    { id: idOf(1), name: null, state: 'idle', memberId: 'a' },
    { id: idOf(2), name: null, state: 'active', memberId: 'a' },
    { id: idOf(3), name: 'known', state: 'idle', memberId: 'a' }
  ])
})

test('any member lists the objects of a class from the index, with the members and what each reaches', { skip }, async t => {
  const cluster = await createCluster(t)
  const a = await cluster.start({ idleTimeout: 4000 })
  const b = await cluster.start({ idleTimeout: 4000 })
  const carts = Array.from({ length: 12 }, (_, i) => `cart-${run}-${String(i).padStart(2, '0')}`)
  const users = Array.from({ length: 3 }, (_, i) => `user-${run}-${i}`)
  const list = (member, query) => sendCommand(member, 'objects', indexMessage, { className: 'Counter', ...query })

  await Promise.all([...carts, ...users].map(name => getJSON(a, `/counter/${name}/increment`)))

  // Any member answers, with the objects of both
  let page = await list(b, {})
  deepStrictEqual({ status: page.status, className: page.className, total: page.total, inMemory: page.inMemory, complete: page.complete }, { status: 'ok', className: 'Counter', total: 15, inMemory: 15, complete: true })
  deepStrictEqual(page.objects.map(object => object.name), [...carts, ...users])
  ok(page.objects.every(object => object.state === 'active' && [a.memberId, b.memberId].includes(object.memberId) && object.activatedAt > 0))
  deepStrictEqual(new Set(page.objects.map(object => object.memberId)), new Set([a.memberId, b.memberId]))

  page = await list(a, { prefix: `cart-${run}-`, offset: 5, limit: 5 })
  deepStrictEqual([page.total, page.objects.map(object => object.name)], [12, carts.slice(5, 10)])
  page = await list(a, { name: users[1] })
  deepStrictEqual([page.total, page.objects[0].name], [1, users[1]])
  deepStrictEqual((await list(a, { id: page.objects[0].id })).objects, page.objects)
  strictEqual((await list(a, { inMemory: true, limit: 100 })).objects.length, 15)
  deepStrictEqual(await list(a, { id: 'nope' }), { status: 'invalid_id' })
  deepStrictEqual(await sendCommand(a, 'objects', indexMessage, { className: 'Missing' }), { status: 'unknown_class' })

  // The classes, with the objects of each: also those without objects, and the one Lavoratore keeps for itself
  const classes = await sendCommand(b, 'objects', 'plt:lavoratore:classes', {})
  deepStrictEqual([classes.status, classes.complete], ['ok', true])
  deepStrictEqual(classes.classes.find(entry => entry.className === 'Counter'), { className: 'Counter', internal: false, total: 15, inMemory: 15 })
  deepStrictEqual(classes.classes.map(entry => entry.className), classes.classes.map(entry => entry.className).sort())
  // A class nobody used is listed, with no object
  deepStrictEqual(classes.classes.find(entry => entry.className === 'Alarmed'), { className: 'Alarmed', internal: false, total: 0, inMemory: 0 })

  // The size of the databases comes with the renewal of the leases
  ok(await waitFor(async () => (await list(a, {})).objects.every(object => object.storageBytes > 0), 15000), 'The sizes were not written')

  // The members, and what each is placed
  const { status, members } = await sendCommand(b, 'objects', 'plt:lavoratore:members', {})
  strictEqual(status, 'ok')
  deepStrictEqual(members.map(member => member.memberId), [a.memberId, b.memberId].sort())
  strictEqual(members.reduce((sum, member) => sum + member.placed, 0), 15)
  ok(members.every(member => member.promoted && !member.draining))

  // One member, with what is placed on it by class, and its objects of the class
  for (const member of members) {
    const answer = await sendCommand(a, 'objects', 'plt:lavoratore:members', { memberId: member.memberId })
    deepStrictEqual(answer.members.map(({ memberId, placedByClass, placedByClassPartial }) => ({ memberId, placedByClass, placedByClassPartial })), [{ memberId: member.memberId, placedByClass: { Counter: member.placed }, placedByClassPartial: false }])

    const placed = await list(b, { memberId: member.memberId, limit: 100 })
    strictEqual(placed.total, member.placed)
    ok(placed.objects.every(object => object.memberId === member.memberId))
    deepStrictEqual(placed.objects.map(object => object.id), placed.objects.map(object => object.id).sort())
  }

  // The threads tell their saturation with their room
  ok(await waitFor(async () => (await sendCommand(a, 'objects', 'plt:lavoratore:members', {})).members.every(member => member.saturation === 0), 15000), 'The saturation was not told')

  // A member lists its own objects in pages, by name, and one of them
  const own = await sendCommand(a, 'objects', 'plt:lavoratore:objects', { className: 'Counter', order: 'name', limit: 2, offset: 1 })
  const all = await sendCommand(a, 'objects', 'plt:lavoratore:objects', { order: 'name' })
  strictEqual(own.total, all.total)
  deepStrictEqual(own.objects.map(object => object.name), all.objects.slice(1, 3).map(object => object.name))
  deepStrictEqual(all.objects.map(object => object.name), all.objects.map(object => object.name).sort())
  const [first] = all.objects
  deepStrictEqual((await sendCommand(a, 'objects', 'plt:lavoratore:objects', { objects: [{ className: 'Counter', id: first.id }] })).objects.map(object => object.id), [first.id])
  deepStrictEqual((await sendCommand(a, 'objects', 'plt:lavoratore:objects', { prefix: first.name })).objects.map(object => object.id), [first.id])

  // An object asked for twice is listed once, and one asked for after many which are not there is found
  const absent = Array.from({ length: 1500 }, (_, i) => ({ className: 'Counter', id: String(i).padStart(64, 'f') }))
  const found = await sendCommand(a, 'objects', 'plt:lavoratore:objects', { objects: [...absent, { className: 'Counter', id: first.id }, { className: 'Counter', id: first.id }] })
  deepStrictEqual([found.total, found.truncated, found.objects.map(object => object.id)], [1, false, [first.id]])
  deepStrictEqual((await sendCommand(a, 'objects', 'plt:lavoratore:objects', { objects: absent })).objects, [])

  // Each member reaches Valkey and the other one
  const report = await sendCommand(a, 'objects', 'plt:lavoratore:diagnose', {})
  deepStrictEqual({ status: report.status, memberId: report.memberId, valkey: report.valkey.ok, replica: report.replica }, { status: 'ok', memberId: a.memberId, valkey: true, replica: null })
  deepStrictEqual(report.members.map(({ memberId, ok }) => ({ memberId, ok })), [{ memberId: b.memberId, ok: true }])

  // The commands, from outside the members
  const listed = await runCommand(t, a, cluster, 'objects:durable-objects:objects', ['--class', 'Counter', '--prefix', `user-${run}-`], { fixture: 'durable-cluster' })
  deepStrictEqual(listed.failures, [])
  match(listed.messages[0], /3 which match, 15 of the class in memory/)
  strictEqual(listed.messages.length, 4)
  match(listed.messages[1], new RegExp(`"${users[0]}" \\([0-9a-f]{64}\\): active on "(${a.memberId}|${b.memberId})", .* KB, activated 20`))

  const diagnosed = await runCommand(t, a, cluster, 'objects:durable-objects:diagnose', [], { fixture: 'durable-cluster' })
  deepStrictEqual(diagnosed.failures, [])
  deepStrictEqual(diagnosed.warnings, [])
  ok(diagnosed.messages.some(message => message.includes('reaches Valkey') && message.includes(`"${b.memberId}"`)), diagnosed.messages.join('\n'))
  match(diagnosed.messages.at(-1), /Every member reaches Valkey/)

  // The objects of a member which is killed are idle once their leases expire, and stay in the list
  const onB = (await list(a, { limit: 100 })).objects.filter(object => object.memberId === b.memberId)
  await b.kill()

  ok(await waitFor(async () => {
    const { objects } = await list(a, { name: onB[0].name })
    return objects[0].state === 'idle'
  }, 30000), 'The object of the killed member stayed in memory')

  // The objects in memory are those of the member which lives
  ok(await waitFor(async () => (await list(a, { inMemory: true, limit: 100 })).total === 15 - onB.length, 15000), 'The objects of the killed member stayed in memory')
  page = await list(a, { inMemory: true, limit: 100 })
  deepStrictEqual([page.total, page.inMemory, page.objects.length], [15 - onB.length, 15 - onB.length, 15 - onB.length])
  ok(page.objects.every(object => object.memberId === a.memberId && object.state === 'active'))
  ok(await waitFor(async () => (await list(a, {})).inMemory === 15 - onB.length, 5000), 'The objects of the killed member stayed in memory')

  // The objects of a member which stops leave memory, with the size of their databases and when they were evicted
  const redis = new Redis(valkeyUrl)
  t.after(() => redis.quit())
  const [names] = await redis.keys(`${cluster.keyPrefix}:objects:do:names:*`)
  const registry = createRegistry(t, { keyPrefix: cluster.keyPrefix, application: 'objects' })
  await a.close()

  page = await registry.listIndex({ keyId: names.split(':').at(-1), limit: 100 })
  deepStrictEqual([page.total, page.inMemory], [15, 0])
  ok(page.objects.every(object => object.state === 'idle' && object.storageBytes > 0))
  ok(page.objects.filter(object => object.memberId === a.memberId).every(object => object.evictedAt >= object.activatedAt))
})

test('a class whose objects all left memory is still listed with them, by any member, next to one nobody used', { skip }, async t => {
  const cluster = await createCluster(t)
  const a = await cluster.start()
  const b = await cluster.start()
  const classes = async member => (await sendCommand(member, 'objects', 'plt:lavoratore:classes', {})).classes.filter(entry => !entry.internal)
  const name = `idle-${run}`

  await getJSON(a, `/alarm/${name}/status`)
  deepStrictEqual(await classes(b), [{ className: 'Alarmed', internal: false, total: 1, inMemory: 1 }, { className: 'Counter', internal: false, total: 0, inMemory: 0 }])

  // Its member stops, and the object leaves memory: the class still has it, as the other member tells
  const { objects } = await sendCommand(a, 'objects', indexMessage, { className: 'Alarmed', name })
  const [owner, other] = objects[0].memberId === a.memberId ? [a, b] : [b, a]
  await owner.close()

  const left = [{ className: 'Alarmed', internal: false, total: 1, inMemory: 0 }, { className: 'Counter', internal: false, total: 0, inMemory: 0 }]
  ok(await waitFor(async () => (await classes(other))[0].inMemory === 0, 20000), 'The object stayed in memory')
  deepStrictEqual(await classes(other), left)
})

test('a renewal reads the size of the databases which changed for a bounded time, and the next one goes on from there', () => {
  let clock = 0
  let queries = 0

  // Each read of a size which changed costs a millisecond
  const create = n => ({
    objectKey: `app/ns/${n}`,
    size: 4096,
    stale: true,
    read: null,
    get databaseSizeStale () { return this.stale },
    get lastCommittedDatabaseSize () { return this.read },
    get committedDatabaseSize () {
      if (this.stale) {
        queries++
        clock++
        this.stale = false
        this.read = this.size
      }

      return this.read
    }
  })

  const instances = Array.from({ length: 10 }, (_, n) => create(n))
  const options = start => ({ start, budget: 3, now: () => clock, webSocketsOf: () => 0 })
  const apply = updates => updates.forEach(({ instance, signature }) => { instance.indexed = signature })

  // Three sizes are read: the other objects are told with the size they had, i.e. none yet
  let { updates, next } = indexUpdatesOf(instances, options(0))
  deepStrictEqual([queries, next, updates.length], [3, 3, 10])
  deepStrictEqual(updates.map(({ update }) => update.storageBytes), [4096, 4096, 4096, null, null, null, null, null, null, null])
  apply(updates)

  // The next renewals go on from the first object left, around the list, until every size is told
  ;({ updates, next } = indexUpdatesOf(instances, options(next)))
  deepStrictEqual([queries, next, updates.map(({ update }) => update.objectKey)], [6, 6, ['app/ns/3', 'app/ns/4', 'app/ns/5']])
  apply(updates)
  ;({ updates, next } = indexUpdatesOf(instances, options(next)))
  apply(updates)
  ;({ updates, next } = indexUpdatesOf(instances, options(next)))
  deepStrictEqual([queries, next, updates.map(({ update }) => update.objectKey)], [10, 0, ['app/ns/9']])
  apply(updates)

  // Nothing changed: nothing is read, and nothing is told
  ;({ updates, next } = indexUpdatesOf(instances, options(next)))
  deepStrictEqual([queries, next, updates], [10, 0, []])

  // An object which wrote is read again, wherever the renewal starts: without time left it stays first in line
  instances[1].stale = true
  instances[1].size = 8192
  ;({ updates, next } = indexUpdatesOf(instances, { ...options(5), budget: 0 }))
  deepStrictEqual([queries, next, updates.map(({ update }) => [update.objectKey, update.storageBytes])], [10, 1, []])
  ;({ updates, next } = indexUpdatesOf(instances, options(next)))
  deepStrictEqual([queries, next, updates.map(({ update }) => [update.objectKey, update.storageBytes])], [11, 0, [['app/ns/1', 8192]]])

  // A hibernated object tells the size it had when it left memory, and its WebSockets
  const record = { objectKey: 'app/ns/h', hibernated: true, storageBytes: 100, size: 2 }
  deepStrictEqual(indexUpdatesOf([record], options(0)).updates.map(({ update }) => update), [{ objectKey: 'app/ns/h', state: 'hibernated', storageBytes: 100, webSockets: 2 }])

  // A dormant one has no WebSockets, and says what it is
  const dormant = { objectKey: 'app/ns/d', hibernated: true, dormant: true, storageBytes: 100, size: 0 }
  deepStrictEqual(indexUpdatesOf([dormant], options(0)).updates.map(({ update }) => update), [{ objectKey: 'app/ns/d', state: 'dormant', storageBytes: 100, webSockets: 0 }])
})

test('a dormant object is listed, and is not counted among the objects in memory until it wakes', { skip }, async t => {
  const registry = createRegistry(t)

  for (let i = 0; i < 2; i++) {
    await registry.acquireLease(keyOf(i), 'a#0', 60000, 'a', { name: `object-${i}` })
  }

  const counts = async () => {
    const all = await registry.listIndex({ keyId: 'ns' })
    const inMemory = await registry.listIndex({ keyId: 'ns', inMemory: true })
    return { total: all.total, inMemory: all.inMemory, states: all.objects.map(object => object.state), listed: inMemory.objects.map(object => object.name) }
  }

  deepStrictEqual(await counts(), { total: 2, inMemory: 2, states: ['active', 'active'], listed: ['object-1', 'object-0'] })
  const before = (await registry.listIndex({ keyId: 'ns', id: idOf(0) })).objects[0]

  // Evicted, with its lease: the renewal tells
  await registry.renewLeases('a#0', 60000, [keyOf(0), keyOf(1)], 'a', [{ objectKey: keyOf(0), state: 'dormant', storageBytes: 4096, webSockets: 0 }])
  deepStrictEqual(await counts(), { total: 2, inMemory: 1, states: ['dormant', 'active'], listed: ['object-1'] })
  deepStrictEqual((await registry.countIndex(['ns'])).get('ns'), { total: 2, inMemory: 1 })

  // By prefix: found, and not among those in memory
  const byPrefix = async inMemory => {
    const page = await registry.listIndex({ keyId: 'ns', prefix: 'object-', inMemory })
    return { total: page.total, names: page.objects.map(object => object.name) }
  }

  deepStrictEqual(await byPrefix(false), { total: 2, names: ['object-0', 'object-1'] })
  deepStrictEqual(await byPrefix(true), { total: 1, names: ['object-1'] })

  // It wakes under that lease, which no acquisition tells: the next renewal does, and it is where it was
  await registry.renewLeases('a#0', 60000, [keyOf(0), keyOf(1)], 'a', [{ objectKey: keyOf(0), state: 'active', storageBytes: 4096, webSockets: 0 }])
  deepStrictEqual(await counts(), { total: 2, inMemory: 2, states: ['active', 'active'], listed: ['object-1', 'object-0'] })
  deepStrictEqual((await registry.listIndex({ keyId: 'ns', id: idOf(0) })).objects[0], { ...before, storageBytes: 4096 })

  // Dormant, then released: idle, as any other
  await registry.renewLeases('a#0', 60000, [keyOf(0)], 'a', [{ objectKey: keyOf(0), state: 'dormant', storageBytes: 4096, webSockets: 0 }])
  await registry.releaseLease(keyOf(0), 'a#0', { storageBytes: 4096 })
  deepStrictEqual(await counts(), { total: 2, inMemory: 1, states: ['idle', 'active'], listed: ['object-1'] })
})

test('without Valkey, a dormant object is listed with the objects of its class, and is not counted as in memory', async t => {
  // Out of the folder of the application, which Watt watches
  const storage = await mkdtemp(join(tmpdir(), 'lavoratore-index-'))
  process.env.PLT_TESTS_DO_STORAGE = storage

  const { runtime, url } = await createRuntime(t, 'durable')
  t.after(() => rm(storage, { recursive: true, force: true, maxRetries: 10 }))

  const name = `dormant-${randomUUID()}`
  strictEqual((await (await fetch(`${url}/counter/${name}/increment`)).json()).value, 1)

  const list = query => runtime.sendCommandToApplication('objects', indexMessage, { className: 'Counter', ...query })
  const summary = page => ({ total: page.total, inMemory: page.inMemory, states: page.objects.map(object => object.state) })
  deepStrictEqual(summary(await list({})), { total: 1, inMemory: 1, states: ['active'] })

  // Evicted for being idle: its thread keeps its lease
  ok(await waitFor(async () => (await list({})).objects[0]?.state === 'dormant'), 'The object is not dormant')
  deepStrictEqual(summary(await list({})), { total: 1, inMemory: 0, states: ['dormant'] })
  deepStrictEqual(summary(await list({ prefix: 'dormant-' })), { total: 1, inMemory: 0, states: ['dormant'] })
  deepStrictEqual(summary(await list({ inMemory: true })), { total: 0, inMemory: 0, states: [] })

  const { classes } = await runtime.sendCommandToApplication('objects', 'plt:lavoratore:classes', {})
  strictEqual(classes.find(entry => entry.className === 'Counter').inMemory, 0)
})
