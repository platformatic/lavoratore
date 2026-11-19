import { backends } from '@platformatic/lavoratore-replication/test/backends.js'
import { deepStrictEqual, ok, strictEqual } from 'node:assert'
import { randomUUID } from 'node:crypto'
import { test } from 'node:test'
import { setTimeout as sleep } from 'node:timers/promises'
import { namespaceKeyId } from '../lib/durable/ids.js'
import { ValkeyRegistry } from '../lib/durable/valkey.js'
import { createCluster, getJSON, valkeyUrl, waitFor } from './cluster.js'

// Replicas outlive the tests, and their prefix is derived from the name of the object
const run = randomUUID().slice(0, 8)
const linuxOnly = process.platform !== 'linux' ? 'Linux only' : false
const backend = backends.find(backend => !backend.skip) ?? null
const skip = !valkeyUrl ? 'PLT_TESTS_VALKEY_URL is not set' : backend === null ? 'No replica backend is configured' : linuxOnly
const logger = { warn () {}, debug () {} }
const counterKeyId = namespaceKeyId('objects', 'Counter')
const MiB = 1024 * 1024

async function setup (t, name) {
  process.env.PLT_TESTS_REPLICA_URL = await backend.isolate(t, backend.url, `restore-limit-${name}-${run}`)
  const cluster = await createCluster(t, 'durable-replicated')
  const registry = new ValkeyRegistry({ url: valkeyUrl, keyPrefix: cluster.keyPrefix, application: 'objects', commandTimeout: 1000, logger })
  t.after(() => registry.close())
  return { cluster, registry }
}

// Activates counters until count of them are placed on the owner, and returns them
async function findOwned (via, owner, prefix, count) {
  const own = []

  for (let i = 0; own.length < count; i++) {
    if (i === 60) {
      throw new Error(`Not enough objects were placed on the member ${owner.memberId}`)
    }

    const name = `${prefix}-${run}-${i}`
    const result = await getJSON(via, `/counter/${name}/increment`)

    if (result.member === owner.memberId) {
      own.push({ name, ...result })
    }
  }

  return own
}

const owners = (registry, objects) => Promise.all(objects.map(async object => (await registry.getDestination(`objects/${counterKeyId}/${object.id}`)).memberId))

// Takes the whole budget of the restores of a member, as a move which is about to bring it a large object does
async function fill (member) {
  const { reservation } = await getJSON(member, `/restores/filler-${run}/reserve?bytes=${MiB}`)
  ok(reservation, 'The member did not admit the reservation')
  return reservation
}

test('a member keeps its active objects while the others restore too much, and its drain is blocked until they are done', { skip }, async t => {
  const { cluster, registry } = await setup(t, 'drain')
  const [a, b] = await Promise.all([cluster.start({ maxRestoreBytes: MiB }), cluster.start({ maxRestoreBytes: MiB })])
  const own = await findOwned(b, a, 'drain', 2)

  // b is asked for as much as it restores at once: the active objects of a, which b would restore at once, stay
  const reservation = await fill(b)
  const blocked = await getJSON(a, '/drain')
  deepStrictEqual([blocked.status, blocked.restoring, blocked.moved], ['blocked', 2, 0])
  deepStrictEqual(await owners(registry, own), [a.memberId, a.memberId])

  // a still serves them
  for (const object of own) {
    deepStrictEqual(await getJSON(b, `/counter/${object.name}/increment`).then(({ value, member }) => ({ value, member })), { value: 2, member: a.memberId })
  }

  // Once b has room the drain moves them, and b restored them at once
  deepStrictEqual(await getJSON(b, `/restores/${reservation}/cancel`), { cancelled: true })
  const drained = await getJSON(a, '/drain')
  deepStrictEqual([drained.status, drained.moved, drained.restoring], ['drained', 2, 0])
  deepStrictEqual(await owners(registry, own), [b.memberId, b.memberId])

  for (const object of own) {
    deepStrictEqual(await getJSON(b, `/counter/${object.name}/increment`).then(({ value, member }) => ({ value, member })), { value: 3, member: b.memberId })
  }
})

test('a forced drain rebinds the objects the other members would not restore, and their next event restores them', { skip }, async t => {
  const { cluster, registry } = await setup(t, 'force')
  const [a, b] = await Promise.all([cluster.start({ maxRestoreBytes: MiB }), cluster.start({ maxRestoreBytes: MiB })])
  const own = await findOwned(b, a, 'force', 2)

  await fill(b)
  strictEqual((await getJSON(a, '/drain')).status, 'blocked')

  const forced = await getJSON(a, '/drain?force=true')
  strictEqual(forced.status, 'drained')
  deepStrictEqual(await owners(registry, own), [b.memberId, b.memberId])

  // A restore an event asks for is never refused
  for (const object of own) {
    deepStrictEqual(await getJSON(a, `/counter/${object.name}/increment`).then(({ value, member }) => ({ value, member })), { value: 2, member: b.memberId })
  }
})

test('a member which stops rebinds what the others would not restore halfway to its deadline', { skip }, async t => {
  const { cluster, registry } = await setup(t, 'stop')
  const [a, b] = await Promise.all([cluster.start({ maxRestoreBytes: MiB, drainTimeout: 6000 }), cluster.start({ maxRestoreBytes: MiB })])
  const own = await findOwned(b, a, 'stop', 2)

  await fill(b)
  const stopped = Date.now()
  const closing = a.close()

  // Until the cutoff the objects stay on a, which waits for b; from it they are rebound, before a is gone
  ok(await waitFor(async () => (await owners(registry, own)).every(memberId => memberId === b.memberId), 10000), 'The objects were not rebound')
  const rebound = Date.now() - stopped
  ok(rebound >= 2500 && rebound < 6000, `The objects were rebound after ${rebound} milliseconds`)
  await closing

  for (const object of own) {
    deepStrictEqual(await getJSON(b, `/counter/${object.name}/increment`).then(({ value, member }) => ({ value, member })), { value: 2, member: b.memberId })
  }
})

test('the moves which balance the members are deferred while their target restores too much', { skip }, async t => {
  const { cluster, registry } = await setup(t, 'balance')
  const [a, b] = await Promise.all([cluster.start({ maxRestoreBytes: MiB, activeObjects: 'move' }), cluster.start({ maxRestoreBytes: MiB, activeObjects: 'move' })])
  const own = await findOwned(b, a, 'balance', 2)
  ok(await waitFor(() => registry.indexReady()), 'The index was not built')
  const onA = await registry.countOwned(a.memberId)

  const reservation = await fill(b)
  const deferred = await getJSON(b, `/move-objects?from=${a.memberId}&to=${b.memberId}&keyId=${counterKeyId}&count=${onA}&evacuation=false`)
  deepStrictEqual([deferred.moved, deferred.deferred, deferred.refused, deferred.failed], [0, 2, 0, 0])
  deepStrictEqual(await owners(registry, own), [a.memberId, a.memberId])

  // The next round finds room
  await getJSON(b, `/restores/${reservation}/cancel`)
  const moved = await getJSON(b, `/move-objects?from=${a.memberId}&to=${b.memberId}&keyId=${counterKeyId}&count=${onA}&evacuation=false`)
  deepStrictEqual([moved.moved, moved.deferred], [2, 0])
  deepStrictEqual(await owners(registry, own), [b.memberId, b.memberId])
})

test('an object which needs a member to restore nothing else waits in line there, for as long as its member renews it', { skip }, async t => {
  const { cluster, registry } = await setup(t, 'waiter')
  // Every database is larger than a limit of one byte: each object is restored alone
  const [a, b] = await Promise.all([cluster.start({ maxRestoreBytes: 1 }), cluster.start({ maxRestoreBytes: 1 })])
  const [object] = await findOwned(b, a, 'waiter', 1)

  const reservation = await fill(b)
  strictEqual((await getJSON(a, '/drain')).status, 'blocked')

  // The refusal left a waiter on b: once b is empty again, it admits nothing but that object
  await getJSON(b, `/restores/${reservation}/cancel`)
  deepStrictEqual(await getJSON(b, `/restores/other-${run}/reserve?bytes=1`), { refused: true, waiter: null })

  // A waiter lasts 15 seconds on its own: a renews it, however long it takes to ask again
  await sleep(18000)
  deepStrictEqual(await getJSON(b, `/restores/other-${run}/reserve?bytes=1`), { refused: true, waiter: null })

  strictEqual((await getJSON(a, '/drain')).status, 'drained')
  deepStrictEqual(await owners(registry, [object]), [b.memberId])
  deepStrictEqual(await getJSON(a, `/counter/${object.name}/increment`).then(({ value, member }) => ({ value, member })), { value: 2, member: b.memberId })

  // The waiter is gone with the move
  await waitFor(async () => (await getJSON(b, `/restores/other-${run}/reserve?bytes=1`)).reservation !== undefined, 10000)
})

test('a member which stops while a drain requested earlier is blocked rebinds what that drain left', { skip }, async t => {
  const { cluster, registry } = await setup(t, 'join')
  const [a, b] = await Promise.all([cluster.start({ maxRestoreBytes: MiB, drainTimeout: 6000 }), cluster.start({ maxRestoreBytes: MiB })])
  const own = await findOwned(b, a, 'join', 2)

  // The drain is requested, and a stops while it runs, or just after it reported that b would not restore the objects:
  // either way they are rebound before a is gone
  await fill(b)
  await getJSON(a, '/drain?wait=false')
  await a.close()

  deepStrictEqual(await owners(registry, own), [b.memberId, b.memberId])

  for (const object of own) {
    deepStrictEqual(await getJSON(b, `/counter/${object.name}/increment`).then(({ value, member }) => ({ value, member })), { value: 2, member: b.memberId })
  }
})

test('an object refused by every member waits on one of them, and goes there', { skip }, async t => {
  const { cluster, registry } = await setup(t, 'alternates')
  const options = { maxRestoreBytes: 1 }
  const [a, b, c] = await Promise.all([cluster.start(options), cluster.start(options), cluster.start(options)])
  const [object] = await findOwned(b, a, 'alternates', 1)

  // b and c both restore something: a asks both, pass after pass, and its object stays
  const fillers = new Map([[b, await fill(b)], [c, await fill(c)]])

  for (let i = 0; i < 3; i++) {
    strictEqual((await getJSON(a, '/drain')).status, 'blocked')
  }

  deepStrictEqual(await owners(registry, [object]), [a.memberId])

  // The object waits on one of the two, the same one all along, and the other was only asked: once both are empty,
  // one admits nothing but that object, and the other anything
  for (const [member, reservation] of fillers) {
    await getJSON(member, `/restores/${reservation}/cancel`)
  }

  const probes = new Map()

  for (const member of [b, c]) {
    probes.set(member, await getJSON(member, `/restores/probe-${run}/reserve?bytes=1`))
  }

  const waited = [b, c].filter(member => probes.get(member).refused === true)
  const free = [b, c].filter(member => probes.get(member).reservation)
  deepStrictEqual([waited.length, free.length], [1, 1])
  await getJSON(free[0], `/restores/${probes.get(free[0]).reservation}/cancel`)

  // The next pass goes to the member the object waits on
  strictEqual((await getJSON(a, '/drain')).status, 'drained')
  deepStrictEqual(await owners(registry, [object]), [waited[0].memberId])
})
