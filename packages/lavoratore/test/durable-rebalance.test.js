import { backends } from '@platformatic/lavoratore-replication/test/backends.js'
import { deepStrictEqual, ok, strictEqual } from 'node:assert'
import { randomUUID } from 'node:crypto'
import { test } from 'node:test'
import { setTimeout as sleep } from 'node:timers/promises'
import { idFromName, createApplicationKey, defaultSecret, namespaceKeyId } from '../lib/durable/ids.js'
import { ValkeyRegistry } from '../lib/durable/valkey.js'
import { call, createCluster, getJSON, valkeyUrl, waitFor } from './cluster.js'
import { Redis } from 'iovalkey'
import { connectWebSocket } from './helper.js'

const run = randomUUID().slice(0, 8)
const linuxOnly = process.platform !== 'linux' ? 'Linux only' : false
const backend = backends.find(backend => !backend.skip) ?? null
const skip = !valkeyUrl ? 'PLT_TESTS_VALKEY_URL is not set' : backend === null ? 'No replica backend is configured' : linuxOnly
const logger = { warn () {}, debug () {} }
const counterKeyId = namespaceKeyId('objects', 'Counter')
const key = createApplicationKey(defaultSecret('objects'), 'objects')

function objectKeyOf (name) {
  return `objects/${counterKeyId}/${idFromName(key, name)}`
}

async function setup (t, name) {
  process.env.PLT_TESTS_REPLICA_URL = await backend.isolate(t, backend.url, `rebalance-${name}-${run}`)
  const cluster = await createCluster(t, 'durable-replicated')
  const registry = new ValkeyRegistry({ url: valkeyUrl, keyPrefix: cluster.keyPrefix, application: 'objects', commandTimeout: 1000, logger })
  t.after(() => registry.close())
  return { cluster, registry }
}

test('a member which joins receives the objects of the others within a few rounds, with their data', { skip }, async t => {
  const { cluster, registry } = await setup(t, 'join')
  const a = await cluster.start({ rebalance: true, rebalanceInterval: 1000 })
  const names = Array.from({ length: 10 }, (_, i) => `join-${run}-${i}`)

  for (const name of names) {
    strictEqual((await getJSON(a, `/counter/${name}/increment`)).member, a.memberId)
  }

  ok(await waitFor(() => registry.indexReady()), 'The index was not built')
  strictEqual(await registry.countOwned(a.memberId), 10)

  // Alone, a keeps its objects; once b joins, a gives until the two are within the tolerance (6 and 4)
  await sleep(2500)
  strictEqual(await registry.countOwned(a.memberId), 10)
  const b = await cluster.start({ rebalance: true, rebalanceInterval: 1000 })
  ok(await waitFor(async () => (await registry.countOwned(b.memberId)) >= 4, 30000), 'No object moved to b')
  await sleep(2500)
  strictEqual(await registry.countOwned(b.memberId), 4)
  strictEqual(await registry.countOwned(a.memberId), 6)

  // The data followed, and the moved objects are not moved back for the cooldown
  let onB = 0

  for (const name of names) {
    const result = await getJSON(a, `/counter/${name}/increment`)
    strictEqual(result.value, 2)
    onB += result.member === b.memberId ? 1 : 0
  }

  strictEqual(onB, 4)
  strictEqual((await registry.recentlyMoved(names.map(objectKeyOf))).size, 4)
})

test('a member moves its idle objects first, and leaves the ones moved recently alone', { skip }, async t => {
  const { cluster, registry } = await setup(t, 'idle')
  const a = await cluster.start()
  const b = await cluster.start()
  const names = []
  let onB = 0

  // Four objects on a: one with an event in flight, one with an open WebSocket, two idle. The others land on b.
  for (let i = 0; names.length < 4; i++) {
    const name = `idle-${run}-${i}`

    if ((await getJSON(a, `/counter/${name}/increment`)).member === a.memberId) {
      names.push(name)
    } else {
      onB++
    }
  }

  ok(await waitFor(() => registry.indexReady()), 'The index was not built')
  const [busy, socket, ...idle] = names
  const slow = call(a, `/counter/${busy}/slow?ms=4000`)
  const ws = await connectWebSocket(t, `${a.url}/socket/${socket}`)
  deepStrictEqual((await ws.json('hello')).member, a.memberId)
  await sleep(200)

  // Asked by a rebalancer which lost its claim, the member moves nothing
  ok(await registry.claimRebalance('other', 5000), 'The claim was not taken')
  deepStrictEqual(await getJSON(b, `/move-objects?from=${a.memberId}&to=${b.memberId}&keyId=${counterKeyId}&count=2&owner=me`), { requested: 2, moved: 0, refused: 0, failed: 0, skipped: 0, kept: 0, lost: 2 })

  const result = await getJSON(b, `/move-objects?from=${a.memberId}&to=${b.memberId}&keyId=${counterKeyId}&count=2&owner=other`)
  deepStrictEqual(result, { requested: 2, moved: 2, refused: 0, failed: 0, skipped: 0, kept: 0, lost: 0 })

  for (const name of idle) {
    strictEqual((await registry.getDestination(objectKeyOf(name))).memberId, b.memberId, `${name} did not move`)
  }

  for (const name of [busy, socket]) {
    strictEqual((await registry.getDestination(objectKeyOf(name))).memberId, a.memberId, `${name} moved`)
  }

  strictEqual((await slow).statusCode, 200)

  // The objects just moved are within the cooldown: asked to give two back, b gives only among the others it has
  deepStrictEqual(await getJSON(a, `/move-objects?from=${b.memberId}&to=${a.memberId}&keyId=${counterKeyId}&count=2`), { requested: 2, moved: Math.min(2, onB), refused: 0, failed: 0, skipped: 2, kept: 0, lost: 0 })
})

for (const [activeObjects, expected] of [['idle', { moved: 2, kept: 2 }], ['keep', { moved: 0, kept: 4 }]]) {
  test(`balancing with activeObjects "${activeObjects}" leaves active objects in place, and an evacuation moves them`, { skip }, async t => {
    const { cluster, registry } = await setup(t, `active-${activeObjects}`)
    const a = await cluster.start({ activeObjects })
    const b = await cluster.start({ activeObjects })
    const names = []

    // Four objects in memory on a: one with an event in flight, one with an open WebSocket, two idle
    for (let i = 0; names.length < 4; i++) {
      const name = `active-${run}-${i}`

      if ((await getJSON(a, `/counter/${name}/increment`)).member === a.memberId) {
        names.push(name)
      }
    }

    ok(await waitFor(() => registry.indexReady()), 'The index was not built')
    const [busy, socket, ...idle] = names
    const slow = call(a, `/counter/${busy}/slow?ms=4000`)
    const ws = await connectWebSocket(t, `${a.url}/socket/${socket}?hibernate=1`)
    deepStrictEqual((await ws.json('hello')).member, a.memberId)
    await sleep(200)

    // To balance the members, the busy objects stay, and with "keep" the idle ones too
    const move = `/move-objects?from=${a.memberId}&to=${b.memberId}&keyId=${counterKeyId}&count=4`
    deepStrictEqual(await getJSON(b, `${move}&evacuation=false`), { requested: 4, refused: 0, failed: 0, skipped: 0, lost: 0, ...expected })

    for (const name of [busy, socket]) {
      strictEqual((await registry.getDestination(objectKeyOf(name))).memberId, a.memberId, `${name} moved`)
    }

    for (const name of idle) {
      strictEqual((await registry.getDestination(objectKeyOf(name))).memberId, activeObjects === 'idle' ? b.memberId : a.memberId, name)
    }

    // The WebSocket of the object left in place is still open
    deepStrictEqual((await ws.json('again')).member, a.memberId)
    strictEqual((await slow).statusCode, 200)

    // An evacuation, i.e. of a draining member or of an older deployment, moves what is left, whatever the setting:
    // the objects moved a moment ago are within the cooldown, on b
    const left = 4 - expected.moved
    deepStrictEqual(await getJSON(b, `${move}&evacuation=true`), { requested: 4, moved: left, refused: 0, failed: 0, skipped: 0, kept: 0, lost: 0 })
    strictEqual((await ws.closed).code, 1012)

    for (const name of names) {
      strictEqual((await registry.getDestination(objectKeyOf(name))).memberId, b.memberId, `${name} did not move`)
    }
  })
}

test('a member asked for more objects than its workers moves each once, and counts each as lost once', { skip }, async t => {
  const { cluster, registry } = await setup(t, 'tail')
  const a = await cluster.start()
  const b = await cluster.start()
  const names = []

  // Five idle objects on a, moved by four workers: the last one is taken by one worker only
  for (let i = 0; names.length < 5; i++) {
    const name = `tail-${run}-${i}`

    if ((await getJSON(a, `/counter/${name}/increment`)).member === a.memberId) {
      names.push(name)
    }
  }

  ok(await waitFor(() => registry.indexReady()), 'The index was not built')
  ok(await registry.claimRebalance('other', 10000), 'The claim was not taken')
  deepStrictEqual(await getJSON(b, `/move-objects?from=${a.memberId}&to=${b.memberId}&keyId=${counterKeyId}&count=5&owner=me`), { requested: 5, moved: 0, refused: 0, failed: 0, skipped: 0, kept: 0, lost: 5 })

  // Five objects back and forth a few times, with the cooldown of the objects of the source cut short before each move
  for (const [from, to] of [[a, b], [b, a], [a, b], [b, a], [a, b], [b, a]]) {
    for (const objectKey of await registry.listOwned(from.memberId)) {
      await registry.markMoved(objectKey, 1)
    }

    await sleep(10)
    deepStrictEqual(await getJSON(to, `/move-objects?from=${from.memberId}&to=${to.memberId}&keyId=${counterKeyId}&count=5&owner=other`), { requested: 5, moved: 5, refused: 0, failed: 0, skipped: 0, kept: 0, lost: 0 })
  }
})

test('a member which is not promoted receives no objects until it is', { skip }, async t => {
  const { cluster, registry } = await setup(t, 'promote')
  const redis = new Redis(valkeyUrl)
  t.after(() => redis.quit())
  const record = member => `${cluster.keyPrefix}:objects:member:${member.memberId}`
  const a = await cluster.start()
  const b = await cluster.start({ promoted: false })

  // The record of b was never live without the flag: it is written with the first heartbeat of its threads
  deepStrictEqual((await registry.getMember(b.memberId)).promoted, false)
  deepStrictEqual((await registry.getMember(a.memberId)).promoted, true)

  // Nor does it lose the flag when its record expires: a heartbeat (every 3.3 seconds in the fixture) writes it again
  await redis.del(record(b))
  ok(await waitFor(async () => (await registry.getMember(b.memberId)) !== null, 10000), 'The record of b was not written again')
  deepStrictEqual((await registry.getMember(b.memberId)).promoted, false)
  deepStrictEqual((await registry.getMember(a.memberId)).deployment, { id: (await registry.getMember(b.memberId)).deployment.id, admission: null })

  // Every object created through b is placed on a, and served through b
  for (let i = 0; i < 6; i++) {
    strictEqual((await getJSON(b, `/counter/promote-${run}-${i}/increment`)).member, a.memberId)
  }

  // Nor is anything moved to it
  const refused = await getJSON(a, `/move/promote-${run}-0?to=${b.memberId}`)
  deepStrictEqual({ outcome: refused.outcome, reason: refused.reason }, { outcome: 'refused', reason: 'unpromoted' })

  // The promotion reaches one worker, and holds for the whole member across the heartbeats of its threads (every 3.3
  // seconds in the fixture)
  deepStrictEqual(await getJSON(b, '/promote'), { promoted: true, status: 'promoted', generation: null, admission: null })
  ok(await waitFor(async () => (await registry.getMember(b.memberId)).promoted), 'b was not promoted')
  await sleep(7500)
  strictEqual((await registry.getMember(b.memberId)).promoted, true)

  // And the promotion survives the expiry of the record too, once every thread learned it
  await redis.del(record(b))
  ok(await waitFor(async () => (await registry.getMember(b.memberId)) !== null, 10000), 'The record of b was not written again')
  strictEqual((await registry.getMember(b.memberId)).promoted, true)

  let onB = 0

  for (let i = 0; i < 20; i++) {
    onB += (await getJSON(a, `/counter/promoted-${run}-${i}/increment`)).member === b.memberId ? 1 : 0
  }

  ok(onB > 0, 'No object was placed on b after its promotion')
  strictEqual((await getJSON(a, `/move/promote-${run}-0?to=${b.memberId}`)).outcome, 'moved')
})
