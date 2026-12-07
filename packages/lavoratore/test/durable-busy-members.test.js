import { backends } from '@platformatic/lavoratore-replication/test/backends.js'
import { deepStrictEqual, ok, strictEqual } from 'node:assert'
import { randomUUID } from 'node:crypto'
import { test } from 'node:test'
import { setTimeout as sleep } from 'node:timers/promises'
import { namespaceKeyId } from '../lib/durable/ids.js'
import { ValkeyRegistry } from '../lib/durable/valkey.js'
import { call, createCluster, getJSON, valkeyUrl, waitFor } from './cluster.js'

// Replicas outlive the tests, and their prefix is derived from the name of the object
const run = randomUUID().slice(0, 8)
const linuxOnly = process.platform !== 'linux' ? 'Linux only' : false
const backend = backends.find(backend => !backend.skip) ?? null
const skip = !valkeyUrl ? 'PLT_TESTS_VALKEY_URL is not set' : backend === null ? 'No replica backend is configured' : linuxOnly
const logger = { warn () {}, debug () {} }
const counterKeyId = namespaceKeyId('objects', 'Counter')

// Activates counters until count of them are placed on the owner, and returns them
async function findOwned (via, owner, prefix, count) {
  const own = []

  for (let i = 0; own.length < count; i++) {
    if (i === 80) {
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

test('the members publish the event loop utilization of their busiest thread, and a drain avoids a busy member', { skip }, async t => {
  process.env.PLT_TESTS_REPLICA_URL = await backend.isolate(t, backend.url, `busy-${run}`)
  const cluster = await createCluster(t, 'durable-replicated')
  const registry = new ValkeyRegistry({ url: valkeyUrl, keyPrefix: cluster.keyPrefix, application: 'objects', commandTimeout: 1000, logger })
  t.after(() => registry.close())

  const [a, b, c] = await Promise.all([cluster.start(), cluster.start(), cluster.start()])

  // A thread which just started has no history: the utilization of the members is not known at first
  strictEqual((await registry.getMember(a.memberId)).utilization, null)

  // a holds one object, b three, and c five: by the number of their objects, what b gives would go to a
  const [busy] = await findOwned(a, a, 'busy', 1)
  const moving = await findOwned(a, b, 'moving', 3)
  await findOwned(a, c, 'idle', 5)

  // One object keeps a thread of a busy, most of the time: a little is left to the event loop, which a thread
  // saturated without a pause would not give to the renewal of its leases
  const load = { running: true }
  const burner = (async () => {
    while (load.running) {
      await call(a, `/counter/${busy.name}/burn?ms=90`).catch(() => {})
      await sleep(5)
    }
  })()
  t.after(async () => { load.running = false; await burner })

  // Once its threads have a history, each member publishes a figure: a is busy, c is not
  ok(await waitFor(async () => (await registry.getMember(a.memberId)).utilization > 0.8, 90000), 'The busy member did not publish a high utilization')

  // Each member publishes on its own clock: c may not have a figure yet when a does
  ok(await waitFor(async () => typeof (await registry.getMember(c.memberId)).utilization === 'number', 90000), 'The idle member did not publish its utilization')
  const idle = (await registry.getMember(c.memberId)).utilization
  ok(idle < 0.5, `The idle member publishes ${idle}`)

  // The strategy reads the records at most once a second
  await sleep(1500)

  // b is emptied: its objects go to c, though a holds fewer
  strictEqual((await getJSON(b, '/drain')).status, 'drained')
  load.running = false
  await burner

  const owners = await Promise.all(moving.map(async object => (await registry.getDestination(`objects/${counterKeyId}/${object.id}`)).memberId))
  deepStrictEqual(owners, Array(3).fill(c.memberId))

  for (const object of moving) {
    strictEqual((await getJSON(a, `/counter/${object.name}/increment`)).value, 2)
  }
})
