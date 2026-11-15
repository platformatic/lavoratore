import { deepStrictEqual, ok, strictEqual } from 'node:assert'
import { once } from 'node:events'
import { join } from 'node:path'
import { test } from 'node:test'
import { setTimeout as sleep } from 'node:timers/promises'
import { Redis } from 'iovalkey'
import { ValkeyRegistry } from '../../lavoratore/lib/durable/valkey.js'
import { createCluster, getJSON, valkeyUrl, waitFor } from '../../lavoratore/test/cluster.js'
import { fixturesDir, linkPackage } from './helper.js'

// Members listen on the same port from all their threads, which requires SO_REUSEPORT
const skip = !valkeyUrl ? 'PLT_TESTS_VALKEY_URL is not set' : process.platform !== 'linux' ? 'Linux only' : false
const fixture = join(fixturesDir, 'cluster')

async function setup (t) {
  await linkPackage()

  const cluster = await createCluster(t, fixture)
  const redis = new Redis(valkeyUrl)
  t.after(() => redis.quit())

  const record = (application, member) => redis.hgetall(`${cluster.keyPrefix}:${application}:member:${member.memberId}`)
  return { cluster, redis, record }
}

function joined (member, application) {
  return member.logs.some(({ line }) => line.includes('A Lavoratore application joined.') && line.includes(`"application":"${application}"`))
}

test('lavoratore-caposquadra refreshes the records of the applications, with the load of all their workers', { skip }, async t => {
  const { cluster, record } = await setup(t)
  const member = await cluster.start()

  ok(joined(member, 'objects'), 'The objects application did not join')
  ok(joined(member, 'others'), 'The others application did not join')
  strictEqual((await record('others', member)).address, `ws://127.0.0.1:${member.port}`)

  // An odd number of objects on two threads: each thread estimated an even load in phase 2
  const results = await Promise.all(Array.from({ length: 5 }, (_, i) => getJSON(member, `/counter/load-${i}/increment`)))
  deepStrictEqual(results.map(result => result.member), Array(5).fill(member.memberId))

  // The record is refreshed every ttl / 3 (ttl is 10 seconds)
  const load = await waitFor(async () => ((await record('objects', member)).load === '5' ? '5' : null), 10000)
  strictEqual(load, '5')
})

test('lavoratore-caposquadra delivers the alarms of every application once', { skip }, async t => {
  const { cluster } = await setup(t)
  const [a, b] = await Promise.all([cluster.start(), cluster.start()])

  for (const kind of ['alarm', 'other-alarm']) {
    const { member: owner } = await getJSON(a, `/${kind}/delivered/schedule`)

    const status = await waitFor(async () => {
      const status = await getJSON(b, `/${kind}/delivered/status`)
      return status.alarm === null && status.runs.length === 1 ? status : null
    })

    ok(status, `The ${kind} did not run`)
    deepStrictEqual(status.runs, [{ member: owner, retryCount: 0 }])
  }

  // No scheduler delivers them again
  await sleep(1500)

  for (const kind of ['alarm', 'other-alarm']) {
    strictEqual((await getJSON(a, `/${kind}/delivered/status`)).runs.length, 1)
  }
})

test('lavoratore-caposquadra keeps refreshing the records after it restarts', { skip }, async t => {
  const { cluster, redis, record } = await setup(t)
  const member = await cluster.start()

  strictEqual((await getJSON(member, '/counter/restarted/increment')).value, 1)

  member.child.send({ restart: 'lavoratore-caposquadra' })
  await once(member.child, 'message')

  // After the restart, the running applications are asked for their placement and join again
  await waitFor(() => member.logs.filter(({ line }) => line.includes('A Lavoratore application joined.')).length >= 4)

  // The record would have expired by now (ttl is 10 seconds) without refreshes
  await sleep(11000)
  ok((await redis.ttl(`${cluster.keyPrefix}:objects:member:${member.memberId}`)) > 0, 'The record expired')
  strictEqual((await record('objects', member)).address, `ws://127.0.0.1:${member.port}`)
  strictEqual((await getJSON(member, '/counter/restarted/increment')).value, 2)
})

test('lavoratore-caposquadra keeps the draining flag of a record it writes again', { skip }, async t => {
  const { cluster, redis, record } = await setup(t)
  const member = await cluster.start()
  const registry = new ValkeyRegistry({ url: valkeyUrl, keyPrefix: cluster.keyPrefix, application: 'objects', commandTimeout: 1000, logger: { warn () {}, debug () {} } })
  t.after(() => registry.close())

  // The flag is written by the command, from outside the member: lavoratore-caposquadra, which refreshes the record,
  // learns it at the next refresh (every ttl / 3, 10 seconds) and writes it again in a record which expired
  await registry.setMemberDraining(member.memberId, true)
  await sleep(4000)
  await redis.del(`${cluster.keyPrefix}:objects:member:${member.memberId}`)
  strictEqual(await waitFor(async () => (await record('objects', member)).draining ?? null, 10000), '1')
})
