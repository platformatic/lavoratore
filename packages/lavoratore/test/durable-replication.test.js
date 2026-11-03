import { deepStrictEqual, ok, strictEqual } from 'node:assert'
import { randomUUID } from 'node:crypto'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { test } from 'node:test'
import postgres from 'postgres'
import { request } from 'undici'
import { namespaceKeyId } from '../lib/durable/ids.js'
import { call, createCluster, getJSON, valkeyUrl, waitFor } from './cluster.js'
import { createRuntime } from './helper.js'

const postgresUrl = process.env.PLT_TESTS_POSTGRES_URL

// Replicas outlive the tests, and their prefix is derived from the name of the object
const run = randomUUID().slice(0, 8)

const skip = !valkeyUrl
  ? 'PLT_TESTS_VALKEY_URL is not set'
  : !postgresUrl
      ? 'PLT_TESTS_POSTGRES_URL is not set'
      : process.platform !== 'linux'
        ? 'Linux only'
        : false

const skipLocal = !postgresUrl ? 'PLT_TESTS_POSTGRES_URL is not set' : process.platform !== 'linux' ? 'Linux only' : false

test('Durable Objects keep their data when their member restarts with empty storage', { skip }, async t => {
  const cluster = await createCluster(t, 'durable-replicated')
  const member = await cluster.start()

  strictEqual((await getJSON(member, `/counter/restarted-${run}/increment`)).value, 1)
  strictEqual((await getJSON(member, `/counter/restarted-${run}/increment`)).value, 2)

  await member.close()

  // Same identity, new volume: the object is restored from the replica
  const storage = await mkdtemp(join(tmpdir(), 'lavoratore-cluster-'))
  t.after(() => rm(storage, { recursive: true, force: true, maxRetries: 10 }))

  const restarted = await cluster.start({ memberId: member.memberId, port: member.port, storage })
  strictEqual((await getJSON(restarted, `/counter/restarted-${run}/increment`)).value, 3)
  strictEqual((await getJSON(restarted, `/counter/restarted-${run}/read`)).value, 3)
})

test('Durable Objects of a dead member are restored by another member', { skip }, async t => {
  const cluster = await createCluster(t, 'durable-replicated')
  const [a, b] = await Promise.all([cluster.start(), cluster.start()])

  // Find an object owned by the member which will die
  let name

  for (let i = 0; i < 30 && !name; i++) {
    const result = await getJSON(b, `/counter/failover-${run}-${i}/increment`)

    if (result.member === a.memberId) {
      name = `failover-${run}-${i}`
    }
  }

  ok(name, 'No object was placed on the member which dies')
  strictEqual((await getJSON(b, `/counter/${name}/increment`)).value, 2)

  await a.kill()

  // Once the member is considered dead (ttl is 10 seconds), the object moves to the other member with its data
  const result = await waitFor(async () => {
    const { statusCode, payload } = await call(b, `/counter/${name}/increment`)
    return statusCode === 200 ? payload : null
  }, 30000)

  ok(result, 'The object was not restored')
  deepStrictEqual({ value: result.value, member: result.member }, { value: 3, member: b.memberId })
})

test('deleted classes lose their replicas once', { skip: skipLocal }, async t => {
  // The tables of the replica are created for this test, so that the replicas of the previous runs, which have the
  // same prefixes, do not interfere
  const tablePrefix = `ltx_${run}`
  const sql = postgres(postgresUrl, { onnotice () {} })

  t.after(async () => {
    for (const table of ['files', 'chunks', 'generations', 'leases', 'deletions']) {
      await sql`DROP TABLE IF EXISTS ${sql(`${tablePrefix}_${table}`)}`
    }

    await sql.end({ timeout: 1 })
  })

  process.env.PLT_TESTS_REPLICA_URL = `${postgresUrl}${postgresUrl.includes('?') ? '&' : '?'}tablePrefix=${tablePrefix}`
  const note = `objects/${namespaceKeyId('objects', 'Note')}/`
  const counter = `objects/${namespaceKeyId('objects', 'Counter')}/`

  // Each start is a Watt instance with its own storage, as a new pod with an emptyDir volume
  async function start (version, storage) {
    if (!storage) {
      storage = await mkdtemp(join(tmpdir(), 'lavoratore-do-'))
      t.after(() => rm(storage, { recursive: true, force: true, maxRetries: 10 }))
    }

    process.env.PLT_TESTS_DO_STORAGE = storage
    process.env.PLT_TESTS_WRANGLER = `wrangler-${version}.jsonc`

    // Closed by the test, or after it if it fails
    const subtest = { after: fn => t.after(fn) }
    const { runtime, url } = await createRuntime(subtest, 'durable-replicated-migrations')

    async function increment (path) {
      const { statusCode, body } = await request(url + path)
      return statusCode === 200 ? (await body.json()).value : statusCode
    }

    return { runtime, storage, increment }
  }

  const prefixes = async () => {
    const rows = await sql`SELECT DISTINCT prefix FROM ${sql(`${tablePrefix}_files`)} ORDER BY prefix`
    return rows.map(row => row.prefix)
  }

  const snapshots = async prefix => {
    const rows = await sql`SELECT max_txid FROM ${sql(`${tablePrefix}_files`)} WHERE prefix = ${prefix} AND level = 9`
    return rows.map(row => row.max_txid)
  }

  const v1 = await start('v1')
  strictEqual(await v1.increment('/counter/a'), 1)
  strictEqual(await v1.increment('/note/a'), 1)
  strictEqual(await v1.increment('/note/b'), 1)
  await v1.runtime.close()

  const counterReplica = (await prefixes()).find(prefix => prefix.startsWith(counter))
  strictEqual((await prefixes()).filter(prefix => prefix.startsWith(note)).length, 2)

  // Objects which changed are snapshotted once more when they are evicted, before the replication application stops
  deepStrictEqual(await snapshots(counterReplica), ['1'])

  // The class is deleted: its local databases and its replicas are deleted
  const v2 = await start('v2', v1.storage)
  strictEqual(await v2.increment('/note/a'), 404)
  strictEqual(await v2.increment('/counter/a'), 2)
  deepStrictEqual(await prefixes(), [counterReplica])

  const deletions = await sql`SELECT prefix, tag FROM ${sql(`${tablePrefix}_deletions`)}`
  deepStrictEqual(deletions.map(({ prefix, tag }) => ({ prefix, tag })), [{ prefix: note, tag: 'v2' }])

  // The replication application measures the time syncs wait for it
  const { metrics } = await v2.runtime.getMetrics('text')
  ok(/lavoratore_do_replication_queue_seconds_count\{[^}]*\} [1-9]/.test(metrics), 'Missing replication queue metric')
  await v2.runtime.close()

  // The class is created again. A new Watt instance replays all the migrations, but does not delete the replicas
  // again: the new objects of the class keep their data
  const v3 = await start('v3')
  strictEqual(await v3.increment('/note/a'), 1)
  strictEqual(await v3.increment('/counter/a'), 3)
  await v3.runtime.close()

  const again = await start('v3')
  strictEqual(await again.increment('/note/a'), 2)
  strictEqual(await again.increment('/counter/a'), 4)
  await again.runtime.close()
})
