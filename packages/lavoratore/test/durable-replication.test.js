import { backends } from '@platformatic/lavoratore-replication/test/backends.js'
import { deepStrictEqual, ok, strictEqual } from 'node:assert'
import { randomUUID } from 'node:crypto'
import { readdir, stat } from 'node:fs/promises'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { test } from 'node:test'
import { request } from 'undici'
import { namespaceKeyId } from '../lib/durable/ids.js'
import { call, createCluster, getJSON, valkeyUrl, waitFor } from './cluster.js'
import { createRuntime } from './helper.js'

// Replicas outlive the tests, and their prefix is derived from the name of the object
const run = randomUUID().slice(0, 8)
const linuxOnly = process.platform !== 'linux' ? 'Linux only' : false

// The size of the WAL after which the host checkpoints it
const checkpointThreshold = 4 * 1024 * 1024

async function walFiles (folder) {
  const sizes = []

  for (const entry of await readdir(folder, { recursive: true })) {
    if (entry.endsWith('.sqlite-wal')) {
      sizes.push((await stat(join(folder, entry))).size)
    }
  }

  return sizes
}

for (const backend of backends) {
  const { name } = backend
  const skip = backend.skip || (!valkeyUrl ? 'PLT_TESTS_VALKEY_URL is not set' : linuxOnly)
  const skipLocal = backend.skip || linuxOnly

  // Cluster members are child processes, which read the replica URL from the environment
  async function createReplicatedCluster (t) {
    process.env.PLT_TESTS_REPLICA_URL = await backend.isolate(t, backend.url, `${name}-${run}`)
    return createCluster(t, 'durable-replicated')
  }

  test(`Durable Objects keep their data when their member restarts with empty storage (${name})`, { skip }, async t => {
    const cluster = await createReplicatedCluster(t)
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

  test(`Durable Objects of a dead member are restored by another member (${name})`, { skip }, async t => {
    const cluster = await createReplicatedCluster(t)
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

  test(`deleted classes lose their replicas once (${name})`, { skip: skipLocal }, async t => {
  // The replicas of the previous runs have the same prefixes, so this test has its own
    const replicaUrl = await backend.isolate(t, backend.url, `migrations-${randomUUID()}`)
    const replica = await backend.connect(t, replicaUrl)
    process.env.PLT_TESTS_REPLICA_URL = replicaUrl

    const note = `objects/${namespaceKeyId('objects', 'Note')}/`
    const counter = `objects/${namespaceKeyId('objects', 'Counter')}/`
    const { start } = migrationsRuntime(t)

    const prefixes = () => replica.replicas('objects/')
    const snapshots = async prefix => (await replica.files(prefix, 9)).map(file => file.maxTXID.toString())

    const v1 = await start('v1')
    strictEqual(await v1.increment('/counter/a'), 1)
    strictEqual(await v1.increment('/note/a'), 1)
    strictEqual(await v1.increment('/note/b'), 1)
    await v1.runtime.close()

    const counterReplica = (await prefixes()).find(prefix => prefix.startsWith(counter))
    strictEqual((await prefixes()).filter(prefix => prefix.startsWith(note)).length, 2)

    // Objects which changed are snapshotted once more when they are evicted, before the replication application stops
    deepStrictEqual(await snapshots(counterReplica), ['1'])

    // The class is deleted: its local databases and its replicas are deleted, including their generations
    const v2 = await start('v2', v1.storage)
    strictEqual(await v2.increment('/note/a'), 404)
    strictEqual(await v2.increment('/counter/a'), 2)
    deepStrictEqual(await prefixes(), [counterReplica])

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

  test(`calls between Durable Objects wait for the output gate with replicated storage (${name})`, { skip: skipLocal }, async t => {
    process.env.PLT_TESTS_REPLICA_URL = await backend.isolate(t, backend.url, `gates-${randomUUID()}`)

    const { start } = migrationsRuntime(t)
    const first = await start('v1')

    // Each call writes, then calls the other object (or itself) once the write is replicated
    for (let i = 1; i <= 3; i++) {
      deepStrictEqual(await first.json('/counter/a/relay?to=b'), { value: 2 * i - 1, other: 2 * i - 1 })
      deepStrictEqual(await first.json('/counter/b/relay?to=a'), { value: 2 * i, other: 2 * i })
    }

    deepStrictEqual(await first.json('/counter/a/relay?to=a'), { value: 7, other: 8 })
    await first.runtime.close()

    // Every acknowledged write is in the replica
    const restored = await start('v1')
    strictEqual(await restored.increment('/counter/a/increment'), 9)
    strictEqual(await restored.increment('/counter/b/increment'), 7)
    await restored.runtime.close()
  })

  test(`checkpoints keep the replication of Durable Objects incremental (${name})`, { skip: skipLocal }, async t => {
    const replicaUrl = await backend.isolate(t, backend.url, `checkpoints-${randomUUID()}`)
    const replica = await backend.connect(t, replicaUrl)
    process.env.PLT_TESTS_REPLICA_URL = replicaUrl

    const { start } = migrationsRuntime(t)
    const first = await start('v1')

    // 100 KiB of random data per call: the WAL crosses the checkpoint threshold three times
    let written = 0

    for (let i = 0; i < 140; i++) {
      strictEqual((await first.json('/counter/big/fill')).count, i + 1)
      written += 100 * 1024
    }

    ok(written > 3 * checkpointThreshold)
    const expected = await first.json('/counter/big/digest')
    await first.runtime.close()

    // The host checkpointed the WAL along the way
    const wals = await walFiles(first.storage)
    ok(wals.length > 0 && wals.every(size => size <= checkpointThreshold + 512 * 1024), `WAL sizes: ${wals}`)

    // The first file is a full copy of the database. The following ones only hold the changes of a call, even after the
    // checkpoints, instead of a full copy of a database which grew to 14 MiB.
    const [prefix] = await replica.replicas(`objects/${namespaceKeyId('objects', 'Counter')}/`)
    const files = await replica.files(prefix, 0)
    strictEqual(files.length, 140)

    for (const file of files.slice(1)) {
      ok(file.size < 1024 * 1024, `The file at TXID ${file.maxTXID} has ${file.size} bytes`)
    }

    // A Watt instance with empty storage restores the same data
    const restored = await start('v1')
    deepStrictEqual(await restored.json('/counter/big/digest'), expected)
    await restored.runtime.close()
  })

  // The replication application of this fixture restores every database page by page
  test(`Durable Objects are restored page by page (${name})`, { skip: backend.skip }, async t => {
    process.env.PLT_TESTS_REPLICA_URL = await backend.isolate(t, backend.url, `paged-${randomUUID()}`)
    const { start } = migrationsRuntime(t, 'durable-replicated-paged')

    const first = await start()

    for (let i = 0; i < 40; i++) {
      strictEqual((await first.json('/counter/large/fill')).count, i + 1)
    }

    const expected = await first.json('/counter/large/digest')
    await first.runtime.close()

    // A Watt instance with empty storage opens the object as soon as its schema is restored, and the object reads its
    // 4 MiB as it needs them
    const second = await start()
    deepStrictEqual(await second.json('/counter/large/digest'), expected)
    strictEqual((await second.json('/counter/large/fill')).count, 41)

    const { metrics } = await second.runtime.getMetrics('text')
    ok(/lavoratore_do_restores_total\{[^}]*mode="paged"[^}]*\} 1\b/.test(metrics), 'Missing paged restores metric')
    ok(/lavoratore_do_restore_seconds_count\{[^}]*mode="paged"[^}]*\} 1\b/.test(metrics), 'Missing restore time metric')
    // Whether the object waited for pages depends on the speed of the replica: the replicator tests check it
    ok(/# TYPE lavoratore_do_page_miss_seconds histogram/.test(metrics), 'Missing page miss metric')
    await second.runtime.close()

    // The writes made while the object was restored page by page are in the replica
    const third = await start()
    strictEqual((await third.json('/counter/large/digest')).count, 41)
    await third.runtime.close()
  })
}

// Each start is a Watt instance with its own storage, as a new pod with an emptyDir volume
function migrationsRuntime (t, fixture = 'durable-replicated-migrations') {
  async function start (version, storage) {
    if (!storage) {
      storage = await mkdtemp(join(tmpdir(), 'lavoratore-do-'))
      t.after(() => rm(storage, { recursive: true, force: true, maxRetries: 10 }))
    }

    process.env.PLT_TESTS_DO_STORAGE = storage
    process.env.PLT_TESTS_WRANGLER = `wrangler-${version}.jsonc`

    // Closed by the test, or after it if it fails
    const subtest = { after: fn => t.after(fn) }
    const { runtime, url } = await createRuntime(subtest, fixture)

    async function increment (path) {
      const { statusCode, body } = await request(url + path)
      return statusCode === 200 ? (await body.json()).value : statusCode
    }

    async function json (path) {
      const { statusCode, body } = await request(url + path)
      const payload = await body.json()
      strictEqual(statusCode, 200, JSON.stringify(payload))
      return payload
    }

    return { runtime, storage, increment, json }
  }

  return { start }
}
