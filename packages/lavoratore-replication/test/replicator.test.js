import client from '@platformatic/prom-client'
import { runCheckpoint } from '@platformatic/sqlite-js-stream'
import { databaseUri } from '@platformatic/sqlite-js-stream-paged-vfs'
import { deepStrictEqual, ok, rejects, strictEqual, throws } from 'node:assert'
import { randomBytes, randomUUID } from 'node:crypto'
import { once } from 'node:events'
import { existsSync } from 'node:fs'
import { mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { test } from 'node:test'
import { setTimeout as sleep } from 'node:timers/promises'
import { Worker } from 'node:worker_threads'
import postgres from 'postgres'
import { createMetrics, parseReplicaUrl, Replicator } from '../index.js'
import { kReservationExpired, RestoreBudget } from '../lib/budget.js'
import { noopMetrics } from '../lib/metrics.js'
import { createTarget } from '../lib/targets.js'
import { backends } from './backends.js'

async function setup (t, backend, options) {
  const folder = await mkdtemp(join(tmpdir(), 'lavoratore-replication-'))
  const replicator = new Replicator({ ...options })
  const connections = []
  const replica = await backend.connect(t, backend.url)

  t.after(async () => {
    for (const connection of connections) {
      if (connection.isOpen) {
        connection.close()
      }
    }

    await replicator.close()
    await rm(folder, { recursive: true, force: true })
  })

  // Opens a database as a Durable Object host does
  function open (name) {
    const path = join(folder, `${name}.sqlite`)
    const db = new DatabaseSync(path)
    db.exec('PRAGMA journal_mode = WAL; PRAGMA wal_autocheckpoint = 0')
    connections.push(db)
    return { path, db }
  }

  // Replicators of other threads or Watt instances
  function replicatorFor (options) {
    const other = new Replicator({ ...options })
    t.after(() => other.close())
    return other
  }

  return { replicator, replicatorFor, open, folder, replica, url: backend.url, prefix: `test/${randomUUID()}` }
}

async function snapshots (replica, prefix) {
  return (await replica.files(prefix, 9)).map(file => [file.minTXID.toString(), file.maxTXID.toString()])
}

function count (db) {
  return db.prepare('SELECT count(*) AS n FROM t').get().n
}

// Opens a database in a worker thread, as a Durable Object host does: the thread of the replicator serves the pages of
// a database restored page by page, so it cannot query it
function sqlWorker (t, uri, started) {
  const worker = new Worker(new URL('./fixtures/sql-worker.js', import.meta.url), { workerData: { uri, started } })
  t.after(() => worker.terminate())
  let next = 0

  const call = message => {
    const id = next++
    return new Promise((resolve, reject) => {
      const onMessage = reply => {
        if (reply.id !== id) {
          return
        }

        worker.off('message', onMessage)

        if (reply.error) {
          reject(new Error(reply.error))
        } else {
          resolve(reply.rows)
        }
      }

      worker.on('message', onMessage)
      worker.postMessage({ id, ...message })
    })
  }

  return {
    online: once(worker, 'online'),
    all: sql => call({ sql }),
    exec: exec => call({ exec }),
    checkpoint: async token => (await call({ checkpoint: token }))[0],
    close: () => call({ close: true })
  }
}

// Writes a database of about 6 MiB, whose pages are mostly incompressible
function fillLarge (db, rows = 2000) {
  db.exec('CREATE TABLE t (id INTEGER PRIMARY KEY, v BLOB)')
  db.exec(`WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < ${rows}) INSERT INTO t SELECT i, randomblob(3000) FROM n`)
}

// A target which holds the reads of the background fill of a paged restore, those larger than the pages a query waits
// for, while hold() is in effect, so that a restore stays incomplete until release()
function holdingTarget () {
  let held = null
  let resume = null

  return {
    hold () {
      held = new Promise(resolve => {
        resume = resolve
      })
    },
    release () {
      held = null
      resume?.()
    },
    createTarget (url) {
      const target = createTarget(url)
      const createClient = target.createClient.bind(target)

      target.createClient = prefix => {
        const client = createClient(prefix)

        // A restore reads its pages with readLtxFile when the client has it, as the one of S3 does
        for (const method of ['openLtxFile', 'readLtxFile']) {
          const read = client[method]?.bind(client)

          if (read) {
            client[method] = async options => {
              if (held && options.size > 512 * 1024) {
                await held
              }

              return read(options)
            }
          }
        }

        return client
      }

      return target
    }
  }
}

async function samples (registry, name) {
  const metric = await registry.getSingleMetric(name).get()
  return metric.values.filter(value => !value.labels.le)
}

async function waitFor (condition) {
  for (let i = 0; i < 500 && !(await condition()); i++) {
    await new Promise(resolve => setTimeout(resolve, 10))
  }

  ok(await condition())
}

test('replica URLs are parsed', () => {
  deepStrictEqual(parseReplicaUrl('postgres://user:pass@host/db?schema=replicas&tablePrefix=ltx&sslmode=require'), {
    type: 'postgres',
    connection: 'postgres://user:pass@host/db?sslmode=require',
    schema: 'replicas',
    tablePrefix: 'ltx'
  })

  deepStrictEqual(parseReplicaUrl('s3://bucket/some/prefix/?region=eu-west-1'), {
    type: 's3',
    bucket: 'bucket',
    prefix: 'some/prefix',
    region: 'eu-west-1',
    endpoint: undefined,
    forcePathStyle: false
  })

  // S3-compatible stores use path-style requests by default
  deepStrictEqual(parseReplicaUrl('s3://bucket?endpoint=http://127.0.0.1:9000&region=local'), {
    type: 's3',
    bucket: 'bucket',
    prefix: '',
    region: 'local',
    endpoint: 'http://127.0.0.1:9000',
    forcePathStyle: true
  })
  strictEqual(parseReplicaUrl('s3://bucket?endpoint=https://store.example.com&forcePathStyle=false').forcePathStyle, false)

  throws(() => parseReplicaUrl('s3://key:secret@bucket/prefix'), /cannot contain credentials/)
  throws(() => parseReplicaUrl('file:///tmp/replica'), /only Postgres and S3 replicas are supported/)
})

for (const backend of backends) {
  const { name, skip } = backend

  test(`databases are restored by their new owner, which keeps replicating them (${name})`, { skip }, async t => {
    const { replicator, open, url, prefix } = await setup(t, backend)

    const first = open('first')
    deepStrictEqual(await replicator.activate({ path: first.path, url, prefix, token: 1 }), { restored: false, paged: false, uri: null, txid: '0' })

    first.db.exec('CREATE TABLE t (id INTEGER PRIMARY KEY)')
    first.db.exec('INSERT INTO t VALUES (1)')
    strictEqual((await replicator.sync({ path: first.path })).txid, '1')
    first.db.exec('INSERT INTO t VALUES (2)')
    strictEqual((await replicator.sync({ path: first.path })).txid, '2')

    // The new owner has no local copy
    const second = { path: join(first.path, '..', 'second.sqlite') }
    deepStrictEqual(await replicator.activate({ path: second.path, url, prefix, token: 2 }), { restored: true, paged: false, uri: null, txid: '2' })

    const reopened = open('second')
    strictEqual(count(reopened.db), 2)
    reopened.db.exec('INSERT INTO t VALUES (3)')
    strictEqual((await replicator.sync({ path: second.path })).txid, '3')
    await replicator.release({ path: second.path })

    // A third owner sees the writes of the second one
    const third = { path: join(first.path, '..', 'third.sqlite') }
    deepStrictEqual(await replicator.activate({ path: third.path, url, prefix, token: 3 }), { restored: true, paged: false, uri: null, txid: '3' })
    strictEqual(count(open('third').db), 3)
  })

  test(`an activation tells how long each of its steps waited, when it is asked (${name})`, { skip }, async t => {
    const observed = []
    const metrics = { ...noopMetrics, activationStep: (step, milliseconds) => observed.push([step, typeof milliseconds]) }
    const { replicator, replicatorFor, open, url, prefix } = await setup(t, backend, { metrics })
    const { path, db } = open('a')

    const { steps, ...result } = await replicator.activate({ path, url, prefix, token: 1, steps: true })
    deepStrictEqual(result, { restored: false, paged: false, uri: null, txid: '0' })
    deepStrictEqual(Object.keys(steps).sort(), ['claim', 'deleted', 'position', 'register', 'snapshot'])

    for (const milliseconds of Object.values(steps)) {
      ok(Number.isFinite(milliseconds) && milliseconds >= 0)
    }

    // The same steps are observed as a metric, asked or not
    deepStrictEqual(observed.sort(), [['claim', 'number'], ['deleted', 'number'], ['position', 'number'], ['register', 'number'], ['snapshot', 'number']])

    db.exec('CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)')
    db.exec("INSERT INTO t (v) VALUES ('one')")
    await replicator.sync({ path })

    // Another owner, without the database: its restore is a step too
    const next = open('b')
    next.db.close()
    await rm(next.path)
    const restored = await replicatorFor().activate({ path: next.path, url, prefix, token: 2, steps: true })
    strictEqual(restored.restored, true)
    deepStrictEqual(Object.keys(restored.steps).sort(), ['claim', 'deleted', 'position', 'register', 'restore', 'snapshot'])
  })

  test(`uploads of a former owner are rejected (${name})`, { skip }, async t => {
    const { replicator, replicatorFor, open, url, prefix } = await setup(t, backend)

    const first = open('first')
    await replicator.activate({ path: first.path, url, prefix, token: 1 })
    first.db.exec('CREATE TABLE t (id INTEGER PRIMARY KEY)')
    first.db.exec('INSERT INTO t VALUES (1)')
    await replicator.sync({ path: first.path })

    // The former owner is paused while another Watt instance takes over
    const other = replicatorFor()
    const second = { path: join(first.path, '..', 'second.sqlite') }
    await other.activate({ path: second.path, url, prefix, token: 2 })

    first.db.exec('INSERT INTO t VALUES (2)')
    await rejects(replicator.sync({ path: first.path }), { code: 'ERR_GENERATION_SUPERSEDED' })

    // Once superseded, every operation fails, including the release
    first.db.exec('INSERT INTO t VALUES (3)')
    await rejects(replicator.sync({ path: first.path }), { code: 'ERR_GENERATION_SUPERSEDED' })
    await rejects(replicator.release({ path: first.path }), { code: 'ERR_GENERATION_SUPERSEDED' })

    // The writes of the former owner are not restored
    const reopened = open('second')
    strictEqual(count(reopened.db), 1)
    reopened.db.exec('INSERT INTO t VALUES (4)')
    strictEqual((await other.sync({ path: second.path })).txid, '2')
    await other.release({ path: second.path })

    const third = { path: join(first.path, '..', 'third.sqlite') }
    deepStrictEqual(await other.activate({ path: third.path, url, prefix, token: 3 }), { restored: true, paged: false, uri: null, txid: '2' })
    deepStrictEqual(open('third').db.prepare('SELECT id FROM t ORDER BY id').all().map(row => row.id), [1, 4])

    // A former owner cannot take the object back either
    const late = { path: join(first.path, '..', 'late.sqlite') }
    await rejects(replicator.activate({ path: late.path, url, prefix, token: 1 }), { code: 'ERR_GENERATION_SUPERSEDED' })
  })

  test(`a current local copy is used as is, a stale one is restored (${name})`, { skip }, async t => {
    const { replicator, open, url, prefix } = await setup(t, backend)

    const local = open('local')
    await replicator.activate({ path: local.path, url, prefix, token: 1 })
    local.db.exec('CREATE TABLE t (id INTEGER PRIMARY KEY)')
    local.db.exec('INSERT INTO t VALUES (1)')
    await replicator.sync({ path: local.path })
    local.db.close()
    await replicator.release({ path: local.path })

    // The object comes back to the same host
    deepStrictEqual(await replicator.activate({ path: local.path, url, prefix, token: 2 }), { restored: false, paged: false, uri: null, txid: '1' })
    await replicator.release({ path: local.path })

    // Another host owned the object in the meantime
    const other = { path: join(local.path, '..', 'other.sqlite') }
    await replicator.activate({ path: other.path, url, prefix, token: 3 })
    const reopened = open('other')
    reopened.db.exec('INSERT INTO t VALUES (2)')
    await replicator.sync({ path: other.path })
    await replicator.release({ path: other.path })

    deepStrictEqual(await replicator.activate({ path: local.path, url, prefix, token: 4 }), { restored: true, paged: false, uri: null, txid: '2' })
    strictEqual(count(open('local').db), 2)
  })

  test(`a restarted replication worker restores acknowledged writes lost from the local WAL (${name})`, { skip }, async t => {
    const { replicator, replicatorFor, open, url, prefix } = await setup(t, backend)
    const { path, db } = open('local')
    const activation = { path, url, prefix, token: 1 }

    db.exec('PRAGMA synchronous = NORMAL')
    await replicator.activate(activation)
    db.exec('CREATE TABLE t (id INTEGER PRIMARY KEY); INSERT INTO t VALUES (1)')
    const { checkpoint } = await replicator.sync({ path, checkpoint: true })
    strictEqual(runCheckpoint(db, checkpoint, 'TRUNCATE'), true)
    const checkpointed = await readFile(path)

    db.exec('INSERT INTO t VALUES (2)')
    strictEqual((await replicator.sync({ path })).txid, '2')
    strictEqual(count(db), 2)

    // Closing SQLite would checkpoint the acknowledged write. Restore the earlier database image and discard the
    // WAL, leaving the generation and cached TXID intact, to model a power loss before checkpointing.
    await replicator.close()
    db.close()
    await writeFile(path, checkpointed)
    await rm(`${path}-wal`, { force: true })
    await rm(`${path}-shm`, { force: true })
    const stale = open('local').db
    strictEqual(count(stale), 1)
    stale.close()

    const restarted = replicatorFor()
    deepStrictEqual(await restarted.activate(activation), { restored: true, paged: false, uri: null, txid: '2' })
    strictEqual(count(open('local').db), 2)
  })

  test(`databases are snapshotted, with retention by default only with Postgres (${name})`, { skip }, async t => {
    const { replicator, replicatorFor, open, replica, url, prefix } = await setup(t, backend, { snapshotTxids: 3 })

    const first = open('first')
    await replicator.activate({ path: first.path, url, prefix, token: 1 })
    first.db.exec('CREATE TABLE t (id INTEGER PRIMARY KEY)')

    for (let i = 0; i < 6; i++) {
      first.db.exec(`INSERT INTO t VALUES (${i})`)
      await replicator.sync({ path: first.path })
    }

    await replicator.release({ path: first.path })
    await replicator.close()

    // A snapshot was taken at TXID 3, and another one at TXID 6. Retention deletes the first one and the files it
    // covers.
    deepStrictEqual(await snapshots(replica, prefix), backend.retention ? [['1', '6']] : [['1', '3'], ['1', '6']])
    strictEqual((await replica.files(prefix, 0)).length, backend.retention ? 4 : 6)

    const second = { path: join(first.path, '..', 'second.sqlite') }
    deepStrictEqual(await replicatorFor().activate({ path: second.path, url, prefix, token: 2 }), { restored: true, paged: false, uri: null, txid: '6' })
    strictEqual(count(open('second').db), 6)
  })

  test(`retention can be enabled or disabled explicitly (${name})`, { skip }, async t => {
    const { replicator, open, replica, url, prefix } = await setup(t, backend, { snapshotTxids: 2, retention: !backend.retention })

    const first = open('first')
    await replicator.activate({ path: first.path, url, prefix, token: 1 })
    first.db.exec('CREATE TABLE t (id INTEGER PRIMARY KEY)')

    for (let i = 0; i < 4; i++) {
      first.db.exec(`INSERT INTO t VALUES (${i})`)
      await replicator.sync({ path: first.path })
    }

    await replicator.release({ path: first.path })
    await replicator.close()

    deepStrictEqual(await snapshots(replica, prefix), backend.retention ? [['1', '2'], ['1', '4']] : [['1', '4']])
  })

  test(`databases which changed are snapshotted once more when they are released (${name})`, { skip }, async t => {
    const { replicator, replicatorFor, open, replica, url, prefix } = await setup(t, backend)

    const first = open('first')
    await replicator.activate({ path: first.path, url, prefix, token: 1 })
    first.db.exec('CREATE TABLE t (id INTEGER PRIMARY KEY)')
    first.db.exec('INSERT INTO t VALUES (1)')
    await replicator.sync({ path: first.path })
    first.db.exec('INSERT INTO t VALUES (2)')
    first.db.close()

    // The release returns once the last changes are uploaded; the snapshot follows
    await replicator.release({ path: first.path })
    await replicator.close()
    deepStrictEqual(await snapshots(replica, prefix), [['1', '2']])

    // A restarted replication worker restores the database. With no subsequent changes it does not snapshot again.
    const again = replicatorFor()
    deepStrictEqual(await again.activate({ path: first.path, url, prefix, token: 2 }), { restored: true, paged: false, uri: null, txid: '2' })
    await again.release({ path: first.path })
    await again.close()
    deepStrictEqual(await snapshots(replica, prefix), [['1', '2']])

    // The snapshot restores the database
    const restored = { path: join(first.path, '..', 'restored.sqlite') }
    deepStrictEqual(await replicatorFor().activate({ path: restored.path, url, prefix, token: 3 }), { restored: true, paged: false, uri: null, txid: '2' })
    strictEqual(count(open('restored').db), 2)
  })

  test(`at most maxReleaseSnapshots released databases wait open for their snapshot, the others are closed without it and restore all the same (${name})`, { skip }, async t => {
    // The snapshots, i.e. the files of the level 9, are held on demand
    let held = null
    let resume = null
    const holding = url => {
      const target = createTarget(url)
      const createClient = target.createClient.bind(target)

      target.createClient = prefix => {
        const client = createClient(prefix)
        const writeLtxFile = client.writeLtxFile.bind(client)

        client.writeLtxFile = async (options, ...args) => {
          if (held && options.level === 9) {
            await held
          }

          return writeLtxFile(options, ...args)
        }

        return client
      }

      return target
    }

    const registry = new client.Registry()
    const metrics = createMetrics({ client, registry })
    const { replicator, replicatorFor, open, replica, url } = await setup(t, backend, { maxReleaseSnapshots: 1, snapshotTxids: 2, metrics, createTarget: holding })
    const prefixes = { first: `test/${randomUUID()}`, second: `test/${randomUUID()}`, third: `test/${randomUUID()}` }
    held = new Promise(resolve => {
      resume = resolve
    })

    // A failure must not leave the replicator waiting for the snapshot held when it closes
    // nor the files of the databases removed under the snapshots of the second replicator
    let wide = null

    try {
      await body()
    } finally {
      resume()
      await wide?.close()
    }

    async function body () {
      const write = (db, value) => db.exec(`INSERT INTO t VALUES (${value})`)
      const values = db => db.prepare('SELECT v FROM t ORDER BY rowid').all().map(row => row.v)

      // The first database released waits open for its snapshot, which does not complete
      const first = open('first')
      await replicator.activate({ path: first.path, url, prefix: prefixes.first, token: 1 })
      first.db.exec('CREATE TABLE t (v INTEGER)')
      write(first.db, 11)
      first.db.close()
      await replicator.release({ path: first.path })
      deepStrictEqual(replicator.releases(), { syncing: 0, awaitingSnapshot: 1, queuedSnapshots: 0 })

      // The second one is closed as soon as its last changes are uploaded: the write which follows its last sync included
      const second = open('second')
      await replicator.activate({ path: second.path, url, prefix: prefixes.second, token: 1 })
      second.db.exec('CREATE TABLE t (v INTEGER)')
      await replicator.sync({ path: second.path })
      write(second.db, 41)
      write(second.db, 42)
      second.db.close()
      await replicator.release({ path: second.path })

      // So is the third, whose snapshot was already asked for by a sync, and waits behind the one held
      const third = open('third')
      await replicator.activate({ path: third.path, url, prefix: prefixes.third, token: 1 })
      third.db.exec('CREATE TABLE t (v INTEGER)')
      write(third.db, 71)
      await replicator.sync({ path: third.path })
      write(third.db, 72)
      deepStrictEqual(await replicator.sync({ path: third.path }), { txid: '2' })
      deepStrictEqual(replicator.releases(), { syncing: 0, awaitingSnapshot: 1, queuedSnapshots: 1 })
      write(third.db, 73)
      third.db.close()
      await replicator.release({ path: third.path })

      deepStrictEqual(replicator.releases(), { syncing: 0, awaitingSnapshot: 1, queuedSnapshots: 0 })
      deepStrictEqual((await samples(registry, 'lavoratore_do_release_snapshots_deferred_total')).map(sample => sample.value), [2])
      deepStrictEqual((await samples(registry, 'lavoratore_do_releasing_databases')).map(sample => [sample.labels.state, sample.value]), [['syncing', 0], ['awaiting_snapshot', 1]])
      deepStrictEqual(await snapshots(replica, prefixes.second), [])
      deepStrictEqual(await snapshots(replica, prefixes.third), [])

      // Both restore on another Watt instance, i.e. from the replica alone, with every write
      const elsewhere = replicatorFor()
      const fresh = await mkdtemp(join(tmpdir(), 'lavoratore-replication-'))
      t.after(() => rm(fresh, { recursive: true, force: true }))

      for (const [name, expected] of [['second', [41, 42]], ['third', [71, 72, 73]]]) {
        const path = join(fresh, `${name}.sqlite`)
        const { restored } = await elsewhere.activate({ path, url, prefix: prefixes[name], token: 2 })
        strictEqual(restored, true)

        const db = new DatabaseSync(path)
        deepStrictEqual(values(db), expected)
        db.close()
        await elsewhere.release({ path })
      }

      // A database released and activated again and again, while a snapshot is held, leaves nothing behind: its
      // snapshot waits once, and not at all once the database is closed by its next activation
      const fourth = { path: join(fresh, 'fourth.sqlite'), prefix: `test/${randomUUID()}` }
      wide = replicatorFor({ maxReleaseSnapshots: 2, createTarget: holding })
      const blocker = open('blocker')
      await wide.activate({ path: blocker.path, url, prefix: `test/${randomUUID()}`, token: 1 })
      blocker.db.exec('CREATE TABLE t (v INTEGER)')
      blocker.db.close()
      await wide.release({ path: blocker.path })

      for (let token = 1; token <= 5; token++) {
        await wide.activate({ path: fourth.path, url, prefix: fourth.prefix, token })
        deepStrictEqual(wide.releases(), { syncing: 0, awaitingSnapshot: 1, queuedSnapshots: 0 })

        const db = new DatabaseSync(fourth.path)
        db.exec('PRAGMA journal_mode = WAL; PRAGMA wal_autocheckpoint = 0; CREATE TABLE IF NOT EXISTS t (v INTEGER)')
        write(db, token)
        db.close()
        await wide.release({ path: fourth.path })
        deepStrictEqual(wide.releases(), { syncing: 0, awaitingSnapshot: 2, queuedSnapshots: 1 })
      }

      // The snapshot they were closed without is taken at the release which follows their next activation
      await elsewhere.close()
      deepStrictEqual(await snapshots(replica, prefixes.second), [['1', '3']])
      deepStrictEqual(await snapshots(replica, prefixes.third), [['1', '4']])

      // The snapshot held completes, and its database is closed: the one asked for the third finds it gone
      held = null
      resume()
      await waitFor(() => replicator.releases().awaitingSnapshot === 0)
      await replicator.close()
      strictEqual((await snapshots(replica, prefixes.first)).length, 1)
      deepStrictEqual(await snapshots(replica, prefixes.third), [['1', '4']])
    }
  })

  test(`no released database waits for a snapshot with maxReleaseSnapshots 0 (${name})`, { skip }, async t => {
    const { replicator, replicatorFor, open, replica, url, prefix, folder } = await setup(t, backend, { maxReleaseSnapshots: 0 })

    const first = open('first')
    await replicator.activate({ path: first.path, url, prefix, token: 1 })
    first.db.exec('CREATE TABLE t (id INTEGER PRIMARY KEY)')
    first.db.exec('INSERT INTO t VALUES (1)')
    first.db.close()
    await replicator.release({ path: first.path })
    deepStrictEqual(replicator.releases(), { syncing: 0, awaitingSnapshot: 0, queuedSnapshots: 0 })
    await replicator.close()
    deepStrictEqual(await snapshots(replica, prefix), [])

    const restored = join(folder, 'restored.sqlite')
    strictEqual((await replicatorFor().activate({ path: restored, url, prefix, token: 2 })).restored, true)
    const db = new DatabaseSync(restored)

    try {
      strictEqual(count(db), 1)
    } finally {
      db.close()
    }
  })

  test(`the snapshot of a released database is fenced (${name})`, { skip }, async t => {
    const debug = []
    const logger = { debug: (...args) => debug.push(args), warn () {} }
    const { replicator, replicatorFor, open, replica, url, prefix } = await setup(t, backend, { logger })

    const first = open('first')
    await replicator.activate({ path: first.path, url, prefix, token: 1 })
    first.db.exec('CREATE TABLE t (id INTEGER PRIMARY KEY)')
    await replicator.sync({ path: first.path })

    // A new owner takes over after the last sync, but before the snapshot of the release
    await replicatorFor().activate({ path: join(first.path, '..', 'other.sqlite'), url, prefix, token: 2 })

    await replicator.release({ path: first.path })
    await replicator.close()

    strictEqual(debug.length, 1)
    strictEqual(debug[0][0].err.code, 'ERR_GENERATION_SUPERSEDED')

    // Postgres checks the generation before writing. S3 checks it after the upload, and keeps the snapshot, which only
    // holds transactions that the new owner restored.
    if (name === 'postgres') {
      deepStrictEqual(await snapshots(replica, prefix), [])
    }
  })

  test(`checkpoints keep the replication incremental (${name})`, { skip }, async t => {
    const { replicator, replicatorFor, open, replica, url, prefix } = await setup(t, backend)

    const first = open('first')
    await replicator.activate({ path: first.path, url, prefix, token: 1 })
    first.db.exec('CREATE TABLE t (id INTEGER PRIMARY KEY, data BLOB)')

    // Random data, so that a full copy of the database cannot be compressed into a small file
    const insert = first.db.prepare('INSERT INTO t (data) VALUES (?)')
    const write = rows => {
      first.db.exec('BEGIN')

      for (let i = 0; i < rows; i++) {
        insert.run(randomBytes(4096))
      }

      first.db.exec('COMMIT')
    }

    write(64)
    strictEqual((await replicator.sync({ path: first.path })).txid, '1')

    for (let round = 0; round < 4; round++) {
      write(4)

      // The host asks for a checkpoint token with the replication of its last commits, then checkpoints between turns
      const { txid, checkpoint } = await replicator.sync({ path: first.path, checkpoint: true })
      strictEqual(txid, String(2 + round))
      strictEqual(runCheckpoint(first.db, checkpoint, 'TRUNCATE'), true)
    }

    write(4)
    strictEqual((await replicator.sync({ path: first.path })).txid, '6')
    await replicator.release({ path: first.path })
    await replicator.close()

    // The first file holds the first rows. The following ones only hold the changes, even after the checkpoints: a
    // full copy of the database would be larger than the first file.
    const files = await replica.files(prefix, 0)
    deepStrictEqual(files.map(file => file.maxTXID.toString()), ['1', '2', '3', '4', '5', '6'])
    ok(files[0].size > 64 * 4096, `The file at TXID 1 has ${files[0].size} bytes`)

    for (const file of files.slice(1)) {
      ok(file.size < 16 * 4096, `The file at TXID ${file.maxTXID} has ${file.size} bytes`)
    }

    // The checkpoints did not change the content of the restored database
    const restored = { path: join(first.path, '..', 'restored.sqlite') }
    deepStrictEqual(await replicatorFor().activate({ path: restored.path, url, prefix, token: 2 }), { restored: true, paged: false, uri: null, txid: '6' })

    const rows = db => db.prepare('SELECT id, hex(data) AS data FROM t ORDER BY id').all()
    const expected = rows(first.db)
    strictEqual(expected.length, 64 + 5 * 4)
    deepStrictEqual(rows(open('restored').db), expected)
  })

  test(`the time syncs wait in the replication thread is measured (${name})`, { skip }, async t => {
    const registry = new client.Registry()
    const metrics = createMetrics({ client, registry })
    const { replicator, open, url, prefix } = await setup(t, backend, { metrics })

    // Registering again in the same registry reuses the metric
    createMetrics({ client, registry })

    const first = open('first')
    await replicator.activate({ path: first.path, url, prefix, token: 1 })
    first.db.exec('CREATE TABLE t (id INTEGER PRIMARY KEY)')

    // Concurrent syncs of the same database wait for each other
    await Promise.all([replicator.sync({ path: first.path }), replicator.sync({ path: first.path }), replicator.sync({ path: first.path })])

    const metric = await registry.getSingleMetric('lavoratore_do_replication_queue_seconds').get()
    const samples = Object.fromEntries(metric.values.filter(value => !value.labels.le).map(value => [value.metricName, value.value]))
    strictEqual(samples.lavoratore_do_replication_queue_seconds_count, 3)
    ok(samples.lavoratore_do_replication_queue_seconds_sum > 0)
  })

  test(`large databases are restored page by page (${name})`, { skip }, async t => {
    const registry = new client.Registry()
    const metrics = createMetrics({ client, registry })
    const holding = holdingTarget()
    const { replicator, open, url, prefix } = await setup(t, backend, { metrics, pagedRestore: { minSize: 1024 * 1024 }, createTarget: holding.createTarget })

    const first = open('first')
    await replicator.activate({ path: first.path, url, prefix, token: 1 })
    fillLarge(first.db)
    await replicator.sync({ path: first.path })
    first.db.exec('UPDATE t SET v = x\'00\' WHERE id = 1')
    strictEqual((await replicator.sync({ path: first.path })).txid, '2')
    await replicator.release({ path: first.path })

    // The new owner opens the database with the URI of the paged VFS, and queries it while it is restored. The
    // activation resolves as soon as the schema is restored, and the restore of the other pages is held until the
    // query has started and this thread has waited a little more: the query waits for pages not restored yet,
    // whatever the speed of the replica and of the machine.
    const second = { path: join(first.path, '..', 'second.sqlite') }
    const started = new Int32Array(new SharedArrayBuffer(4))
    const db = sqlWorker(t, databaseUri(second.path), started)
    await db.online

    holding.hold()
    const activation = await replicator.activate({ path: second.path, url, prefix, token: 2 })
    deepStrictEqual(activation, { restored: true, paged: true, uri: databaseUri(second.path), txid: '2' })
    const query = db.all("SELECT count(*) AS n, sum(id = 1 AND v = x'00') AS updated FROM t")
    // The worker can start the query before this thread waits for it
    ok(['ok', 'not-equal'].includes(Atomics.wait(started, 0, 0, 30000)), 'The query did not start')
    Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 200)
    holding.release()
    deepStrictEqual(await query, [{ n: 2000, updated: 1 }])
    await db.exec('INSERT INTO t (v) VALUES (x\'01\')')
    strictEqual((await replicator.sync({ path: second.path })).txid, '3')

    // Every page is restored in the background
    await waitFor(async () => (await samples(registry, 'lavoratore_do_paged_fill_seconds')).find(value => value.metricName.endsWith('_count'))?.value === 1)
    strictEqual(existsSync(join(`${second.path}-litestream`, 'paged')), false)
    deepStrictEqual(await db.all('SELECT count(*) AS n FROM t'), [{ n: 2001 }])
    await db.close()
    await replicator.release({ path: second.path })

    const restores = await samples(registry, 'lavoratore_do_restore_seconds')
    deepStrictEqual(
      restores.filter(value => value.metricName.endsWith('_count')).map(value => [value.labels.mode, value.value]),
      [['paged', 1]]
    )
    const misses = (await samples(registry, 'lavoratore_do_page_miss_seconds')).find(value => value.metricName.endsWith('_count'))
    ok(misses.value > 0)

    // Small databases are restored fully
    const third = { path: join(first.path, '..', 'third.sqlite') }
    const small = open('small')
    await replicator.activate({ path: small.path, url, prefix: `${prefix}-small`, token: 1 })
    small.db.exec('CREATE TABLE t (id INTEGER PRIMARY KEY)')
    await replicator.sync({ path: small.path })
    await replicator.release({ path: small.path })
    deepStrictEqual(await replicator.activate({ path: third.path, url, prefix: `${prefix}-small`, token: 2 }), { restored: true, paged: false, uri: null, txid: '1' })
  })

  test(`the restores are counted by the budget until they end, the ones in the background included (${name})`, { skip }, async t => {
    const holding = holdingTarget()
    const budget = new RestoreBudget({ limit: 64 * 1024 * 1024 })
    const { replicator, open, url, prefix } = await setup(t, backend, { budget, pagedRestore: { minSize: 0 }, createTarget: holding.createTarget })
    const empty = { reserved: 0, move: 0, demand: 0, unknown: 0, waiting: false }

    // Nothing to restore: the activation is counted while the replica is read, and not after
    const first = open('first')
    const pending = replicator.activate({ path: first.path, url, prefix, token: 1 })
    strictEqual(budget.stats().unknown, 1)
    strictEqual(replicator.reserve({ prefix: 'other', bytes: 1 }).refused, true)
    await pending
    deepStrictEqual(budget.stats(), empty)

    fillLarge(first.db, 6000)
    await replicator.sync({ path: first.path })
    await replicator.release({ path: first.path })

    // The restore of a move: reserved by its source, claimed by the activation, counted until its last page
    const { reservation } = replicator.reserve({ prefix, bytes: 20 * 1024 * 1024 })
    ok(reservation)
    strictEqual(budget.stats().reserved, 20 * 1024 * 1024)

    holding.hold()
    const second = { path: join(first.path, '..', 'second.sqlite') }
    strictEqual((await replicator.activate({ path: second.path, url, prefix, token: 2, reservation })).paged, true)
    deepStrictEqual({ ...budget.stats(), move: budget.stats().move > 0 }, { ...empty, move: true })
    strictEqual(replicator.reserve({ prefix: 'other', bytes: 60 * 1024 * 1024 }).refused, true)

    holding.release()
    await waitFor(() => budget.stats().move === 0)
    deepStrictEqual(budget.stats(), empty)
    await replicator.release({ path: second.path })

    // An activation whose reservation is gone restores nothing
    const third = { path: join(first.path, '..', 'third.sqlite') }
    await rejects(replicator.activate({ path: third.path, url, prefix, token: 3, reservation }), { code: kReservationExpired })
    ok(!existsSync(third.path))
    deepStrictEqual(budget.stats(), empty)

    // A restore on demand takes the size the replica tells, and is counted until its last page too
    holding.hold()
    strictEqual((await replicator.activate({ path: third.path, url, prefix, token: 3 })).paged, true)
    const { demand, unknown } = budget.stats()
    ok(demand > 1024 * 1024 && unknown === 0, `${demand} ${unknown}`)
    holding.release()
    await waitFor(() => budget.stats().demand === 0)

    // A failed activation is not counted anymore
    await rejects(replicator.activate({ path: join(first.path, '..', 'fourth.sqlite'), url, prefix, token: 1 }))
    deepStrictEqual(budget.stats(), empty)

    // An activation which fails once its restore in the background started: the restore is stopped, as nobody will
    // open the database, and is counted until it is
    await replicator.release({ path: third.path })
    const fifth = { path: join(first.path, '..', 'fifth.sqlite') }
    await mkdir(`${fifth.path}-generation`)
    holding.hold()
    await rejects(replicator.activate({ path: fifth.path, url, prefix, token: 4 }), { code: 'EISDIR' })
    await waitFor(() => budget.stats().demand === 0)
    deepStrictEqual(budget.stats(), empty)
    holding.release()
    await sleep(300)
    ok(existsSync(join(`${fifth.path}-litestream`, 'paged')), 'The restore went on after the activation failed')
  })

  test(`a database released during a paged restore is restored again by its next activation (${name})`, { skip }, async t => {
    const holding = holdingTarget()
    const { replicator, open, url, prefix } = await setup(t, backend, { pagedRestore: { minSize: 0 }, createTarget: holding.createTarget })

    const first = open('first')
    await replicator.activate({ path: first.path, url, prefix, token: 1 })
    fillLarge(first.db, 6000)
    await replicator.sync({ path: first.path })
    await replicator.release({ path: first.path })

    // The fill is held, so the database is released incomplete: the restore stops, and the next activation restores
    // it again
    holding.hold()
    const second = { path: join(first.path, '..', 'second.sqlite') }
    strictEqual((await replicator.activate({ path: second.path, url, prefix, token: 2 })).paged, true)
    await replicator.release({ path: second.path })
    ok(existsSync(join(`${second.path}-litestream`, 'paged')), 'The restore completed before the release')

    holding.release()
    const activation = await replicator.activate({ path: second.path, url, prefix, token: 3 })
    deepStrictEqual({ ...activation, uri: typeof activation.uri }, { restored: true, paged: true, uri: 'string', txid: '1' })
    const db = sqlWorker(t, activation.uri)
    deepStrictEqual(await db.all('SELECT count(*) AS n FROM t'), [{ n: 6000 }])
    await db.close()
  })

  test(`writes made while a database is restored page by page are replicated and kept (${name})`, { skip }, async t => {
    const holding = holdingTarget()
    const { replicator, replicatorFor, open, url, prefix } = await setup(t, backend, { pagedRestore: { minSize: 0 }, createTarget: holding.createTarget })

    const first = open('first')
    await replicator.activate({ path: first.path, url, prefix, token: 1 })
    fillLarge(first.db)
    await replicator.sync({ path: first.path })
    await replicator.release({ path: first.path })

    // The new owner writes, replicates and checkpoints while the pages are still missing
    holding.hold()
    const second = { path: join(first.path, '..', 'second.sqlite') }
    const db = sqlWorker(t, databaseUri(second.path))
    strictEqual((await replicator.activate({ path: second.path, url, prefix, token: 2 })).paged, true)
    await db.exec("INSERT INTO t (v) VALUES (x'01')")
    const { txid, checkpoint } = await replicator.sync({ path: second.path, checkpoint: true })
    strictEqual(txid, '2')
    strictEqual(await db.checkpoint(checkpoint), true)
    ok(existsSync(join(`${second.path}-litestream`, 'paged')), 'The pages were restored before the write')

    // The fill resumes and completes, with the write in place
    holding.release()
    await waitFor(() => !existsSync(join(`${second.path}-litestream`, 'paged')))
    deepStrictEqual(await db.all("SELECT count(*) AS n, sum(v = x'01') AS written FROM t"), [{ n: 2001, written: 1 }])
    await db.close()
    await replicator.release({ path: second.path })

    // Another owner restores the replica with the write
    const third = { path: join(first.path, '..', 'third.sqlite') }
    deepStrictEqual(await replicatorFor({ pagedRestore: { enabled: false } }).activate({ path: third.path, url, prefix, token: 3 }), { restored: true, paged: false, uri: null, txid: '2' })
    deepStrictEqual(await sqlWorker(t, third.path).all("SELECT count(*) AS n, sum(v = x'01') AS written FROM t"), [{ n: 2001, written: 1 }])
  })

  test(`the replicas of a deleted namespace are deleted once (${name})`, { skip }, async t => {
    const { replicator, replicatorFor, open, replica, url } = await setup(t, backend)
    const base = `test-${randomUUID()}`
    const deleted = `${base}/deleted/`
    const kept = `${base}/kept/`

    for (const [name, prefix] of [['a', `${deleted}a`], ['b', `${deleted}b`], ['c', `${kept}c`]]) {
      const { path, db } = open(name)
      await replicator.activate({ path, url, prefix, token: 5 })
      db.exec('CREATE TABLE t (id INTEGER PRIMARY KEY)')
      await replicator.sync({ path })
      db.close()
      await replicator.release({ path })
    }

    deepStrictEqual(await replica.replicas(base), [`${deleted}a`, `${deleted}b`, `${kept}c`])

    // The final snapshots of the released databases are taken in the background, after the release returns: one taken
    // after the deletion would write the files of its replica again, since a deletion by tag leaves no generation to
    // fence it. Closing the replicator waits for them.
    await replicator.close()

    // Several threads and Watt instances apply the migration at the same time: one of them reports the deletion
    const [applying, ...others] = [replicatorFor(), replicatorFor(), replicatorFor()]
    const results = await Promise.all([
      applying.deleteNamespace({ url, prefix: deleted, tag: 'v2' }),
      applying.deleteNamespace({ url, prefix: deleted, tag: 'v2' }),
      ...others.map(other => other.deleteNamespace({ url, prefix: deleted, tag: 'v2' }))
    ])

    const reported = results.filter(result => result !== null)
    strictEqual(reported.length, 1)

    // With S3, the other Watt instances can delete some of the replicas at the same time
    if (name === 'postgres') {
      deepStrictEqual(reported, [{ deleted: 2 }])
    }

    // The generations are deleted too
    deepStrictEqual(await replica.replicas(base), [`${kept}c`])

    // The class is created again with the same name: its new objects start from scratch, with lower lease tokens, and
    // the deletion is not applied again to them, even by a Watt instance which starts with empty storage
    const { path, db } = open('recreated')
    deepStrictEqual(await applying.activate({ path, url, prefix: `${deleted}a`, token: 1 }), { restored: false, paged: false, uri: null, txid: '0' })
    db.exec('CREATE TABLE t (id INTEGER PRIMARY KEY)')
    await applying.sync({ path })

    const late = replicatorFor()
    strictEqual(await late.deleteNamespace({ url, prefix: deleted, tag: 'v2' }), null)
    deepStrictEqual(await replica.replicas(base), [`${deleted}a`, `${kept}c`])

    // A later migration deletes it again
    deepStrictEqual(await late.deleteNamespace({ url, prefix: deleted, tag: 'v4' }), { deleted: 1 })
    deepStrictEqual(await replica.replicas(base), [`${kept}c`])
  })

  test(`a returning owner restores a copy at the position of the replica but with other contents (${name})`, { skip }, async t => {
    // The uploads of the first owner fail on demand
    let failUploads = false
    const faulty = url => {
      const target = createTarget(url)
      const createClient = target.createClient.bind(target)

      target.createClient = prefix => {
        const client = createClient(prefix)
        const writeLtxFile = client.writeLtxFile.bind(client)

        client.writeLtxFile = async (...args) => {
          if (failUploads) {
            throw new Error('The upload failed.')
          }

          return writeLtxFile(...args)
        }

        return client
      }

      return target
    }

    const { replicator, replicatorFor, open, url, prefix } = await setup(t, backend, { createTarget: faulty })

    const first = open('first')
    await replicator.activate({ path: first.path, url, prefix, token: 1 })
    first.db.exec('CREATE TABLE t (id INTEGER PRIMARY KEY, who TEXT)')
    first.db.exec("INSERT INTO t VALUES (1, 'first')")
    strictEqual((await replicator.sync({ path: first.path })).txid, '1')

    // The second transaction is built locally, but never reaches the replica
    first.db.exec("INSERT INTO t VALUES (2, 'first')")
    failUploads = true
    await rejects(replicator.sync({ path: first.path }), /The upload failed/)
    failUploads = false

    // Another owner restores the replica, and uploads a different second transaction
    const other = replicatorFor()
    const second = { path: join(first.path, '..', 'second.sqlite') }
    deepStrictEqual(await other.activate({ path: second.path, url, prefix, token: 2 }), { restored: true, paged: false, uri: null, txid: '1' })
    const reopened = open('second')
    reopened.db.exec("INSERT INTO t VALUES (2, 'second')")
    strictEqual((await other.sync({ path: second.path })).txid, '2')
    await other.release({ path: second.path })

    // The first owner comes back: its copy is at the position of the replica, with other contents
    first.db.close()
    deepStrictEqual(await replicator.activate({ path: first.path, url, prefix, token: 3 }), { restored: true, paged: false, uri: null, txid: '2' })
    strictEqual(open('first').db.prepare('SELECT who FROM t WHERE id = 2').get().who, 'second')

    // Once activated under the last generation, the copy is current again
    await replicator.release({ path: first.path })
    deepStrictEqual(await replicator.activate({ path: first.path, url, prefix, token: 4 }), { restored: false, paged: false, uri: null, txid: '2' })
  })

  test(`a token issued again after the registry lost its counters cannot reuse the generation (${name})`, { skip }, async t => {
    const { replicator, replicatorFor, open, url, prefix } = await setup(t, backend)

    const first = open('first')
    await replicator.activate({ path: first.path, url, prefix, token: 1 })
    first.db.exec('CREATE TABLE t (id INTEGER PRIMARY KEY, who TEXT)')
    first.db.exec("INSERT INTO t VALUES (1, 'first')")
    strictEqual((await replicator.sync({ path: first.path })).txid, '1')

    // The second transaction is built locally, and the owner stops before uploading it
    first.db.exec("INSERT INTO t VALUES (2, 'first')")

    // The registry lost its counters: another owner gets the token 1 again. The replica refuses it, as it refuses a
    // lower one, so that the owner raises its token past the generation
    const other = replicatorFor()
    const second = { path: join(first.path, '..', 'second.sqlite') }
    await rejects(other.activate({ path: second.path, url, prefix, token: 1 }), { code: 'ERR_GENERATION_SUPERSEDED', generation: 1n })
    deepStrictEqual(await other.activate({ path: second.path, url, prefix, token: 2 }), { restored: true, paged: false, uri: null, txid: '1' })
    const reopened = open('second')
    reopened.db.exec("INSERT INTO t VALUES (2, 'second')")
    strictEqual((await other.sync({ path: second.path })).txid, '2')
    await other.release({ path: second.path })

    // The first owner comes back with tokens issued after the reset: refused up to the generation, then restored
    first.db.close()
    await rejects(replicator.activate({ path: first.path, url, prefix, token: 1 }), { code: 'ERR_GENERATION_SUPERSEDED' })
    await rejects(replicator.activate({ path: first.path, url, prefix, token: 2 }), { code: 'ERR_GENERATION_SUPERSEDED', generation: 2n })
    deepStrictEqual(await replicator.activate({ path: first.path, url, prefix, token: 3 }), { restored: true, paged: false, uri: null, txid: '2' })
    strictEqual(open('first').db.prepare('SELECT who FROM t WHERE id = 2').get().who, 'second')
  })

  test(`a generation is registered by one owner, above the registered one (${name})`, { skip }, async t => {
    const { url, prefix } = await setup(t, backend)
    const targets = [createTarget(url), createTarget(url)]
    t.after(() => Promise.all(targets.map(target => target.close())))
    await Promise.all(targets.map(target => target.init()))

    strictEqual(await targets[0].readGeneration(prefix), null)
    strictEqual(await targets[0].claimGeneration(prefix, 1n), null)

    // Two owners given the same token, after the registry lost its counters: one registers it, the other is refused
    for (let generation = 2n; generation <= 6n; generation++) {
      const results = await Promise.allSettled(targets.map(target => target.claimGeneration(prefix, generation)))
      deepStrictEqual(results.map(result => result.status).sort(), ['fulfilled', 'rejected'])
      strictEqual(results.find(result => result.status === 'fulfilled').value, generation - 1n)
      strictEqual(results.find(result => result.status === 'rejected').reason.code, 'ERR_GENERATION_SUPERSEDED')
    }

    await rejects(targets[1].claimGeneration(prefix, 6n), { code: 'ERR_GENERATION_SUPERSEDED', generation: 6n })
    await rejects(targets[1].claimGeneration(prefix, 3n), { code: 'ERR_GENERATION_SUPERSEDED', generation: 6n })
    strictEqual(await targets[1].readGeneration(prefix), 6n)
  })
}

const postgresBackend = backends.find(backend => backend.name === 'postgres')

test('a claimed generation is read under the lock of its row (postgres)', { skip: postgresBackend.skip }, async t => {
  const { url, prefix } = await setup(t, postgresBackend)
  const targets = [createTarget(url), createTarget(url)]
  t.after(() => Promise.all(targets.map(target => target.close())))
  await Promise.all(targets.map(target => target.init()))
  strictEqual(await targets[0].claimGeneration(prefix, 1n), null)

  // The row is locked while two owners claim different generations: they wait, then run one after the other
  const { connection, schema, tablePrefix } = parseReplicaUrl(url)
  const sql = postgres(connection, { onnotice () {} })
  t.after(() => sql.end({ timeout: 1 }))
  const table = sql(`${schema}.${tablePrefix}_generations`)
  let claims

  await sql.begin(async tx => {
    strictEqual((await tx`SELECT generation FROM ${table} WHERE prefix = ${prefix} FOR UPDATE`).length, 1)
    claims = Promise.allSettled([targets[0].claimGeneration(prefix, 2n), targets[1].claimGeneration(prefix, 3n)])
    await sleep(500)
  })

  const [second, third] = await claims
  strictEqual(third.status, 'fulfilled')

  if (second.status === 'fulfilled') {
    // 2 then 3: each claim read the generation it replaced
    strictEqual(second.value, 1n)
    strictEqual(third.value, 2n)
  } else {
    // 3 then 2: the refused claim reports the generation registered
    strictEqual(third.value, 1n)
    strictEqual(second.reason.code, 'ERR_GENERATION_SUPERSEDED')
    strictEqual(second.reason.generation, 3n)
  }

  strictEqual(await targets[0].readGeneration(prefix), 3n)
})
