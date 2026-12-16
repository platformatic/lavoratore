import { deepStrictEqual, ok, strictEqual } from 'node:assert'
import { randomUUID } from 'node:crypto'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { test } from 'node:test'
import { PgReplicaClient } from '@platformatic/sqlite-js-stream-pg'
import { Replicator } from '../index.js'
import { noopMetrics } from '../lib/metrics.js'
import { createTarget, findStored } from '../lib/targets.js'
import { backends, ensureBucket } from './backends.js'

async function setup (t, backend, options = {}) {
  const folder = await mkdtemp(join(tmpdir(), 'lavoratore-batch-'))
  const url = backend.url
  const run = randomUUID()
  const connections = []
  const replicators = []
  // The files of each upload, as the metrics get them
  const batches = []

  // No other test of this file needs the bucket to be there
  if (backend.name === 's3') {
    await ensureBucket(url)
  }

  t.after(async () => {
    for (const connection of connections) {
      if (connection.isOpen) {
        connection.close()
      }
    }

    await Promise.all(replicators.map(replicator => replicator.close().catch(() => {})))
    await rm(folder, { recursive: true, force: true })
  })

  function replicatorFor (extra = {}) {
    const replicator = new Replicator({ metrics: { ...noopMetrics, uploaded: files => batches.push(files) }, ...options, ...extra })
    replicators.push(replicator)
    return replicator
  }

  function open (name) {
    const path = join(folder, `${name}.sqlite`)
    const db = new DatabaseSync(path)
    db.exec('PRAGMA journal_mode = WAL; PRAGMA wal_autocheckpoint = 0')
    connections.push(db)
    return { path, db }
  }

  // Objects which each wrote once, and whose first sync is done: their next ones are small files
  async function objects (replicator, count) {
    const list = []

    for (let i = 0; i < count; i++) {
      const { path, db } = open(`object-${i}`)
      const prefix = `batch/${run}/${i}`
      await replicator.activate({ path, url, prefix, token: 1 })
      db.exec('CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)')
      db.exec(`INSERT INTO t (v) VALUES ('first of ${i}')`)
      await replicator.sync({ path })
      list.push({ path, db, prefix, index: i })
    }

    batches.length = 0
    return list
  }

  async function restored (prefix, token = 2) {
    const { path } = open(`restored-${randomUUID()}`)
    await replicatorFor().activate({ path, url, prefix, token })
    const db = new DatabaseSync(path, { readOnly: true })
    connections.push(db)
    return db.prepare('SELECT v FROM t ORDER BY id').all().map(row => row.v)
  }

  return { replicatorFor, objects, restored, batches, url }
}

for (const backend of backends) {
  if (backend.name !== 'postgres') {
    continue
  }

  // The connections are closed: a request would fail
  test('a client of a Postgres target which was initialized asks nothing to be initialized itself', { skip: backend.skip }, async t => {
    const url = await backend.isolate(t, backend.url, randomUUID())
    const target = createTarget(url)
    await target.init()

    const client = target.createClient('app/ns/id', { generation: 1 })
    await target.close()
    await client.init()
  })
}

for (const backend of backends) {
  const { name } = backend

  test(`a file which was written is found by its bytes, whatever the size of what is stored (${name})`, { skip: backend.skip }, async t => {
    const { replicatorFor, objects, url } = await setup(t, backend)
    const replicator = replicatorFor()
    const [{ path, db, prefix, index }] = await objects(replicator, 1)

    // A small write: S3 stores its file compressed, and lists the size of what it stores
    db.exec(`INSERT INTO t (v) VALUES ('second of ${index}')`)
    const { txid } = await replicator.sync({ path })

    const target = createTarget(url)
    t.after(() => target.close())
    await target.init()
    const client = target.createClient(prefix)
    const options = { level: 0, minTXID: BigInt(txid), maxTXID: BigInt(txid) }
    const chunks = []

    for await (const chunk of await client.openLtxFile({ ...options, offset: 0, size: 0 })) {
      chunks.push(chunk)
    }

    const file = Buffer.concat(chunks)
    const found = await findStored(client, options, file)
    strictEqual(found.maxTXID, options.maxTXID)

    if (name === 's3') {
      ok(found.size < file.byteLength, `${found.size} of ${file.byteLength} bytes`)
    } else {
      strictEqual(found.size, file.byteLength)
    }

    const other = Buffer.from(file)
    other[other.length - 1] ^= 0xff
    strictEqual(await findStored(client, options, other), null)
    // What is stored is never larger than the file: a shorter file is another one, and is not read to find out
    strictEqual(await findStored(client, options, file.subarray(0, found.size - 1)), null)
  })
}

for (const backend of backends) {
  const { name } = backend
  const skip = backend.skip || (createTarget(backend.url).supportsBatches ? false : 'the replica client of this backend does not write several files at once')

  test(`the files of many objects which wait for their upload are written together, and every object keeps its own (${name})`, { skip }, async t => {
    const { replicatorFor, objects, restored, batches } = await setup(t, backend)
    const replicator = replicatorFor()
    const list = await objects(replicator, 40)

    await Promise.all(list.map(({ path, db, index }) => {
      db.exec(`INSERT INTO t (v) VALUES ('second of ${index}')`)
      return replicator.sync({ path })
    }))

    // Forty files in far fewer uploads: the first ones went as they came, the others in batches
    strictEqual(batches.reduce((total, files) => total + files, 0), 40)
    ok(batches.length < 20, `${batches.length} uploads`)
    ok(Math.max(...batches) > 1)

    for (const { prefix, index } of [list[0], list[17], list[39]]) {
      deepStrictEqual(await restored(prefix), [`first of ${index}`, `second of ${index}`])
    }
  })

  test(`in a batch, only the file of an object which was taken over is refused (${name})`, { skip }, async t => {
    const { replicatorFor, objects, restored } = await setup(t, backend)
    const replicator = replicatorFor()
    const list = await objects(replicator, 24)
    const taken = list[20]

    // Another member takes one object over, and restores it
    deepStrictEqual(await restored(taken.prefix), [`first of ${taken.index}`])

    const results = await Promise.allSettled(list.map(({ path, db, index }) => {
      db.exec(`INSERT INTO t (v) VALUES ('second of ${index}')`)
      return replicator.sync({ path })
    }))

    for (let i = 0; i < results.length; i++) {
      if (list[i] === taken) {
        strictEqual(results[i].status, 'rejected')
        strictEqual(results[i].reason.code, 'ERR_GENERATION_SUPERSEDED')
      } else {
        strictEqual(results[i].status, 'fulfilled', `${i}: ${results[i].reason?.message}`)
      }
    }

    deepStrictEqual(await restored(list[21].prefix), [`first of ${list[21].index}`, `second of ${list[21].index}`])
    deepStrictEqual(await restored(taken.prefix, 3), [`first of ${taken.index}`])
  })

  test(`a batch whose commit is done and whose answer is lost fails no write (${name})`, { skip }, async t => {
    const { replicatorFor, objects, restored } = await setup(t, backend)
    const replicator = replicatorFor()
    const list = await objects(replicator, 24)

    // The batches are written, then fail as a connection lost after the commit does, with nothing to look with
    const writeLtxFiles = PgReplicaClient.writeLtxFiles
    let lost = 0
    t.after(() => { PgReplicaClient.writeLtxFiles = writeLtxFiles })
    PgReplicaClient.writeLtxFiles = async files => {
      await writeLtxFiles.call(PgReplicaClient, files)
      lost++
      const error = new Error('the connection was lost')
      error.outcome = 'unknown'
      throw error
    }

    await Promise.all(list.map(({ path, db, index }) => {
      db.exec(`INSERT INTO t (v) VALUES ('second of ${index}')`)
      return replicator.sync({ path })
    }))

    ok(lost > 0, 'no batch was written')
    PgReplicaClient.writeLtxFiles = writeLtxFiles

    // The objects go on, from where the batch left them
    await Promise.all(list.map(({ path, db, index }) => {
      db.exec(`INSERT INTO t (v) VALUES ('third of ${index}')`)
      return replicator.sync({ path })
    }))

    for (const { prefix, index } of [list[0], list[23]]) {
      deepStrictEqual(await restored(prefix), [`first of ${index}`, `second of ${index}`, `third of ${index}`])
    }
  })

  test(`a file written by itself whose answer is lost fails no write, and other bytes under its name are not it (${name})`, { skip }, async t => {
    const { replicatorFor, objects, restored, url } = await setup(t, backend)

    // The file is written, then the write fails as a connection lost after the commit does
    const writeLtxFile = PgReplicaClient.prototype.writeLtxFile
    let lose = false
    let lost = 0
    t.after(() => { PgReplicaClient.prototype.writeLtxFile = writeLtxFile })
    PgReplicaClient.prototype.writeLtxFile = async function (options, body) {
      const info = await writeLtxFile.call(this, options, body)

      if (lose && options.level === 0 && lost === 0) {
        lost++
        throw new Error('the connection was lost')
      }

      return info
    }

    const replicator = replicatorFor()
    const [{ path, db, prefix, index }] = await objects(replicator, 1)
    lose = true

    db.exec(`INSERT INTO t (v) VALUES ('second of ${index}')`)
    await replicator.sync({ path })
    strictEqual(lost, 1)

    db.exec(`INSERT INTO t (v) VALUES ('third of ${index}')`)
    const { txid } = await replicator.sync({ path })
    deepStrictEqual(await restored(prefix), [`first of ${index}`, `second of ${index}`, `third of ${index}`])

    // A file is found by its bytes: the same size under the same transactions is not enough
    const target = createTarget(url)
    t.after(() => target.close())
    await target.init()
    const client = target.createClient(prefix)
    const options = { level: 0, minTXID: BigInt(txid), maxTXID: BigInt(txid) }
    const chunks = []

    for await (const chunk of await client.openLtxFile({ ...options, offset: 0, size: 0 })) {
      chunks.push(chunk)
    }

    const file = Buffer.concat(chunks)
    // The size is the one of what is stored, which is less than the file when S3 holds it compressed
    const found = await findStored(client, options, file)
    strictEqual(found.maxTXID, options.maxTXID)
    ok(found.size > 0 && found.size <= file.byteLength)
    const other = Buffer.from(file)
    other[other.length - 1] ^= 0xff
    strictEqual(await findStored(client, options, other), null)
    strictEqual(await findStored(client, { ...options, minTXID: options.minTXID + 1n, maxTXID: options.maxTXID + 1n }, file), null)
  })

  test(`after a batch which wrote nothing, a file written by itself whose answer is lost fails no write (${name})`, { skip }, async t => {
    const { replicatorFor, objects, restored } = await setup(t, backend)

    // The batches fail with nothing written, then each file is written by itself and the first answers are lost
    const writeLtxFiles = PgReplicaClient.writeLtxFiles
    const writeLtxFile = PgReplicaClient.prototype.writeLtxFile
    let rolledBack = 0
    let lose = 0
    let lost = 0
    t.after(() => {
      PgReplicaClient.writeLtxFiles = writeLtxFiles
      PgReplicaClient.prototype.writeLtxFile = writeLtxFile
    })
    PgReplicaClient.writeLtxFiles = async () => {
      rolledBack++
      const error = new Error('a statement failed')
      error.outcome = 'rolled-back'
      throw error
    }
    PgReplicaClient.prototype.writeLtxFile = async function (options, body) {
      const info = await writeLtxFile.call(this, options, body)

      if (options.level === 0 && lose > 0) {
        lose--
        lost++
        throw new Error('the connection was lost')
      }

      return info
    }

    const replicator = replicatorFor()
    const list = await objects(replicator, 24)
    lose = 24

    await Promise.all(list.map(({ path, db, index }) => {
      db.exec(`INSERT INTO t (v) VALUES ('second of ${index}')`)
      return replicator.sync({ path })
    }))

    ok(rolledBack > 0, 'no batch was written')
    strictEqual(lost, 24)

    for (const { prefix, index } of [list[0], list[23]]) {
      deepStrictEqual(await restored(prefix), [`first of ${index}`, `second of ${index}`])
    }
  })

  test(`a large file is uploaded by itself, among the batches of the small ones (${name})`, { skip }, async t => {
    const { replicatorFor, objects, restored, batches } = await setup(t, backend)
    const replicator = replicatorFor()
    const list = await objects(replicator, 16)
    const large = list[3]

    await Promise.all(list.map(({ path, db, index }) => {
      // Half a megabyte which does not compress, above what a batch takes
      db.exec(list[index] === large ? 'INSERT INTO t (v) VALUES (hex(randomblob(262144)))' : `INSERT INTO t (v) VALUES ('second of ${index}')`)
      return replicator.sync({ path })
    }))

    // The large one went around the queue of the batches
    strictEqual(batches.reduce((total, files) => total + files, 0), 15)
    const values = await restored(large.prefix)
    deepStrictEqual([values[0], values[1].length], [`first of ${large.index}`, 524288])
    deepStrictEqual(await restored(list[4].prefix), [`first of ${list[4].index}`, `second of ${list[4].index}`])
  })

  test(`without batches every file is uploaded by itself (${name})`, { skip }, async t => {
    const { replicatorFor, objects, restored, batches } = await setup(t, backend, { batchUploads: false })
    const replicator = replicatorFor()
    const list = await objects(replicator, 12)

    await Promise.all(list.map(({ path, db, index }) => {
      db.exec(`INSERT INTO t (v) VALUES ('second of ${index}')`)
      return replicator.sync({ path })
    }))

    deepStrictEqual(batches, [])
    deepStrictEqual(await restored(list[5].prefix), [`first of ${list[5].index}`, `second of ${list[5].index}`])
  })
}
