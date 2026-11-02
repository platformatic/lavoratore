import { deepStrictEqual, rejects, strictEqual } from 'node:assert'
import { randomUUID } from 'node:crypto'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { test } from 'node:test'
import postgres from 'postgres'
import { Replicator } from '../index.js'

const url = process.env.PLT_TESTS_POSTGRES_URL
const skip = url ? false : 'PLT_TESTS_POSTGRES_URL is not set'

async function setup (t, options) {
  const folder = await mkdtemp(join(tmpdir(), 'lavoratore-replication-'))
  const replicator = new Replicator({ ...options })
  const connections = []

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

  return { replicator, open, prefix: `test/${randomUUID()}` }
}

function count (db) {
  return db.prepare('SELECT count(*) AS n FROM t').get().n
}

test('databases are restored by their new owner, which keeps replicating them', { skip }, async t => {
  const { replicator, open, prefix } = await setup(t)

  const first = open('first')
  deepStrictEqual(await replicator.activate({ path: first.path, url, prefix, token: 1 }), { restored: false, txid: '0' })

  first.db.exec('CREATE TABLE t (id INTEGER PRIMARY KEY)')
  first.db.exec('INSERT INTO t VALUES (1)')
  strictEqual((await replicator.sync({ path: first.path })).txid, '1')
  first.db.exec('INSERT INTO t VALUES (2)')
  strictEqual((await replicator.sync({ path: first.path })).txid, '2')

  // The new owner has no local copy
  const second = { path: join(first.path, '..', 'second.sqlite') }
  deepStrictEqual(await replicator.activate({ path: second.path, url, prefix, token: 2 }), { restored: true, txid: '2' })

  const reopened = open('second')
  strictEqual(count(reopened.db), 2)
  reopened.db.exec('INSERT INTO t VALUES (3)')
  strictEqual((await replicator.sync({ path: second.path })).txid, '3')
  await replicator.release({ path: second.path })

  // A third owner sees the writes of the second one
  const third = { path: join(first.path, '..', 'third.sqlite') }
  deepStrictEqual(await replicator.activate({ path: third.path, url, prefix, token: 3 }), { restored: true, txid: '3' })
  strictEqual(count(open('third').db), 3)
})

test('uploads of a former owner are rejected', { skip }, async t => {
  const { replicator, open, prefix } = await setup(t)

  const first = open('first')
  await replicator.activate({ path: first.path, url, prefix, token: 1 })
  first.db.exec('CREATE TABLE t (id INTEGER PRIMARY KEY)')
  await replicator.sync({ path: first.path })

  const second = { path: join(first.path, '..', 'second.sqlite') }
  await replicator.activate({ path: second.path, url, prefix, token: 2 })

  first.db.exec('INSERT INTO t VALUES (1)')
  await rejects(replicator.sync({ path: first.path }), { code: 'ERR_GENERATION_SUPERSEDED' })

  // A former owner cannot take the object back either
  const late = { path: join(first.path, '..', 'late.sqlite') }
  await rejects(replicator.activate({ path: late.path, url, prefix, token: 1 }), { code: 'ERR_GENERATION_SUPERSEDED' })
})

test('a current local copy is used as is, a stale one is restored', { skip }, async t => {
  const { replicator, open, prefix } = await setup(t)

  const local = open('local')
  await replicator.activate({ path: local.path, url, prefix, token: 1 })
  local.db.exec('CREATE TABLE t (id INTEGER PRIMARY KEY)')
  local.db.exec('INSERT INTO t VALUES (1)')
  await replicator.sync({ path: local.path })
  local.db.close()
  await replicator.release({ path: local.path })

  // The object comes back to the same host
  deepStrictEqual(await replicator.activate({ path: local.path, url, prefix, token: 2 }), { restored: false, txid: '1' })
  await replicator.release({ path: local.path })

  // Another host owned the object in the meantime
  const other = { path: join(local.path, '..', 'other.sqlite') }
  await replicator.activate({ path: other.path, url, prefix, token: 3 })
  const reopened = open('other')
  reopened.db.exec('INSERT INTO t VALUES (2)')
  await replicator.sync({ path: other.path })
  await replicator.release({ path: other.path })

  deepStrictEqual(await replicator.activate({ path: local.path, url, prefix, token: 4 }), { restored: true, txid: '2' })
  strictEqual(count(open('local').db), 2)
})

test('databases are snapshotted', { skip }, async t => {
  const { replicator, open, prefix } = await setup(t, { snapshotTxids: 3 })

  const first = open('first')
  await replicator.activate({ path: first.path, url, prefix, token: 1 })
  first.db.exec('CREATE TABLE t (id INTEGER PRIMARY KEY)')

  for (let i = 0; i < 6; i++) {
    first.db.exec(`INSERT INTO t VALUES (${i})`)
    await replicator.sync({ path: first.path })
  }

  await replicator.release({ path: first.path })

  // A snapshot was taken at TXID 3, and another one at TXID 6 replaced it
  const sql = postgres(url, { onnotice () {} })
  t.after(() => sql.end({ timeout: 1 }))
  const files = await sql`SELECT level, min_txid, max_txid FROM plt_ltx_files WHERE prefix = ${prefix} ORDER BY level, max_txid`
  deepStrictEqual(
    files.filter(file => file.level === 9).map(file => [file.min_txid, file.max_txid]),
    [['1', '6']]
  )

  const second = { path: join(first.path, '..', 'second.sqlite') }
  deepStrictEqual(await replicator.activate({ path: second.path, url, prefix, token: 2 }), { restored: true, txid: '6' })
  strictEqual(count(open('second').db), 6)
})
