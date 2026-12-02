import { deepStrictEqual, ok, strictEqual, throws } from 'node:assert'
import { closeSync, openSync, statSync, writeSync } from 'node:fs'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { test } from 'node:test'
import { ObjectStorage } from '../lib/durable/storage.js'
import { reservedTableError, transactionStatementError } from '../lib/durable/sql.js'

const tick = () => new Promise(resolve => setImmediate(resolve))

async function createStorage (t, options = {}) {
  const dir = options.dir ?? (await mkdtemp(join(tmpdir(), 'lavoratore-storage-')))
  const events = { locks: 0, alarms: [], fatal: [] }

  const storage = new ObjectStorage({
    path: join(dir, 'object.sqlite'),
    token: 1,
    objectKey: 'app/ns/id',
    ...options,
    hooks: {
      lock: () => events.locks++,
      unlock: () => events.locks--,
      onAlarmChange: time => events.alarms.push(time),
      onFatal: err => events.fatal.push(err),
      ...options.hooks
    }
  })

  if (!options.dir) {
    t.after(async () => {
      try {
        storage.close()
      } catch {}

      await rm(dir, { recursive: true, force: true, maxRetries: 10 })
    })
  }

  return { storage, events, dir }
}

test('only replicated storage can use SQLite synchronous NORMAL', async t => {
  for (const [options, expected] of [
    [{}, 2],
    [{ synchronous: 'NORMAL' }, 2],
    [{ replicated: true, synchronous: 'FULL' }, 2],
    [{ replicated: true, synchronous: 'NORMAL' }, 1]
  ]) {
    const { storage } = await createStorage(t, options)
    strictEqual(storage.sql.exec('SELECT synchronous FROM pragma_synchronous').one().synchronous, expected)
  }
})

test('sql.exec returns cursors', async t => {
  const { storage } = await createStorage(t)
  const { sql } = storage

  sql.exec(`
    CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT, data BLOB); -- a comment; with a semicolon
    INSERT INTO items (name) VALUES ('semi;colon');
  `)

  const insert = sql.exec('INSERT INTO items (name, data) VALUES (?, ?)', 'blob', new Uint8Array([1, 2, 3]).buffer)
  strictEqual(insert.rowsWritten, 1)
  deepStrictEqual(insert.toArray(), [])

  const cursor = sql.exec('SELECT id, name FROM items ORDER BY id')
  deepStrictEqual(cursor.columnNames, ['id', 'name'])
  deepStrictEqual(cursor.toArray(), [
    { id: 1, name: 'semi;colon' },
    { id: 2, name: 'blob' }
  ])
  strictEqual(cursor.rowsRead, 2)

  const { data } = sql.exec('SELECT data FROM items WHERE id = 2').one()
  ok(data instanceof ArrayBuffer)
  deepStrictEqual([...new Uint8Array(data)], [1, 2, 3])

  deepStrictEqual([...sql.exec('SELECT name, name FROM items WHERE id = 1').raw()], [['semi;colon', 'semi;colon']])
  deepStrictEqual([...sql.exec('SELECT name FROM items ORDER BY id')], [{ name: 'semi;colon' }, { name: 'blob' }])

  throws(() => sql.exec('SELECT * FROM items WHERE id = 3').one(), /got no results/)
  throws(() => sql.exec('SELECT * FROM items').one(), /got multiple results/)

  strictEqual(sql.exec('UPDATE items SET name = ? RETURNING id', 'renamed').rowsWritten, 2)
  ok(sql.databaseSize > 0)
})

test('sql.exec rejects transaction statements and reserved tables', async t => {
  const { storage } = await createStorage(t)

  throws(() => storage.sql.exec('BEGIN TRANSACTION'), { message: transactionStatementError })
  throws(() => storage.sql.exec('SAVEPOINT a'), { message: transactionStatementError })
  throws(() => storage.sql.exec('SELECT * FROM _cf_KV'), { message: reservedTableError })
  throws(() => storage.sql.exec('DROP TABLE "_plt_meta"'), { message: reservedTableError })

  // Reserved names in string literals are allowed
  deepStrictEqual(storage.sql.exec("SELECT '_cf_KV' AS name").one(), { name: '_cf_KV' })
})

test('sql is disabled for key-value backed classes', async t => {
  const { storage } = await createStorage(t, { sql: false })

  throws(() => storage.sql, /SQL is not enabled/)
  storage.kv.put('key', 'value')
  strictEqual(storage.kv.get('key'), 'value')
})

test('the key-value APIs share the same data', async t => {
  const { storage } = await createStorage(t)

  storage.kv.put('a', { nested: [1, 2] })
  await storage.put({ b: 2, c: new Map([['x', 1]]), d: 4 })

  deepStrictEqual(await storage.get('a'), { nested: [1, 2] })
  deepStrictEqual(storage.kv.get('c'), new Map([['x', 1]]))
  deepStrictEqual(await storage.get(['a', 'missing', 'd']), new Map([['a', { nested: [1, 2] }], ['d', 4]]))
  strictEqual(storage.kv.get('missing'), undefined)

  deepStrictEqual([...(await storage.list()).keys()], ['a', 'b', 'c', 'd'])
  deepStrictEqual([...(await storage.list({ start: 'b', end: 'd' })).keys()], ['b', 'c'])
  deepStrictEqual([...(await storage.list({ startAfter: 'b' })).keys()], ['c', 'd'])
  deepStrictEqual([...(await storage.list({ reverse: true, limit: 2 })).keys()], ['d', 'c'])
  deepStrictEqual(storage.kv.list({ prefix: 'a' }), [['a', { nested: [1, 2] }]])
  await rejects(storage.list({ start: 'a', startAfter: 'a' }), TypeError)

  strictEqual(await storage.delete('a'), true)
  strictEqual(storage.kv.delete('a'), false)
  strictEqual(await storage.delete(['b', 'c', 'missing']), 2)

  throws(() => storage.kv.put(1, 'value'), TypeError)
  throws(() => storage.kv.put('x'.repeat(3000), 'value'), RangeError)
  throws(() => storage.kv.put('big', 'x'.repeat(3 * 1024 * 1024)), RangeError)
})

async function rejects (promise, error) {
  try {
    await promise
  } catch (err) {
    ok(err instanceof error)
    return
  }

  throw new Error('Expected a rejection')
}

test('deleteAll removes keys and tables but keeps the alarm', async t => {
  const { storage } = await createStorage(t)

  storage.sql.exec('CREATE TABLE parent (id INTEGER PRIMARY KEY); CREATE TABLE child (parent INTEGER REFERENCES parent(id))')
  storage.sql.exec('CREATE VIEW children AS SELECT * FROM child')
  storage.kv.put('key', 'value')
  await storage.setAlarm(Date.now() + 10000)
  await storage.deleteAll()

  deepStrictEqual(storage.sql.exec("SELECT name FROM sqlite_master WHERE name NOT LIKE '\\_%' ESCAPE '\\'").toArray(), [])
  strictEqual(storage.kv.get('key'), undefined)
  ok((await storage.getAlarm()) > Date.now())
})

test('writes in the same turn are coalesced and keep the input gate closed until committed', async t => {
  const { storage, events } = await createStorage(t)

  storage.kv.put('a', 1)
  storage.kv.put('b', 2)
  strictEqual(events.locks, 1)

  await null
  strictEqual(events.locks, 0)

  // The asynchronous API keeps the gate closed until the code awaiting the result has run
  const promise = storage.get('a')
  strictEqual(events.locks, 1)
  strictEqual(await promise, 1)
  await tick()
  strictEqual(events.locks, 0)
})

test('transactionSync and transaction roll back', async t => {
  const { storage, events } = await createStorage(t)

  storage.kv.put('value', 1)
  await null

  throws(() =>
    storage.transactionSync(() => {
      storage.kv.put('value', 2)
      throw new Error('failure')
    }), /failure/
  )
  strictEqual(storage.kv.get('value'), 1)

  strictEqual(storage.transactionSync(() => storage.kv.put('value', 3) ?? 'result'), 'result')
  strictEqual(storage.kv.get('value'), 3)

  await storage.transaction(async txn => {
    await txn.put('value', 4)
    // The implicit commit does not happen while the transaction is in progress
    await tick()
    strictEqual(events.locks > 0, true)
    txn.rollback()
  })
  strictEqual(storage.kv.get('value'), 3)

  await rejects(
    storage.transaction(async txn => {
      await txn.put('value', 5)
      throw new TypeError('failure')
    }),
    TypeError
  )
  strictEqual(storage.kv.get('value'), 3)

  strictEqual(await storage.transaction(txn => txn.put('value', 6).then(() => 'done')), 'done')
  strictEqual(storage.kv.get('value'), 6)
  await tick()
  strictEqual(events.locks, 0)
})

test('alarms are stored and reported after commit', async t => {
  const { storage, events } = await createStorage(t)
  const time = Date.now() + 1000

  await storage.setAlarm(new Date(time))
  strictEqual(await storage.getAlarm(), time)
  deepStrictEqual(events.alarms, [time])

  await storage.deleteAlarm()
  strictEqual(await storage.getAlarm(), null)
  deepStrictEqual(events.alarms, [time, null])

  await rejects(storage.setAlarm('soon'), TypeError)

  const { storage: noHandler } = await createStorage(t, { hooks: { hasAlarmHandler: () => false } })
  await rejects(noHandler.setAlarm(time), Error)
})

test('the fencing token prevents writes from a previous owner', async t => {
  const { storage: previous, events, dir } = await createStorage(t)
  t.after(() => rm(dir, { recursive: true, force: true, maxRetries: 10 }))

  previous.kv.put('owner', 'previous')
  await null

  // A new owner takes over the same database with a higher token
  const { storage: current } = await createStorage(t, { dir, token: 2 })
  current.kv.put('owner', 'current')
  await null

  throws(() => previous.kv.put('owner', 'stale'), { code: 'PLT_LAVORATORE_DO_OWNERSHIP_LOST' })
  strictEqual(events.fatal.length, 1)
  strictEqual(current.kv.get('owner'), 'current')

  // Every further operation fails
  throws(() => previous.sql.exec('SELECT 1'), { code: 'PLT_LAVORATORE_DO_OWNERSHIP_LOST' })

  // A stale owner cannot even open the database
  throws(() => new ObjectStorage({ path: join(dir, 'object.sqlite'), token: 1, objectKey: 'app/ns/id' }), {
    code: 'PLT_LAVORATORE_DO_OWNERSHIP_LOST'
  })

  previous.close()
  current.close()
})

test('the size of the database as of its last commit is read again only after a commit', async t => {
  const { storage } = await createStorage(t)
  const empty = storage.committedDatabaseSize
  strictEqual(empty, storage.databaseSize)

  // Not committed yet: the database grew, and the size as of the last commit did not
  storage.kv.put('value', 'x'.repeat(200000))
  ok(storage.databaseSize > empty)
  strictEqual(storage.committedDatabaseSize, empty)

  await null
  strictEqual(storage.committedDatabaseSize, storage.databaseSize)
  ok(storage.committedDatabaseSize > empty)
})

test('abort discards pending writes and rejects further operations', async t => {
  const { storage, dir } = await createStorage(t)

  storage.kv.put('value', 1)
  await null

  storage.kv.put('value', 2)
  storage.abort(new Error('reset'))

  throws(() => storage.kv.get('value'), /reset/)
  throws(() => storage.kv.put('value', 3), /reset/)
  storage.close()

  const { storage: reopened } = await createStorage(t, { dir, token: 2 })
  strictEqual(reopened.kv.get('value'), 1)
  reopened.close()
})

test('a fatal read inside transactionSync fails with the error of the read', async t => {
  const { storage, dir } = await createStorage(t)
  const path = join(dir, 'object.sqlite')

  storage.kv.put('big', Buffer.alloc(100 * 1024, 7))
  await tick()
  storage.close()

  // The pages of the value are corrupted on disk, once they are in the main file: reading it fails with SQLITE_CORRUPT,
  // which is fatal, like the I/O error of a page which cannot be read in time
  const db = new DatabaseSync(path)
  db.exec('PRAGMA wal_checkpoint(TRUNCATE)')
  db.close()
  const { size } = statSync(path)
  const fd = openSync(path, 'r+')
  writeSync(fd, Buffer.alloc(size - 8 * 4096), 0, size - 8 * 4096, 8 * 4096)
  closeSync(fd)

  // The instance aborts the storage when it fails, which rolls back the whole transaction, savepoint included
  const fatal = []
  let reopened = null
  reopened = await createStorage(t, { dir, token: 2, hooks: { onFatal: err => { fatal.push(err); reopened.storage.abort(err) } } })

  throws(() => reopened.storage.transactionSync(() => reopened.storage.kv.get('big')), err => err.errcode === 11)
  strictEqual(fatal.length, 1)
  strictEqual(fatal[0].errcode, 11)
  throws(() => reopened.storage.kv.get('big'), fatal[0])
  reopened.storage.close()
})
