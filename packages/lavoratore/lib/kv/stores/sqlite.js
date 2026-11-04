import { createHash } from 'node:crypto'
import { mkdirSync } from 'node:fs'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { prefixUpperBound, toBuffer, toEntry, toListedKey } from '../store.js'

const sweepBatch = 1000

// A store on SQLite, for a single Watt instance. Each namespace is a database in the folder, opened by every thread
// using it: reads run in parallel, and writes are serialized by SQLite. Writes are announced to the other threads of
// the process with a BroadcastChannel, so that their caches drop the keys.
export class SqliteKVStore {
  #path
  #databases
  #channel
  #listeners

  constructor ({ path }) {
    this.#path = path
    this.#databases = new Map()
    this.#listeners = new Set()

    mkdirSync(path, { recursive: true })

    this.#channel = new BroadcastChannel(`plt.lavoratore.kv:${path}`)
    this.#channel.unref()
    this.#channel.onmessage = ({ data: [ns, key] }) => this.#notify(ns, key)
  }

  async getMany (ns, keys) {
    const { get } = this.#open(ns)
    const now = Date.now() / 1000

    return keys.map(key => {
      const row = get.get(key)
      return row && (row.expiration === null || row.expiration > now) ? toEntry(row, row.value) : null
    })
  }

  async put (ns, key, value, expiration, metadata) {
    this.#open(ns).put.run(key, toBuffer(value), expiration ?? null, metadata ?? null)
    this.#announce(ns, key)
  }

  async putMany (ns, entries) {
    const { db, put } = this.#open(ns)

    db.exec('BEGIN IMMEDIATE')

    try {
      for (const { key, value, expiration, metadata } of entries) {
        put.run(key, toBuffer(value), expiration ?? null, metadata ?? null)
      }

      db.exec('COMMIT')
    } catch (err) {
      db.exec('ROLLBACK')
      throw err
    }

    for (const { key } of entries) {
      this.#announce(ns, key)
    }
  }

  async delete (ns, key) {
    this.#open(ns).remove.run(key)
    this.#announce(ns, key)
  }

  // A single range scan on the primary key. SQLite compares TEXT with memcmp, i.e. in UTF-8 byte order.
  async list (ns, prefix, after, limit, values = false) {
    const { db } = this.#open(ns)
    const conditions = ['(expiration IS NULL OR expiration > ?)']
    const bindings = [Date.now() / 1000]

    if (prefix) {
      const upper = prefixUpperBound(prefix)
      conditions.push('key >= ?')
      bindings.push(prefix)

      if (upper !== null) {
        conditions.push('key < ?')
        bindings.push(upper)
      }
    }

    if (after) {
      conditions.push('key > ?')
      bindings.push(after)
    }

    const rows = db
      .prepare(
        `SELECT key, expiration, metadata${values ? ', value' : ''} FROM kv WHERE ${conditions.join(' AND ')} ORDER BY key LIMIT ?`
      )
      .all(...bindings, limit + 1)

    return { keys: rows.slice(0, limit).map(row => toListedKey(row, values ? row.value : null)), more: rows.length > limit }
  }

  subscribe (listener) {
    this.#listeners.add(listener)
    // The channel delivers the notifications as soon as it is created
    listener(null)
    return () => this.#listeners.delete(listener)
  }

  // Every thread sweeps the namespaces it opened: deletes are idempotent, and batches keep each write short
  async sweep () {
    const now = Date.now() / 1000

    for (const { sweep } of this.#databases.values()) {
      while (sweep.run(now, sweepBatch).changes === sweepBatch) {
        await new Promise(resolve => setImmediate(resolve))
      }
    }
  }

  async close () {
    this.#channel.close()

    for (const { db } of this.#databases.values()) {
      db.close()
    }

    this.#databases.clear()
  }

  #open (ns) {
    let database = this.#databases.get(ns)

    if (database) {
      return database
    }

    // The hash keeps IDs differing only by case apart on case insensitive file systems
    const hash = createHash('sha256').update(ns).digest('hex').slice(0, 8)
    const db = new DatabaseSync(join(this.#path, `${encodeURIComponent(ns)}-${hash}.db`), { timeout: 10000 })

    // Switching to WAL fails right away, without waiting for the busy timeout, while another thread is doing it
    for (let attempt = 0; ; attempt++) {
      try {
        db.exec('PRAGMA journal_mode = WAL')
        break
      } catch (err) {
        if (attempt >= 100 || !/locked|busy/i.test(err.message)) {
          throw err
        }

        Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 10)
      }
    }

    db.exec(`
      PRAGMA synchronous = FULL;
      CREATE TABLE IF NOT EXISTS kv (key TEXT PRIMARY KEY, value BLOB NOT NULL, expiration INTEGER, metadata TEXT) WITHOUT ROWID;
      CREATE INDEX IF NOT EXISTS kv_expiration ON kv (expiration) WHERE expiration IS NOT NULL;
    `)

    database = {
      db,
      get: db.prepare('SELECT value, expiration, metadata FROM kv WHERE key = ?'),
      put: db.prepare(
        'INSERT INTO kv (key, value, expiration, metadata) VALUES (?, ?, ?, ?) ON CONFLICT (key) DO UPDATE SET value = excluded.value, expiration = excluded.expiration, metadata = excluded.metadata'
      ),
      remove: db.prepare('DELETE FROM kv WHERE key = ?'),
      sweep: db.prepare('DELETE FROM kv WHERE key IN (SELECT key FROM kv WHERE expiration <= ? LIMIT ?)')
    }

    this.#databases.set(ns, database)
    return database
  }

  #announce (ns, key) {
    this.#notify(ns, key)
    this.#channel.postMessage([ns, key])
  }

  #notify (ns, key) {
    for (const listener of this.#listeners) {
      listener(ns, key)
    }
  }
}
