import { DurableObject } from '../shims/workers.js'

export const kvClassName = '$lavoratore:kv'

// The largest value of a KV namespace (25 MiB), plus its key and metadata
export const maxRowBytes = 25 * 1024 * 1024 + 2048

// The Durable Object storing a shard of a KV namespace. It is registered by Lavoratore, and is not visible to the Worker.
//
// Expirations are in seconds since the epoch, as in the KV API. Expired keys are hidden by every read, and deleted by
// an alarm scheduled at the earliest expiration.
export class KVNamespaceObject extends DurableObject {
  #sql
  #alarm

  constructor (ctx, env) {
    super(ctx, env)

    this.#sql = ctx.storage.sql
    this.#sql.exec(`
      CREATE TABLE IF NOT EXISTS kv (key TEXT PRIMARY KEY, value BLOB NOT NULL, expiration INTEGER, metadata TEXT) WITHOUT ROWID;
      CREATE INDEX IF NOT EXISTS kv_expiration ON kv (expiration) WHERE expiration IS NOT NULL;
    `)

    this.#alarm = null
    ctx.blockConcurrencyWhile(async () => {
      this.#alarm = await ctx.storage.getAlarm()
    })
  }

  // The layout is the shard index and the number of shards of the namespace. It cannot change once data is written,
  // since keys would be looked up in the wrong shard.
  #checkLayout (layout) {
    const stored = this.ctx.storage.kv.get('layout')

    if (stored === undefined) {
      this.ctx.storage.kv.put('layout', layout)
      return
    }

    if (stored !== layout) {
      const [, count] = stored.split('/')
      throw new Error(`The KV namespace was created with ${count} shards, and its number of shards cannot be changed.`)
    }
  }

  get (layout, key) {
    this.#checkLayout(layout)
    return this.#get(key)
  }

  getMany (layout, keys) {
    this.#checkLayout(layout)
    return keys.map(key => this.#get(key))
  }

  put (layout, key, value, expiration, metadata) {
    this.#checkLayout(layout)
    this.#put(key, value, expiration, metadata)
  }

  // Used by importKV, the entries are written in a single transaction
  putMany (layout, entries) {
    this.#checkLayout(layout)
    this.ctx.storage.transactionSync(() => {
      for (const { key, value, expiration, metadata } of entries) {
        this.#put(key, value, expiration, metadata)
      }
    })
  }

  delete (layout, key) {
    this.#checkLayout(layout)
    this.#sql.exec('DELETE FROM kv WHERE key = ?', key)
  }

  // Keys after the cursor (a key), in UTF-8 byte order, as on Cloudflare. more is true when there are other keys.
  list (layout, prefix, after, limit, values = false) {
    this.#checkLayout(layout)

    const conditions = ['(expiration IS NULL OR expiration * 1000 > ?)']
    const bindings = [Date.now()]

    if (prefix) {
      conditions.push('key >= ?', 'substr(CAST(key AS BLOB), 1, ?) = CAST(? AS BLOB)')
      bindings.push(prefix, Buffer.byteLength(prefix), prefix)
    }

    if (after) {
      conditions.push('key > ?')
      bindings.push(after)
    }

    const rows = this.#sql
      .exec(
        `SELECT key, expiration, metadata${values ? ', value' : ''} FROM kv WHERE ${conditions.join(' AND ')} ORDER BY key LIMIT ?`,
        ...bindings,
        limit + 1
      )
      .toArray()

    const more = rows.length > limit
    const keys = rows.slice(0, limit).map(row => {
      const key = { name: row.key }

      if (row.expiration !== null) {
        key.expiration = row.expiration
      }

      if (row.metadata !== null) {
        key.metadata = row.metadata
      }

      if (values) {
        key.value = new Uint8Array(row.value)
      }

      return key
    })

    return { keys, more }
  }

  alarm () {
    const now = Date.now()
    this.#sql.exec('DELETE FROM kv WHERE expiration * 1000 <= ?', now)

    const { next } = this.#sql.exec('SELECT min(expiration) AS next FROM kv WHERE expiration IS NOT NULL').one()
    this.#alarm = null

    if (next !== null) {
      this.#schedule(next)
    } else {
      this.ctx.storage.deleteAlarm()
    }
  }

  #get (key) {
    const row = this.#sql.exec('SELECT value, expiration, metadata FROM kv WHERE key = ?', key).toArray()[0]

    if (!row || (row.expiration !== null && row.expiration * 1000 <= Date.now())) {
      return null
    }

    return { value: new Uint8Array(row.value), expiration: row.expiration, metadata: row.metadata }
  }

  #put (key, value, expiration, metadata) {
    this.#sql.exec(
      'INSERT INTO kv (key, value, expiration, metadata) VALUES (?, ?, ?, ?) ON CONFLICT (key) DO UPDATE SET value = excluded.value, expiration = excluded.expiration, metadata = excluded.metadata',
      key,
      value,
      expiration ?? null,
      metadata ?? null
    )

    if (expiration) {
      this.#schedule(expiration)
    }
  }

  // The alarm only moves earlier: when it fires, it deletes the expired keys and moves to the next expiration
  #schedule (expiration) {
    const time = expiration * 1000

    if (this.#alarm === null || time < this.#alarm) {
      this.#alarm = time
      this.ctx.storage.setAlarm(time)
    }
  }
}
