import { randomUUID } from 'node:crypto'
import postgres from 'postgres'
import { prefixUpperBound, toBuffer, toEntry, toListedKey } from '../store.js'

export const defaultTablePrefix = 'plt_kv'

const sweepBatch = 1000

// Blobs which no entry references are deleted after this long, so that readers which have just read an entry pointing
// to a blob which was overwritten can still fetch it
const blobGracePeriod = 3600

function quote (identifier) {
  return `"${identifier.replaceAll('"', '""')}"`
}

// Postgres URLs, plus the schema and the prefix of the tables, as for the replicas of Durable Objects
export function parsePostgresUrl (url) {
  const parsed = new URL(url)
  const schema = parsed.searchParams.get('schema') ?? 'public'
  const tablePrefix = parsed.searchParams.get('tablePrefix') ?? defaultTablePrefix

  parsed.searchParams.delete('schema')
  parsed.searchParams.delete('tablePrefix')

  return { connection: parsed.toString(), schema, tablePrefix }
}

// A store on Postgres, shared by every thread of every Watt instance. All the namespaces are in one table, whose
// primary key is (ns, key): get() is an index lookup, list() a range scan, and both run on any connection.
//
// Keys use the "C" collation, which compares UTF-8 bytes, as Cloudflare does. Values are stored in the table, unless
// a blob store is configured: then values larger than blobThreshold are stored there, and the table points to them.
//
// Every write notifies the "<tablePrefix>" channel, which every thread listens to, so that caches drop the key.
export class PostgresKVStore {
  #sql
  #listener
  #queries
  #channel
  #blobs
  #blobThreshold
  #ready
  #lockId

  constructor ({ url, blobs = null, blobThreshold = 1024 * 1024, max = 5 }) {
    const { connection, schema, tablePrefix } = parsePostgresUrl(url)

    this.#sql = postgres(connection, { max, onnotice () {}, unref_sockets: true })
    this.#channel = tablePrefix
    this.#blobs = blobs
    this.#blobThreshold = blobThreshold
    this.#listener = null

    const table = `${quote(schema)}.${quote(tablePrefix)}`
    const blobsTable = `${quote(schema)}.${quote(`${tablePrefix}_blobs`)}`

    this.#queries = {
      schema: `
        CREATE TABLE IF NOT EXISTS ${table} (
          ns text NOT NULL,
          key text COLLATE "C" NOT NULL,
          value bytea,
          blob text,
          expiration bigint,
          metadata text,
          PRIMARY KEY (ns, key)
        );
        CREATE INDEX IF NOT EXISTS ${quote(`${tablePrefix}_expiration`)} ON ${table} (expiration) WHERE expiration IS NOT NULL;
        CREATE INDEX IF NOT EXISTS ${quote(`${tablePrefix}_blob`)} ON ${table} (blob) WHERE blob IS NOT NULL;
        CREATE TABLE IF NOT EXISTS ${blobsTable} (id text PRIMARY KEY, ns text NOT NULL, created_at bigint NOT NULL);
      `,
      get: `SELECT key, value, blob, expiration, metadata FROM ${table} WHERE ns = $1 AND key = ANY($2::text[]) AND (expiration IS NULL OR expiration > $3)`,
      // The notification is sent when the transaction commits
      put: `
        WITH written AS (
          INSERT INTO ${table} (ns, key, value, blob, expiration, metadata) VALUES ($1, $2, $3, $4, $5, $6)
          ON CONFLICT (ns, key) DO UPDATE SET value = excluded.value, blob = excluded.blob, expiration = excluded.expiration, metadata = excluded.metadata
          RETURNING key
        )
        SELECT pg_notify($7, json_build_array($1::text, key)::text) FROM written
      `,
      delete: `
        WITH deleted AS (DELETE FROM ${table} WHERE ns = $1 AND key = $2 RETURNING key)
        SELECT pg_notify($3, json_build_array($1::text, key)::text) FROM deleted
      `,
      registerBlob: `INSERT INTO ${blobsTable} (id, ns, created_at) VALUES ($1, $2, $3)`,
      list: (values, conditions) =>
        `SELECT key, expiration, metadata${values ? ', value, blob' : ''} FROM ${table} WHERE ns = $1 AND (expiration IS NULL OR expiration > $2)${conditions} ORDER BY key LIMIT $3`,
      sweep: `DELETE FROM ${table} WHERE ctid = ANY(ARRAY(SELECT ctid FROM ${table} WHERE expiration <= $1 LIMIT ${sweepBatch}))`,
      orphanBlobs: `
        SELECT b.id, b.ns FROM ${blobsTable} b
        WHERE b.created_at < $1 AND NOT EXISTS (SELECT 1 FROM ${table} t WHERE t.blob = b.id)
        LIMIT ${sweepBatch}
      `,
      deleteBlobs: `DELETE FROM ${blobsTable} WHERE id = ANY($1::text[])`
    }

    // The ID of the advisory lock electing the sweeper, from the table name
    this.#lockId = Array.from(table).reduce((hash, char) => (Math.imul(hash, 31) + char.charCodeAt(0)) | 0, 7)

    this.#ready = null
  }

  async getMany (ns, keys) {
    await this.#init()

    const rows = await this.#sql.unsafe(this.#queries.get, [ns, keys, Math.floor(Date.now() / 1000)], { prepare: true })
    const byKey = new Map(rows.map(row => [row.key, row]))

    return Promise.all(
      keys.map(async key => {
        const row = byKey.get(key)

        if (!row) {
          return null
        }

        return toEntry(row, row.blob ? await this.#blobs.get(ns, row.blob) : row.value)
      })
    )
  }

  async put (ns, key, value, expiration, metadata) {
    await this.#init()

    let inline = toBuffer(value)
    let blob = null

    if (this.#blobs && value.byteLength > this.#blobThreshold) {
      blob = await this.#storeBlob(ns, value)
      inline = null
    }

    await this.#sql.unsafe(this.#queries.put, [ns, key, inline, blob, expiration ?? null, metadata ?? null, this.#channel], {
      prepare: true
    })
  }

  // One transaction for all the entries
  async putMany (ns, entries) {
    await this.#init()

    const rows = []

    for (const { key, value, expiration, metadata } of entries) {
      const blob = this.#blobs && value.byteLength > this.#blobThreshold ? await this.#storeBlob(ns, value) : null
      rows.push([ns, key, blob ? null : toBuffer(value), blob, expiration ?? null, metadata ?? null, this.#channel])
    }

    await this.#sql.begin(async sql => {
      for (const row of rows) {
        await sql.unsafe(this.#queries.put, row, { prepare: true })
      }
    })
  }

  async delete (ns, key) {
    await this.#init()
    await this.#sql.unsafe(this.#queries.delete, [ns, key, this.#channel], { prepare: true })
  }

  async list (ns, prefix, after, limit, values = false) {
    await this.#init()

    const parameters = [ns, Math.floor(Date.now() / 1000), limit + 1]
    let conditions = ''

    const add = (operator, value) => {
      parameters.push(value)
      conditions += ` AND key ${operator} $${parameters.length}`
    }

    if (prefix) {
      add('>=', prefix)
      const upper = prefixUpperBound(prefix)

      if (upper !== null) {
        add('<', upper)
      }
    }

    if (after) {
      add('>', after)
    }

    const rows = await this.#sql.unsafe(this.#queries.list(values, conditions), parameters, { prepare: true })

    const keys = await Promise.all(
      rows.slice(0, limit).map(async row => {
        const value = values ? (row.blob ? await this.#blobs.get(ns, row.blob) : row.value) : null
        return toListedKey(row, value)
      })
    )

    return { keys, more: rows.length > limit }
  }

  // listener(null) is called when the subscription starts and every time it reconnects, since notifications might have
  // been lost meanwhile
  subscribe (listener) {
    this.#listener = listener
    const channel = this.#channel

    this.#sql
      .listen(
        channel,
        payload => {
          const [ns, key] = JSON.parse(payload)
          this.#listener?.(ns, key)
        },
        () => this.#listener?.(null)
      )
      .catch(() => {
        // The connection is retried by postgres.js, and the caches stay disabled until it succeeds
      })

    return () => {
      this.#listener = null
    }
  }

  // Many threads and instances share the table: an advisory lock lets one of them sweep at a time
  async sweep () {
    await this.#init()

    const now = Math.floor(Date.now() / 1000)
    const orphans = await this.#sql.begin(async sql => {
      const [{ locked }] = await sql`SELECT pg_try_advisory_xact_lock(${this.#lockId}) AS locked`

      if (!locked) {
        return []
      }

      await sql.unsafe(this.#queries.sweep, [now], { prepare: true })
      return this.#blobs ? sql.unsafe(this.#queries.orphanBlobs, [now - blobGracePeriod], { prepare: true }) : []
    })

    if (orphans.length > 0) {
      await this.#blobs.delete(orphans.map(({ ns, id }) => ({ ns, id })))
      await this.#sql.unsafe(this.#queries.deleteBlobs, [orphans.map(({ id }) => id)], { prepare: true })
    }
  }

  async close () {
    this.#listener = null
    await this.#sql.end({ timeout: 5 })
    await this.#blobs?.close?.()
  }

  // The blob is registered before it is uploaded, so that it is deleted by the sweep if the entry is never written
  async #storeBlob (ns, value) {
    const id = randomUUID()
    await this.#sql.unsafe(this.#queries.registerBlob, [id, ns, Math.floor(Date.now() / 1000)], { prepare: true })
    await this.#blobs.put(ns, id, value)
    return id
  }

  // The tables are created by the first thread, under an advisory lock, since concurrent CREATE TABLE IF NOT EXISTS
  // can fail
  #init () {
    this.#ready ??= this.#sql
      .begin(async sql => {
        await sql`SELECT pg_advisory_xact_lock(${this.#lockId})`
        await sql.unsafe(this.#queries.schema)
      })
      .catch(err => {
        this.#ready = null
        throw err
      })

    return this.#ready
  }
}
