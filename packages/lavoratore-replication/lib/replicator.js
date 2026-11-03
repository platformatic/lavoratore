import { Replica } from '@platformatic/sqlite-js-stream'
import { PgReplicaClient } from '@platformatic/sqlite-js-stream-pg'
import { existsSync } from 'node:fs'
import { rm } from 'node:fs/promises'
import postgres from 'postgres'
import { noopMetrics } from './metrics.js'

export const kGenerationSuperseded = 'ERR_GENERATION_SUPERSEDED'
export const defaultTablePrefix = 'plt_ltx'

function inactive (path) {
  const error = new Error(`The database "${path}" is not being replicated.`)
  error.code = 'PLT_LAVORATORE_REPLICATION_INACTIVE'
  return error
}

// Replica URLs are Postgres connection URLs, plus the schema and the prefix of the tables storing the LTX files
export function parseReplicaUrl (url) {
  const parsed = new URL(url)

  if (parsed.protocol !== 'postgres:' && parsed.protocol !== 'postgresql:') {
    throw new Error(`Unsupported replica URL "${parsed.protocol}//…": only Postgres replicas are supported.`)
  }

  const schema = parsed.searchParams.get('schema') ?? 'public'
  const tablePrefix = parsed.searchParams.get('tablePrefix') ?? defaultTablePrefix

  parsed.searchParams.delete('schema')
  parsed.searchParams.delete('tablePrefix')

  return { connection: parsed.toString(), schema, tablePrefix }
}

// Replicates the databases of Durable Objects with sqlite-js-stream. Each database has its own replica, under its own
// prefix, and the lease token of its owner is the generation of the replica, so that uploads of a former owner are
// rejected once a new owner took over.
//
// Operations on the same database are serialized. Snapshots and retention run after the syncs that make them due,
// one database at a time, so that a sync waits for at most one of them. They run once more when a database which
// changed since its last snapshot is released, so that idle databases need no background work.
export class Replicator {
  #targets
  #databases
  #chains
  #maintenance
  #deletions
  #snapshotTxids
  #snapshotInterval
  #logger
  #metrics

  constructor ({ snapshotTxids = 1000, snapshotInterval = 86400000, logger, metrics = noopMetrics }) {
    this.#targets = new Map()
    this.#databases = new Map()
    this.#chains = new Map()
    this.#maintenance = Promise.resolve()
    this.#deletions = new Map()
    this.#snapshotTxids = BigInt(snapshotTxids)
    this.#snapshotInterval = snapshotInterval
    this.#logger = logger
    this.#metrics = metrics
  }

  // Prepares a database for its new owner, restoring it from the replica unless the local copy is current. Returns
  // whether the database was restored, and the TXID of the replica.
  activate ({ path, url, prefix, token }) {
    return this.#run(path, async previous => {
      if (previous) {
        previous.replica.close()
        this.#databases.delete(path)
      }

      const target = await this.#getTarget(url)
      const client = new PgReplicaClient({
        sql: target.sql,
        prefix,
        schema: target.schema,
        tablePrefix: target.tablePrefix,
        createTables: false
      })

      // Registering first means that no former owner can upload anything the restore below would miss
      await client.registerGeneration(BigInt(token))

      const replica = new Replica(path, client)
      const remote = await replica.calcPos()
      let restored = false

      if (remote === 0n) {
        // Nothing replicated yet: the local database, if any, is the only copy. A local replication state belongs to
        // a replica which does not exist anymore, and the first sync uploads a snapshot.
        if (existsSync(path) && (await replica.localPos()) > 0n) {
          replica.close()
          await rm(`${path}-litestream`, { recursive: true, force: true })
        }
      } else if (!existsSync(path) || (await replica.localPos()) !== remote) {
        replica.close()
        await replica.restore({ outputPath: path })
        restored = true
      }

      const snapshot = await replica.maxLTXFileInfo(9)

      this.#databases.set(path, {
        replica,
        url,
        prefix,
        snapshotTxid: snapshot?.maxTXID ?? 0n,
        snapshotAt: snapshot?.createdAt ?? 0,
        maintaining: false,
        released: false
      })

      return { restored, txid: remote.toString() }
    })
  }

  // Uploads the changes committed so far. Returns the TXID of the replica.
  sync ({ path }) {
    const start = process.hrtime.bigint()

    return this.#run(path, async database => {
      this.#metrics.syncQueued(start)

      if (!database || database.released) {
        throw inactive(path)
      }

      await database.replica.sync()
      const txid = await database.replica.pos()

      if (this.#snapshotDue(database, txid)) {
        this.#scheduleMaintenance(path, database)
      }

      return { txid: txid.toString() }
    })
  }

  // Uploads the last changes of a database, which its owner closed. Returns once they are uploaded, so that the owner
  // can release its lease. If the database changed since its last snapshot, a final snapshot is taken afterwards, in
  // the background, and the database is closed once it is done. The snapshot is fenced like any upload, so it is
  // rejected if a new owner took over in the meantime.
  release ({ path }) {
    return this.#run(path, async database => {
      if (!database || database.released) {
        return null
      }

      database.released = true
      let txid

      try {
        await database.replica.sync()
        txid = await database.replica.pos()
      } catch (err) {
        this.#closeDatabase(path, database)
        throw err
      }

      if (txid > database.snapshotTxid) {
        this.#scheduleMaintenance(path, database)
      } else if (!database.maintaining) {
        this.#closeDatabase(path, database)
      }

      return null
    })
  }

  // Deletes the replicas of all the databases under a prefix, i.e. those of a Durable Object namespace deleted by a
  // migration. Each deletion is recorded in the replica together with the tag of the migration, so that it happens
  // once even when several threads and Watt instances apply the migration, and is never applied again to the
  // databases of a namespace created again later with the same name. Returns the number of deleted replicas to the
  // request which deleted them, and null to the others.
  deleteNamespace ({ url, prefix, tag }) {
    const key = JSON.stringify([url, prefix, tag])
    const current = this.#deletions.get(key)

    // Requests of the other threads of the Watt instance wait for the first one
    if (current) {
      return current.then(() => null)
    }

    const deletion = this.#deleteNamespace(url, prefix, tag)
    this.#deletions.set(key, deletion)

    // Failures are retried by the next request; successes are remembered, as there is nothing left to do
    deletion.catch(() => this.#deletions.delete(key))
    return deletion
  }

  async close () {
    // Releases received meanwhile may schedule more work
    let maintenance

    do {
      maintenance = this.#maintenance
      await maintenance
    } while (maintenance !== this.#maintenance)

    for (const database of this.#databases.values()) {
      database.replica.close()
    }

    this.#databases.clear()

    for (const target of this.#targets.values()) {
      const { sql } = await target.ready.catch(() => ({}))
      await sql?.end({ timeout: 1 })
    }

    this.#targets.clear()
  }

  // Runs fn after the operations on the database in progress
  #run (path, fn) {
    const result = (this.#chains.get(path) ?? Promise.resolve()).then(() => fn(this.#databases.get(path)))
    const chain = result.catch(() => {})

    this.#chains.set(path, chain)
    chain.then(() => {
      if (this.#chains.get(path) === chain) {
        this.#chains.delete(path)
      }
    })

    return result
  }

  async #getTarget (url) {
    let target = this.#targets.get(url)

    if (!target) {
      const { connection, schema, tablePrefix } = parseReplicaUrl(url)
      const sql = postgres(connection, { onnotice () {} })

      target = { sql, schema, tablePrefix, ready: null }

      // The tables are created once per replica, by a client which is only used for that. Lavoratore records the
      // deleted namespaces in a table of its own.
      target.ready = new PgReplicaClient({ sql, schema, tablePrefix })
        .init()
        .then(() => sql`
          CREATE TABLE IF NOT EXISTS ${sql(`${schema}.${tablePrefix}_deletions`)} (
            prefix TEXT NOT NULL,
            tag TEXT NOT NULL,
            deleted_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            PRIMARY KEY (prefix, tag)
          )
        `)
        .then(() => target)
      target.ready.catch(() => this.#targets.delete(url))
      this.#targets.set(url, target)
    }

    return target.ready
  }

  #snapshotDue (database, txid) {
    return (
      txid - database.snapshotTxid >= this.#snapshotTxids ||
      (database.snapshotTxid > 0n && Date.now() - database.snapshotAt >= this.#snapshotInterval)
    )
  }

  #closeDatabase (path, database) {
    database.replica.close()

    if (this.#databases.get(path) === database) {
      this.#databases.delete(path)
    }
  }

  // Takes a snapshot and enforces the retention, after the maintenance of the other databases. Released databases are
  // closed afterwards.
  #scheduleMaintenance (path, database) {
    if (database.maintaining) {
      return
    }

    database.maintaining = true

    this.#maintenance = this.#maintenance.then(() =>
      this.#run(path, async current => {
        // The database was activated again in the meantime, and closed by the activation
        if (current !== database) {
          return
        }

        try {
          const snapshot = await database.replica.snapshot()

          if (snapshot) {
            database.snapshotTxid = snapshot.maxTXID
            database.snapshotAt = Date.now()

            // Keep the latest snapshot and the files after the previous one
            await database.replica.enforceRetention({ snapshotRetain: 1 })
          }
        } catch (err) {
          // A new owner took over after the release: it is in charge of the replica now
          const level = err.code === kGenerationSuperseded ? 'debug' : 'warn'
          this.#logger?.[level]({ err, prefix: database.prefix }, 'Cannot take a snapshot of a Durable Object database.')
        } finally {
          database.maintaining = false

          if (database.released) {
            this.#closeDatabase(path, database)
          }
        }
      })
    )
  }

  async #deleteNamespace (url, prefix, tag) {
    const target = await this.#getTarget(url)
    const { sql, schema, tablePrefix } = target
    const table = name => sql(`${schema}.${tablePrefix}_${name}`)

    return sql.begin(async tx => {
      // Concurrent deletions wait for this one on the primary key, then find it done
      const [marker] = await tx`
        INSERT INTO ${table('deletions')} (prefix, tag) VALUES (${prefix}, ${tag})
        ON CONFLICT DO NOTHING
        RETURNING prefix
      `

      if (!marker) {
        return null
      }

      // sqlite-js-stream has no API to list the replicas, so they are listed from the tables of the Postgres client
      const rows = await tx`
        SELECT prefix FROM ${table('files')} WHERE starts_with(prefix, ${prefix})
        UNION
        SELECT prefix FROM ${table('generations')} WHERE starts_with(prefix, ${prefix})
      `

      for (const { prefix: replica } of rows) {
        const client = new PgReplicaClient({ sql, prefix: replica, schema, tablePrefix, createTables: false })
        await client.deleteAll()
      }

      // The generations are not files, so deleteAll keeps them
      await tx`DELETE FROM ${table('generations')} WHERE starts_with(prefix, ${prefix})`

      return { deleted: rows.length }
    })
  }
}
