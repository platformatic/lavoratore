import { Replica } from '@platformatic/sqlite-js-stream'
import { PgReplicaClient } from '@platformatic/sqlite-js-stream-pg'
import { existsSync } from 'node:fs'
import { rm } from 'node:fs/promises'
import postgres from 'postgres'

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
// one database at a time, so that a sync waits for at most one of them.
export class Replicator {
  #targets
  #databases
  #chains
  #maintenance
  #snapshotTxids
  #snapshotInterval
  #logger

  constructor ({ snapshotTxids = 1000, snapshotInterval = 86400000, logger }) {
    this.#targets = new Map()
    this.#databases = new Map()
    this.#chains = new Map()
    this.#maintenance = Promise.resolve()
    this.#snapshotTxids = BigInt(snapshotTxids)
    this.#snapshotInterval = snapshotInterval
    this.#logger = logger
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
        maintaining: false
      })

      return { restored, txid: remote.toString() }
    })
  }

  // Uploads the changes committed so far. Returns the TXID of the replica.
  sync ({ path }) {
    return this.#run(path, async database => {
      if (!database) {
        throw inactive(path)
      }

      await database.replica.sync()
      const txid = await database.replica.pos()

      this.#scheduleSnapshot(path, database, txid)
      return { txid: txid.toString() }
    })
  }

  // Uploads the last changes and closes the database, which its owner closed
  release ({ path }) {
    return this.#run(path, async database => {
      if (!database) {
        return null
      }

      try {
        await database.replica.sync()
      } finally {
        database.replica.close()
        this.#databases.delete(path)
      }

      return null
    })
  }

  async close () {
    await this.#maintenance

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

      // The tables are created once per replica, by a client which is only used for that
      target.ready = new PgReplicaClient({ sql, schema, tablePrefix }).init().then(() => target)
      target.ready.catch(() => this.#targets.delete(url))
      this.#targets.set(url, target)
    }

    return target.ready
  }

  #scheduleSnapshot (path, database, txid) {
    const due =
      txid - database.snapshotTxid >= this.#snapshotTxids ||
      (database.snapshotTxid > 0n && Date.now() - database.snapshotAt >= this.#snapshotInterval)

    if (!due || database.maintaining) {
      return
    }

    database.maintaining = true

    this.#maintenance = this.#maintenance.then(() =>
      this.#run(path, async current => {
        // The database was released or activated again in the meantime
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
          this.#logger?.warn({ err, prefix: database.prefix }, 'Cannot take a snapshot of a Durable Object database.')
        } finally {
          database.maintaining = false
        }
      })
    )
  }
}
