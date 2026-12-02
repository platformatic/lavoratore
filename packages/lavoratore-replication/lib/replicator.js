import { Replica } from '@platformatic/sqlite-js-stream'
import { databaseUri } from '@platformatic/sqlite-js-stream-paged-vfs'
import { randomUUID } from 'node:crypto'
import { existsSync } from 'node:fs'
import { mkdir, readFile, rm, writeFile } from 'node:fs/promises'
import { dirname } from 'node:path'
import { RestoreBudget } from './budget.js'
import { noopMetrics } from './metrics.js'
import { createTarget, kGenerationSuperseded } from './targets.js'

export { defaultTablePrefix, kGenerationSuperseded, parseReplicaUrl } from './targets.js'
export const kNamespaceDeleted = 'PLT_LAVORATORE_NAMESPACE_DELETED'

function namespaceDeleted (prefix) {
  const error = new Error(`The Durable Object namespace "${prefix}" was deleted.`)
  error.code = kNamespaceDeleted
  return error
}

// The prefix of the namespace of an object: "<application>/<namespace key>/"
function namespacePrefix (prefix) {
  return prefix.split('/').slice(0, 2).join('/') + '/'
}

function inactive (path) {
  const error = new Error(`The database "${path}" is not being replicated.`)
  error.code = 'PLT_LAVORATORE_REPLICATION_INACTIVE'
  return error
}

// The local activation records the fencing generation and the replication worker that checked the copy. A matching
// TXID and generation aren't enough after a crash: the LTX may have survived on the replica while the local WAL did
// not. A new worker restores the copy before it can be reused. Legacy records contain only the generation.
function generationPath (path) {
  return `${path}-generation`
}

async function readActivation (path) {
  try {
    const [session, generation] = (await readFile(generationPath(path), 'utf8')).trim().split('\n')
    return generation === undefined ? { generation: BigInt(session), session: null } : { generation: BigInt(generation), session }
  } catch {
    return { generation: null, session: null }
  }
}

// Replicates the databases of Durable Objects with sqlite-js-stream. Each database has its own replica, under its own
// prefix, and the lease token of its owner is the generation of the replica, so that uploads of a former owner are
// rejected once a new owner took over.
//
// Postgres and S3 replicas are supported. Each replica URL has one client (a Postgres pool or an S3 client) shared by
// all the databases.
//
// Operations on the same database are serialized. Snapshots and retention run after the syncs that make them due,
// one database at a time, so that a sync waits for at most one of them. They run once more when a database which
// changed since its last snapshot is released, so that idle databases need no background work.
//
// A released database stays open until that last snapshot is taken, behind the ones before it. When databases are
// released faster than they are snapshotted, e.g. objects evicted to make room in memory, they would all wait open,
// and hold the memory their eviction was meant to give back: so at most maxReleaseSnapshots of them wait. Past that
// a released database is closed as soon as its last changes are uploaded, without the snapshot: the replica has
// every change, and restoring it reads the transactions since the previous snapshot. The next activation of the
// database resumes the snapshots as usual.
//
// Large databases are restored page by page: the owner opens the database through the paged VFS of sqlite-js-stream
// as soon as its schema is restored, its queries wait for the pages they read, which this thread fetches, and the
// other pages are restored in the background. Until then, the database is not snapshotted, which would read every
// page. Releasing it stops the restore: the next activation restores it again.
export class Replicator {
  #session = randomUUID()
  #targets
  #databases
  #chains
  #maintenance
  #queued
  #draining
  #deletions
  #snapshotTxids
  #snapshotInterval
  #retention
  #pagedRestore
  #logger
  #metrics
  #createTarget
  #warnedUnavailable
  #budget
  #maxReleaseSnapshots
  #releasing
  #awaitingSnapshot

  // retention is a boolean, or undefined to enforce it only where deletions are fenced (Postgres, not S3)
  // createTarget is replaceable, for the tests which interleave operations
  // maxRestoreBytes limits the restores the moves of objects to this Watt instance ask for, see RestoreBudget: without
  // it they are counted and not limited. budget is replaceable, for the tests.
  // maxReleaseSnapshots is the number of released databases which may wait open for their last snapshot
  constructor ({ maxReleaseSnapshots = 100, snapshotTxids = 1000, snapshotInterval = 86400000, retention, pagedRestore = {}, maxRestoreBytes = null, budget = null, logger, metrics = noopMetrics, createTarget: create = createTarget }) {
    this.#targets = new Map()
    this.#databases = new Map()
    this.#chains = new Map()
    this.#maintenance = Promise.resolve()
    // The databases whose snapshot is due, in the order they are taken: one entry per database
    this.#queued = new Map()
    this.#draining = false
    this.#deletions = new Map()
    this.#snapshotTxids = BigInt(snapshotTxids)
    this.#snapshotInterval = snapshotInterval
    this.#retention = retention
    this.#pagedRestore = { enabled: true, minSize: 64 * 1024 * 1024, readAhead: 32, timeout: 30000, ...pagedRestore }
    this.#logger = logger
    this.#metrics = metrics
    this.#createTarget = create
    this.#warnedUnavailable = false
    this.#budget = budget ?? new RestoreBudget({ limit: maxRestoreBytes })
    this.#metrics.budget?.(() => this.#budget.stats())
    this.#maxReleaseSnapshots = maxReleaseSnapshots
    this.#releasing = 0
    this.#awaitingSnapshot = 0
    this.#metrics.releases?.(() => this.releases())
  }

  // The databases being released: those whose last changes are being uploaded, and those which wait open for their
  // last snapshot. And the snapshots which wait for their turn, those of the databases in use included.
  releases () {
    return { syncing: this.#releasing, awaitingSnapshot: this.#awaitingSnapshot, queuedSnapshots: this.#queued.size }
  }

  // The restores a move asks this Watt instance for are reserved first, see RestoreBudget
  reserve ({ prefix, bytes = null, wait = false, waiter = null, attempt = null }) {
    return this.#budget.reserve({ objectKey: prefix, bytes, wait, waiter, attempt })
  }

  renewReservation ({ id }) {
    return this.#budget.renew(id)
  }

  cancelReservation ({ id }) {
    return this.#budget.cancel(id)
  }

  // Prepares a database for its new owner, restoring it from the replica unless it was last activated by this worker
  // under the last registered generation and is at the replica's position. Returns whether the database was restored,
  // whether page by page, its paged VFS URI (or null for the path) and the TXID of the replica.
  //
  // The activation is counted in the budget of the restores before anything is read, as one of unknown size, unless
  // it carries the reservation of a move, which gave its size: with a reservation which expired, it fails. It is
  // counted until its restore ends, the one in the background included, or until it is known that nothing is restored.
  activate ({ path, url, prefix, token, reservation = null }) {
    let restore

    try {
      restore = this.#budget.begin({ objectKey: prefix, reservation })
    } catch (err) {
      return Promise.reject(err)
    }

    // A restore page by page goes on after the activation
    let filling = false

    return this.#run(path, async previous => {
      if (previous) {
        this.#closeDatabase(path, previous)
      }

      const target = await this.#getTarget(url)
      const client = target.createClient(prefix)

      // Generations grow with every owner. The one of this activation is claimed above the registered one, atomically
      // with reading it, so that an owner registering in between is seen as another generation, whose uploads cannot
      // be mistaken for those of the local copy, and so that two owners given the same token, after the registry lost
      // its counters, cannot both register it: the second one is refused, like a lower token, and the host raises its
      // token past the generation. Only the owner which claimed the generation registers it again, when its object
      // wakes from hibernation.
      const activated = await readActivation(path)
      const generation = BigInt(token)
      const registered = activated.generation === generation ? await target.readGeneration(prefix) : await target.claimGeneration(prefix, generation)

      // Registering first means that no former owner can upload anything the restore below would miss. With S3, it
      // also records the fence which hides the later uploads of former owners, before resolving.
      await client.registerGeneration(generation)

      // A member which has not learned about the deletion of the namespace yet cannot bring its objects back. The
      // check follows the registration: a deletion writes its marker before fencing the replicas, so either this
      // activation sees the marker, or the deletion raises the generation registered above.
      if (await target.isNamespaceDeleted(namespacePrefix(prefix))) {
        throw namespaceDeleted(namespacePrefix(prefix))
      }

      const replica = new Replica(path, client)
      const remote = await replica.calcPos()
      // Before the restore, so that activating a database restored page by page does not wait for one more request
      // while its pages are restored
      const snapshot = await replica.maxLTXFileInfo(9)
      let restored = false
      let filled = null

      if (remote === 0n) {
        // Nothing replicated yet: the local database, if any, is the only copy. A local replication state belongs to
        // a replica which does not exist anymore, and the first sync uploads a snapshot.
        if (existsSync(path) && (await replica.localPos()) > 0n) {
          replica.close()
          await rm(`${path}-litestream`, { recursive: true, force: true })
        }
      } else if (activated.session !== this.#session || registered === null || activated.generation !== registered || !existsSync(path) || (await replica.localPos()) !== remote) {
        // A database a paged restore did not complete has no local position, so it is restored again
        replica.close()
        let size
        ;({ filled, size } = await this.#restore(replica, path))
        restored = true

        // The restore goes on in the background from here: it is counted until it ends, whatever becomes of the
        // activation
        if (filled !== null) {
          filling = true
          restore.setSize(size)
          filled.promise.then(() => {}, () => {}).finally(() => restore.end())
        }
      }

      try {
        // The folder of a new database does not exist yet
        await mkdir(dirname(path), { recursive: true })
        await writeFile(generationPath(path), `${this.#session}\n${generation}`)
      } catch (err) {
        // Nobody will open the database: the restore in the background is stopped, as when a database is released
        if (filled !== null) {
          replica.close()
        }

        throw err
      }

      this.#databases.set(path, {
        replica,
        url,
        prefix,
        retention: this.#retention ?? target.defaultRetention,
        snapshotTxid: snapshot?.maxTXID ?? 0n,
        snapshotAt: snapshot?.createdAt ?? 0,
        maintaining: false,
        released: false,
        awaitingSnapshot: false,
        filling: filled !== null
      })

      if (filled !== null) {
        const database = this.#databases.get(path)

        filled.promise.then(
          () => this.#metrics.filled(filled.start),
          // Releasing the database stops the restore, as expected
          err => {
            if (err.code !== 'ERR_PAGED_RESTORE_CLOSED') {
              this.#logger?.error({ err, prefix }, 'Cannot restore the pages of a Durable Object database.')
            }
          }
        ).finally(() => {
          database.filling = false
        })
      }

      return { restored, paged: filled !== null, uri: filled !== null ? databaseUri(path) : null, txid: remote.toString() }
    }).then(result => {
      if (!filling) {
        restore.end()
      }

      return result
    }, err => {
      // The owner raises its token and activates again: the room made for its restore is kept until then. A restore
      // which goes on in the background ends its count itself.
      if (err.code === kGenerationSuperseded) {
        restore.unclaim()
      } else if (!filling) {
        restore.end()
      }

      throw err
    })
  }

  // Uploads the changes committed so far. Returns the TXID of the replica.
  //
  // With checkpoint, it also returns a checkpoint token, which the owner passes to runCheckpoint() on its own
  // connection, between transactions, so that the next sync continues incrementally from the restarted WAL instead of
  // uploading a snapshot. No sync of the database may run in between: the owner has at most one sync in flight, and
  // the maintenance it would make due is postponed to the next sync, so that its read transaction does not keep the
  // checkpoint from completing.
  sync ({ path, checkpoint = false }) {
    const start = process.hrtime.bigint()

    return this.#run(path, async database => {
      this.#metrics.syncQueued(start)

      if (!database || database.released) {
        throw inactive(path)
      }

      const token = checkpoint ? await database.replica.prepareCheckpoint() : (await database.replica.sync(), null)
      const txid = await database.replica.pos()

      if (!checkpoint && !database.filling && this.#snapshotDue(database, txid)) {
        this.#scheduleMaintenance(path, database)
      }

      return token ? { txid: txid.toString(), checkpoint: token } : { txid: txid.toString() }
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
      this.#releasing++
      let txid

      try {
        await database.replica.sync()
        txid = await database.replica.pos()
      } catch (err) {
        this.#closeDatabase(path, database)
        throw err
      } finally {
        this.#releasing--
      }

      // A snapshot is due: the database changed since the last one, or an earlier sync asked for one which did not
      // start yet. It cannot be running: it would have run before this release.
      const due = (txid > database.snapshotTxid && !database.filling) || database.maintaining

      if (!due) {
        this.#closeDatabase(path, database)
      } else if (this.#awaitingSnapshot >= this.#maxReleaseSnapshots) {
        // Too many released databases wait open already: this one is closed without its snapshot, the one an earlier
        // sync asked for included
        this.#closeDatabase(path, database)
        this.#metrics.snapshotDeferred?.()
      } else {
        database.awaitingSnapshot = true
        this.#awaitingSnapshot++
        this.#scheduleMaintenance(path, database)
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

  // The catalog of the Durable Object namespaces of an application, stored in the replica so that it is as durable as
  // the data, and shared by all the Watt instances
  async loadCatalog ({ url, application }) {
    const target = await this.#getTarget(url)
    return target.loadCatalog(application)
  }

  async commitCatalog ({ url, application, document, version }) {
    const target = await this.#getTarget(url)
    return { committed: await target.commitCatalog(application, document, version) }
  }

  async close () {
    // Releases received meanwhile may schedule more work
    let maintenance

    do {
      maintenance = this.#maintenance
      await maintenance
    } while (maintenance !== this.#maintenance)

    for (const [path, database] of this.#databases) {
      this.#closeDatabase(path, database)
    }

    for (const ready of this.#targets.values()) {
      const target = await ready.catch(() => null)
      await target?.close()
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

  #getTarget (url) {
    let ready = this.#targets.get(url)

    if (!ready) {
      ready = Promise.resolve()
        .then(async () => {
          const target = this.#createTarget(url)

          try {
            await target.init()
          } catch (err) {
            await target.close()
            throw err
          }

          return target
        })

      ready.catch(() => this.#targets.delete(url))
      this.#targets.set(url, ready)
    }

    return ready
  }

  // Restores a database, page by page if it is large enough and the paged VFS can be used. When restored page by page,
  // filled has the promise which settles once every page is restored, and the time the restore started.
  async #restore (replica, path) {
    const { enabled, ...options } = this.#pagedRestore
    const start = process.hrtime.bigint()

    if (!enabled) {
      await replica.restore({ outputPath: path })
      this.#metrics.restored(false, start)
      return { filled: null, size: null }
    }

    const result = await replica.restorePaged({ ...options, onMiss: (pgno, pages, milliseconds) => this.#metrics.pageMissed(milliseconds) })
    this.#metrics.restored(result.paged, start)

    if (result.unavailable && !this.#warnedUnavailable) {
      this.#warnedUnavailable = true
      this.#logger?.warn({ err: result.unavailable }, 'Large Durable Object databases are restored fully, as the paged VFS cannot be used.')
    }

    return { filled: result.paged ? { promise: result.filled, start } : null, size: result.size }
  }

  #snapshotDue (database, txid) {
    return (
      txid - database.snapshotTxid >= this.#snapshotTxids ||
      (database.snapshotTxid > 0n && Date.now() - database.snapshotAt >= this.#snapshotInterval)
    )
  }

  #closeDatabase (path, database) {
    database.replica.close()

    if (database.awaitingSnapshot) {
      database.awaitingSnapshot = false
      this.#awaitingSnapshot--
    }

    // Its snapshot does not wait anymore: nothing of a closed database is kept
    if (this.#queued.get(path) === database) {
      this.#queued.delete(path)
      database.maintaining = false
    }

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
    this.#queued.set(path, database)

    if (!this.#draining) {
      this.#draining = true
      this.#maintenance = this.#maintain()
    }
  }

  async #maintain () {
    // The first entry is read anew each time: an iterator kept across the wait would keep alive the tables the map
    // had before it grew or shrank, for as long as a snapshot takes
    while (this.#queued.size > 0) {
      const [path, database] = this.#queued.entries().next().value
      this.#queued.delete(path)
      await this.#run(path, current => this.#snapshot(path, database, current))
    }

    this.#draining = false
  }

  async #snapshot (path, database, current) {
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
        if (database.retention) {
          await database.replica.enforceRetention({ snapshotRetain: 1 })
        }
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
  }

  async #deleteNamespace (url, prefix, tag) {
    const target = await this.#getTarget(url)
    const deleted = await target.deleteNamespace(prefix, tag)
    return deleted === null ? null : { deleted }
  }
}
