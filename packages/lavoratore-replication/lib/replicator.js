import { Replica } from '@platformatic/sqlite-js-stream'
import { databaseUri } from '@platformatic/sqlite-js-stream-paged-vfs'
import { randomUUID } from 'node:crypto'
import { existsSync } from 'node:fs'
import { mkdir, readFile, rm, writeFile } from 'node:fs/promises'
import { dirname } from 'node:path'
import { setTimeout as sleep } from 'node:timers/promises'
import { RestoreBudget } from './budget.js'
import { Following } from './following.js'
import { noopMetrics } from './metrics.js'
import { createTarget, kGenerationSuperseded, tombstoneGeneration } from './targets.js'

export { defaultTablePrefix, kGenerationSuperseded, parseReplicaUrl } from './targets.js'
export const kNamespaceDeleted = 'PLT_LAVORATORE_NAMESPACE_DELETED'
export const kFollowersUnavailable = 'PLT_LAVORATORE_FOLLOWERS_UNAVAILABLE'
export const kFollowersGap = 'PLT_LAVORATORE_FOLLOWERS_GAP'

// The error of sqlite-js-stream for a replica whose generations changed during each of the listings of a call: it
// could not tell which files are part of the replica, and returned nothing. It is transient.
const kReplicaChanging = 'ERR_REPLICA_CHANGING'

// Calls fn again, a few times, while the replica it reads is changing: with S3, the position of a replica and the
// plan of a restore are read under one state of its generations, and fail when owners register one after the other
// meanwhile. An owner which goes on failing was most likely replaced, which its next upload tells.
export async function whileReplicaChanges (fn, { attempts = 3, delay = 50 } = {}) {
  for (let attempt = 1; ; attempt++) {
    try {
      return await fn()
    } catch (err) {
      if (err?.code !== kReplicaChanging || attempt === attempts) {
        throw err
      }

      await sleep(delay * attempt)
    }
  }
}

function followersUnavailable (prefix) {
  const error = new Error(`The last writes of the Durable Object "${prefix}" are on a follower which does not answer: the object cannot start without them.`)
  error.code = kFollowersUnavailable
  return error
}

function followersGap (prefix, position, txid) {
  const error = new Error(`The files a follower holds for the Durable Object "${prefix}" start at the transaction ${txid}, and its replica ends at ${position}: they cannot be applied.`)
  error.code = kFollowersGap
  return error
}

function namespaceDeleted (prefix) {
  const error = new Error(`The Durable Object namespace "${prefix}" was deleted.`)
  error.code = kNamespaceDeleted
  return error
}

// The prefix of the namespace of an object: "<application>/<namespace key>/"
function namespacePrefix (prefix) {
  return prefix.split('/').slice(0, 2).join('/') + '/'
}

// The longest wait between two rounds which settle the assignments closed databases left, see #settleLater()
const maxSettleDelay = 60000

const maxCleanReleases = 100000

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
  #closed = false
  #settleDelay
  #cancelLockTimeout
  #settlingAll = null
  // The assignments of closed databases which are not settled, see #closeDatabase(): assignment -> { settle, settling }
  #unsettled = new Map()
  #targets
  #followers
  #batchUploads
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
  // The databases this replication worker released cleanly, see #reuse(): path -> what the release left
  #clean = new Map()

  // retention is a boolean, or undefined to enforce it only where deletions are fenced (Postgres, not S3)
  // createTarget is replaceable, for the tests which interleave operations
  // maxRestoreBytes limits the restores the moves of objects to this Watt instance ask for, see RestoreBudget: without
  // it they are counted and not limited. budget is replaceable, for the tests.
  // maxReleaseSnapshots is the number of released databases which may wait open for their last snapshot
  // followers reaches the members which follow the owners of this Watt instance, see docs/design/follower-writes.md:
  // seal({ member, objectKey, token }) resolves to { store, entries } and forget({ member, objectKey, assignment })
  // to nothing. Without it, the Watt instance knows nothing of followers and recovers nothing from them.
  constructor ({ maxReleaseSnapshots = 100, snapshotTxids = 1000, snapshotInterval = 86400000, retention, pagedRestore = {}, maxRestoreBytes = null, budget = null, logger, metrics = noopMetrics, createTarget: create = createTarget, followers = null, batchUploads = true, settleDelay = 1000, cancelLockTimeout = 5000 }) {
    this.#settleDelay = settleDelay
    this.#cancelLockTimeout = cancelLockTimeout
    this.#followers = followers
    this.#batchUploads = batchUploads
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
  //
  // followers tells that the owner may confirm its writes on a follower, as { member, switchNumber, owner,
  // maxFileSize, maxPending }: the member to ask, null when there is none, the number of the switch which allows it,
  // and the process of the owner. The record it publishes its follower in is created with the generation. Whatever
  // it says, a record which names followers is recovered from first: see #recover().
  //
  // steps asks for how long each step waited, in milliseconds, as the steps of the result: claim and register (the
  // generation), deleted (the check of the namespace), position, recover, snapshot and restore, those which ran.
  //
  // token is the token of the lease of the owner, and the generation the activation claims, unless resumes lets it
  // keep the one the replica has: see #reuse(). activation names the activation: sync() and release() which carry
  // another name are those of another activation, and touch nothing. The owner gives one which is never used twice:
  // a token can be, when the registry lost data. Without it, the token is the name.
  //
  // kept tells that the owner held the lease of this token since it released the database, i.e. that the object
  // was dormant: see #reuse().
  activate ({ path, url, prefix, token, activation = null, resumes = null, kept = false, reservation = null, followers = false, application = null, steps: withSteps = false }) {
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

      // What the release of this database left, if it was clean: it is used by this activation or by none
      const clean = this.#clean.get(path) ?? null
      this.#clean.delete(path)

      const target = await this.#getTarget(url)

      // How long each step of the activation waited, in milliseconds, for whoever wants to know where the time of a
      // first call goes: observed as a metric, and returned with the result when asked. Steps which run together
      // overlap.
      const steps = {}
      const timed = async (step, fn) => {
        const start = process.hrtime.bigint()

        try {
          return await fn()
        } finally {
          steps[step] = (steps[step] ?? 0) + Number(process.hrtime.bigint() - start) / 1e6
        }
      }

      const recovers = this.#followers !== null && target.supportsFollowers
      const lease = BigInt(token)

      // The lease of the clean release is the one the owner still has, or the one the registry says it released
      const held = kept === true && clean !== null && clean.lease === lease
      const resumed = clean !== null && resumes !== null && clean.lease === BigInt(resumes)

      if ((held || resumed) && clean.url === url && clean.prefix === prefix) {
        const reused = await this.#reuse({ path, url, prefix, lease, activation: activation ?? String(token), clean, target, timed, recovers, followers, application, held })

        if (reused !== null) {
          for (const [step, milliseconds] of Object.entries(steps)) {
            this.#metrics.activationStep(step, milliseconds)
          }

          return withSteps ? { ...reused, steps } : reused
        }
      }

      const client = target.createClient(prefix)

      // Generations grow with every owner. The one of this activation is claimed above the registered one, atomically
      // with reading it, so that an owner registering in between is seen as another generation, whose uploads cannot
      // be mistaken for those of the local copy, and so that two owners given the same token, after the registry lost
      // its counters, cannot both register it: the second one is refused, like a lower token, and the host raises its
      // token past the generation. Only the owner which claimed the generation registers it again, when its object
      // wakes from hibernation.
      const activated = await readActivation(path)
      const generation = BigInt(token)
      // The record of the followers is created with the claim. An owner which wakes under the generation it claimed
      // claims nothing: when it has a follower to get, i.e. the mode was turned on since, the record is made there.
      const followed = Boolean(followers) && this.#followers !== null && target.supportsFollowers
      const registered = await timed('claim', () => activated.generation === generation
        ? (followed ? target.ensureFollowers(prefix, generation) : target.readGeneration(prefix))
        : target.claimGeneration(prefix, generation, { followers: followed }))

      // Registering first means that no former owner can upload anything the restore below would miss. With S3, it
      // also records the fence which hides the later uploads of former owners, before resolving, and it gives the
      // position of the replica when it could establish it: 0n for a replica with nothing in it.
      const established = await timed('register', () => client.registerGeneration(generation))

      // A member which has not learned about the deletion of the namespace yet cannot bring its objects back. The
      // check follows the registration: a deletion writes its marker before fencing the replicas, so either this
      // activation sees the marker, or the deletion raises the generation registered above.
      const checkDeleted = async () => {
        if (await timed('deleted', () => target.isNamespaceDeleted(namespacePrefix(prefix)))) {
          throw namespaceDeleted(namespacePrefix(prefix))
        }
      }

      // The recovery below uploads the files a follower holds: it does not start for a namespace which is deleted, so
      // the check comes first there. Without it, nothing is written until the check, the position and the snapshot
      // are all known, and the three are asked at once: see below.
      if (recovers) {
        await checkDeleted()
      }

      // With a follower, the files of the syncs go to it while they are uploaded: see Following
      const following = this.#follow({ client, target, prefix, generation, followers, application })
      // The position of the replica is kept by the Replica, for its first sync, which would otherwise read it again
      // from the replica: nobody else can move it, since the generation was registered above. When the registration
      // established it, the Replica is given it and does not read it at all. It is neither given nor kept when the
      // recovery below can upload files past it.
      const replica = !recovers && typeof established === 'bigint'
        ? new Replica(path, following?.client ?? client, undefined, { position: established })
        : new Replica(path, following?.client ?? client)
      const position = () => timed('position', () => whileReplicaChanges(() => recovers ? replica.calcPos() : replica.pos()))
      // Before the restore, so that activating a database restored page by page does not wait for one more request
      // while its pages are restored
      const latestSnapshot = () => timed('snapshot', () => replica.maxLTXFileInfo(9))
      let remote
      let snapshot

      if (recovers) {
        // The previous owner may have confirmed writes which only its follower has: they are uploaded before anything
        // is restored
        remote = await position()
        remote = await timed('recover', () => this.#recover({ target, client, prefix, generation, remote, application }))
        snapshot = await latestSnapshot()
      } else {
        // The three depend on the registration only, and on nothing of each other: asked together, they wait for the
        // slowest of them, and not for their sum
        try {
          ;[, remote, snapshot] = await Promise.all([checkDeleted(), position(), latestSnapshot()])
        } catch (err) {
          replica.close()
          throw err
        }
      }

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
        ;({ filled, size } = await timed('restore', () => this.#restore(replica, path)))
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
        filling: filled !== null,
        following,
        lease,
        activation: activation ?? String(token),
        generation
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

      for (const [step, milliseconds] of Object.entries(steps)) {
        this.#metrics.activationStep(step, milliseconds)
      }

      const result = { restored, paged: filled !== null, uri: filled !== null ? databaseUri(path) : null, txid: remote.toString() }
      return withSteps ? { ...result, steps } : result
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

  // The activation of a database which this replication worker released cleanly, for the owner which had it, under a
  // new lease: it keeps the generation the replica has, and neither claims nor registers one. Returns the result of
  // the activation, or null when the generation cannot be reused: the activation then goes on in full, under the
  // token of the lease.
  //
  // What makes it safe, each of them needed (see docs/design/wake-reuse.md):
  // - the release was clean: its last sync succeeded, the database was whole, and no follower held anything. It is
  //   remembered in memory, so by this process only, and used once;
  // - resumes: the registry told the owner that it is the one which released the lease, in the same process, and
  //   that nobody acquired it since. The lease of the release is the one it names;
  // - the replica still has the generation of the release, read now. The registry is not a proof: restored to a
  //   state of before, it says the same after another owner wrote. That owner claimed a generation, so the read
  //   tells, and a generation claimed after the read refuses the uploads of this one, as for any former owner;
  // - the namespace is not deleted.
  // When the generation or the deletions cannot be read, the activation fails, and nothing is opened: the local copy
  // is not served on the word of the registry.
  //
  // held: the owner never released the lease, and renewed it since the release. Nothing is read from the replica
  // then: the object is as one which stayed in memory, whose owner asks nothing before each call either. It learns
  // that it lost the object as that one does, by the renewal of its lease which is refused, and by its uploads, which
  // the generation of the next owner refuses. The release tells whether the replica had a record of the followers.
  // What sends the files of the syncs of an object to its follower while they are uploaded, see Following, when the
  // host asked for it and the replica can keep the record of the followers: null otherwise. The generation is the
  // one of the replica, which is what a follower is told as the token of its owner and what fences the record.
  #follow ({ client, target, prefix, generation, followers, application }) {
    if (!followers || this.#followers === null || !target.supportsFollowers) {
      return null
    }

    // The owner of its assignments is this replication worker, in the process the host named: see session
    return new Following({ client, target, prefix, generation, followers: this.#followers, application, logger: this.#logger, cancelLockTimeout: this.#cancelLockTimeout, onConfirmed: by => this.#metrics.confirmed(by), onAppended: milliseconds => this.#metrics.appended(milliseconds), onPending: change => this.#metrics.appendsPending(change), ...followers, owner: { ...followers.owner, session: this.#session } })
  }

  async #reuse ({ path, url, prefix, lease, activation, clean, target, timed, recovers = false, followers = false, application = null, held = false }) {
    // Where a follower can hold files, the generation is read with what the record of the followers names: a full
    // activation recovers from a follower, and this one does not
    const [state, deleted] = held
      ? [{ generation: clean.generation, assignment: null, record: clean.followed ? true : null }, false]
      : await Promise.all([
        timed('generation', async () => recovers ? target.inspectFollowers(prefix) : { generation: await target.readGeneration(prefix), assignment: null, record: null }),
        timed('deleted', () => target.isNamespaceDeleted(namespacePrefix(prefix)))
      ])

    if (deleted) {
      throw namespaceDeleted(namespacePrefix(prefix))
    }

    if (state.generation !== clean.generation || !existsSync(path)) {
      return null
    }

    // The record names an assignment: the release cleared its own, so this is one whose publication was not known
    // to be written. Its follower may hold files: they are recovered by a full activation.
    if (state.assignment !== null) {
      return null
    }

    // The client is fenced by the generation it is made with, as registerGeneration() would leave it
    const client = target.createClient(prefix, { generation: clean.generation })
    const following = this.#follow({ client, target, prefix, generation: clean.generation, followers, application })

    // The record of the followers is created when a generation is claimed with the mode on: without it, this owner
    // would never get a follower. The full activation claims one.
    if (following !== null && state.record === null) {
      return null
    }

    const replica = new Replica(path, following?.client ?? client, undefined, { position: clean.txid })

    try {
      if ((await replica.localPos()) !== clean.txid) {
        replica.close()
        return null
      }
    } catch (err) {
      replica.close()
      throw err
    }

    this.#databases.set(path, {
      replica,
      url,
      prefix,
      retention: this.#retention ?? target.defaultRetention,
      snapshotTxid: clean.snapshotTxid,
      snapshotAt: clean.snapshotAt,
      maintaining: false,
      released: false,
      awaitingSnapshot: false,
      filling: false,
      following,
      lease,
      activation,
      generation: clean.generation
    })

    return { restored: false, paged: false, uri: null, txid: clean.txid.toString(), reused: true, generation: clean.generation.toString() }
  }

  // What a follower asks the replica before it accepts an assignment, see FollowerStore: whether the token is the
  // generation registered for the object, and the deletions of its namespace
  async inspectFollowed ({ url, objectKey, token }) {
    const target = await this.#getTarget(url)

    if (!target.supportsFollowers) {
      return { registered: false, deleting: false, tombstone: false, deletions: [] }
    }

    // The generation, the assignment, the record and the deletions come from one statement: the cleanup decides from
    // the first two together, and an assignment is accepted for a record and the deletions it knows together
    const { generation, assignment, record, tags } = await target.inspectFollowed(objectKey, namespacePrefix(objectKey))

    return {
      registered: generation !== null && generation === BigInt(token),
      // A deletion which is going on is told by the targets which cannot delete at once: none of them has followers
      deleting: false,
      tombstone: generation === tombstoneGeneration,
      deletions: tags,
      // For the cleanup of the entries: the generation of the replica, and the assignment its record names
      generation: generation === null ? null : generation.toString(),
      assignment,
      // The record the replica has now: an assignment is of that one, see FollowerStore.assign()
      record
    }
  }

  // Whether an owner of this Watt instance uses an assignment, see Following.uses()
  usesAssignment (assignment) {
    for (const database of this.#databases.values()) {
      if (database.following?.uses(assignment)) {
        return true
      }
    }

    // One whose database is closed and whose publication is neither known to be written nor canceled, see
    // #closeDatabase(): it is in use until it is settled, which each question tries again
    if (!this.#unsettled.has(assignment)) {
      return false
    }

    this.#settleUnsettled(assignment)
    return true
  }

  // Tries to settle an assignment a closed database left, unless a try is running. Resolves to whether it is settled.
  #settleUnsettled (assignment) {
    const left = this.#unsettled.get(assignment)

    if (left === undefined) {
      return Promise.resolve(true)
    }

    left.settling ??= left.settle()
      .then(settled => {
        if (settled) {
          this.#unsettled.delete(assignment)
        }

        return settled
      }, err => {
        this.#logger?.debug({ err, assignment }, 'Cannot settle the assignment of a Durable Object to its follower.')
        return false
      })
      .finally(() => {
        left.settling = null
      })

    return left.settling
  }

  // Settles the assignments closed databases left, in the background: a follower asks about one only while it holds
  // its entry, and the next owner may have told it to forget the entry already, so that nobody would ever ask. One
  // loop for all of them, one assignment at a time, for as long as the replicator lives and some are left: the delay
  // between two rounds grows up to a limit, and starts again when a round settled something.
  #settleLater () {
    this.#settlingAll ??= this.#settleAll().finally(() => {
      this.#settlingAll = null

      // One which came as the loop was ending
      if (this.#unsettled.size > 0 && !this.#closed) {
        this.#settleLater()
      }
    })
  }

  async #settleAll () {
    let delay = this.#settleDelay

    while (!this.#closed && this.#unsettled.size > 0) {
      let settled = false

      for (const assignment of Array.from(this.#unsettled.keys())) {
        if (this.#closed) {
          return
        }

        settled = (await this.#settleUnsettled(assignment)) || settled
      }

      if (this.#unsettled.size === 0) {
        return
      }

      delay = settled ? this.#settleDelay : delay
      await sleep(delay, undefined, { ref: false })
      delay = Math.min(delay * 2, maxSettleDelay)
    }
  }

  // The assignments of closed databases which are not settled yet
  get unsettledAssignments () {
    return this.#unsettled.size
  }

  // This replication worker, among the ones its process had: see sameOwner() in the capability
  get session () {
    return this.#session
  }

  // The follower of an assignment asks its owner to release it, see Following.drop()
  dropAssignment (assignment) {
    for (const database of this.#databases.values()) {
      database.following?.drop(assignment)
    }
  }

  // Uploads what a follower of the previous owner holds and the replica does not have, then clears the record which
  // names the follower. Returns the position of the replica afterwards.
  //
  // One follower of the record is enough: a write was confirmed only once all of them saved it. Its answer counts
  // when it comes from the store the record names and has the assignment of the record, made under this record: a
  // member which restarted with an empty disk has another store, and what it holds, nothing, is not what the
  // assignment held. When none answers so, the activation fails, and is tried again by the next call: the object
  // does not start without its writes.
  async #recover ({ target, client, prefix, generation, remote, application }) {
    const record = await target.readFollowers(prefix)

    if (record === null || record.assignment === null) {
      return remote
    }

    let found = null

    for (const follower of record.followers) {
      let sealed

      try {
        // The entry the record names, by its assignment and the ID of the record: see FollowerStore.seal()
        sealed = await this.#followers.seal({ application, member: follower.member, objectKey: prefix, token: generation.toString(), assignment: record.assignment, record: record.id })
      } catch (err) {
        this.#logger?.debug({ err, prefix, member: follower.member }, 'A follower of a Durable Object did not answer.')
        continue
      }

      if (sealed.store !== follower.store) {
        this.#logger?.warn({ prefix, member: follower.member, expected: follower.store, store: sealed.store }, 'A follower of a Durable Object answered from another store: its disk was replaced.')
        continue
      }

      const entry = sealed.entries.find(entry => entry.assignment === record.assignment && entry.recordId === record.id)

      if (entry === undefined) {
        this.#logger?.error({ prefix, member: follower.member, assignment: record.assignment }, 'A follower of a Durable Object does not have the assignment its record names.')
        continue
      }

      found = { follower, entry }
      break
    }

    if (found === null) {
      throw followersUnavailable(prefix)
    }

    const files = found.entry.files.map(({ txid, file }) => ({ txid: BigInt(txid), file })).sort((a, b) => (a.txid < b.txid ? -1 : 1))
    let position = remote
    let uploaded = 0

    for (const { txid, file } of files) {
      // Uploaded already, by the previous owner or by an owner which died while it recovered
      if (txid <= position) {
        continue
      }

      if (txid !== position + 1n) {
        throw followersGap(prefix, position, txid)
      }

      await client.writeLtxFile({ level: 0, minTXID: txid, maxTXID: txid }, (async function * () { yield file })())
      position = txid
      uploaded++
    }

    const { cleared } = await target.clearFollowers(prefix, { id: record.id, revision: record.revision, generation, assignment: record.assignment })

    if (!cleared) {
      throw new Error(`The record of the followers of the Durable Object "${prefix}" changed while its files were recovered.`)
    }

    this.#logger?.info({ prefix, member: found.follower.member, files: uploaded }, 'Recovered the last writes of a Durable Object from its follower.')

    // Nothing depends on the follower anymore: it is told in the background, and forgets on its own otherwise
    Promise.resolve()
      .then(() => this.#followers.forget({ application, member: found.follower.member, objectKey: prefix, assignment: record.assignment }))
      .catch(err => this.#logger?.debug({ err, prefix }, 'A follower of a Durable Object was not told to forget its assignment.'))

    return position
  }

  // Uploads the changes committed so far. Returns the TXID of the replica.
  //
  // With checkpoint, it also returns a checkpoint token, which the owner passes to runCheckpoint() on its own
  // connection, between transactions, so that the next sync continues incrementally from the restarted WAL instead of
  // uploading a snapshot. No sync of the database may run in between: the owner has at most one sync in flight, and
  // the maintenance it would make due is postponed to the next sync, so that its read transaction does not keep the
  // checkpoint from completing.
  //
  // activation, when given, is the one which asks: the sync of another activation uploads nothing.
  sync ({ path, checkpoint = false, activation = null }) {
    const start = process.hrtime.bigint()

    return this.#run(path, async database => {
      this.#metrics.syncQueued(start)

      if (!database || database.released || (activation !== null && database.activation !== activation)) {
        throw inactive(path)
      }

      const prepared = await whileReplicaChanges(async () => checkpoint ? database.replica.prepareCheckpoint() : (await database.replica.sync(), null))
      const txid = await whileReplicaChanges(() => database.replica.pos())

      if (!checkpoint && !database.filling && this.#snapshotDue(database, txid)) {
        this.#scheduleMaintenance(path, database)
      }

      return prepared ? { txid: txid.toString(), checkpoint: prepared } : { txid: txid.toString() }
    })
  }

  // Uploads the last changes of a database, which its owner closed. Returns once they are uploaded, so that the owner
  // can release its lease. If the database changed since its last snapshot, a final snapshot is taken afterwards, in
  // the background, and the database is closed once it is done. The snapshot is fenced like any upload, so it is
  // rejected if a new owner took over in the meantime.
  //
  // activation, when given, is the one which releases: the release of another activation, i.e. one which arrives
  // after the database was activated again, closes nothing. Returns { clean } for the database it released, and
  // null when there was none.
  release ({ path, activation = null }) {
    return this.#run(path, async database => {
      if (!database || database.released || (activation !== null && database.activation !== activation)) {
        return null
      }

      database.released = true
      this.#releasing++
      let txid
      let settled = false
      // Before anything is closed: a restore page by page which did not end leaves a database which is not whole
      const whole = !database.filling

      try {
        await whileReplicaChanges(() => database.replica.sync())
        // The files a follower holds are uploaded, and its record cleared, before the owner releases its lease: the
        // next owner has nothing to recover
        settled = database.following ? await database.following.release() : true
        txid = await whileReplicaChanges(() => database.replica.pos())
      } catch (err) {
        this.#closeDatabase(path, database)
        throw err
      } finally {
        this.#releasing--
      }

      // The release is clean: the next activation of this database, by the owner which had it, may keep its
      // generation, see #reuse(). With a follower, only when the record names no assignment anymore and no
      // publication is left which might still be written: nothing is recovered by an activation which reuses.
      const clean = whole && settled && database.lease !== undefined

      if (clean) {
        this.#rememberClean(path, { lease: database.lease, generation: database.generation, followed: Boolean(database.following), txid, url: database.url, prefix: database.prefix, snapshotTxid: database.snapshotTxid, snapshotAt: database.snapshotAt })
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

      return { clean }
    })
  }

  // The clean releases are kept for as many databases as this: past it the oldest is forgotten, and its object
  // activates in full
  #rememberClean (path, release) {
    this.#clean.delete(path)
    this.#clean.set(path, release)

    if (this.#clean.size > maxCleanReleases) {
      this.#clean.delete(this.#clean.keys().next().value)
    }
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
    this.#closed = true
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

          // The small files of the syncs are uploaded together when several wait, see PostgresTarget.batchUploads()
          if (this.#batchUploads) {
            target.batchUploads?.({ onBatch: files => this.#metrics.uploaded?.(files) })
          }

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
      await whileReplicaChanges(() => replica.restore({ outputPath: path }))
      this.#metrics.restored(false, start)
      return { filled: null, size: null }
    }

    const result = await whileReplicaChanges(() => replica.restorePaged({ ...options, onMiss: (pgno, pages, milliseconds) => this.#metrics.pageMissed(milliseconds) }))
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

    // The assignments it leaves unsettled are kept: a follower which asks about them must not delete their entries
    for (const { id, settle, ready } of database.following?.unsettled() ?? []) {
      this.#unsettled.set(id, { settle, settling: null })
      this.#settleLater()
      // One which is being published is settled as soon as its publication ends, whatever the loop waits for
      ready?.then(() => this.#settleUnsettled(id))
    }

    database.following?.close()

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
      // A snapshot and the retention read the replica: the files a follower holds are uploaded first
      await database.following?.drain()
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
