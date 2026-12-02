import { BaseCapability } from '@platformatic/basic'
import { ensureLoggableError } from '@platformatic/foundation'
import { getMessaging, getPrometheus } from '@platformatic/globals'
import { cleanupFollowed } from './follower-cleanup.js'
import { FollowerStore, FollowerSwitch } from './follower-store.js'
import { createMetrics } from './metrics.js'
import { Replicator } from './replicator.js'
import { version } from './schema.js'

// Errors cross threads through messaging, which keeps their message and code
function serializable (err) {
  const error = new Error(err.message)

  if (err.code) {
    error.code = err.code
  }

  if (err.generation !== undefined) {
    error.generation = err.generation.toString()
  }

  return error
}

// The message a Lavoratore application handles to reach a member which follows its objects, or which it follows:
// { member, method, request }
export const kFollowerCallMessage = 'plt:lavoratore:follower:call'
// The calls a follower serves, see FollowerStore, and the two it makes to the owner of an entry: whether the owner
// uses its assignment, and that it must release it
const followerCalls = ['assign', 'append', 'trim', 'forget', 'seal', 'using', 'drop']

// The process this thread runs in, as the members tell theirs: see processIncarnation() in @platformatic/lavoratore
function processIncarnation () {
  return { pid: process.pid, started: Math.round(Date.now() - process.uptime() * 1000) }
}

// How long a copy of the switch of the followers is good for, see FollowerSwitch
const switchLifetime = 10000

// The document which holds the switch of the followers of an application, next to its catalog in the replica
export function followersSwitchKey (application) {
  return `${application}:followers`
}

// A Watt application which replicates the databases of the Durable Objects of all the Lavoratore applications of the
// Watt instance, off their threads. It has no HTTP server: hosts call it through messaging.
export class ReplicationCapability extends BaseCapability {
  #replicator

  constructor (root, config, context) {
    super('lavoratore-replication', version, root, config, context)
  }

  async start () {
    if (this.#replicator) {
      return
    }

    await super._start({ listen: false })

    const { snapshotTxids, snapshotInterval, retention, pagedRestore, maxRestoreBytes, maxReleaseSnapshots, batchUploads } = this.config.replication

    // The members which follow the owners of this Watt instance are reached through the Lavoratore application of the
    // object, which holds the sessions with the other members
    const followers = {}

    for (const method of followerCalls) {
      followers[method] = ({ application, member, ...request }) => getMessaging().send(application, kFollowerCallMessage, { member, method, request })
    }

    const replicator = new Replicator({
      followers,
      maxReleaseSnapshots,
      batchUploads,
      snapshotTxids,
      snapshotInterval,
      retention,
      pagedRestore,
      maxRestoreBytes: maxRestoreBytes > 0 ? maxRestoreBytes : null,
      logger: this.logger,
      metrics: createMetrics(getPrometheus({ throwOnMissing: false }))
    })

    const handle = fn => async message => {
      try {
        return await fn(message)
      } catch (err) {
        this.logger.debug({ err: ensureLoggableError(err), path: message?.path }, 'A replication operation failed.')
        throw serializable(err)
      }
    }

    // The uploads in flight outlive the threads which asked for them: a drain of the Watt instance waits for them
    let uploads = 0
    const counted = fn => async message => {
      uploads++

      try {
        return await fn(message)
      } finally {
        uploads--
      }
    }

    // What this Watt instance keeps as a follower: a store for each storage path, i.e. for each Lavoratore application,
    // with the copy of the switch which tells whether its owners may use followers
    const followed = new Map()

    const followerOf = ({ path, url, application }) => {
      let follower = followed.get(path)

      if (!follower) {
        const copy = new FollowerSwitch({
          lifetime: switchLifetime,
          async read () {
            const { document } = await replicator.loadCatalog({ url, application: followersSwitchKey(application) })
            return { on: document?.on === true, number: document?.revision ?? 0 }
          }
        })
        const store = new FollowerStore({
          path,
          inspect: ({ objectKey, token }) => replicator.inspectFollowed({ url, objectKey, token }),
          allows: number => copy.allows(number)
        })

        follower = { store, copy, opened: store.open(), refreshed: 0 }
        followed.set(path, follower)
        // A store which did not open, e.g. for a sync which failed, is opened again by the next request: the ones
        // which came meanwhile share this failure
        const created = follower
        created.opened.catch(() => {
          if (followed.get(path) === created) {
            followed.delete(path)
          }
        })
      }

      return follower
    }

    // The copy of the switch is read again when half of its time passed, and before anything which needs it when it
    // does not allow: an owner which knows a later switch is not refused for a copy which is merely old
    const withSwitch = async (follower, number) => {
      const now = performance.now()

      if (!follower.copy.allows(number)) {
        await follower.copy.refresh()
        follower.refreshed = performance.now()
      } else if (now - follower.refreshed > switchLifetime / 2) {
        follower.refreshed = now
        follower.copy.refresh().catch(err => this.logger.debug({ err: ensureLoggableError(err) }, 'Cannot read the switch of the followers.'))
      }
    }

    const follow = method => handle(async ({ request, ...where }) => {
      const follower = followerOf(where)
      await follower.opened

      if (method === 'assign' || method === 'append') {
        await withSwitch(follower, request.switchNumber)
      }

      return follower.store[method](request)
    })

    // Deletes the entries this member keeps for nothing, and returns the ones which stay, each with whether only a
    // takeover can end it, i.e. whether the process which made it is gone. See "When a follower deletes an entry" in
    // docs/design/follower-writes.md.
    const cleanup = async ({ path, url, application }) => {
      const follower = followerOf({ path, url, application })
      await follower.opened

      const remaining = await cleanupFollowed({
        store: follower.store,
        inspect: entry => replicator.inspectFollowed({ url, objectKey: entry.objectKey, token: entry.token }),
        using: request => followers.using({ application, ...request }),
        drop: request => followers.drop({ application, ...request }),
        logger: this.logger
      })

      return { store: follower.store.id, remaining }
    }

    getMessaging().handle({
      'follower:cleanup': handle(cleanup),
      // Asked by a follower to the owner of one of its entries
      'follower:using': handle(async ({ request }) => ({ inUse: replicator.usesAssignment(request.assignment), owner: { ...processIncarnation(), session: replicator.session } })),
      'follower:drop': handle(async ({ request }) => {
        replicator.dropAssignment(request.assignment)
        return {}
      }),
      'follower:assign': follow('assign'),
      'follower:append': follow('append'),
      'follower:trim': follow('trim'),
      'follower:forget': follow('forget'),
      'follower:seal': follow('seal'),
      // What this member holds as a follower, for its drain and its cleanup, and whether it takes new assignments
      'follower:entries': handle(async where => {
        const follower = followerOf(where)
        await follower.opened
        return { store: follower.store.id, entries: await follower.store.entries() }
      }),
      'follower:draining': handle(async ({ draining, ...where }) => {
        const follower = followerOf(where)
        await follower.opened
        follower.store.draining = draining
        return { store: follower.store.id }
      }),
      activate: handle(async message => ({ ...await replicator.activate(message), supportsNormal: true })),
      // The restores the moves of objects to this Watt instance ask for, see RestoreBudget
      reserve: handle(message => replicator.reserve(message)),
      renewReservation: handle(message => replicator.renewReservation(message)),
      cancelReservation: handle(message => replicator.cancelReservation(message)),
      sync: handle(counted(message => replicator.sync(message))),
      release: handle(counted(message => replicator.release(message))),
      deleteNamespace: handle(message => replicator.deleteNamespace(message)),
      loadCatalog: handle(message => replicator.loadCatalog(message)),
      commitCatalog: handle(message => replicator.commitCatalog(message)),
      pending: () => ({ uploads })
    })

    this.#replicator = replicator
    await this._collectMetrics()
  }

  async stop () {
    await super.stop()
    await this.#replicator?.close()
    this.#replicator = null
  }

  async inject () {
    throw new Error('The replication application has no HTTP server.')
  }

  getMeta () {
    return {}
  }
}
