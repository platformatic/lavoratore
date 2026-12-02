import { BaseCapability } from '@platformatic/basic'
import { ensureLoggableError } from '@platformatic/foundation'
import { getMessaging, getPrometheus } from '@platformatic/globals'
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

    const { snapshotTxids, snapshotInterval, retention, pagedRestore, maxRestoreBytes, maxReleaseSnapshots } = this.config.replication
    const replicator = new Replicator({
      maxReleaseSnapshots,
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

    getMessaging().handle({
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
