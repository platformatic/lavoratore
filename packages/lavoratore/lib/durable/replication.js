import { getMessaging } from '@platformatic/globals'
import { kClassDeleted, kReservationExpired, ownershipLost, unavailable } from './errors.js'

const kGenerationSuperseded = 'ERR_GENERATION_SUPERSEDED'
const kNamespaceDeleted = 'PLT_LAVORATORE_NAMESPACE_DELETED'
const defaultWorkersTimeout = 30000

// Replicates the databases of the objects through the replication application, which runs
// @platformatic/lavoratore-replication in its own thread. Each object has its own replica, whose prefix is the object
// key, and the lease token of the owner is the generation of the replica.
export class Replication {
  #application
  #url
  #messaging
  #workersTimeout

  constructor ({ application, url, messaging = null, workersTimeout = defaultWorkersTimeout }) {
    this.#application = application
    this.#url = url
    this.#messaging = messaging
    this.#workersTimeout = workersTimeout
  }

  // Registers the token of the new owner, then restores the database unless the local copy is current. Fails with an
  // error carrying the generation of the replica when it is higher than the token.
  //
  // reservation is the one of the move which brought the object here, see reserve(): the activation fails, without
  // restoring anything, when it expired.
  //
  // followers tells that the owner may confirm its writes on a follower, see Replicator.activate(), and application is
  // the Lavoratore application the replication application reaches the members through.
  //
  // resumes is the token of the lease before, when the registry told that this owner released it and nobody acquired
  // it since: the activation may then keep the generation of the replica, see Replicator.activate().
  //
  // kept tells that this owner held the lease of the token since it released the database, i.e. that the object was
  // dormant: nothing is read from the replica then, see Replicator.activate().
  //
  // activation names the activation, see Instance: sync() and release() carry it.
  async activate ({ objectKey, path, token, activation = null, resumes = null, kept = false, reservation = null, followers = null, application = null }) {
    try {
      return await this.#send('activate', { path, url: this.#url, prefix: objectKey, token: String(token), steps: true, ...(activation === null ? {} : { activation }), ...(resumes === null ? {} : { resumes: String(resumes) }), ...(kept ? { kept: true } : {}), ...(reservation === null ? {} : { reservation }), ...(followers === null ? {} : { followers }), ...(application === null ? {} : { application }) })
    } catch (err) {
      if (err.code === kReservationExpired) {
        const error = new Error(err.message)
        error.code = kReservationExpired
        error.notStarted = true
        throw error
      }

      if (err.code === kGenerationSuperseded) {
        const error = ownershipLost(objectKey)
        error.generation = Number(err.generation)
        throw error
      }

      if (err.code === kNamespaceDeleted) {
        const error = new Error(`The Durable Object "${objectKey}" belongs to a deleted namespace.`)
        error.code = kClassDeleted
        error.notStarted = false
        throw error
      }

      throw this.#unavailable(err, `Cannot restore the Durable Object "${objectKey}"`, true)
    }
  }

  // A call to this Watt instance as a follower, served by the store of its replication application: see FollowerStore.
  // path is where the store is, and application the one whose switch allows followers.
  async follower (method, { path, application, request = undefined, ...rest }) {
    try {
      return await this.#send(`follower:${method}`, { path, url: this.#url, application, ...(request === undefined ? {} : { request }), ...rest })
    } catch (err) {
      if (err.message?.includes('No workers available') || String(err.code).endsWith('_HANDLER_NOT_FOUND')) {
        throw this.#unavailable(err, 'This member cannot follow Durable Objects', true)
      }

      throw err
    }
  }

  // The switch which tells whether the owners of an application may use followers, as { on, number }, kept next to
  // the catalog. It is off until the command turns it on.
  async loadFollowersSwitch (application) {
    const { document, version } = await this.#send('loadCatalog', { url: this.#url, application: `${application}:followers` })
    return { on: document?.on === true, number: document?.revision ?? 0, version }
  }

  // Turns the switch on or off, unless another writer changed it meanwhile: returns whether it was written
  async commitFollowersSwitch (application, { on, number, version }) {
    const result = await this.#send('commitCatalog', { url: this.#url, application: `${application}:followers`, document: { on, revision: number }, version })
    return result.committed
  }

  // Resolves to a checkpoint token, with checkpoint, or null
  //
  // activation is the one which asks, here and in release(): what another activation of the object asked, and
  // arrives late, does nothing.
  async sync ({ objectKey, path, checkpoint = false, activation = null }) {
    try {
      const result = await this.#send('sync', { path, checkpoint, ...(activation === null ? {} : { activation }) })
      return result?.checkpoint ?? null
    } catch (err) {
      if (err.code === kGenerationSuperseded) {
        throw ownershipLost(objectKey)
      }

      throw this.#unavailable(err, `Cannot replicate the Durable Object "${objectKey}"`)
    }
  }

  async release ({ objectKey, path, activation = null }) {
    try {
      await this.#send('release', { path, ...(activation === null ? {} : { activation }) })
    } catch (err) {
      if (err.code === kGenerationSuperseded) {
        throw ownershipLost(objectKey)
      }

      throw this.#unavailable(err, `Cannot replicate the Durable Object "${objectKey}"`)
    }
  }

  // Reserves the bytes of the restore of an object which is about to move to this Watt instance, in the budget the
  // replication application keeps for all its applications (see RestoreBudget, in @platformatic/lavoratore-replication).
  // Returns { reservation }, the ID its activation must carry, null when there is no limit, or
  // { refused: true, waiter }. A replication application without the budget admits everything, with no reservation,
  // and says so: unsupported.
  async reserve ({ objectKey, bytes = null, wait = false, waiter = null, attempt = null }) {
    try {
      return await this.#send('reserve', { prefix: objectKey, bytes, wait, waiter, attempt })
    } catch (err) {
      if (String(err.code).endsWith('_HANDLER_NOT_FOUND')) {
        return { reservation: null, unsupported: true }
      }

      throw this.#unavailable(err, `Cannot reserve the restore of the Durable Object "${objectKey}"`)
    }
  }

  // Keeps a waiter left by reserve(), or gives up a waiter or a reservation
  async renewReservation (id) {
    try {
      return await this.#send('renewReservation', { id })
    } catch (err) {
      throw this.#unavailable(err, 'Cannot renew the reservation of a restore')
    }
  }

  async cancelReservation (id) {
    try {
      return await this.#send('cancelReservation', { id })
    } catch (err) {
      throw this.#unavailable(err, 'Cannot cancel the reservation of a restore')
    }
  }

  // The uploads in flight in the replication application, for the whole Watt instance: they outlive the threads which
  // asked for them. A replication application without the handler reports none, so that the drains of a Watt instance
  // upgraded in part do not fail.
  async pending () {
    try {
      return await this.#send('pending', {})
    } catch (err) {
      if (String(err.code).endsWith('_HANDLER_NOT_FOUND')) {
        return { uploads: 0, unsupported: true }
      }

      throw this.#unavailable(err, 'Cannot count the uploads in flight')
    }
  }

  // Deletes the replicas of a namespace deleted by a migration, once for all the threads and Watt instances. Returns
  // the number of deleted replicas, or null if the deletion already happened.
  async deleteNamespace ({ application, keyId, tag }) {
    try {
      const result = await this.#send('deleteNamespace', { url: this.#url, prefix: `${application}/${keyId}/`, tag })
      return result?.deleted ?? null
    } catch (err) {
      throw this.#unavailable(err, `Cannot delete the replicas of the Durable Object namespace "${application}/${keyId}"`)
    }
  }

  // The catalog of the namespaces, stored in the replica. Returns { document, version }.
  async loadCatalog (application) {
    try {
      return await this.#send('loadCatalog', { url: this.#url, application })
    } catch (err) {
      throw this.#unavailable(err, `Cannot load the Durable Objects catalog of the application "${application}"`)
    }
  }

  // Returns whether the catalog was written, i.e. no other writer changed it since version was loaded
  async commitCatalog (application, document, version) {
    try {
      const result = await this.#send('commitCatalog', { url: this.#url, application, document, version })
      return result.committed
    } catch (err) {
      throw this.#unavailable(err, `Cannot write the Durable Objects catalog of the application "${application}"`)
    }
  }

  // The runtime announces the workers of the other applications to this thread over a channel of its own, which the
  // replication application, started before this one as its dependency, can reach this thread after the start of this
  // application: a message sent in between fails with "No workers available". The first messages wait for the
  // announcement, as do those sent while the replication application restarts; after the timeout they fail as today.
  async #send (name, message) {
    const messaging = this.#messaging ?? getMessaging()

    if (messaging.getWorkers(this.#application).length === 0) {
      await this.#waitForWorkers(messaging)
    }

    return messaging.send(this.#application, name, message)
  }

  #waitForWorkers (messaging) {
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        unsubscribe()
        reject(new Error('No workers available'))
      }, this.#workersTimeout)

      const unsubscribe = messaging.onWorkersChange(() => {
        if (messaging.getWorkers(this.#application).length > 0) {
          clearTimeout(timer)
          unsubscribe()
          resolve()
        }
      })
    })
  }

  #unavailable (err, message, notStarted = false) {
    const cause = err.message?.includes('No workers available')
      ? `the application "${this.#application}" is not running. Add @platformatic/lavoratore-replication to the applications of the Watt instance`
      : err.message

    return unavailable(`${message}: ${cause}`, notStarted)
  }
}
