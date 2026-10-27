import { getMessaging } from '@platformatic/globals'
import { ownershipLost, unavailable } from './errors.js'

const kGenerationSuperseded = 'ERR_GENERATION_SUPERSEDED'

// Replicates the databases of the objects through the replication application, which runs
// @platformatic/lavoratore-replication in its own thread. Each object has its own replica, whose prefix is the object
// key, and the lease token of the owner is the generation of the replica.
export class Replication {
  #application
  #url

  constructor ({ application, url }) {
    this.#application = application
    this.#url = url
  }

  // Registers the token of the new owner, then restores the database unless the local copy is current. Fails with an
  // error carrying the generation of the replica when it is higher than the token.
  async activate ({ objectKey, path, token }) {
    try {
      return await this.#send('activate', { path, url: this.#url, prefix: objectKey, token: String(token) })
    } catch (err) {
      if (err.code === kGenerationSuperseded) {
        const error = ownershipLost(objectKey)
        error.generation = Number(err.generation)
        throw error
      }

      throw this.#unavailable(objectKey, err, 'restore', true)
    }
  }

  async sync ({ objectKey, path }) {
    try {
      await this.#send('sync', { path })
    } catch (err) {
      if (err.code === kGenerationSuperseded) {
        throw ownershipLost(objectKey)
      }

      throw this.#unavailable(objectKey, err, 'replicate')
    }
  }

  async release ({ objectKey, path }) {
    try {
      await this.#send('release', { path })
    } catch (err) {
      throw this.#unavailable(objectKey, err, 'replicate')
    }
  }

  #send (name, message) {
    return getMessaging().send(this.#application, name, message)
  }

  #unavailable (objectKey, err, action, notStarted = false) {
    const cause = err.message?.includes('No workers available')
      ? `the application "${this.#application}" is not running. Add @platformatic/lavoratore-replication to the applications of the Watt instance`
      : err.message

    return unavailable(`Cannot ${action} the Durable Object "${objectKey}": ${cause}`, notStarted)
  }
}
