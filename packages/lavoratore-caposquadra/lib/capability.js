import { BaseCapability } from '@platformatic/basic'
import { ensureLoggableError } from '@platformatic/foundation'
import { getManagement, getMessaging } from '@platformatic/globals'
import { kJoinMessage } from '@platformatic/lavoratore/lib/durable/caposquadra.js'
import { Caposquadra } from './caposquadra.js'
import { version } from './schema.js'

// A Watt application which runs the coordinator members and the alarm schedulers of all the Lavoratore applications of
// the Watt instance. It has no HTTP server: the workers of the Lavoratore applications join it through messaging, and
// it reads their state through the management API.
export class CaposquadraCapability extends BaseCapability {
  #caposquadra

  constructor (root, config, context) {
    super('lavoratore-caposquadra', version, root, config, context)
  }

  async start () {
    if (this.#caposquadra) {
      return
    }

    await super._start({ listen: false })

    const management = getManagement({ throwOnMissing: false })

    if (!management) {
      throw new Error(`The application "${this.applicationId}" needs access to the management API. Set "management": true in its entry of the Watt instance applications.`)
    }

    const caposquadra = new Caposquadra({
      id: this.applicationId,
      management,
      messaging: getMessaging(),
      logger: this.logger,
      applicationLabel: this.runtimeConfig.metrics?.applicationLabel || 'applicationId',
      commandTimeout: this.config.caposquadra.commandTimeout
    })

    getMessaging().handle({
      [kJoinMessage]: async options => {
        try {
          return await caposquadra.join(options)
        } catch (err) {
          this.logger.error({ err: ensureLoggableError(err), application: options?.application }, 'A Lavoratore application cannot join.')

          // Errors cross threads through messaging, which keeps their message
          throw new Error(err.message)
        }
      }
    })

    this.#caposquadra = caposquadra
    await caposquadra.start()
  }

  async stop () {
    await super.stop()
    await this.#caposquadra?.close()
    this.#caposquadra = null
  }

  async inject () {
    throw new Error('The lavoratore-caposquadra application has no HTTP server.')
  }

  getMeta () {
    return {}
  }
}
