import {
  BaseCapability,
  buildAdditionalServerOptions,
  buildListenOptions,
  cleanBasePath,
  ensureTrailingSlash,
  errors,
  getServerUrl,
  injectViaRequest
} from '@platformatic/basic'
import { ensureLoggableError, kMetadata } from '@platformatic/foundation'
import { getPrometheus } from '@platformatic/globals'
import inject from 'light-my-request'
import { createServer as createHttpServer } from 'node:http'
import { createServer as createHttpsServer } from 'node:https'
import { existsSync } from 'node:fs'
import { readFile } from 'node:fs/promises'
import { dirname, resolve } from 'node:path'
import { durableObjectExports, externalBindings, resolveCaposquadra, resolveDurableObjectsConfig } from './durable/config.js'
import { toRequest, writeResponse } from './http.js'
import { resolveKVConfig, resolveKVNamespaces } from './kv/config.js'
import { resolveR2Buckets } from './r2/config.js'
import { hasQueues, kQueueClass, resolveQueuesConfig } from './queues/config.js'
import { WorkerRunner } from './runner.js'
import { version } from './schema.js'
import { UpgradeHandler, writeRawError, writeRawResponse } from './websocket.js'
import { loadDevVars, loadWranglerConfig } from './wrangler.js'

const entrypointCandidates = ['src/index', 'src/worker', 'index', 'worker'].flatMap(base =>
  ['js', 'mjs', 'ts', 'mts'].map(ext => `${base}.${ext}`)
)

async function findEntrypoint (root) {
  try {
    const { main } = JSON.parse(await readFile(resolve(root, 'package.json'), 'utf-8'))

    if (typeof main === 'string') {
      return resolve(root, main)
    }
  } catch {
    // No package.json, continue with autodetection
  }

  const candidate = entrypointCandidates.find(file => existsSync(resolve(root, file)))
  return candidate ? resolve(root, candidate) : null
}

export class LavoratoreCapability extends BaseCapability {
  #runner
  #server
  #handler
  #upgrades
  #basePath
  #crons

  constructor (root, config, context) {
    super('lavoratore', version, root, config, context)

    const { storage, placement } = config.lavoratore?.durableObjects ?? {}

    // The replication application starts before this one and stops after it, so that the last writes are replicated
    if (storage?.replica) {
      this.#addDependency(storage.replication ?? 'lavoratore-replication')
    }

    // lavoratore-caposquadra must be running to register the member of the Watt instance, and keeps refreshing it until
    // this application stops
    if (placement?.type === 'coordinator') {
      const caposquadra = resolveCaposquadra(placement.caposquadra, this.#applications())

      if (caposquadra) {
        this.#addDependency(caposquadra)
      }
    }

    this.#crons = []
    this.#handler = this.#handle.bind(this)
  }

  async start ({ listen }) {
    // Make this idempotent
    if (this.url) {
      return this.url
    }

    if (this.#runner) {
      if (listen) {
        await this._listen()
      }

      return this.url
    }

    await super._start({ listen })

    const config = this.config
    const command = config.application.commands[this.isProduction ? 'production' : 'development']

    if (command) {
      return this.startWithCommand(command)
    }

    this.#basePath = config.application?.basePath
      ? ensureTrailingSlash(cleanBasePath(config.application.basePath))
      : undefined

    this.registerGlobals({ basePath: this.#basePath })

    const options = config.lavoratore
    const { path, config: wrangler } = await loadWranglerConfig(this.root, options.configFile, options.environment)

    // As in Wrangler, the entrypoint in the configuration file is relative to the file itself
    let entrypoint
    if (options.main) {
      entrypoint = resolve(this.root, options.main)
    } else if (wrangler.main) {
      entrypoint = resolve(dirname(path), wrangler.main)
    } else {
      entrypoint = await findEntrypoint(this.root)
    }

    if (!entrypoint) {
      throw new Error(
        `The application "${this.applicationId}" has no Worker entrypoint. Set "lavoratore.main" in the application configuration file, or "main" in the package.json or Wrangler configuration file.`
      )
    }

    const vars = {
      ...wrangler.vars,
      ...(this.isProduction ? {} : await loadDevVars(this.root, options.environment)),
      ...options.vars
    }

    this.#crons = options.crons ?? wrangler.triggers?.crons ?? []

    const services = Object.fromEntries((wrangler.services ?? []).map(({ binding, service, entrypoint }) => [binding, { service, entrypoint }]))

    for (const [binding, service] of Object.entries(options.services ?? {})) {
      services[binding] = typeof service === 'string' ? { service } : service
    }

    const loaders = new Set([...(wrangler.worker_loaders ?? []).map(({ binding }) => binding), ...(options.workerLoaders ?? [])])

    const kvNamespaces = resolveKVNamespaces({ wrangler, options: options.kvNamespaces })
    const kv = Object.keys(kvNamespaces).length > 0 ? resolveKVConfig({ root: this.root, options: options.kv }) : null
    const r2Buckets = resolveR2Buckets(wrangler.r2_buckets, options.r2Buckets)

    // Queues are stored by internal Durable Objects
    let queues = null

    if (hasQueues(wrangler, options.queues)) {
      queues = resolveQueuesConfig({ application: this.applicationId, wrangler, options: options.queues, logger: this.logger })
    }

    let durableObjects = null

    if (wrangler.durable_objects || wrangler.migrations || durableObjectExports(wrangler).length > 0 || options.durableObjects || queues) {
      durableObjects = resolveDurableObjectsConfig({
        application: this.applicationId,
        applications: this.#applications(),
        root: this.root,
        wrangler,
        options: options.durableObjects,
        internalClasses: queues?.hosted.size > 0 ? [kQueueClass] : []
      })
    }

    // As on Cloudflare, a class cannot be deleted while another application still binds to it, by any of its names: the
    // host checks the bindings of the other applications against the plan, which knows the previous names
    if (durableObjects?.declaration.kind === 'exports' && durableObjects.declaration.deleted.size > 0) {
      durableObjects.externalBindings = await this.#externalBindings()
    }

    // Logged once for the application, by its first worker
    if (durableObjects?.placement.type === 'coordinator' && !durableObjects.placement.caposquadra && !this.workerId) {
      this.logger.warn(
        'The Watt instance has no lavoratore-caposquadra application, so every thread of this application refreshes the record of the Watt instance and delivers alarms. Add @platformatic/lavoratore-caposquadra to the applications of the Watt instance.'
      )
    }

    const runner = new WorkerRunner({
      entrypoint,
      wrangler,
      vars,
      services,
      loaders,
      r2Buckets,
      dynamicWorkerIdleTimeout: options.dynamicWorkerIdleTimeout,
      durableObjects,
      kvNamespaces,
      kv,
      queues,
      prometheus: getPrometheus({ throwOnMissing: false }),
      logger: this.logger
    })
    await runner.start()
    this.#runner = runner

    if (listen) {
      await this._listen()
    }

    await this._collectMetrics()
    return this.url
  }

  async stop () {
    await super.stop()

    if (this.childManager) {
      return this.stopCommand()
    }

    // Upgraded connections are not tracked by the server
    await this.#upgrades?.close()

    if (this.#server?.listening) {
      await this._closeServer(this.#server)
    }

    await this.#runner?.stop()
  }

  async build () {
    const command = this.config.application?.commands?.build

    if (!command) {
      this.logger.debug('No "application.commands.build" configuration value specified. Skipping build ...')
      return
    }

    return this.buildWithCommand(command, null)
  }

  async inject (injectParams, onInject) {
    const res = this.childManager
      ? await injectViaRequest(this.url, injectParams, onInject)
      : await inject(this.#handler, injectParams, onInject)

    /* c8 ignore next 3 */
    if (onInject) {
      return
    }

    // Since inject might be called from the main thread directly via ITC, let's clean it up
    const { statusCode, headers, body, payload, rawPayload } = res
    return { statusCode, headers, body, payload, rawPayload }
  }

  async getScheduledTasks () {
    return this.#crons.map((cron, index) => ({ id: String(index), cron, tasks: [cron] }))
  }

  async runScheduledTasks (scheduleId, scheduledTime) {
    const cron = this.#crons[scheduleId]

    if (typeof cron !== 'string') {
      throw new errors.ScheduledTaskGroupNotFound(scheduleId)
    }

    await this.#runner.scheduled(cron, scheduledTime)
    return [cron]
  }

  getMeta () {
    return {
      gateway: {
        tcp: typeof this.url !== 'undefined',
        url: this.url,
        prefix: this.basePath ?? this.#basePath,
        wantsAbsoluteUrls: false,
        needsRootTrailingSlash: false
      },
      connectionStrings: this.connectionString ? [this.connectionString] : []
    }
  }

  async getDispatchTarget () {
    return this.childManager ? this.getUrl() : this.#handler
  }

  getDispatchFunc () {
    return this.#handler
  }

  async getWatchConfig () {
    const watchConfig = await super.getWatchConfig()

    // Ignore the local storage of Wrangler and of Durable Objects
    if (watchConfig.enabled && !watchConfig.ignore) {
      watchConfig.ignore = ['.wrangler', '.wrangler/*', '.wrangler/**/*', '.lavoratore', '.lavoratore/*', '.lavoratore/**/*']
    }

    return watchConfig
  }

  async _listen () {
    /* c8 ignore next 3 */
    if (this.url) {
      return this.url
    }

    const serverOptions = this.serverConfig
    const { backlog, ...httpsOptions } = await buildAdditionalServerOptions(serverOptions)

    this.#server = serverOptions?.https
      ? createHttpsServer(httpsOptions, this.#handler)
      : createHttpServer(this.#handler)

    this.#upgrades = new UpgradeHandler()
    this.#server.on('upgrade', (req, socket, head) => this.#upgrade(req, socket, head))

    await new Promise((resolve, reject) => {
      this.#server.once('error', reject)
      this.#server.listen({ ...buildListenOptions(serverOptions), backlog }, () => {
        this.#server.removeListener('error', reject)
        resolve()
      })
    })

    this.url = getServerUrl(this.#server)
    return this.url
  }

  #addDependency (id) {
    if (!this.dependencies.includes(id)) {
      this.dependencies = [...this.dependencies, id]
    }
  }

  #applications () {
    return this.runtimeConfig.applications?.map(application => application.id)
  }

  // Bindings to the Durable Objects of another application are resolved within the Watt instance, so the other
  // applications of the Watt instance are all the possible callers. Their configurations are read as their threads do,
  // with the same precedence between the Wrangler and the application configuration files.
  async #externalBindings () {
    // Imported lazily, since index.js exports the capability
    const { loadConfiguration } = await import('../index.js')
    const references = []

    for (const application of this.runtimeConfig.applications ?? []) {
      if (application.id === this.applicationId || !application.config) {
        continue
      }

      let config

      try {
        config = await loadConfiguration(application.config)
      } catch {
        // Not a Lavoratore application
        continue
      }

      if (!config?.lavoratore) {
        continue
      }

      const options = config.lavoratore
      const { config: wrangler } = await loadWranglerConfig(config[kMetadata].root, options.configFile, options.environment)
      references.push(...externalBindings(application.id, this.applicationId, wrangler, options.durableObjects))
    }

    return references
  }

  async #handle (req, res) {
    if (this.closing && req.httpVersionMajor !== 2) {
      res.setHeader('connection', 'close')
    }

    try {
      const response = await this.#runner.fetch(toRequest(req, res))
      await writeResponse(res, response)
    } catch (err) {
      this.logger.error({ err: ensureLoggableError(err) }, 'The Worker failed to handle the request.')

      if (res.headersSent) {
        res.destroy(err)
        return
      }

      res.writeHead(500, { 'content-type': 'text/plain' })
      res.end('Internal Server Error')
    }
  }

  // Upgrade requests are handled by the Worker like any other request, without a body. A 101 Response with a webSocket
  // completes the upgrade, any other response is sent as is and the connection is closed.
  async #upgrade (req, socket, head) {
    socket.on('error', err => {
      this.logger.debug({ err: ensureLoggableError(err) }, 'An upgraded connection failed.')
    })

    if (this.closing) {
      writeRawError(socket, 503)
      return
    }

    try {
      const response = await this.#runner.fetch(toRequest(req, socket, false))

      if (!this.#upgrades.upgrade(req, socket, head, response)) {
        await writeRawResponse(socket, response)
      }
    } catch (err) {
      this.logger.error({ err: ensureLoggableError(err) }, 'The Worker failed to handle the upgrade request.')
      writeRawError(socket, 500)
    }
  }
}
