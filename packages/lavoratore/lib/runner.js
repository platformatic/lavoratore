import { importFile } from '@platformatic/basic'
import { ensureLoggableError } from '@platformatic/foundation'
import { existsSync } from 'node:fs'
import { DurableObjectHost, handleOrchestration } from './durable/host.js'
import { createMetrics } from './durable/metrics.js'
import { idFromName } from './durable/ids.js'
import { DurableObjectNamespace } from './durable/namespace.js'
import { DurableObjectRouter } from './durable/router.js'
import { createExports, instantiateEntrypoint, isEntrypointClass } from './entrypoints.js'
import { registerModuleRules, registerWorkersModule } from './hooks.js'
import { acquireBackend } from './kv/backend.js'
import { KVNamespace } from './kv/namespace.js'
import { WorkerLoader } from './loader.js'
import { kQueueClass, queueObjectName } from './queues/config.js'
import { createQueueClass } from './queues/object.js'
import { WorkerQueue } from './queues/producer.js'
import { createR2Bindings } from './r2/config.js'
import { RpcManager } from './rpc.js'
import { installWebSocketGlobals, setWebSocketHooks } from './shims/websocket.js'
import { createExecutionContext, drainWaitUntil, env, exports as workersExports } from './shims/workers.js'
import { wrapFetchForWebSockets } from './websocket.js'

// Bindings which are not supported
const unsupportedBindings = ['d1_databases']

// An application declaring exports without classes, i.e. only Worker entrypoints, hosts nothing, unless it has a catalog
// to follow: classes it deleted, a shared catalog, or the storage of earlier classes
function hostsDurableObjects ({ classes, declaration, replication, placement, storagePath }) {
  if (classes.size > 0) {
    return true
  }

  if (declaration?.kind !== 'exports') {
    return false
  }

  return declaration.deleted.size > 0 || declaration.renames.size > 0 || Boolean(replication) || placement.type === 'coordinator' || existsSync(storagePath)
}

export class WorkerRunner {
  #root
  #rules
  #entrypoint
  #wrangler
  #vars
  #services
  #loaders
  #logger
  #module
  #worker
  #exports
  #rpc
  #loader
  #durableObjects
  #kvNamespaces
  #kv
  #kvBackend
  #queues
  #metrics
  #router
  #host
  #r2Buckets
  #r2

  constructor ({ root, rules, entrypoint, wrangler, vars, services, loaders, r2Buckets, dynamicWorkerIdleTimeout, durableObjects, kvNamespaces = {}, kv = null, queues, prometheus, logger }) {
    this.#root = root
    this.#rules = rules
    this.#entrypoint = entrypoint
    this.#wrangler = wrangler
    this.#vars = vars
    this.#services = services
    this.#logger = logger
    this.#loaders = loaders
    this.#r2Buckets = r2Buckets ?? {}
    this.#rpc = new RpcManager(logger)
    this.#loader = new WorkerLoader({ logger, idleTimeout: dynamicWorkerIdleTimeout })
    this.#durableObjects = durableObjects
    this.#kvNamespaces = kvNamespaces
    this.#kv = kv
    this.#queues = queues
    this.#metrics = createMetrics(prometheus)
  }

  async start () {
    // WebSocketPair, Responses with status 101, and fetch() upgrades, as in Workers
    installWebSocketGlobals()
    wrapFetchForWebSockets()
    setWebSocketHooks({
      reportError: err => this.#logger.error({ err: ensureLoggableError(err) }, 'A WebSocket event listener failed.')
    })

    for (const binding of unsupportedBindings) {
      if (this.#wrangler[binding]) {
        this.#logger.warn(
          `The "${binding}" bindings in the Wrangler configuration file are not supported and will be ignored.`
        )
      }
    }

    Object.assign(env, this.#vars)

    for (const [binding, service] of Object.entries(this.#services)) {
      env[binding] = this.#rpc.createBinding(service)
    }

    for (const binding of this.#loaders) {
      env[binding] = this.#loader.createBinding()
    }

    this.#r2 = createR2Bindings(this.#r2Buckets)
    Object.assign(env, this.#r2.bindings)

    const durableObjects = this.#durableObjects

    if (durableObjects) {
      this.#router = new DurableObjectRouter({
        application: durableObjects.application,
        logger: this.#logger,
        metrics: this.#metrics,
        retryTimeout: durableObjects.leaseTtl * 2
      })

      for (const [binding, { className, application }] of Object.entries(durableObjects.bindings)) {
        env[binding] = new DurableObjectNamespace({
          router: this.#router,
          application,
          className,
          key: durableObjects.getApplicationKey(application)
        })
      }

      for (const [binding, { queue, application, deliveryDelay }] of Object.entries(this.#queues?.producers ?? {})) {
        env[binding] = new WorkerQueue({
          router: this.#router,
          application,
          queue,
          deliveryDelay,
          key: durableObjects.getApplicationKey(application)
        })
      }
    }

    // KV bindings hold no state: they read and write the store shared by every thread
    if (this.#kv) {
      this.#kvBackend = acquireBackend(this.#kv, this.#logger)

      for (const [binding, { id }] of Object.entries(this.#kvNamespaces)) {
        env[binding] = new KVNamespace({ id, backend: this.#kvBackend.backend })
      }
    }

    registerWorkersModule()
    registerModuleRules({ root: this.#root, rules: this.#rules })

    this.#module = await importFile(this.#entrypoint)
    this.#worker = this.#module.default

    if (!this.#worker || (typeof this.#worker !== 'object' && typeof this.#worker !== 'function')) {
      throw new Error(`The Worker "${this.#entrypoint}" must have a default export.`)
    }

    this.#exports = createExports(this.#module, env, workersExports)

    if (durableObjects && hostsDurableObjects(durableObjects)) {
      const internalClasses = new Map()

      if (this.#queues?.hosted.size > 0) {
        internalClasses.set(
          kQueueClass,
          createQueueClass({
            queues: this.#queues,
            invokeHandler: batch => this.#invoke('queue', batch),
            router: this.#router,
            getApplicationKey: application => durableObjects.getApplicationKey(application),
            logger: this.#logger
          })
        )
      }

      this.#host = new DurableObjectHost({
        internalClasses,
        config: durableObjects,
        module: this.#module,
        env,
        exports: this.#exports,
        logger: this.#logger,
        metrics: this.#metrics,
        router: this.#router
      })

      this.#router.setHost(this.#host)
      this.#metrics.setInstancesProvider(() => this.#host.instances)
      this.#metrics.setHibernatedProvider(() => this.#host.hibernated)
      this.#metrics.setMemoryProvider(() => this.#host.memory)
      await this.#host.start()
      this.#wakeQueues()
    }

    // With or without Durable Objects: see handleOrchestration()
    handleOrchestration(this.#host)

    this.#rpc.serve(this.#createRpcMain.bind(this))
  }

  fetch (request) {
    return this.#invoke('fetch', request)
  }

  async scheduled (cron, scheduledTime) {
    await this.#invoke('scheduled', { type: 'scheduled', cron, scheduledTime, noRetry () {} })
  }

  async stop () {
    this.#rpc.close()
    await this.#host?.close()
    this.#router?.close()
    await this.#loader.close()
    await drainWaitUntil()
    this.#r2?.close()
    await this.#kvBackend?.release()
  }

  // Activates the queues consumed by the application, so that the messages sent while no consumer was running, or whose
  // delivery was interrupted by a restart, are delivered
  #wakeQueues () {
    const application = this.#durableObjects.application
    const key = this.#durableObjects.getApplicationKey(application)

    for (const queue of this.#queues?.consumers.keys() ?? []) {
      const name = queueObjectName(queue)

      this.#router.invoke(application, kQueueClass, idFromName(key, name), name, 'wake', [queue]).catch(err => {
        this.#logger.warn({ err: ensureLoggableError(err), queue }, 'Cannot activate a queue.')
      })
    }
  }

  // As in Workers, each RPC session gets a new instance of the entrypoint class
  #createRpcMain (entrypoint = 'default') {
    if (!isEntrypointClass(this.#module[entrypoint])) {
      throw new Error(
        `The entrypoint "${entrypoint}" must be a class extending WorkerEntrypoint or RpcTarget to receive RPC calls.`
      )
    }

    return instantiateEntrypoint(this.#module, entrypoint, env, this.#exports)
  }

  #invoke (method, payload) {
    const ctx = createExecutionContext({ exports: this.#exports })

    // Class based Workers (i.e. extending WorkerEntrypoint) are instantiated for each invocation
    if (typeof this.#worker === 'function') {
      const instance = new this.#worker(ctx, env)

      if (typeof instance[method] !== 'function') {
        throw new Error(`The Worker does not implement the "${method}" handler.`)
      }

      return instance[method](payload)
    }

    if (typeof this.#worker[method] !== 'function') {
      throw new Error(`The Worker does not implement the "${method}" handler.`)
    }

    return this.#worker[method](payload, env, ctx)
  }
}
