import { importFile } from '@platformatic/basic'
import { createExports, instantiateEntrypoint, isEntrypointClass } from './entrypoints.js'
import { registerWorkersModule } from './hooks.js'
import { WorkerLoader } from './loader.js'
import { RpcManager } from './rpc.js'
import { createExecutionContext, drainWaitUntil, env } from './shims/workers.js'

// Bindings which are not supported
const unsupportedBindings = ['kv_namespaces', 'd1_databases', 'r2_buckets', 'durable_objects', 'queues']

export class WorkerRunner {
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

  constructor ({ entrypoint, wrangler, vars, services, loaders, dynamicWorkerIdleTimeout, logger }) {
    this.#entrypoint = entrypoint
    this.#wrangler = wrangler
    this.#vars = vars
    this.#services = services
    this.#logger = logger
    this.#loaders = loaders
    this.#rpc = new RpcManager(logger)
    this.#loader = new WorkerLoader({ logger, idleTimeout: dynamicWorkerIdleTimeout })
  }

  async start () {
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

    registerWorkersModule()

    this.#module = await importFile(this.#entrypoint)
    this.#worker = this.#module.default

    if (!this.#worker || (typeof this.#worker !== 'object' && typeof this.#worker !== 'function')) {
      throw new Error(`The Worker "${this.#entrypoint}" must have a default export.`)
    }

    this.#exports = createExports(this.#module, env)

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
    await this.#loader.close()
    await drainWaitUntil()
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
