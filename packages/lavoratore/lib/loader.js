import { ensureLoggableError } from '@platformatic/foundation'
import { newMessagePortRpcSession, RpcTarget } from 'capnweb'
import { MessageChannel, Worker } from 'node:worker_threads'
import { kServiceBindingMarker } from './entrypoints.js'
import { PortAdapter } from './port.js'
import { getServiceBinding } from './rpc.js'

const threadUrl = new URL('./dynamic-thread.js', import.meta.url)

// Gives the dynamic Worker access to a service binding of the parent: fetch goes through the mesh network,
// other methods are RPC calls
class ServiceBindingTarget extends RpcTarget {
  #binding

  constructor (binding) {
    super()
    this.#binding = binding
  }

  fetch (request) {
    return this.#binding.fetch(request)
  }

  invoke (method, ...args) {
    return this.#binding.connect()[method](...args)
  }
}

// Performs the outgoing requests of the dynamic Worker
class OutboundTarget extends RpcTarget {
  #target

  constructor (target) {
    super()
    this.#target = target
  }

  fetch (request) {
    return this.#target ? this.#target.fetch(request) : fetch(request)
  }
}

function prepareEnv (env = {}) {
  const prepared = {}

  for (const [key, value] of Object.entries(env)) {
    const binding = getServiceBinding(value)
    prepared[key] = binding ? { [kServiceBindingMarker]: new ServiceBindingTarget(binding) } : value
  }

  return prepared
}

function prepareOutbound (globalOutbound) {
  if (globalOutbound === null) {
    return null
  }

  if (globalOutbound === undefined) {
    return new OutboundTarget()
  }

  return new OutboundTarget(getServiceBinding(globalOutbound) ?? globalOutbound)
}

function prepareCode (code) {
  if (!code || typeof code !== 'object') {
    throw new TypeError('The Worker code must be an object.')
  }

  const { mainModule, modules, env, globalOutbound } = code

  if (typeof mainModule !== 'string' || !modules || typeof modules[mainModule] === 'undefined') {
    throw new TypeError('The Worker code "mainModule" must be one of the modules listed in "modules".')
  }

  return { mainModule, modules, env: prepareEnv(env), outbound: prepareOutbound(globalOutbound) }
}

class DynamicWorker {
  #thread
  #host
  #logger
  #idleTimeout
  #idleTimer
  #lastUse
  #closed
  #onClose

  constructor (codePromise, { logger, idleTimeout, onClose }) {
    const { port1, port2 } = new MessageChannel()

    this.#logger = logger
    this.#idleTimeout = idleTimeout
    this.#onClose = onClose
    this.#closed = false
    this.#lastUse = Date.now()

    this.#thread = new Worker(threadUrl, { workerData: { port: port2 }, transferList: [port2] })
    this.#thread.unref()
    this.#thread.on('error', err => {
      this.#logger.error({ err: ensureLoggableError(err) }, 'A dynamic Worker crashed.')
      this.close()
    })
    this.#thread.on('exit', () => this.close())

    port1.unref()
    this.#host = newMessagePortRpcSession(new PortAdapter(port1))

    codePromise
      .then(code => this.#host.start(prepareCode(code)))
      .catch(err => {
        // Requests to the Worker will throw this error
        this.#host.fail(err).catch(() => {})
      })

    this.#scheduleIdleCheck()
  }

  get closed () {
    return this.#closed
  }

  getEntrypoint (name = 'default', options = {}) {
    const props = options.props ?? {}

    return new Proxy(
      {},
      {
        get: (_, method) => {
          if (method === 'then' || typeof method === 'symbol') {
            return undefined
          }

          if (method === 'fetch') {
            return (input, init) => {
              this.#lastUse = Date.now()
              return this.#host.invoke(name, props, 'fetch', new Request(input, init))
            }
          }

          return (...args) => {
            this.#lastUse = Date.now()
            return this.#host.invoke(name, props, method, ...args)
          }
        }
      }
    )
  }

  close () {
    if (this.#closed) {
      return
    }

    this.#closed = true
    clearTimeout(this.#idleTimer)
    this.#onClose?.(this)
    return this.#thread.terminate()
  }

  #scheduleIdleCheck () {
    if (!this.#idleTimeout) {
      return
    }

    this.#idleTimer = setTimeout(async () => {
      if (this.#closed) {
        return
      }

      try {
        if (Date.now() - this.#lastUse >= this.#idleTimeout && (await this.#host.pending()) === 0) {
          this.close()
          return
        }
      } catch {
        // The Worker failed to load or is gone
        this.close()
        return
      }

      this.#scheduleIdleCheck()
    }, this.#idleTimeout).unref()
  }
}

export class WorkerLoader {
  #logger
  #idleTimeout
  #cache
  #workers

  constructor ({ logger, idleTimeout }) {
    this.#logger = logger
    this.#idleTimeout = idleTimeout
    this.#cache = new Map()
    this.#workers = new Set()
  }

  // The binding exposed to the Worker via env
  createBinding () {
    return {
      load: code => this.load(code),
      get: (id, getCode) => this.get(id, getCode)
    }
  }

  load (code) {
    return this.#createStub(this.#create(Promise.resolve(code)))
  }

  get (id, getCode) {
    let worker = this.#cache.get(id)

    if (!worker || worker.closed) {
      worker = this.#create(Promise.resolve().then(getCode))
      this.#cache.set(id, worker)
    }

    return this.#createStub(worker)
  }

  close () {
    return Promise.all(Array.from(this.#workers, worker => worker.close()))
  }

  #create (codePromise) {
    const worker = new DynamicWorker(codePromise, {
      logger: this.#logger,
      idleTimeout: this.#idleTimeout,
      onClose: worker => {
        this.#workers.delete(worker)

        for (const [id, cached] of this.#cache) {
          if (cached === worker) {
            this.#cache.delete(id)
          }
        }
      }
    })

    this.#workers.add(worker)
    return worker
  }

  #createStub (worker) {
    return {
      getEntrypoint: (name, options) => worker.getEntrypoint(name, options),
      getDurableObjectClass () {
        throw new Error('Durable Objects are not supported in dynamic Workers.')
      }
    }
  }
}
