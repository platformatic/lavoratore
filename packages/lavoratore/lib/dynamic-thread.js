// Entrypoint of the threads running dynamic Workers created via the Worker Loader binding
import { newMessagePortRpcSession, RpcStub, RpcTarget } from 'capnweb'
import { randomUUID } from 'node:crypto'
import { registerHooks } from 'node:module'
import { workerData } from 'node:worker_threads'
import { createExports, instantiateEntrypoint, kServiceBindingMarker } from './entrypoints.js'
import { registerWorkersModule } from './hooks.js'
import { PortAdapter } from './port.js'
import { env, exports as workersExports } from './shims/workers.js'

const kValues = Symbol.for('plt.lavoratore.dynamicModuleValues')
globalThis[kValues] = new Map()

function toArrayBuffer (value) {
  if (value instanceof ArrayBuffer) {
    return value
  }

  return value.buffer.slice(value.byteOffset, value.byteOffset + value.byteLength)
}

// Converts the WorkerCode modules to the sources served by the module hooks
function prepareModules (modules, base) {
  const sources = new Map()

  for (let [name, content] of Object.entries(modules)) {
    const url = new URL(name, base).href

    if (typeof content === 'string') {
      if (name.endsWith('.js') || name.endsWith('.mjs')) {
        content = { js: content }
      } else if (name.endsWith('.cjs')) {
        content = { cjs: content }
      } else {
        throw new TypeError(`Unsupported type for module "${name}". Use a ".js" extension or a module object.`)
      }
    }

    let value
    let hasValue = false

    if (typeof content.js === 'string') {
      sources.set(url, { format: 'module', source: content.js })
    } else if (typeof content.cjs === 'string') {
      sources.set(url, { format: 'commonjs', source: content.cjs })
    } else if (typeof content.text === 'string') {
      value = content.text
      hasValue = true
    } else if ('json' in content) {
      value = content.json
      hasValue = true
    } else if (content.data) {
      value = toArrayBuffer(content.data)
      hasValue = true
    } else if (content.wasm) {
      value = new WebAssembly.Module(toArrayBuffer(content.wasm))
      hasValue = true
    } else {
      throw new TypeError(`Unsupported type for module "${name}".`)
    }

    if (hasValue) {
      globalThis[kValues].set(url, value)
      sources.set(url, {
        format: 'module',
        source: `export default globalThis[Symbol.for('plt.lavoratore.dynamicModuleValues')].get(${JSON.stringify(url)})`
      })
    }
  }

  registerHooks({
    resolve (specifier, context, nextResolve) {
      let url = null

      if (specifier.startsWith(base)) {
        url = specifier
      } else if (context.parentURL?.startsWith(base) && /^\.{0,2}\//.test(specifier)) {
        url = new URL(specifier, context.parentURL).href
      }

      if (url && sources.has(url)) {
        return { url, format: sources.get(url).format, shortCircuit: true }
      }

      return nextResolve(specifier, context)
    },

    load (url, context, nextLoad) {
      const module = sources.get(url)
      return module ? { ...module, shortCircuit: true } : nextLoad(url, context)
    }
  })
}

// Stubs received as parameters are disposed when the call returns, so they must be duplicated to be kept
function keep (value) {
  return value instanceof RpcStub ? value.dup() : value
}

function isServiceBinding (value) {
  return value && Object.getPrototypeOf(value) === Object.prototype && value[kServiceBindingMarker] instanceof RpcStub
}

// Service bindings of the parent arrive as RPC stubs, wrap them to restore the binding interface
function createServiceBinding (target) {
  return new Proxy(
    {},
    {
      get (_, method) {
        if (method === 'then' || typeof method === 'symbol') {
          return undefined
        }

        if (method === 'fetch') {
          return (input, init) => target.fetch(new Request(input, init))
        }

        return (...args) => target.invoke(method, ...args)
      }
    }
  )
}

function setupOutbound (outbound) {
  if (outbound === null) {
    globalThis.fetch = async function fetch () {
      throw new TypeError('This Worker is not allowed to access the network.')
    }

    return
  }

  const target = keep(outbound)
  globalThis.fetch = function fetch (input, init) {
    return target.fetch(new Request(input, init))
  }
}

class Host extends RpcTarget {
  #ready
  #module
  #exports
  #pending

  constructor () {
    super()
    this.#ready = Promise.withResolvers()
    this.#ready.promise.catch(() => {})
    this.#pending = 0
  }

  async start ({ mainModule, modules, env: workerEnv, outbound }) {
    try {
      const base = `file:///lavoratore-dynamic/${randomUUID()}/`
      prepareModules(modules, base)
      registerWorkersModule()
      setupOutbound(outbound)

      for (const [key, value] of Object.entries(workerEnv)) {
        env[key] = isServiceBinding(value) ? createServiceBinding(keep(value[kServiceBindingMarker])) : keep(value)
      }

      this.#module = await import(new URL(mainModule, base).href)
      this.#exports = createExports(this.#module, env, workersExports)
      this.#ready.resolve()
    } catch (err) {
      this.#ready.reject(err)
      throw err
    }
  }

  fail (err) {
    this.#ready.reject(err)
  }

  pending () {
    return this.#pending
  }

  async invoke (name, props, method, ...args) {
    this.#pending++

    try {
      await this.#ready.promise

      const entrypoint = instantiateEntrypoint(this.#module, name, env, this.#exports, props)

      if (typeof entrypoint[method] !== 'function') {
        throw new TypeError(`The entrypoint "${name}" does not implement the "${method}" method.`)
      }

      return await entrypoint[method](...args)
    } finally {
      this.#pending--
    }
  }
}

const parent = newMessagePortRpcSession(new PortAdapter(workerData.port), new Host())

// Exit when the parent goes away
parent.onRpcBroken(() => process.exit(0))
