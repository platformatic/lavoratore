import { RpcTarget, createExecutionContext } from './shims/workers.js'

// Marks service bindings of the parent Worker inside the env of dynamic Workers
export const kServiceBindingMarker = '__lavoratoreServiceBinding'

export function isEntrypointClass (value) {
  return typeof value === 'function' && value.prototype instanceof RpcTarget
}

// Exposes object based Workers (i.e. `export default { fetch }`) as RPC targets
class ObjectEntrypoint extends RpcTarget {
  #worker
  #env
  #ctx

  constructor (worker, env, ctx) {
    super()
    this.#worker = worker
    this.#env = env
    this.#ctx = ctx
  }

  fetch (request) {
    if (typeof this.#worker.fetch !== 'function') {
      throw new Error('The Worker does not implement the "fetch" handler.')
    }

    return this.#worker.fetch(request, this.#env, this.#ctx)
  }

  scheduled (controller) {
    if (typeof this.#worker.scheduled !== 'function') {
      throw new Error('The Worker does not implement the "scheduled" handler.')
    }

    return this.#worker.scheduled({ noRetry () {}, ...controller }, this.#env, this.#ctx)
  }
}

// Builds ctx.exports: each class entrypoint exported by the module becomes a loopback binding factory. The factories
// are added to the object given, i.e. the exports of the "cloudflare:workers" module of the thread.
export function createExports (module, env, exports = {}) {
  for (const [name, value] of Object.entries(module)) {
    if (isEntrypointClass(value)) {
      const Entrypoint = value
      exports[name] = (options = {}) => new Entrypoint(createExecutionContext({ props: options.props, exports }), env)
    }
  }

  return exports
}

// Instantiates an entrypoint of the module, as Workers does for each invocation
export function instantiateEntrypoint (module, name, env, exports, props) {
  const Entrypoint = module[name]
  const ctx = createExecutionContext({ props, exports })

  if (isEntrypointClass(Entrypoint)) {
    return new Entrypoint(ctx, env)
  }

  if (name === 'default' && Entrypoint && typeof Entrypoint === 'object') {
    return new ObjectEntrypoint(Entrypoint, env, ctx)
  }

  throw new Error(`The Worker has no entrypoint named "${name}".`)
}
