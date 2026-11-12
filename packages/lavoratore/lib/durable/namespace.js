import { pipelined } from '../pipelining.js'
import { afterOutputGate } from './gate.js'
import { idFromName, isValidId, newUniqueId } from './ids.js'
import { fromRpcResult } from './websocket.js'

// Sets the name of an ID which had none: the first name an active object is addressed with
export const kSetName = Symbol('plt.lavoratore.durableObjectId.setName')

export class DurableObjectId {
  #id
  #name

  constructor (id, name) {
    this.#id = id
    this.#name = name
  }

  get name () {
    return this.#name
  }

  [kSetName] (name) {
    this.#name ??= name
  }

  toString () {
    return this.#id
  }

  toJSON () {
    return this.#id
  }

  equals (other) {
    return other instanceof DurableObjectId && other.toString() === this.#id
  }
}

function createStub (router, application, className, id) {
  const hex = id.toString()
  // Output gate: the writes the caller made before the call are durable before the call leaves
  const invoke = (method, args) => afterOutputGate(() => router.invoke(application, className, hex, id.name, method, args))
  const call = (method, args) => pipelined(invoke(method, args))

  return new Proxy(
    {},
    {
      get (_, property) {
        if (property === 'id') {
          return id
        }

        if (property === 'name') {
          return id.name
        }

        // Never look like a thenable, otherwise awaiting the stub would trigger a RPC call
        if (property === 'then' || typeof property === 'symbol') {
          return undefined
        }

        // A WebSocket returned by the object is connected to a local one, see fromRpcResult
        if (property === 'fetch') {
          return async (input, init) => fromRpcResult(await invoke('fetch', [new Request(input, init)]))
        }

        return (...args) => call(property, args)
      }
    }
  )
}

// The env binding of a Durable Object class, hosted by this or by another application
export class DurableObjectNamespace {
  #router
  #application
  #className
  #key

  constructor ({ router, application, className, key }) {
    this.#router = router
    this.#application = application
    this.#className = className
    this.#key = key
  }

  newUniqueId (_options) {
    return new DurableObjectId(newUniqueId(this.#key))
  }

  idFromName (name) {
    name = String(name)
    return new DurableObjectId(idFromName(this.#key, name), name)
  }

  idFromString (id) {
    if (!isValidId(this.#key, id)) {
      throw new TypeError('Invalid Durable Object ID. The ID is malformed or was not created by this namespace.')
    }

    return new DurableObjectId(id)
  }

  get (id, _options) {
    if (!(id instanceof DurableObjectId) || !isValidId(this.#key, id.toString())) {
      throw new TypeError('The ID is not a Durable Object ID of this namespace.')
    }

    return createStub(this.#router, this.#application, this.#className, id)
  }

  getByName (name, options) {
    return this.get(this.idFromName(name), options)
  }

  jurisdiction (_name) {
    return this
  }
}
