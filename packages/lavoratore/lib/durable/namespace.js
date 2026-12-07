import { createRequire } from 'node:module'
import { pipelined } from '../pipelining.js'
import { afterOutputGate } from './gate.js'
import { idFromName, isValidId, newUniqueId } from './ids.js'
import { fromRpcResult } from './websocket.js'

// mnemonist gives its modules one by one to require() only: the whole library is not loaded for one of them
const LRUCache = createRequire(import.meta.url)('mnemonist/lru-cache')

// How many names a namespace remembers the ID of, the least recently used going first: deriving an ID costs two
// HMACs, about 4 microseconds, and a name which is remembered about 50 nanoseconds. A Worker with more names than
// this pays the HMACs for those which are not remembered, as it would without the cache.
const rememberedNames = 10000

// Sets the name of an ID which had none: the first name an active object is addressed with
export const kSetName = Symbol('plt.lavoratore.durableObjectId.setName')

// The key of the namespace which made an ID, or null: read by the namespaces only, through keyOf
let keyOf

export class DurableObjectId {
  #id
  #name
  #key

  // key is the key of the namespace which made the ID, when one did: get() of a namespace with that key does not
  // validate the ID again, which costs an HMAC. An ID made by another namespace, or by something else, is validated.
  // The key is compared by identity and never leaves the namespaces, so code which builds an ID cannot claim it.
  constructor (id, name, key = null) {
    this.#id = id
    this.#name = name
    this.#key = key
  }

  static {
    keyOf = id => id.#key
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
  #names = null

  constructor ({ router, application, className, key }) {
    this.#router = router
    this.#application = application
    this.#className = className
    this.#key = key
  }

  newUniqueId (_options) {
    return this.#mint(newUniqueId(this.#key))
  }

  idFromName (name) {
    name = String(name)

    // Made at the first name: the cache takes its room at once, and not every namespace derives IDs from names
    this.#names ??= new LRUCache(rememberedNames)
    let id = this.#names.get(name)

    if (id === undefined) {
      id = idFromName(this.#key, name)
      this.#names.set(name, id)
    }

    return this.#mint(id, name)
  }

  idFromString (id) {
    if (!isValidId(this.#key, id)) {
      throw new TypeError('Invalid Durable Object ID. The ID is malformed or was not created by this namespace.')
    }

    return this.#mint(id)
  }

  get (id, _options) {
    if (!(id instanceof DurableObjectId) || (keyOf(id) !== this.#key && !isValidId(this.#key, id.toString()))) {
      throw new TypeError('The ID is not a Durable Object ID of this namespace.')
    }

    return createStub(this.#router, this.#application, this.#className, id)
  }

  #mint (id, name) {
    return new DurableObjectId(id, name, this.#key)
  }

  getByName (name, options) {
    return this.get(this.idFromName(name), options)
  }

  jurisdiction (_name) {
    return this
  }
}
