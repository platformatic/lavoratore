import { idFromName, isValidId, newUniqueId } from './ids.js'
import { fromRpcResult } from './websocket.js'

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

function promiseMethod (getPromise, property) {
  if (property === 'then') {
    return (onFulfilled, onRejected) => getPromise().then(onFulfilled, onRejected)
  }

  if (property === 'catch') {
    return onRejected => getPromise().catch(onRejected)
  }

  if (property === 'finally') {
    return onFinally => getPromise().finally(onFinally)
  }
}

// Lets callers chain calls on results which are RPC stubs, e.g. stub.getCounter().increment(), as with Cap'n Web
// promise pipelining. Each step waits for the previous one to resolve.
function pipelined (promise) {
  return new Proxy(function () {}, {
    get (_, property) {
      if (typeof property === 'symbol') {
        return undefined
      }

      return promiseMethod(() => promise, property) ?? pipelinedProperty(promise, property)
    }
  })
}

function pipelinedProperty (parent, property) {
  // Created lazily, so that a rejection is not reported as unhandled when the property is only used to call a method
  let value
  const getValue = () => (value ??= parent.then(target => target[property]))

  return new Proxy(function () {}, {
    get (_, next) {
      if (typeof next === 'symbol') {
        return undefined
      }

      return promiseMethod(getValue, next) ?? pipelinedProperty(getValue(), next)
    },
    apply (_, __, args) {
      return pipelined(parent.then(target => target[property](...args)))
    }
  })
}

function createStub (router, application, className, id) {
  const hex = id.toString()
  const call = (method, args) => pipelined(router.invoke(application, className, hex, id.name, method, args))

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
          return async (input, init) => fromRpcResult(await router.invoke(application, className, hex, id.name, 'fetch', [new Request(input, init)]))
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
