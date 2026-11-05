import { afterOutputGate } from './durable/gate.js'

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
// promise pipelining. Each step waits for the previous one to resolve, and for the output gate of the caller.
export function pipelined (promise) {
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
      return pipelined(parent.then(target => afterOutputGate(() => target[property](...args))))
    }
  })
}
