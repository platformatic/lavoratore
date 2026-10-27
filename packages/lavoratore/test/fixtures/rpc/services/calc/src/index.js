import { RpcTarget, WorkerEntrypoint } from 'cloudflare:workers'

class Counter extends RpcTarget {
  #value

  constructor (value) {
    super()
    this.#value = value
  }

  increment () {
    return ++this.#value
  }
}

export class Admin extends WorkerEntrypoint {
  whoami () {
    return 'admin'
  }
}

export default class Calculator extends WorkerEntrypoint {
  add (a, b) {
    return a + b
  }

  greeting () {
    return this.env.GREETING
  }

  counter (value) {
    return new Counter(value)
  }

  async apply (values, fn) {
    const results = []

    for (const value of values) {
      results.push(await fn(value))
    }

    return results
  }

  fail () {
    throw new TypeError('calculation failed')
  }

  fetch (request) {
    return new Response(`fetched ${new URL(request.url).pathname}`)
  }
}
