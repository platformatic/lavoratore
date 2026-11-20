import { DurableObject } from 'cloudflare:workers'

export class Counter extends DurableObject {
  constructor (ctx, env) {
    super(ctx, env)
    // Changes when the object is evicted and activated again
    this.activation = crypto.randomUUID()
  }

  touch () {
    const value = (this.ctx.storage.kv.get('value') ?? 0) + 1
    this.ctx.storage.kv.put('value', value)
    return { activation: this.activation, value }
  }

  // An event which keeps the object busy
  async hold (ms) {
    await new Promise(resolve => setTimeout(resolve, ms))
    return { activation: this.activation }
  }
}

export default {
  async fetch (request, env) {
    const url = new URL(request.url)
    const [, name, action] = url.pathname.split('/')
    const stub = env.COUNTER.getByName(name)

    try {
      return Response.json(await (action === 'hold' ? stub.hold(Number(url.searchParams.get('ms') ?? 1000)) : stub.touch()))
    } catch (err) {
      return Response.json({ error: err.message, overloaded: err.overloaded === true }, { status: 503 })
    }
  }
}
