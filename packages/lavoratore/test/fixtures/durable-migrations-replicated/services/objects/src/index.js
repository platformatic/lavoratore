import { DurableObject } from 'cloudflare:workers'

// The same counter under every class name
class Counter extends DurableObject {
  increment () {
    const value = (this.ctx.storage.kv.get('value') ?? 0) + 1
    this.ctx.storage.kv.put('value', value)
    return { value }
  }

  read () {
    return { value: this.ctx.storage.kv.get('value') ?? 0 }
  }
}

export { Counter, Counter as Ledger }

// GET /<binding>/<name>/<method>: calls the method of the object, i.e. /COUNTER/a/increment
export default {
  async fetch (request, env) {
    const [, binding, name, method] = new URL(request.url).pathname.split('/')

    if (!env[binding]) {
      return Response.json({ error: `No binding ${binding}` }, { status: 404 })
    }

    try {
      return Response.json(await env[binding].getByName(name)[method]())
    } catch (err) {
      return Response.json({ code: err.code, message: err.message }, { status: 503 })
    }
  }
}
