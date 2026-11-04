import { DurableObject } from 'cloudflare:workers'

class Counter extends DurableObject {
  increment () {
    const value = (this.ctx.storage.kv.get('value') ?? 0) + 1
    this.ctx.storage.kv.put('value', value)
    return { value }
  }
}

export { Counter, Counter as Note }

export default {
  async fetch (request, env) {
    const [, kind, name] = new URL(request.url).pathname.split('/')
    const binding = env[kind.toUpperCase()]

    if (!binding) {
      return new Response('Not Found', { status: 404 })
    }

    return Response.json(await binding.getByName(name).increment())
  }
}
