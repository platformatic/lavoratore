import { DurableObject } from 'cloudflare:workers'
import { createHash, randomBytes } from 'node:crypto'

class Counter extends DurableObject {
  increment () {
    const value = (this.ctx.storage.kv.get('value') ?? 0) + 1
    this.ctx.storage.kv.put('value', value)
    return { value }
  }

  // Increments this counter, then the other one: the output gate holds the call until the first write is replicated
  async relay (other) {
    const { value } = this.increment()
    const result = await this.env.COUNTER.getByName(other).increment()
    return { value, other: result.value }
  }

  synchronous () {
    return this.ctx.storage.sql.exec('SELECT synchronous FROM pragma_synchronous').one()
  }

  // Writes 100 KiB of random data
  fill () {
    const count = (this.ctx.storage.kv.get('count') ?? 0) + 1
    this.ctx.storage.kv.put(`blob-${count}`, randomBytes(100 * 1024))
    this.ctx.storage.kv.put('count', count)
    return { count }
  }

  digest () {
    const hash = createHash('sha256')

    for (const [key, value] of this.ctx.storage.kv.list({ prefix: 'blob-' })) {
      hash.update(key).update(value)
    }

    return { count: this.ctx.storage.kv.get('count') ?? 0, digest: hash.digest('hex') }
  }
}

export { Counter, Counter as Note }

export default {
  async fetch (request, env) {
    const [, kind, name, action = 'increment'] = new URL(request.url).pathname.split('/')
    const binding = env[kind.toUpperCase()]

    if (!binding || !['increment', 'fill', 'digest', 'relay', 'synchronous'].includes(action)) {
      return new Response('Not Found', { status: 404 })
    }

    return Response.json(await binding.getByName(name)[action](new URL(request.url).searchParams.get('to')))
  }
}
