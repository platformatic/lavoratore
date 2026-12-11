import { getPrometheus } from '@platformatic/globals'
import { DurableObject, RpcTarget } from 'cloudflare:workers'
import { threadId } from 'node:worker_threads'

const sleep = ms => new Promise(resolve => setTimeout(resolve, ms))

class Formatter extends RpcTarget {
  constructor (prefix) {
    super()
    this.prefix = prefix
  }

  format (value) {
    return `${this.prefix}:${value}`
  }
}

export class Counter extends DurableObject {
  constructor (ctx, env) {
    super(ctx, env)
    this.activation = crypto.randomUUID()
  }

  increment (by = 1) {
    const value = (this.ctx.storage.kv.get('value') ?? 0) + by
    this.ctx.storage.kv.put('value', value)
    return { value, thread: threadId, activation: this.activation, name: this.ctx.id.name }
  }

  read () {
    return { value: this.ctx.storage.kv.get('value') ?? 0, activation: this.activation }
  }

  // Uses the CPU for some milliseconds
  burn (ms) {
    const until = Date.now() + ms

    while (Date.now() < until) {
      // Busy
    }

    return { name: this.ctx.id.name }
  }

  // Blocks the thread for some milliseconds, i.e. past the validity of the lease, then writes. It starts once the URL
  // answered, so that a test knows when.
  async stall (ms, ready) {
    await fetch(ready)
    this.burn(ms)
    return this.increment()
  }

  formatter (prefix) {
    return new Formatter(prefix)
  }

  apply (values, callback) {
    return Promise.all(values.map(value => callback(value)))
  }

  fail () {
    throw new TypeError('counter failure')
  }

  fetch (request) {
    return new Response(`${request.method} ${new URL(request.url).pathname} for ${this.ctx.id.name}`)
  }
}

export class Room extends DurableObject {
  constructor (ctx, env) {
    super(ctx, env)

    ctx.blockConcurrencyWhile(async () => {
      await sleep(50)
      ctx.storage.sql.exec('CREATE TABLE IF NOT EXISTS messages (id INTEGER PRIMARY KEY, text TEXT NOT NULL)')
      this.ready = true
    })
  }

  post (text) {
    if (!this.ready) {
      throw new Error('Not ready')
    }

    this.ctx.storage.sql.exec('INSERT INTO messages (text) VALUES (?)', text)
    return this.ctx.storage.sql.exec('SELECT count(*) AS count FROM messages').one().count
  }

  list () {
    return this.ctx.storage.sql.exec('SELECT text FROM messages ORDER BY id').toArray().map(row => row.text)
  }

  postAndFail (texts) {
    try {
      this.ctx.storage.transactionSync(() => {
        for (const text of texts) {
          this.ctx.storage.sql.exec('INSERT INTO messages (text) VALUES (?)', text)
        }

        throw new Error('Rollback')
      })
    } catch {}

    return this.list()
  }

  async postAndRollback (text) {
    await this.ctx.storage.transaction(async txn => {
      this.ctx.storage.sql.exec('INSERT INTO messages (text) VALUES (?)', text)
      await sleep(10)
      txn.rollback()
    })

    return this.list()
  }
}

export class Gate extends DurableObject {
  async getUniqueNumber () {
    const value = (await this.ctx.storage.get('counter')) ?? 0
    await this.ctx.storage.put('counter', value + 1)
    return value
  }
}

export class Alarmed extends DurableObject {
  async schedule (delay, failures) {
    this.ctx.storage.kv.put('failures', failures)
    this.ctx.storage.kv.put('runs', [])
    await this.ctx.storage.setAlarm(Date.now() + delay)
    return (await this.ctx.storage.getAlarm()) !== null
  }

  alarm (info) {
    const runs = this.ctx.storage.kv.get('runs')
    runs.push({ ...info, thread: threadId, name: this.ctx.id.name })
    this.ctx.storage.kv.put('runs', runs)

    if (runs.length <= this.ctx.storage.kv.get('failures')) {
      throw new Error('Alarm failure')
    }
  }

  async status () {
    return { runs: this.ctx.storage.kv.get('runs') ?? [], alarm: await this.ctx.storage.getAlarm() }
  }
}

export default {
  async fetch (request, env) {
    const url = new URL(request.url)
    const [, kind, name, action] = url.pathname.split('/')

    switch (kind) {
      case 'counter': {
        const stub = env.COUNTER.getByName(name)

        switch (action) {
          case 'increment':
            return Response.json(await stub.increment())
          case 'burn':
            return Response.json(await stub.burn(Number(url.searchParams.get('ms') ?? 40)))
          case 'stall':
            return Response.json(await stub.stall(Number(url.searchParams.get('ms')), url.searchParams.get('ready')))
          // The same object, addressed by its ID rather than by its name
          case 'increment-by-id':
            return Response.json(await env.COUNTER.get(env.COUNTER.idFromString(env.COUNTER.idFromName(name).toString())).increment())
          case 'read':
            return Response.json(await stub.read())
          case 'fetch':
            return stub.fetch('http://object/hello', { method: 'POST' })
          case 'pipeline':
            return Response.json({ text: await stub.formatter('p').format('x') })
          case 'callback':
            return Response.json({ values: await stub.apply([1, 2, 3], value => value * 10) })
          case 'error':
            try {
              await stub.fail()
              return Response.json({ error: null })
            } catch (error) {
              return Response.json({ name: error.name, message: error.message })
            }
          case 'missing':
            try {
              await stub.notAMethod()
              return Response.json({ error: null })
            } catch (error) {
              return Response.json({ message: error.message })
            }
        }

        break
      }
      case 'room': {
        const stub = env.ROOM.getByName(name)

        switch (action) {
          case 'post':
            return Response.json({ count: await stub.post(url.searchParams.get('text')) })
          case 'list':
            return Response.json({ messages: await stub.list() })
          case 'fail':
            return Response.json({ messages: await stub.postAndFail(['a', 'b']) })
          case 'rollback':
            return Response.json({ messages: await stub.postAndRollback('c') })
        }

        break
      }
      case 'gate': {
        const stub = env.GATE.getByName(name)
        const values = await Promise.all(Array.from({ length: 20 }, () => stub.getUniqueNumber()))
        return Response.json({ values })
      }
      case 'alarm': {
        const stub = env.ALARM.getByName(name)

        if (action === 'schedule') {
          const failures = Number(url.searchParams.get('failures') ?? 0)
          return Response.json({ scheduled: await stub.schedule(Number(url.searchParams.get('delay') ?? 100), failures) })
        }

        return Response.json(await stub.status())
      }
      case 'ids': {
        const id = env.COUNTER.idFromName('a')
        let invalid = null

        try {
          env.COUNTER.idFromString('0'.repeat(64))
        } catch (error) {
          invalid = error.name
        }

        return Response.json({
          id: id.toString(),
          name: id.name,
          equals: id.equals(env.COUNTER.idFromName('a')),
          fromString: env.COUNTER.idFromString(id.toString()).toString() === id.toString(),
          unique: env.COUNTER.newUniqueId().toString() !== env.COUNTER.newUniqueId().toString(),
          invalid
        })
      }
      case 'metrics':
        return new Response(await getPrometheus().registry.metrics())
    }

    return new Response('Not Found', { status: 404 })
  }
}
