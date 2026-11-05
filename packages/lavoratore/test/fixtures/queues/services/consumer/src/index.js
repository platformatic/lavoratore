import { DurableObject } from 'cloudflare:workers'
import { threadId } from 'node:worker_threads'

const member = process.env.PLT_TESTS_MEMBER_ID ?? null

// Records the deliveries of the queue handler
export class Recorder extends DurableObject {
  constructor (ctx, env) {
    super(ctx, env)
    ctx.storage.sql.exec('CREATE TABLE IF NOT EXISTS deliveries (seq INTEGER PRIMARY KEY, queue TEXT, data TEXT)')
  }

  record (queue, deliveries) {
    for (const delivery of deliveries) {
      this.ctx.storage.sql.exec('INSERT INTO deliveries (queue, data) VALUES (?, ?)', queue, JSON.stringify(delivery))
    }
  }

  list (queue) {
    return this.ctx.storage.sql
      .exec('SELECT data FROM deliveries WHERE queue = ? ORDER BY seq', queue)
      .toArray()
      .map(row => JSON.parse(row.data))
  }
}

// Describes the bodies which cannot be serialized as JSON
function describe (body) {
  if (body instanceof ArrayBuffer) {
    return { bytes: Array.from(new Uint8Array(body)) }
  }

  if (body?.map instanceof Map) {
    return { date: body.date.toISOString(), map: Array.from(body.map) }
  }

  return body
}

export default {
  async fetch (request, env) {
    const url = new URL(request.url)

    switch (url.pathname) {
      case '/received':
        return Response.json(await env.RECORDER.getByName('main').list(url.searchParams.get('queue')))
      case '/local':
        await env.LOCAL.sendBatch(
          Array.from({ length: Number(url.searchParams.get('count') ?? 1) }, (_, i) => ({ body: { key: `local-${i}` } })),
          { delaySeconds: Number(url.searchParams.get('delay') ?? 0) }
        )
        return Response.json({ ok: true })
      default:
        return new Response('Not Found', { status: 404 })
    }
  },

  async queue (batch, env) {
    const deliveries = batch.messages.map(message => ({
      id: message.id,
      body: describe(message.body),
      attempts: message.attempts,
      timestamp: message.timestamp.getTime(),
      received: Date.now(),
      size: batch.messages.length,
      thread: threadId,
      member
    }))

    await env.RECORDER.getByName('main').record(batch.queue, deliveries)

    // The messages of the dead letter queue are acknowledged
    if (batch.queue !== 'jobs') {
      return
    }

    let fail = false

    for (const message of batch.messages) {
      switch (message.body?.action) {
        case 'ack':
          message.ack()
          break
        case 'retry':
          message.retry()
          break
        case 'retry-delay':
          message.retry({ delaySeconds: 1 })
          break
        case 'retry-all':
          batch.retryAll()
          break
        case 'fail':
          fail = true
          break
      }
    }

    if (fail) {
      throw new Error('The batch failed.')
    }
  }
}
