import { DurableObject } from 'cloudflare:workers'
import { threadId } from 'node:worker_threads'

const member = process.env.PLT_TESTS_MEMBER_ID

export class Counter extends DurableObject {
  constructor (ctx, env) {
    super(ctx, env)
    this.activation = crypto.randomUUID()
  }

  increment () {
    const value = (this.ctx.storage.kv.get('value') ?? 0) + 1
    this.ctx.storage.kv.put('value', value)
    return { value, member, thread: threadId, activation: this.activation }
  }

  read () {
    return { value: this.ctx.storage.kv.get('value') ?? 0, member, activation: this.activation }
  }

  // Blocks the thread past the lease validity, before or after writing
  stall (ms, writeFirst) {
    if (writeFirst) {
      this.increment()
    }

    const end = Date.now() + ms

    while (Date.now() < end) {
      // Busy wait
    }

    return writeFirst ? this.read() : this.increment()
  }
}

export class Alarmed extends DurableObject {
  async schedule () {
    await this.ctx.storage.setAlarm(Date.now() + 200)
    return { member }
  }

  async status () {
    return { runs: this.ctx.storage.kv.get('runs') ?? [], alarm: await this.ctx.storage.getAlarm() }
  }

  alarm ({ retryCount }) {
    this.ctx.storage.kv.put('runs', [...(this.ctx.storage.kv.get('runs') ?? []), { member, retryCount }])
  }
}

export default {
  fetch () {
    return new Response('Not Found', { status: 404 })
  }
}
