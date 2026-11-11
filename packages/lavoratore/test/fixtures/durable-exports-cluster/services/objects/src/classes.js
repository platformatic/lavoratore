import { DurableObject } from 'cloudflare:workers'

// The same counter under different class names
export function counterClass () {
  return class extends DurableObject {
    increment () {
      const value = (this.ctx.storage.kv.get('value') ?? 0) + 1
      this.ctx.storage.kv.put('value', value)
      return { value }
    }

    read () {
      return { value: this.ctx.storage.kv.get('value') ?? 0 }
    }

    // The alarm runs after 1.5 seconds, and records the member running it
    async schedule () {
      await this.ctx.storage.setAlarm(Date.now() + 1500)
      return { scheduled: true }
    }

    async status () {
      return { runs: this.ctx.storage.kv.get('runs') ?? [], alarm: await this.ctx.storage.getAlarm() }
    }

    alarm () {
      this.ctx.storage.kv.put('runs', [...(this.ctx.storage.kv.get('runs') ?? []), { member: process.env.PLT_TESTS_MEMBER_ID }])
    }

    // Blocks the thread for 3 seconds, so that the member claims no alarm meanwhile
    stall () {
      const end = Date.now() + 3000

      while (Date.now() < end) {
        // Busy wait
      }

      return { stalled: true }
    }
  }
}
