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
  }
}
