// The cache of the entries read by a thread, missing keys included, bounded in bytes and evicted in LRU order. Entries
// are fresh for the cacheTtl of each read, as on Cloudflare.
//
// Keys are dropped when the store notifies a write, and everything is dropped when notifications might have been lost.
// A read fills the cache only if no write to the key was notified while it ran, so that an old value never replaces
// the notification of a newer one.
export class KVCache {
  #maxBytes
  #maxEntryBytes
  #entries
  #pending
  #bytes
  #live

  constructor ({ maxBytes = 64 * 1024 * 1024 } = {}) {
    this.#maxBytes = maxBytes
    this.#maxEntryBytes = Math.floor(maxBytes / 16)
    this.#entries = new Map()
    this.#pending = new Map()
    this.#bytes = 0
    // Nothing is cached until the store confirms that notifications are delivered
    this.#live = false
  }

  get size () {
    return this.#entries.size
  }

  // Returns the cached entry (null for a missing key), or undefined
  get (ns, key, ttl) {
    const id = cacheKey(ns, key)
    const cached = this.#entries.get(id)

    if (!cached) {
      return undefined
    }

    const now = Date.now()

    if (cached.filledAt + ttl * 1000 <= now || (cached.entry?.expiration && cached.entry.expiration * 1000 <= now)) {
      this.#remove(id, cached)
      return undefined
    }

    // Most recently used
    this.#entries.delete(id)
    this.#entries.set(id, cached)
    return cached.entry
  }

  // Called before reading a key from the store. Returns the token to pass to fill().
  begin (ns, key) {
    const token = Symbol('read')
    this.#pending.set(cacheKey(ns, key), token)
    return token
  }

  fill (ns, key, token, entry) {
    const id = cacheKey(ns, key)

    if (this.#pending.get(id) !== token) {
      return
    }

    this.#pending.delete(id)

    const size = (entry?.value.byteLength ?? 0) + (entry?.metadata?.length ?? 0) + key.length * 2 + 64

    if (!this.#live || size > this.#maxEntryBytes) {
      return
    }

    const previous = this.#entries.get(id)

    if (previous) {
      this.#remove(id, previous)
    }

    this.#entries.set(id, { entry, size, filledAt: Date.now() })
    this.#bytes += size

    for (const [oldest, cached] of this.#entries) {
      if (this.#bytes <= this.#maxBytes) {
        break
      }

      this.#remove(oldest, cached)
    }
  }

  // Called when a read failed
  cancel (ns, key, token) {
    const id = cacheKey(ns, key)

    if (this.#pending.get(id) === token) {
      this.#pending.delete(id)
    }
  }

  // ns is null when notifications might have been lost (key is false), and when they are delivered again
  invalidate (ns, key) {
    if (ns === null) {
      this.#entries.clear()
      this.#pending.clear()
      this.#bytes = 0
      this.#live = key !== false
      return
    }

    const id = cacheKey(ns, key)
    const cached = this.#entries.get(id)

    if (cached) {
      this.#remove(id, cached)
    }

    this.#pending.delete(id)
  }

  #remove (id, cached) {
    this.#entries.delete(id)
    this.#bytes -= cached.size
  }
}

function cacheKey (ns, key) {
  return `${ns}\0${key}`
}
