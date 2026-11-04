import { S3BlobStore } from './blobs.js'
import { KVCache } from './cache.js'
import { PostgresKVStore } from './stores/postgres.js'
import { SqliteKVStore } from './stores/sqlite.js'
import { ValkeyKVStore } from './stores/valkey.js'

// The store of the KV namespaces of a thread, plus its cache. It is shared by all the bindings of the thread using the
// same store.
//
// Reads go to the cache first, and fill it. Writes go to the store, and then drop the key from the cache, so a thread
// always reads its own writes. Other threads and instances drop the key when the store notifies them.
export class KVBackend {
  #store
  #cache
  #defaultTtl
  #sweeper
  #unsubscribe

  constructor ({ store, cache, sweepInterval, logger }) {
    this.#store = store
    this.#cache = cache ? new KVCache({ maxBytes: cache.maxBytes }) : null
    this.#defaultTtl = cache?.ttl ?? 60
    this.#unsubscribe = this.#cache ? store.subscribe((ns, key) => this.#cache.invalidate(ns, key)) : null

    // Every thread schedules the sweep: the stores make sure the work is not repeated
    this.#sweeper = sweepInterval
      ? setInterval(() => {
        store.sweep().catch(err => logger?.warn({ err }, 'Cannot delete the expired KV entries.'))
      }, sweepInterval * (0.75 + Math.random() / 2)).unref()
      : null
  }

  get store () {
    return this.#store
  }

  get cache () {
    return this.#cache
  }

  async getMany (ns, keys, ttl) {
    const results = new Array(keys.length)
    const missing = []

    for (let i = 0; i < keys.length; i++) {
      const cached = this.#cache?.get(ns, keys[i], ttl ?? this.#defaultTtl)

      if (cached === undefined) {
        missing.push(i)
      } else {
        results[i] = cached
      }
    }

    if (missing.length === 0) {
      return results
    }

    const missingKeys = missing.map(i => keys[i])
    const tokens = this.#cache ? missingKeys.map(key => this.#cache.begin(ns, key)) : null

    let entries

    try {
      entries = await this.#store.getMany(ns, missingKeys)
    } catch (err) {
      tokens?.forEach((token, i) => this.#cache.cancel(ns, missingKeys[i], token))
      throw err
    }

    for (let i = 0; i < missing.length; i++) {
      results[missing[i]] = entries[i]
      this.#cache?.fill(ns, missingKeys[i], tokens[i], entries[i])
    }

    return results
  }

  async put (ns, key, value, expiration, metadata) {
    try {
      await this.#store.put(ns, key, value, expiration, metadata)
    } finally {
      this.#cache?.invalidate(ns, key)
    }
  }

  async putMany (ns, entries) {
    try {
      await this.#store.putMany(ns, entries)
    } finally {
      for (const { key } of entries) {
        this.#cache?.invalidate(ns, key)
      }
    }
  }

  async delete (ns, key) {
    try {
      await this.#store.delete(ns, key)
    } finally {
      this.#cache?.invalidate(ns, key)
    }
  }

  // Lists are never cached
  list (ns, prefix, after, limit, values) {
    return this.#store.list(ns, prefix, after, limit, values)
  }

  async close () {
    clearInterval(this.#sweeper)
    this.#unsubscribe?.()
    await this.#store.close()
  }
}

// One backend per store per thread, shared by the applications of the thread, and closed with the last one
const backends = new Map()

function storeId ({ url, path }) {
  return url ? `url:${url}` : `path:${path}`
}

function createStore ({ type, url, path, blobs, blobThreshold, sweepInterval }, logger) {
  const blobStore = blobs ? new S3BlobStore(blobs) : null

  switch (type) {
    case 'postgres':
      return new PostgresKVStore({ url, blobs: blobStore, blobThreshold })
    case 'valkey':
      return new ValkeyKVStore({ url, blobs: blobStore, blobThreshold, sweepInterval, logger })
    default:
      return new SqliteKVStore({ path })
  }
}

export function acquireBackend (config, logger) {
  const id = storeId(config)
  let shared = backends.get(id)

  if (!shared) {
    const store = createStore(config, logger)

    shared = { backend: new KVBackend({ store, cache: config.cache, sweepInterval: config.sweepInterval, logger }), references: 0 }
    backends.set(id, shared)
  }

  shared.references++
  let released = false

  return {
    backend: shared.backend,
    async release () {
      if (released) {
        return
      }

      released = true

      if (--shared.references === 0) {
        backends.delete(id)
        await shared.backend.close()
      }
    }
  }
}
