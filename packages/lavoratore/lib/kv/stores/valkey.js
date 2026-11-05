import { randomUUID } from 'node:crypto'
import { Redis } from 'iovalkey'
import { prefixUpperBound, toEntry, toListedKey } from '../store.js'

export const defaultKeyPrefix = 'plt:kv'

const invalidationChannel = '__redis__:invalidate'
const sweepBatch = 1000
const listBatch = 1000

// See the Postgres store
const blobGracePeriod = 3600

// Every write updates the entry, the indexes and the references to the blobs atomically.
//
// KEYS: entry, index (keys by name), expirations (keys by expiration), blobs (key -> blob ID), garbage (blob IDs by
// the time they stopped being referenced)
// ARGV: key, value, metadata, expiration, blob, now. Empty strings mean null: metadata is JSON, never empty.
const putScript = `
  local old = redis.call('HGET', KEYS[4], ARGV[1])

  if old then
    redis.call('ZADD', KEYS[5], ARGV[6], old)
  end

  redis.call('DEL', KEYS[1])

  local fields = { 'v', ARGV[2] }

  if ARGV[3] ~= '' then
    fields[#fields + 1] = 'm'
    fields[#fields + 1] = ARGV[3]
  end

  if ARGV[4] ~= '' then
    fields[#fields + 1] = 'x'
    fields[#fields + 1] = ARGV[4]
  end

  if ARGV[5] ~= '' then
    fields[#fields + 1] = 'b'
    fields[#fields + 1] = ARGV[5]
    redis.call('HSET', KEYS[4], ARGV[1], ARGV[5])
    redis.call('ZREM', KEYS[5], ARGV[5])
  else
    redis.call('HDEL', KEYS[4], ARGV[1])
  end

  redis.call('HSET', KEYS[1], unpack(fields))

  if ARGV[4] ~= '' then
    redis.call('EXPIREAT', KEYS[1], ARGV[4])
    redis.call('ZADD', KEYS[3], ARGV[4], ARGV[1])
  else
    redis.call('ZREM', KEYS[3], ARGV[1])
  end

  redis.call('ZADD', KEYS[2], 0, ARGV[1])
`

// KEYS: as putScript. ARGV: key, now.
const deleteScript = `
  local old = redis.call('HGET', KEYS[4], ARGV[1])

  if old then
    redis.call('ZADD', KEYS[5], ARGV[2], old)
    redis.call('HDEL', KEYS[4], ARGV[1])
  end

  redis.call('DEL', KEYS[1])
  redis.call('ZREM', KEYS[2], ARGV[1])
  redis.call('ZREM', KEYS[3], ARGV[1])
`

// Removes the expired keys from the indexes. Valkey deletes the entries themselves when they expire.
// KEYS: index, expirations, blobs, garbage. ARGV: prefix of the entries, now, batch size.
const sweepScript = `
  local expired = redis.call('ZRANGEBYSCORE', KEYS[2], '-inf', ARGV[2], 'LIMIT', 0, ARGV[3])
  local removed = 0

  for _, key in ipairs(expired) do
    if redis.call('EXISTS', ARGV[1] .. key) == 0 then
      removed = removed + 1
      redis.call('ZREM', KEYS[1], key)
      redis.call('ZREM', KEYS[2], key)

      local blob = redis.call('HGET', KEYS[3], key)

      if blob then
        redis.call('ZADD', KEYS[4], ARGV[2], blob)
        redis.call('HDEL', KEYS[3], key)
      end
    end
  end

  -- Keys which Valkey has not expired yet, i.e. because of clock skew, stay for the next sweep
  return removed
`

// Releases the lock of the sweep of a namespace, if it is still held. KEYS: lock. ARGV: token.
const unlockScript = `
  if redis.call('GET', KEYS[1]) == ARGV[1] then
    return redis.call('DEL', KEYS[1])
  end

  return 0
`

// redis:// and rediss:// URLs, plus the prefix of the keys
export function parseValkeyUrl (url) {
  const parsed = new URL(url)
  const keyPrefix = parsed.searchParams.get('keyPrefix') ?? defaultKeyPrefix

  parsed.searchParams.delete('keyPrefix')

  return { connection: parsed.toString(), keyPrefix }
}

// A store on Valkey (or Redis 6+), shared by every thread of every Watt instance. Each entry is a hash with its value,
// metadata, expiration and blob, which Valkey expires with EXPIREAT. Each namespace has a sorted set of its keys, read
// with ZRANGEBYLEX by list(): Valkey compares members byte by byte, i.e. in UTF-8 byte order.
//
// The keys of a namespace share a hash tag. Scripts build the keys of the entries, so the server must not be a
// cluster.
//
// Caches are invalidated with client side caching: reads use a connection with CLIENT TRACKING, so the server
// remembers the keys each thread read, and sends their invalidations to the subscriber connection of the thread
// (REDIRECT, since iovalkey speaks RESP2). Only the keys a thread has cached generate traffic to it.
export class ValkeyKVStore {
  #prefix
  #writer
  #reader
  #subscriber
  #blobs
  #blobThreshold
  #listener
  #namespaces
  #logger
  #sweepLock
  #sync
  #closed
  #subscriberId

  constructor ({ url, blobs = null, blobThreshold = 64 * 1024, sweepInterval = 60000, logger }) {
    const { connection, keyPrefix } = parseValkeyUrl(url)

    this.#prefix = keyPrefix
    this.#blobs = blobs
    this.#blobThreshold = blobThreshold
    this.#logger = logger
    this.#namespaces = new Set()
    this.#listener = null
    this.#sweepLock = Math.max(Math.floor(sweepInterval / 2), 1000)
    this.#sync = Promise.resolve()
    this.#closed = false
    this.#subscriberId = null

    // Writes, lists and sweeps: their reads must not be tracked
    // Named after the prefix, so they can be told apart in CLIENT LIST
    const name = role => `${keyPrefix.replace(/[^\w:.-]/g, '_')}:${role}`

    this.#writer = new Redis(connection, { connectionName: name('writer') })
    this.#writer.defineCommand('kvPut', { numberOfKeys: 5, lua: putScript })
    this.#writer.defineCommand('kvDelete', { numberOfKeys: 5, lua: deleteScript })
    this.#writer.defineCommand('kvSweep', { numberOfKeys: 4, lua: sweepScript })
    this.#writer.defineCommand('kvUnlock', { numberOfKeys: 1, lua: unlockScript })
    this.#writer.on('error', () => {})

    this.#reader = new Redis(connection, { connectionName: name('reader') })
    this.#reader.on('error', () => {})

    // Subscribers cannot run CLIENT ID, which changes at every connection: they subscribe on their own on every ready
    this.#subscriber = new Redis(connection, { connectionName: name('subscriber'), autoResubscribe: false })
    this.#subscriber.on('error', () => {})
    this.#subscriber.on('messageBuffer', (channel, message) => this.#invalidate(message))

    this.#subscriber.on('close', () => {
      this.#subscriberId = null
    })

    for (const client of [this.#reader, this.#subscriber]) {
      client.on('ready', () => this.#track())
      client.on('close', () => this.#listener?.(null, false))
    }

    this.#checkConfiguration()
  }

  async getMany (ns, keys) {
    this.#namespaces.add(ns)

    const pipeline = this.#reader.pipeline()

    for (const key of keys) {
      pipeline.hmgetBuffer(this.#entryKey(ns, key), 'v', 'm', 'x', 'b')
    }

    const now = Date.now() / 1000

    return Promise.all(
      (await pipeline.exec()).map(async ([err, fields]) => {
        if (err) {
          throw err
        }

        const entry = await this.#toRow(ns, fields, true)
        return entry && (entry.expiration === null || entry.expiration > now) ? toEntry(entry, entry.value) : null
      })
    )
  }

  async put (ns, key, value, expiration, metadata) {
    this.#namespaces.add(ns)

    const blob = this.#blobs && value.byteLength > this.#blobThreshold ? await this.#storeBlob(ns, value) : null
    await this.#writer.kvPut(...this.#keys(ns, key), ...this.#putArguments(key, value, expiration, metadata, blob))
  }

  // One MULTI for all the entries
  async putMany (ns, entries) {
    this.#namespaces.add(ns)

    const multi = this.#writer.multi()

    for (const { key, value, expiration, metadata } of entries) {
      const blob = this.#blobs && value.byteLength > this.#blobThreshold ? await this.#storeBlob(ns, value) : null
      multi.kvPut(...this.#keys(ns, key), ...this.#putArguments(key, value, expiration, metadata, blob))
    }

    const results = await multi.exec()

    for (const [err] of results) {
      if (err) {
        throw err
      }
    }
  }

  async delete (ns, key) {
    this.#namespaces.add(ns)
    await this.#writer.kvDelete(...this.#keys(ns, key), key, Math.floor(Date.now() / 1000))
  }

  // Index members whose entry expired are skipped, so the scan goes on until the page is full
  async list (ns, prefix, after, limit, values = false) {
    this.#namespaces.add(ns)

    const upper = prefix ? prefixUpperBound(prefix) : null
    const max = upper === null ? '+' : `(${upper}`
    let min = '-'

    if (after && (!prefix || Buffer.compare(Buffer.from(after), Buffer.from(prefix)) >= 0)) {
      min = `(${after}`
    } else if (prefix) {
      min = `[${prefix}`
    }

    const index = this.#namespaceKey(ns, 'i')
    const keys = []
    const now = Date.now() / 1000

    while (keys.length <= limit) {
      const members = await this.#writer.zrangebylex(index, min, max, 'LIMIT', 0, listBatch)

      if (members.length === 0) {
        break
      }

      const pipeline = this.#writer.pipeline()

      for (const member of members) {
        pipeline.hmgetBuffer(this.#entryKey(ns, member), 'v', 'm', 'x', 'b')
      }

      const results = await pipeline.exec()

      for (let i = 0; i < members.length && keys.length <= limit; i++) {
        const [err, fields] = results[i]

        if (err) {
          throw err
        }

        const row = await this.#toRow(ns, fields, values)

        if (row && (row.expiration === null || row.expiration > now)) {
          keys.push(toListedKey({ ...row, key: members[i] }, values ? row.value : null))
        }
      }

      if (members.length < listBatch) {
        break
      }

      min = `(${members.at(-1)}`
    }

    return { keys: keys.slice(0, limit), more: keys.length > limit }
  }

  // listener(null, false) is called when invalidations might be lost, and listener(null) once they are delivered
  subscribe (listener) {
    this.#listener = listener
    this.#track()

    return () => {
      this.#listener = null
    }
  }

  // Every thread sweeps the namespaces it used, but a lock lets one thread at a time sweep each of them. It expires in
  // case its holder dies.
  async sweep () {
    for (const ns of this.#namespaces) {
      const lock = this.#namespaceKey(ns, 'sweep')
      const token = randomUUID()

      if ((await this.#writer.set(lock, token, 'PX', this.#sweepLock, 'NX')) !== 'OK') {
        continue
      }

      try {
        await this.#sweepNamespace(ns)
      } finally {
        await this.#writer.kvUnlock(lock, token)
      }
    }
  }

  async #sweepNamespace (ns) {
    const now = Math.floor(Date.now() / 1000)
    const keys = [this.#namespaceKey(ns, 'i'), this.#namespaceKey(ns, 'x'), this.#namespaceKey(ns, 'b'), this.#namespaceKey(ns, 'g')]

    while ((await this.#writer.kvSweep(...keys, this.#entryKey(ns, ''), now, sweepBatch)) === sweepBatch) {
      // Other commands run between the batches
    }

    if (!this.#blobs) {
      return
    }

    const garbage = this.#namespaceKey(ns, 'g')
    const ids = await this.#writer.zrangebyscore(garbage, '-inf', now - blobGracePeriod, 'LIMIT', 0, sweepBatch)

    if (ids.length > 0) {
      await this.#blobs.delete(ids.map(id => ({ ns, id })))
      await this.#writer.zrem(garbage, ...ids)
    }
  }

  async close () {
    this.#closed = true
    this.#listener = null
    await Promise.allSettled([this.#writer.quit(), this.#reader.quit(), this.#subscriber.quit()])
    await this.#blobs?.close?.()
  }

  // The blob is marked as garbage until the entry references it, so that it is deleted if the entry is never written
  async #storeBlob (ns, value) {
    const id = randomUUID()
    await this.#writer.zadd(this.#namespaceKey(ns, 'g'), Math.floor(Date.now() / 1000), id)
    await this.#blobs.put(ns, id, value)
    return id
  }

  #putArguments (key, value, expiration, metadata, blob) {
    const stored = blob ? '' : Buffer.from(value.buffer, value.byteOffset, value.byteLength)
    return [key, stored, metadata ?? '', expiration ?? '', blob ?? '', Math.floor(Date.now() / 1000)]
  }

  async #toRow (ns, [value, metadata, expiration, blob], withValue) {
    if (value === null && blob === null) {
      return null
    }

    return {
      value: withValue ? (blob ? await this.#blobs.get(ns, blob.toString()) : value) : null,
      metadata: metadata === null ? null : metadata.toString(),
      expiration: expiration === null ? null : Number(expiration.toString())
    }
  }

  // Enables the tracking of the reader, redirected to the current connection of the subscriber, whenever either of them
  // connects. The caches are used only once both are ready.
  #track () {
    this.#sync = this.#sync.then(async () => {
      if (this.#closed || !this.#listener || this.#reader.status !== 'ready' || this.#subscriber.status !== 'ready') {
        return
      }

      try {
        // Subscribed connections cannot run CLIENT ID, so it is read once per connection of the subscriber
        if (this.#subscriberId === null) {
          const id = await this.#subscriber.client('ID')
          await this.#subscriber.subscribe(invalidationChannel)
          this.#subscriberId = id
        }

        // The redirection cannot be changed while tracking is on. Turning it off forgets the keys read until now, whose
        // cached entries are dropped below.
        await this.#reader.call('CLIENT', 'TRACKING', 'off')
        await this.#reader.call('CLIENT', 'TRACKING', 'on', 'REDIRECT', this.#subscriberId)
        this.#listener?.(null, true)
      } catch (err) {
        this.#listener?.(null, false)

        if (!this.#closed) {
          this.#logger?.warn({ err }, 'Cannot enable the client tracking of the KV store: the cache is disabled until the next connection.')
        }
      }
    })
  }

  // Invalidations carry the keys of the entries, or null when the database is flushed
  #invalidate (message) {
    if (message === null) {
      this.#listener?.(null, true)
      return
    }

    for (const buffer of Array.isArray(message) ? message : [message]) {
      const name = buffer.toString()
      const start = `${this.#prefix}:{`

      if (!name.startsWith(start)) {
        continue
      }

      const end = name.indexOf('}:e:', start.length)

      if (end !== -1) {
        this.#listener?.(decodeURIComponent(name.slice(start.length, end)), name.slice(end + 4))
      }
    }
  }

  // KV is a store, not a cache: Valkey must neither evict its keys nor lose them on restart
  async #checkConfiguration () {
    try {
      const [, policy] = await this.#writer.config('GET', 'maxmemory-policy')
      const [, appendonly] = await this.#writer.config('GET', 'appendonly')

      if (policy !== 'noeviction') {
        this.#logger?.warn(
          `The maxmemory-policy of the Valkey server of the KV store is "${policy}": KV entries can be evicted when it is full. Set it to "noeviction".`
        )
      }

      if (appendonly !== 'yes') {
        this.#logger?.warn('The Valkey server of the KV store has no append only file: KV entries written since its last snapshot are lost if it restarts.')
      }
    } catch {
      // CONFIG is often disabled by managed services
    }
  }

  // The namespace is encoded, so it contains neither braces nor the separators
  #namespaceKey (ns, type) {
    return `${this.#prefix}:{${encodeURIComponent(ns)}}:${type}`
  }

  #entryKey (ns, key) {
    return `${this.#namespaceKey(ns, 'e')}:${key}`
  }

  #keys (ns, key) {
    return [this.#entryKey(ns, key), this.#namespaceKey(ns, 'i'), this.#namespaceKey(ns, 'x'), this.#namespaceKey(ns, 'b'), this.#namespaceKey(ns, 'g')]
  }
}
