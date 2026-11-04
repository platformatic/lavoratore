import { DurableObjectNamespace } from '../durable/namespace.js'
import { kvClassName } from './object.js'

// The limits of Workers KV, see https://developers.cloudflare.com/kv/platform/limits/
export const kvLimits = {
  maxKeyBytes: 512,
  maxValueBytes: 25 * 1024 * 1024,
  maxMetadataBytes: 1024,
  minExpirationTtl: 60,
  minCacheTtl: 30,
  maxListKeys: 1000,
  maxBulkKeys: 100,
  maxBulkBytes: 25 * 1024 * 1024
}

export const kNamespace = Symbol.for('plt.lavoratore.kv.namespace')
export const kImport = Symbol.for('plt.lavoratore.kv.import')
export const kExport = Symbol.for('plt.lavoratore.kv.export')

const getTypes = new Set(['text', 'json', 'arrayBuffer', 'stream'])
const encoder = new TextEncoder()
const decoder = new TextDecoder()

// Errors of the KV API are reported by workerd as "KV <METHOD> failed: <status> <message>"
function kvError (method, status, message) {
  return new Error(`KV ${method} failed: ${status} ${message}`)
}

function validateKey (method, key) {
  if (key === '') {
    throw new TypeError('Key name cannot be empty.')
  }

  if (key === '.' || key === '..') {
    throw new TypeError(`"${key}" is not allowed as a key name.`)
  }

  const length = Buffer.byteLength(key)

  if (length > kvLimits.maxKeyBytes) {
    throw kvError(method, 414, `UTF-8 encoded length of ${length} exceeds key length limit of ${kvLimits.maxKeyBytes}.`)
  }
}

function parseGetOptions (method, options) {
  const { type = 'text', cacheTtl } = typeof options === 'string' ? { type: options } : (options ?? {})

  if (!getTypes.has(type)) {
    throw new TypeError('Unknown response type. Possible types are "text", "arrayBuffer", "json", and "stream".')
  }

  // Accepted and ignored, since reads are never cached
  if (cacheTtl !== undefined && (Number.isNaN(Number(cacheTtl)) || cacheTtl < kvLimits.minCacheTtl)) {
    throw kvError(method, 400, `Invalid cache_ttl of ${cacheTtl}. Cache TTL must be at least ${kvLimits.minCacheTtl}.`)
  }

  return type
}

function toValue (bytes, type) {
  switch (type) {
    case 'json':
      return JSON.parse(decoder.decode(bytes))
    case 'arrayBuffer':
      return bytes.buffer.slice(bytes.byteOffset, bytes.byteOffset + bytes.byteLength)
    case 'stream':
      return new ReadableStream({
        type: 'bytes',
        start (controller) {
          if (bytes.byteLength > 0) {
            controller.enqueue(bytes)
          }

          controller.close()
        }
      })
    default:
      return decoder.decode(bytes)
  }
}

async function toBytes (value) {
  if (typeof value === 'string') {
    return encoder.encode(value)
  }

  if (value instanceof ArrayBuffer) {
    return new Uint8Array(value.slice(0))
  }

  if (ArrayBuffer.isView(value)) {
    return new Uint8Array(value.buffer.slice(value.byteOffset, value.byteOffset + value.byteLength))
  }

  if (value instanceof ReadableStream) {
    const chunks = []
    let length = 0

    for await (const chunk of value) {
      const bytes = typeof chunk === 'string' ? encoder.encode(chunk) : new Uint8Array(chunk.buffer ?? chunk, chunk.byteOffset ?? 0, chunk.byteLength)
      length += bytes.byteLength

      // Stop reading as soon as the value is too large
      if (length > kvLimits.maxValueBytes) {
        await value.cancel?.().catch(() => {})
        throw kvError('PUT', 413, `Value length of ${length} exceeds limit of ${kvLimits.maxValueBytes}.`)
      }

      chunks.push(bytes)
    }

    return new Uint8Array(Buffer.concat(chunks))
  }

  if (value === null || typeof value === 'object' || typeof value === 'function') {
    throw new TypeError('KV put() accepts only strings, ArrayBuffers, ArrayBufferViews, and ReadableStreams as values.')
  }

  return encoder.encode(String(value))
}

// Validates the expiration options of put(), and returns the expiration in seconds since the epoch
export function resolveExpiration (method, { expiration, expirationTtl } = {}, now = Date.now() / 1000) {
  now = Math.floor(now)

  if (expirationTtl !== undefined && expirationTtl !== null) {
    const ttl = Math.trunc(Number(expirationTtl))

    if (Number.isNaN(ttl) || ttl <= 0) {
      throw kvError(method, 400, `Invalid expiration_ttl of ${expirationTtl}. Please specify integer greater than 0.`)
    }

    if (ttl < kvLimits.minExpirationTtl) {
      throw kvError(method, 400, `Invalid expiration_ttl of ${expirationTtl}. Expiration TTL must be at least ${kvLimits.minExpirationTtl}.`)
    }

    return now + ttl
  }

  if (expiration !== undefined && expiration !== null) {
    const time = Math.trunc(Number(expiration))

    if (Number.isNaN(time) || time <= now) {
      throw kvError(
        method,
        400,
        `Invalid expiration of ${expiration}. Please specify integer greater than the current number of seconds since the UNIX epoch.`
      )
    }

    if (time < now + kvLimits.minExpirationTtl) {
      throw kvError(method, 400, `Invalid expiration of ${expiration}. Expiration times must be at least ${kvLimits.minExpirationTtl} seconds in the future.`)
    }

    return time
  }

  return null
}

export function serializeMetadata (method, metadata) {
  if (metadata === undefined || metadata === null) {
    return null
  }

  const json = JSON.stringify(metadata)
  const length = Buffer.byteLength(json)

  if (length > kvLimits.maxMetadataBytes) {
    throw kvError(method, 413, `Metadata length of ${length} exceeds limit of ${kvLimits.maxMetadataBytes}.`)
  }

  return json
}

function parseMetadata (metadata) {
  return metadata === null || metadata === undefined ? null : JSON.parse(metadata)
}

// FNV-1a over the UTF-8 bytes of the key
function hashKey (key) {
  let hash = 0x811c9dc5

  for (const byte of encoder.encode(key)) {
    hash ^= byte
    hash = Math.imul(hash, 0x01000193)
  }

  return hash >>> 0
}

function encodeCursor (key) {
  return Buffer.from(key).toString('base64url')
}

function decodeCursor (cursor) {
  return Buffer.from(String(cursor), 'base64url').toString()
}

// The env binding of a KV namespace. Each namespace is stored in one or more Durable Objects of an internal class of
// the hosting application, its shards. Keys are assigned to a shard by their hash.
export class KVNamespace {
  #id
  #shards
  #stubs

  constructor ({ router, application, key, id, shards = 1 }) {
    const namespace = new DurableObjectNamespace({ router, application, className: kvClassName, key })

    this.#id = id
    this.#shards = shards
    this.#stubs = Array.from({ length: shards }, (_, index) => ({
      stub: namespace.getByName(`kv/${id}/${index}`),
      layout: `${index}/${shards}`
    }))
  }

  get [kNamespace] () {
    return { id: this.#id, shards: this.#shards }
  }

  get (key, options) {
    if (Array.isArray(key)) {
      return this.#getBulk(key, options, false)
    }

    return this.#get(key, options, false)
  }

  getWithMetadata (key, options) {
    if (Array.isArray(key)) {
      return this.#getBulk(key, options, true)
    }

    return this.#get(key, options, true)
  }

  async put (key, value, options = {}) {
    key = String(key)
    validateKey('PUT', key)

    const expiration = resolveExpiration('PUT', options)
    const metadata = serializeMetadata('PUT', options.metadata)
    const bytes = await toBytes(value)

    if (bytes.byteLength > kvLimits.maxValueBytes) {
      throw kvError('PUT', 413, `Value length of ${bytes.byteLength} exceeds limit of ${kvLimits.maxValueBytes}.`)
    }

    const { stub, layout } = this.#shard(key)
    await stub.put(layout, key, bytes, expiration, metadata)
  }

  async delete (key) {
    key = String(key)
    validateKey('DELETE', key)

    const { stub, layout } = this.#shard(key)
    await stub.delete(layout, key)
  }

  async list (options = {}) {
    const { prefix, cursor } = options
    const limit = options.limit === undefined || options.limit === null ? kvLimits.maxListKeys : Number(options.limit)

    if (Number.isNaN(limit) || limit < 1) {
      throw kvError('GET', 400, `Invalid key_count_limit of ${options.limit}. Please specify an integer greater than 0.`)
    }

    if (limit > kvLimits.maxListKeys) {
      throw kvError('GET', 400, `Invalid key_count_limit of ${options.limit}. Please specify an integer less than ${kvLimits.maxListKeys}.`)
    }

    if (prefix !== undefined && prefix !== null) {
      const length = Buffer.byteLength(String(prefix))

      if (length > kvLimits.maxKeyBytes) {
        throw kvError('GET', 414, `UTF-8 encoded length of ${length} exceeds key length limit of ${kvLimits.maxKeyBytes}.`)
      }
    }

    const { keys, more } = await this.#list(prefix ? String(prefix) : null, cursor ? decodeCursor(cursor) : null, Math.trunc(limit), false)

    for (const key of keys) {
      if (key.metadata !== undefined) {
        key.metadata = JSON.parse(key.metadata)
      }
    }

    if (more) {
      return { keys, list_complete: false, cursor: encodeCursor(keys.at(-1).name), cacheStatus: null }
    }

    return { keys, list_complete: true, cacheStatus: null }
  }

  // The shards are listed in parallel, and their keys merged in order
  async #list (prefix, after, limit, values) {
    const results = await Promise.all(this.#stubs.map(({ stub, layout }) => stub.list(layout, prefix, after, limit, values)))

    if (results.length === 1) {
      return results[0]
    }

    const keys = results.flatMap(result => result.keys).sort((a, b) => Buffer.compare(Buffer.from(a.name), Buffer.from(b.name)))
    const more = keys.length > limit || results.some(result => result.more)

    return { keys: keys.slice(0, limit), more }
  }

  // Returns all the entries, with their values, in the format of "wrangler kv bulk put"
  async [kExport] () {
    const entries = []
    let after = null

    while (true) {
      const { keys, more } = await this.#list(null, after, kvLimits.maxListKeys, true)

      for (const { name, value, expiration, metadata } of keys) {
        const entry = { key: name, value: Buffer.from(value).toString('base64'), base64: true }

        if (expiration !== undefined) {
          entry.expiration = expiration
        }

        if (metadata !== undefined) {
          entry.metadata = JSON.parse(metadata)
        }

        entries.push(entry)
      }

      if (!more) {
        return entries
      }

      after = keys.at(-1).name
    }
  }

  // Writes the entries, already validated, grouped by shard and in batches
  async [kImport] (entries, batchSize = 1000) {
    const groups = this.#stubs.map(() => [])

    for (const entry of entries) {
      groups[this.#shardIndex(entry.key)].push(entry)
    }

    await Promise.all(
      groups.map(async (group, index) => {
        const { stub, layout } = this.#stubs[index]
        let batch = []
        let bytes = 0

        for (const entry of group) {
          batch.push(entry)
          bytes += entry.value.byteLength

          if (batch.length >= batchSize || bytes >= kvLimits.maxValueBytes) {
            await stub.putMany(layout, batch)
            batch = []
            bytes = 0
          }
        }

        if (batch.length > 0) {
          await stub.putMany(layout, batch)
        }
      })
    )
  }

  async #get (key, options, withMetadata) {
    key = String(key)
    validateKey('GET', key)

    const type = parseGetOptions('GET', options)
    const { stub, layout } = this.#shard(key)
    const entry = await stub.get(layout, key)

    if (!withMetadata) {
      return entry ? toValue(entry.value, type) : null
    }

    if (!entry) {
      return { value: null, metadata: null, cacheStatus: null }
    }

    return { value: toValue(entry.value, type), metadata: parseMetadata(entry.metadata), cacheStatus: null }
  }

  async #getBulk (keys, options, withMetadata) {
    const type = parseGetOptions('GET_BULK', options)

    if (type !== 'text' && type !== 'json') {
      throw kvError('GET_BULK', 400, `"${type}" is not a valid type. Use "json" or "text"`)
    }

    if (keys.length > kvLimits.maxBulkKeys) {
      throw kvError('GET_BULK', 400, `You can request a maximum of ${kvLimits.maxBulkKeys} keys`)
    }

    if (keys.length < 1) {
      throw kvError('GET_BULK', 400, 'You must request a minimum of 1 key')
    }

    keys = keys.map(key => String(key))

    for (const key of keys) {
      validateKey('GET_BULK', key)
    }

    // One call per shard
    const groups = new Map()

    for (const key of keys) {
      const index = this.#shardIndex(key)
      let group = groups.get(index)

      if (!group) {
        group = []
        groups.set(index, group)
      }

      group.push(key)
    }

    const entries = new Map()

    await Promise.all(
      Array.from(groups, async ([index, group]) => {
        const { stub, layout } = this.#stubs[index]
        const values = await stub.getMany(layout, group)

        for (let i = 0; i < group.length; i++) {
          entries.set(group[i], values[i])
        }
      })
    )

    const result = new Map()
    let size = 0

    for (const key of keys) {
      const entry = entries.get(key)

      if (!entry) {
        result.set(key, null)
        continue
      }

      size += entry.value.byteLength
      let value

      try {
        value = toValue(entry.value, type)
      } catch {
        throw kvError('GET_BULK', 400, `At least one of the requested keys corresponds to a non-${type} value`)
      }

      result.set(key, withMetadata ? { value, metadata: parseMetadata(entry.metadata) } : value)
    }

    if (size > kvLimits.maxBulkBytes) {
      throw kvError('GET_BULK', 413, `Total size of request exceeds the limit of ${kvLimits.maxBulkBytes / 1024 / 1024}MB`)
    }

    return result
  }

  #shardIndex (key) {
    return this.#shards === 1 ? 0 : hashKey(key) % this.#shards
  }

  #shard (key) {
    return this.#stubs[this.#shardIndex(key)]
  }
}
