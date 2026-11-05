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
            // Enqueuing transfers the buffer, which the cache might still hold
            controller.enqueue(bytes.slice())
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

function encodeCursor (key) {
  return Buffer.from(key).toString('base64url')
}

function decodeCursor (cursor) {
  return Buffer.from(String(cursor), 'base64url').toString()
}

function cacheTtlOf (options) {
  return typeof options === 'object' && options !== null && options.cacheTtl !== undefined ? Number(options.cacheTtl) : undefined
}

// The env binding of a KV namespace. It holds no state: every thread reads and writes the store directly, through the
// cache of its thread.
export class KVNamespace {
  #id
  #backend

  constructor ({ id, backend }) {
    this.#id = id
    this.#backend = backend
  }

  get [kNamespace] () {
    return { id: this.#id }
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

    await this.#backend.put(this.#id, key, bytes, expiration, metadata)
  }

  async delete (key) {
    key = String(key)
    validateKey('DELETE', key)

    await this.#backend.delete(this.#id, key)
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

    const { keys, more } = await this.#backend.list(
      this.#id,
      prefix ? String(prefix) : null,
      cursor ? decodeCursor(cursor) : null,
      Math.trunc(limit),
      false
    )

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

  // Returns all the entries, with their values, in the format of "wrangler kv bulk put"
  async [kExport] () {
    const entries = []
    let after = null

    while (true) {
      const { keys, more } = await this.#backend.list(this.#id, null, after, kvLimits.maxListKeys, true)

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

  // Writes the entries, already validated, in batches
  async [kImport] (entries, batchSize = 1000) {
    let batch = []
    let bytes = 0

    for (const entry of entries) {
      batch.push(entry)
      bytes += entry.value.byteLength

      if (batch.length >= batchSize || bytes >= kvLimits.maxValueBytes) {
        await this.#backend.putMany(this.#id, batch)
        batch = []
        bytes = 0
      }
    }

    if (batch.length > 0) {
      await this.#backend.putMany(this.#id, batch)
    }
  }

  async #get (key, options, withMetadata) {
    key = String(key)
    validateKey('GET', key)

    const type = parseGetOptions('GET', options)
    const [entry] = await this.#backend.getMany(this.#id, [key], cacheTtlOf(options))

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

    const unique = [...new Set(keys)]
    const values = await this.#backend.getMany(this.#id, unique, cacheTtlOf(options))
    const entries = new Map(unique.map((key, i) => [key, values[i]]))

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
}
