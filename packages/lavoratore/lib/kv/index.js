import { kExport, kImport, kNamespace, kvLimits, resolveExpiration, serializeMetadata } from './namespace.js'

const keyValueInterface = `interface KeyValue {
  key: string;
  value: string;
  expiration?: number;
  expiration_ttl?: number;
  metadata?: object;
  base64?: boolean;
}`

function assertNamespace (namespace) {
  if (!namespace?.[kNamespace]) {
    throw new TypeError('The namespace must be a KV namespace binding of Lavoratore.')
  }
}

function invalidEntry (index, entry, reason) {
  return new TypeError(
    `Unexpected JSON input. Each item in the array should be an object that matches:\n\n${keyValueInterface}\n\nThe item at index ${index} ${reason}: ${JSON.stringify(entry)}`
  )
}

// Validates the entries of "wrangler kv bulk put", with the same limits as the KV API
export function parseKVEntries (data) {
  if (typeof data === 'string' || data instanceof Uint8Array) {
    data = JSON.parse(typeof data === 'string' ? data : new TextDecoder().decode(data))
  }

  if (!Array.isArray(data)) {
    throw new TypeError(`Unexpected JSON input. Expected an array of key-value objects but got type "${typeof data}".`)
  }

  const now = Date.now() / 1000

  return data.map((entry, index) => {
    if (typeof entry !== 'object' || entry === null || typeof entry.key !== 'string' || typeof entry.value !== 'string') {
      throw invalidEntry(index, entry, 'is not a valid key-value object')
    }

    const { key, value, base64, metadata } = entry
    const length = Buffer.byteLength(key)

    if (key === '' || key === '.' || key === '..' || length > kvLimits.maxKeyBytes) {
      throw invalidEntry(index, entry, 'has an invalid key')
    }

    const bytes = base64 ? new Uint8Array(Buffer.from(value, 'base64')) : new TextEncoder().encode(value)

    if (bytes.byteLength > kvLimits.maxValueBytes) {
      throw invalidEntry(index, { key }, `has a value larger than ${kvLimits.maxValueBytes} bytes`)
    }

    return {
      key,
      value: bytes,
      expiration: resolveExpiration('PUT', { expiration: entry.expiration, expirationTtl: entry.expiration_ttl }, now),
      metadata: serializeMetadata('PUT', metadata)
    }
  })
}

// Imports the output of "wrangler kv key list" plus the values, i.e. the JSON array accepted by "wrangler kv bulk put":
// [{ key, value, expiration?, expiration_ttl?, metadata?, base64? }]. Existing keys are overwritten. The entries are
// validated before anything is written, and are written in batches, each atomic in its shard.
export async function importKV (namespace, data) {
  assertNamespace(namespace)

  const entries = parseKVEntries(data)
  await namespace[kImport](entries)
  return { count: entries.length }
}

// Exports all the keys of the namespace, in the format accepted by importKV and "wrangler kv bulk put". Values are
// encoded in base64.
export function exportKV (namespace) {
  assertNamespace(namespace)
  return namespace[kExport]()
}
