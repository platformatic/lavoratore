import { resolve } from 'node:path'
import { parseS3Url } from './blobs.js'

export const defaultKVStoragePath = '.lavoratore/kv'

// Merges the "kv_namespaces" of the Wrangler configuration with the "kvNamespaces" of the application configuration,
// which takes precedence. Returns the binding name mapped to { id }.
export function resolveKVNamespaces ({ wrangler, options = {} }) {
  const namespaces = {}

  for (const { binding, id } of wrangler.kv_namespaces ?? []) {
    // Wrangler can provision namespaces without an ID: the binding name is used instead
    namespaces[binding] = { id: id ?? binding }
  }

  for (const [binding, value] of Object.entries(options)) {
    const namespace = typeof value === 'string' ? { id: value } : value
    namespaces[binding] = { id: namespace.id ?? namespaces[binding]?.id ?? binding }
  }

  return namespaces
}

const storeTypes = { 'postgres:': 'postgres', 'postgresql:': 'postgres', 'redis:': 'valkey', 'rediss:': 'valkey' }

// Resolves the "kv" options: the store, either SQLite in a folder, a Postgres URL or a Valkey URL, the blob store and
// the cache. The cache is enabled by default only with Postgres and Valkey, since SQLite reads are local.
export function resolveKVConfig ({ root, options = {} }) {
  // Empty values, i.e. from missing environment variables, mean the option is not set
  const url = options.store || null

  let type = 'sqlite'

  if (url !== null) {
    const { protocol } = new URL(url)
    type = storeTypes[protocol]

    if (!type) {
      throw new Error(`Unsupported KV store URL "${protocol}//…": only Postgres and Valkey (redis:// or rediss://) URLs are supported.`)
    }
  }

  const blobs = options.blobs || null

  if (blobs) {
    if (url === null) {
      throw new Error('The KV blob store requires a Postgres or Valkey store.')
    }

    parseS3Url(blobs)
  }

  const cache = options.cache ?? url !== null

  return {
    type,
    url,
    path: url === null ? resolve(root, options.path ?? defaultKVStoragePath) : null,
    blobs,
    // Large values block Valkey, which runs the commands on one thread
    blobThreshold: options.blobThreshold ?? (type === 'valkey' ? 64 * 1024 : 1024 * 1024),
    cache: cache === false ? null : { ttl: cache.ttl ?? 60, maxBytes: cache.maxBytes ?? 64 * 1024 * 1024 },
    sweepInterval: options.sweepInterval ?? 60000
  }
}
