import { kvClassName, KVNamespaceObject, maxRowBytes } from './object.js'

export const maxShards = 256

// Merges the "kv_namespaces" of the Wrangler configuration with the "kvNamespaces" of the application configuration,
// which takes precedence. Returns the binding name mapped to { id, shards, application }.
export function resolveKVNamespaces ({ application, wrangler, options = {} }) {
  const namespaces = {}

  for (const { binding, id } of wrangler.kv_namespaces ?? []) {
    // Wrangler can provision namespaces without an ID: the binding name is used instead
    namespaces[binding] = { id: id ?? binding, shards: 1, application }
  }

  for (const [binding, value] of Object.entries(options)) {
    const namespace = typeof value === 'string' ? { id: value } : value

    namespaces[binding] = {
      id: namespace.id ?? namespaces[binding]?.id ?? binding,
      shards: namespace.shards ?? namespaces[binding]?.shards ?? 1,
      application: namespace.application ?? application
    }
  }

  for (const [binding, { shards }] of Object.entries(namespaces)) {
    if (!Number.isInteger(shards) || shards < 1 || shards > maxShards) {
      throw new Error(`The KV namespace "${binding}" must have between 1 and ${maxShards} shards.`)
    }
  }

  return namespaces
}

// The internal Durable Object class storing the KV namespaces hosted by the application
export const kvInternalClass = {
  className: kvClassName,
  Class: KVNamespaceObject,
  // Values are up to 25 MiB
  limits: limits => ({ ...limits, maxRowBytes: limits.maxRowBytes === null ? null : Math.max(limits.maxRowBytes, maxRowBytes) })
}
