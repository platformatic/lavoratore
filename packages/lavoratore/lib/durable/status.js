import { join } from 'node:path'
import { deploymentIdentity, planCatalog } from './catalog.js'
import { LocalRegistry } from './registry.js'
import { ValkeyRegistry } from './valkey.js'

const silentLogger = { info () {}, warn () {}, debug () {} }

// Reads the catalog of the namespaces from where the hosts store it, for the tools which run outside the application
export async function loadCatalog (config, { logger = silentLogger } = {}) {
  const { application, placement, storagePath, replication } = config

  if (replication) {
    let createTarget

    try {
      ;({ createTarget } = await import('@platformatic/lavoratore-replication/lib/targets.js'))
    } catch {
      throw new Error('The catalog is stored in the replica: install @platformatic/lavoratore-replication to read it.')
    }

    const target = createTarget(replication.url)

    try {
      await target.init()
      return { ...(await target.loadCatalog(application)), store: 'replica' }
    } finally {
      await target.close()
    }
  }

  if (placement.type === 'coordinator') {
    const registry = new ValkeyRegistry({ url: placement.redis, keyPrefix: placement.keyPrefix, application, strategy: placement.strategy, commandTimeout: 10000, logger })

    try {
      return { ...(await registry.loadCatalog()), store: 'valkey' }
    } finally {
      await registry.close()
    }
  }

  const registry = new LocalRegistry(join(storagePath, 'registry.db'))

  try {
    return { ...registry.loadCatalog(application), store: 'local' }
  } finally {
    registry.close()
  }
}

// The state of the namespaces, the pending deletions, and the entries of the exports which can be removed, as the
// deployment of the configuration sees them. Nothing is written.
export async function catalogStatus (config, options) {
  const { document, store } = await loadCatalog(config, options)

  if (!document) {
    return { store, document: null }
  }

  const deployment = deploymentIdentity(config.declaration)
  let plan = null
  let error = null

  try {
    plan = planCatalog({ application: config.application, declaration: config.declaration, document, deployment })
  } catch (err) {
    error = err.message
  }

  return {
    store,
    document,
    revision: document.revision,
    namespaces: document.namespaces.map(({ name, aliases, generation, state, keyId, storage }) => ({ name, aliases, generation, state, keyId, storage })),
    pending: document.namespaces.filter(namespace => namespace.state === 'deleting').map(namespace => namespace.name),
    removable: plan?.removable ?? [],
    stale: plan?.stale ?? null,
    // The changes this configuration would apply when deployed
    changes: plan && !plan.stale ? plan.changes : [],
    error
  }
}
