import { importFile } from '@platformatic/basic'
import { createRequire } from 'node:module'
import { join } from 'node:path'
import { pathToFileURL } from 'node:url'
import { resolveEntrypoint } from '../entrypoint.js'
import { registerModuleRules, registerWorkersModule } from '../hooks.js'
import { adoptCatalog, deploymentIdentity, planCatalog, reconcileCatalog } from './catalog.js'
import { collectExternalBindings } from './bindings.js'
import { validateWorkerModule } from './host.js'
import { LocalRegistry } from './registry.js'
import { ValkeyRegistry } from './valkey.js'

// The tools which run outside the application: wattpm <application>:durable-objects:status and
// wattpm <application>:durable-objects:apply

const silentLogger = { info () {}, warn () {}, debug () {} }

// Packages of the project which are not dependencies of Lavoratore, i.e. lavoratore-replication and the runtime: they
// are resolved from the project, which runs the command
async function importFromProject (specifier) {
  try {
    return await import(specifier)
  } catch {
    const resolved = createRequire(join(process.cwd(), 'package.json')).resolve(specifier)
    return import(pathToFileURL(resolved).href)
  }
}

// How long a member uses its copy of the switch of the followers before it reads it again, see FollowerSwitch in
// @platformatic/lavoratore-replication: turning the switch off takes effect everywhere once this time has passed
export const kFollowersSwitchLifetime = 10000

// The switch which tells whether the owners of the application may confirm their writes on followers, kept next to
// the catalog in the replica: { load(), commit({ on, number }, version), supported, close() }. load() resolves to
// { on, number, version }. See docs/design/follower-writes.md.
export async function openFollowersSwitch (config) {
  const { application, replication } = config
  let createTarget

  try {
    ;({ createTarget } = await importFromProject('@platformatic/lavoratore-replication/lib/targets.js'))
  } catch {
    throw new Error('The switch of the followers is stored in the replica: install @platformatic/lavoratore-replication to reach it.')
  }

  const target = createTarget(replication.url)
  await target.init({ verify: false })
  const key = `${application}:followers`

  return {
    supported: target.supportsFollowers === true,
    async load () {
      const { document, version } = await target.loadCatalog(key)
      return { on: document?.on === true, number: document?.revision ?? 0, version }
    },
    commit: ({ on, number }, version) => target.commitCatalog(key, { on, revision: number }, version),
    // The objects whose last writes may be on a follower, and giving them up: see PostgresTarget
    pending: async () => (await target.pendingFollowers()).filter(record => record.prefix.startsWith(`${application}/`)),
    abandon: options => target.abandonFollowers({ ...options, application }),
    close: () => target.close()
  }
}

// The live members of the application which cannot recover the writes a follower holds, or follow
export async function membersWithoutFollowers (config, { logger = silentLogger } = {}) {
  const { application, placement } = config
  const registry = new ValkeyRegistry({ url: placement.redis, keyPrefix: placement.keyPrefix, application, strategy: placement.strategy, commandTimeout: 10000, logger })

  try {
    const missing = []

    for (const { memberId } of await registry.listLiveMembers()) {
      const member = await registry.getMember(memberId)

      if (member !== null && !member.features.includes('followers')) {
        missing.push(memberId)
      }
    }

    return missing
  } finally {
    await registry.close()
  }
}

// The catalog of the namespaces, where the hosts store it: { load(), commit(document, version), close(), name }
export async function openCatalogStore (config, { logger = silentLogger } = {}) {
  const { application, placement, storagePath, replication } = config

  if (replication) {
    let createTarget

    try {
      ;({ createTarget } = await importFromProject('@platformatic/lavoratore-replication/lib/targets.js'))
    } catch {
      throw new Error('The catalog is stored in the replica: install @platformatic/lavoratore-replication to reach it.')
    }

    const target = createTarget(replication.url)
    // The commands which only read the catalog write nothing: an S3 store is probed by the first commit
    await target.init({ verify: false })

    return {
      name: 'replica',
      load: () => target.loadCatalog(application),
      commit: (document, version) => target.commitCatalog(application, document, version),
      close: () => target.close()
    }
  }

  if (placement.type === 'coordinator') {
    const registry = new ValkeyRegistry({ url: placement.redis, keyPrefix: placement.keyPrefix, application, strategy: placement.strategy, commandTimeout: 10000, logger })

    return {
      name: 'valkey',
      load: () => registry.loadCatalog(),
      commit: (document, version) => registry.commitCatalog(document, version),
      close: () => registry.close()
    }
  }

  const registry = new LocalRegistry(join(storagePath, 'registry.db'))

  return {
    name: 'local',
    load: async () => registry.loadCatalog(application),
    commit: async (document, version) => registry.commitCatalog(application, document, version),
    close: async () => registry.close()
  }
}

export async function loadCatalog (config, options) {
  const store = await openCatalogStore(config, options)

  try {
    return { ...(await store.load()), store: store.name }
  } finally {
    await store.close()
  }
}

// The state of the namespaces, the pending deletions, the entries of the exports which can be removed, and what this
// configuration would change if it were applied. Nothing is written.
export async function catalogStatus (config, options) {
  const { document, store } = await loadCatalog(config, options)
  const deployment = deploymentIdentity(config.declaration)
  let plan = null
  let error = null

  try {
    plan = planCatalog({ application: config.application, declaration: config.declaration, document, deployment, mode: 'admit', inspect: true })
  } catch (err) {
    error = err.message
  }

  // Without a catalog yet, the changes are planned against an empty one
  const namespaces = document?.namespaces ?? []

  return {
    store,
    document,
    revision: document?.revision ?? 0,
    namespaces: namespaces.map(({ name, aliases, generation, state, keyId, storage }) => ({ name, aliases, generation, state, keyId, storage })),
    pending: namespaces.filter(namespace => namespace.state === 'deleting').map(namespace => namespace.name),
    removable: plan?.removable ?? [],
    admissions: document?.admissions ?? 0,
    ordering: document?.ordering ?? 'command',
    approval: document?.approval ?? 0,
    // The changes this configuration would apply
    changes: plan?.changes ?? [],
    error
  }
}

// The Durable Object bindings of the other applications of the Watt instance which reference this one, from the runtime
// configuration of the project, as the capability reads them at startup
async function loadExternalBindings (application, logger) {
  let runtime

  try {
    runtime = await importFromProject('@platformatic/runtime')
  } catch {
    logger.warn('Cannot load @platformatic/runtime from the project: the bindings of the other applications are not checked.')
    return []
  }

  const runtimeConfig = await runtime.loadConfiguration(process.cwd())
  return collectExternalBindings(runtimeConfig.applications, application)
}

// Applies the changes of the configuration to the catalog, as the first step of a deployment, and records the
// deployment as admitted: the order of the admissions is the order of the deployments. Everything the hosts check at
// startup is checked first, so that a deployment which would not start changes nothing.
export async function applyCatalog (config, { root, options, wrangler, wranglerPath, logger = silentLogger, approval = null, readmit = false }) {
  const { application, declaration } = config

  // The Worker must export the live classes, and not the deleted ones
  const entrypoint = await resolveEntrypoint(root, options, wranglerPath, wrangler)

  if (!entrypoint) {
    throw new Error(`The application "${application}" has no Worker entrypoint.`)
  }

  registerWorkersModule()
  registerModuleRules({ root, rules: options.rules ?? wrangler.rules })
  validateWorkerModule(config, await importFile(entrypoint))

  const bindings = declaration.kind === 'exports' && declaration.deleted.size > 0 ? await loadExternalBindings(application, logger) : []
  const store = await openCatalogStore(config, { logger })

  try {
    // An approval of ICC orders the deployments from the first one on, see adoptCatalog()
    if (approval !== null) {
      await adoptCatalog({ store, application })
    }

    const plan = await reconcileCatalog({
      store,
      application,
      declaration,
      deployment: deploymentIdentity(declaration),
      mode: 'admit',
      approval,
      readmit,
      externalBindings: bindings
    })

    return { ...plan, store: store.name }
  } finally {
    await store.close()
  }
}
