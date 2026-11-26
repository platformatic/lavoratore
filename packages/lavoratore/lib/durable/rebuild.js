import { existsSync } from 'node:fs'
import { readdir } from 'node:fs/promises'
import { basename, join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { isValidId, objectKey } from './ids.js'
import { LocalRegistry } from './registry.js'
import { ValkeyRegistry } from './valkey.js'

const silentLogger = { info () {}, warn () {}, debug () {} }

// Reads the alarm stored in an object database, without writing to it: the owner of the object might be running
function readAlarm (path) {
  const db = new DatabaseSync(path)

  try {
    db.exec('PRAGMA busy_timeout = 10000; PRAGMA query_only = 1;')
    return db.prepare("SELECT value FROM _plt_meta WHERE key = 'alarm'").get()?.value ?? null
  } catch (err) {
    // The object was created but never written
    if (/no such table/.test(err.message)) {
      return null
    }

    throw err
  } finally {
    db.close()
  }
}

function createRegistry (config, logger) {
  const { application, placement, storagePath } = config

  if (placement.type !== 'coordinator') {
    return new LocalRegistry(join(storagePath, 'registry.db'))
  }

  return new ValkeyRegistry({
    url: placement.redis,
    keyPrefix: placement.keyPrefix,
    application,
    strategy: placement.strategy,
    commandTimeout: 10000,
    logger
  })
}

// Rebuilds the alarm index (registry.db with the local placement, Valkey with the coordinator one) from the databases
// of the objects of the application stored in this Watt instance, after the index was lost. It only adds the entries
// that are missing, so it can run while the application runs: the hosts keep the entries of their objects current, and
// an entry which is stale by the time it is added is fixed when it is delivered, since the owner checks the alarm of
// the object first.
//
// With the coordinator placement, each Watt instance stores its own objects, so the rebuild must run in each one.
// With replicated storage, only the objects with a local copy are found.
//
// Every namespace folder is scanned, since the classes of the configuration might not match the namespaces on disk, i.e.
// after renames and deletions through the exports. The namespaces the catalog retired are skipped, when the catalog is
// readable from here (the local registry, or Valkey without replica): otherwise the scheduler drops their alarms.
export async function rebuildAlarmIndex (config, { logger = silentLogger } = {}) {
  const { application, storagePath } = config
  const key = config.getApplicationKey(application)
  const registry = createRegistry(config, logger)
  const result = { objects: 0, alarms: 0, rebuilt: 0 }
  const root = join(storagePath, application)

  try {
    const records = new Map(Array.from(config.classes.values(), record => [record.keyId, record]))
    const retired = new Set()

    if (!config.replication) {
      // The Valkey registry is scoped to the application already, and ignores the argument
      const { document } = await registry.loadCatalog(application)

      for (const namespace of document?.namespaces ?? []) {
        if (namespace.state === 'live') {
          records.set(namespace.keyId, { className: namespace.name, originalName: namespace.originalName, keyId: namespace.keyId })
        } else {
          retired.add(namespace.keyId)
        }
      }
    }

    const keyIds = existsSync(root) ? (await readdir(root, { withFileTypes: true })).filter(entry => entry.isDirectory()).map(entry => entry.name) : []

    for (const keyId of keyIds) {
      const record = records.get(keyId) ?? { keyId, originalName: keyId }
      const folder = join(root, keyId)

      if (retired.has(keyId)) {
        continue
      }

      for (const entry of await readdir(folder, { recursive: true })) {
        const id = basename(entry, '.sqlite')

        if (!entry.endsWith('.sqlite') || !isValidId(key, id)) {
          continue
        }

        result.objects++
        const time = readAlarm(join(folder, entry))

        if (time === null) {
          continue
        }

        result.alarms++
        const objectKeyValue = objectKey(application, record.keyId, id)

        if (await registry.addAlarm({ objectKey: objectKeyValue, application, namespace: record.originalName, id }, time)) {
          result.rebuilt++
          logger.debug({ objectKey: objectKeyValue, time }, 'Rebuilt the alarm index entry of a Durable Object.')
        }
      }
    }
  } finally {
    await registry.close()
  }

  return result
}

// Builds the index of the objects placed on each member (the owned sets in Valkey) from the placements, see
// ValkeyRegistry.rebuildIndex(): for the placements made by the versions of Lavoratore without the index, when no member
// built it, or after the owned sets were lost. It runs while the application runs, whatever member builds the index
// meanwhile, since the build is idempotent.
export async function rebuildOwnedIndex (config, { logger = silentLogger } = {}) {
  const { placement } = config

  if (placement.type !== 'coordinator') {
    throw new Error('The index of the Durable Objects of each member exists with the "coordinator" placement only.')
  }

  const registry = createRegistry(config, logger)

  try {
    const supported = await registry.indexSupported()
    // With the index of the objects of each namespace, unless the application turned it off
    const result = await registry.rebuildIndex({ claim: false, objects: placement.objectsIndex !== false })
    return { ...result, supported }
  } finally {
    await registry.close()
  }
}
