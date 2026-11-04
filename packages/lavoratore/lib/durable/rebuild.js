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
export async function rebuildAlarmIndex (config, { logger = silentLogger } = {}) {
  const { application, storagePath } = config
  const key = config.getApplicationKey(application)
  const registry = createRegistry(config, logger)
  const result = { objects: 0, alarms: 0, rebuilt: 0 }

  try {
    for (const record of config.classes.values()) {
      const folder = join(storagePath, application, record.keyId)

      if (!existsSync(folder)) {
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
