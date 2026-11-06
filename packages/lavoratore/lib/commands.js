import { kMetadata } from '@platformatic/foundation'
import { durableObjectExports, resolveDurableObjectsConfig } from './durable/config.js'
import { rebuildAlarmIndex } from './durable/rebuild.js'
import { catalogStatus } from './durable/status.js'
import { loadWranglerConfig } from './wrangler.js'

// Resolves the Durable Objects configuration of an application as its threads do
export async function loadDurableObjectsConfig (application, configFile) {
  // Imported lazily, since index.js exports the commands
  const { loadConfiguration } = await import('../index.js')
  const config = await loadConfiguration(configFile)
  const root = config[kMetadata].root
  const options = config.lavoratore ?? {}
  const { config: wrangler } = await loadWranglerConfig(root, options.configFile, options.environment)

  if (!wrangler.durable_objects && !wrangler.migrations && durableObjectExports(wrangler).length === 0 && !options.durableObjects) {
    return null
  }

  return resolveDurableObjectsConfig({ application, root, wrangler, options: options.durableObjects })
}

// wattpm <application>:durable-objects:rebuild-alarms
async function rebuildAlarms (logger, configFile, _args, { application, logFatalError }) {
  const config = await loadDurableObjectsConfig(application.id, configFile)

  if (!config) {
    logFatalError(logger, `The application "${application.id}" has no Durable Objects.`)
    return
  }

  const { objects, alarms, rebuilt } = await rebuildAlarmIndex(config, { logger })
  logger.info(`Scanned ${objects} Durable Objects of the application "${application.id}": ${alarms} with an alarm, ${rebuilt} index entries rebuilt.`)
}

// wattpm <application>:durable-objects:status
async function status (logger, configFile, _args, { application, logFatalError }) {
  const config = await loadDurableObjectsConfig(application.id, configFile)

  if (!config) {
    logFatalError(logger, `The application "${application.id}" has no Durable Objects.`)
    return
  }

  const result = await catalogStatus(config, { logger })

  if (!result.document) {
    logger.info(`The application "${application.id}" has no Durable Objects catalog yet (${result.store}): it is created at the first start.`)
    return
  }

  logger.info(`Durable Objects catalog of the application "${application.id}" (${result.store}), revision ${result.revision}:`)

  for (const { name, aliases, generation, state, storage } of result.namespaces) {
    const previous = aliases.length > 0 ? `, previously ${aliases.join(', ')}` : ''
    logger.info(`  ${name}: ${state}, generation ${generation}, ${storage}${previous}`)
  }

  for (const name of result.pending) {
    logger.warn(`The deletion of the class "${name}" is pending: the next start of the application retries its cleanup.`)
  }

  for (const { className, state } of result.removable) {
    logger.info(`The ${state} entry of the class "${className}" is applied, and can be removed from the exports.`)
  }

  for (const change of result.changes) {
    logger.info(`This configuration would apply: ${JSON.stringify(change)}`)
  }

  if (result.stale) {
    logger.warn('This configuration is older than the last change of the classes: deployed, it applies no change.')
  }

  if (result.error) {
    logger.error(`This configuration is invalid against the catalog: ${result.error}`)
  }
}

// The commands of the application, run by wattpm (see loadApplicationsCommands in @platformatic/runtime)
export function createCommands (id) {
  const command = `${id}:durable-objects:rebuild-alarms`
  const statusCommand = `${id}:durable-objects:status`

  return {
    commands: { [command]: rebuildAlarms, [statusCommand]: status },
    help: {
      [statusCommand]: {
        usage: statusCommand,
        description: 'Show the catalog of the Durable Object namespaces, and what the configuration would change',
        footer: `
Lists the classes the application ever had, with their state and generation, the
deletions whose cleanup is pending, the entries of the exports which are applied
and can be removed, and the changes the configuration would apply if deployed.
`
      },
      [command]: {
        usage: command,
        description: 'Rebuild the alarm index of the Durable Objects from the objects stored in this Watt instance',
        footer: `
Run it on every Watt instance after the alarm index (the registry.db file of the
storage folder, or Valkey with the coordinator placement) was lost. It only adds
the entries which are missing, so it can run while the application runs.
`
      }
    }
  }
}
