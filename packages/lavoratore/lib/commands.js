import { kMetadata } from '@platformatic/foundation'
import { needsDurableObjects, resolveDurableObjectsConfig } from './durable/config.js'
import { rebuildAlarmIndex } from './durable/rebuild.js'
import { applyCatalog, catalogStatus } from './durable/status.js'
import { loadWranglerConfig } from './wrangler.js'

// Resolves the Durable Objects configuration of an application as its threads do, with what it was resolved from
async function loadApplication (application, configFile) {
  // Imported lazily, since index.js exports the commands
  const { loadConfiguration } = await import('../index.js')
  const config = await loadConfiguration(configFile)
  const root = config[kMetadata].root
  const options = config.lavoratore ?? {}
  const { path: wranglerPath, config: wrangler } = await loadWranglerConfig(root, options.configFile, options.environment)

  if (!needsDurableObjects(wrangler, options.durableObjects)) {
    return null
  }

  return { config: resolveDurableObjectsConfig({ application, root, wrangler, options: options.durableObjects }), root, options, wrangler, wranglerPath }
}

export async function loadDurableObjectsConfig (application, configFile) {
  return (await loadApplication(application, configFile))?.config ?? null
}

// wattpm <application>:durable-objects:apply
async function apply (logger, configFile, _args, { application, logFatalError }) {
  const loaded = await loadApplication(application.id, configFile)

  if (!loaded) {
    logFatalError(logger, `The application "${application.id}" has no Durable Objects.`)
    return
  }

  let plan

  try {
    plan = await applyCatalog(loaded.config, { ...loaded, logger })
  } catch (err) {
    logFatalError(logger, `Cannot apply the Durable Object classes of the application "${application.id}": ${err.message}`)
    return
  }

  for (const change of plan.changes) {
    switch (change.type) {
      case 'renamed':
        logger.info(`Renamed the class "${change.from}" to "${change.to}".`)
        break
      case 'deleted':
        logger.warn(`Deleting the class "${change.className}" and its data: the Watt instances complete the deletion.`)
        break
      case 'created':
        logger.info(`Created the class "${change.className}" (generation ${change.generation}).`)
        break
      default:
        logger.info(`Updated the class "${change.className}".`)
    }
  }

  for (const { className, state } of plan.removable) {
    logger.info(`The ${state} entry of the class "${className}" is applied, and can be removed from the exports.`)
  }

  for (const warning of plan.warnings) {
    logger.warn(warning)
  }

  logger.info(`Applied the Durable Object classes of the application "${application.id}" (${plan.store}): ${plan.changes.length} changes. The deployment can roll out.`)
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

  if (result.document) {
    logger.info(`Durable Objects catalog of the application "${application.id}" (${result.store}), revision ${result.revision}:`)
  } else {
    // With the command, the instances of the exports create nothing: the first command creates the catalog
    const creator = config.declaration.kind === 'exports' && config.apply === 'command'
      ? `the first "wattpm ${application.id}:durable-objects:apply"`
      : 'the first start of the application'
    logger.info(`The application "${application.id}" has no Durable Objects catalog yet (${result.store}): it is created by ${creator}.`)
  }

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
    logger.info(`Applying this configuration would change: ${JSON.stringify(change)}`)
  }

  if (result.error) {
    logger.error(`This configuration is invalid against the catalog: ${result.error}`)
  }
}

// The commands of the application, run by wattpm (see loadApplicationsCommands in @platformatic/runtime)
export function createCommands (id) {
  const command = `${id}:durable-objects:rebuild-alarms`
  const statusCommand = `${id}:durable-objects:status`
  const applyCommand = `${id}:durable-objects:apply`

  return {
    commands: { [command]: rebuildAlarms, [statusCommand]: status, [applyCommand]: apply },
    help: {
      [applyCommand]: {
        usage: applyCommand,
        description: 'Apply the renames and deletions of the Durable Object classes, before rolling out a deployment',
        footer: `
Run it once per deployment, with the configuration of the new deployment, before
its rollout: it applies the renames, deletions and creations again declared in
the exports, and records the deployment, so that the Watt instances of older
deployments never undo them. It checks first that the Worker exports the live
classes and not the deleted ones, and that no other application binds to the
deleted classes. Deployments can then roll out in any order.
`
      },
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
