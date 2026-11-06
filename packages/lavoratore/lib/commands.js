import { kMetadata } from '@platformatic/foundation'
import { durableObjectExports, resolveDurableObjectsConfig } from './durable/config.js'
import { rebuildAlarmIndex } from './durable/rebuild.js'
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

// The commands of the application, run by wattpm (see loadApplicationsCommands in @platformatic/runtime)
export function createCommands (id) {
  const command = `${id}:durable-objects:rebuild-alarms`

  return {
    commands: { [command]: rebuildAlarms },
    help: {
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
