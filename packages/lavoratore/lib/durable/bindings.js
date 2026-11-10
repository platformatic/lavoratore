import { kMetadata } from '@platformatic/foundation'
import { loadWranglerConfig } from '../wrangler.js'
import { externalBindings } from './config.js'

// The Durable Object bindings of the other applications of a Watt instance which reference the classes of target.
// Bindings to the Durable Objects of another application are resolved within the Watt instance, so its applications
// are all the possible callers. Each configuration is loaded as the runtime does: from the file of the application
// entry when it has one, otherwise discovered in the folder of the application.
export async function collectExternalBindings (applications, target) {
  // Imported lazily, since index.js exports the capability
  const { loadConfiguration } = await import('../../index.js')
  const references = []

  for (const application of applications ?? []) {
    if (application.id === target || (!application.config && !application.path)) {
      continue
    }

    let config

    try {
      config = await loadConfiguration(application.config ?? application.path)
    } catch {
      // Not a Lavoratore application
      continue
    }

    if (!config?.lavoratore) {
      continue
    }

    const options = config.lavoratore
    const { config: wrangler } = await loadWranglerConfig(config[kMetadata].root, options.configFile, options.environment)
    references.push(...externalBindings(application.id, target, wrangler, options.durableObjects))
  }

  return references
}
