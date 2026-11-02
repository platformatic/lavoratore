import { registerHooks } from 'node:module'

const kWorkersModuleRegistered = Symbol.for('plt.lavoratore.workersModuleRegistered')
const workersModuleUrl = new URL('./shims/workers.js', import.meta.url).href

// Provides the "cloudflare:workers" module to the current thread
export function registerWorkersModule () {
  if (globalThis[kWorkersModuleRegistered]) {
    return
  }

  globalThis[kWorkersModuleRegistered] = true

  registerHooks({
    resolve (specifier, context, nextResolve) {
      if (specifier === 'cloudflare:workers') {
        return { url: workersModuleUrl, format: 'module', shortCircuit: true }
      }

      return nextResolve(specifier, context)
    }
  })
}
