import { readFileSync } from 'node:fs'
import { registerHooks } from 'node:module'
import { isAbsolute, matchesGlob, parse, relative, sep } from 'node:path'
import { fileURLToPath } from 'node:url'

const kWorkersModuleRegistered = Symbol.for('plt.lavoratore.workersModuleRegistered')
const kModuleRulesRegistered = Symbol.for('plt.lavoratore.moduleRulesRegistered')
const kStaticModuleValues = Symbol.for('plt.lavoratore.staticModuleValues')
const workersModuleUrl = new URL('./shims/workers.js', import.meta.url).href

// The default module rules of Wrangler (DEFAULT_MODULE_RULES of @cloudflare/workers-utils). JavaScript modules are
// loaded by Node.js itself.
export const defaultModuleRules = [
  { type: 'Text', globs: ['**/*.txt', '**/*.html', '**/*.sql'] },
  { type: 'Data', globs: ['**/*.bin'] },
  { type: 'CompiledWasm', globs: ['**/*.wasm'] }
]

export const moduleRuleTypes = ['ESModule', 'CommonJS', 'CompiledWasm', 'Text', 'Data', 'PythonModule', 'PythonRequirement']

// The types of modules loaded by the hooks. The others are handled by Node.js, or not supported.
const loadedTypes = new Set(['CompiledWasm', 'Text', 'Data'])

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

// Validates the rules of the configuration and appends the default rules, as Wrangler does: the rules are matched in
// order, a later rule of a type already given without fallthrough is ignored, and so is the default rule of that type
export function resolveModuleRules (rules = []) {
  if (!Array.isArray(rules)) {
    throw new TypeError('The module rules must be an array.')
  }

  const resolved = []
  const completed = new Set()

  for (const [index, rule] of rules.entries()) {
    if (!rule || typeof rule !== 'object' || !moduleRuleTypes.includes(rule.type)) {
      throw new TypeError(`The module rule at index ${index} must have a "type" among ${moduleRuleTypes.join(', ')}.`)
    }

    if (!Array.isArray(rule.globs) || rule.globs.length === 0 || rule.globs.some(glob => typeof glob !== 'string')) {
      throw new TypeError(`The module rule at index ${index} must have a non-empty "globs" array of strings.`)
    }

    if (completed.has(rule.type)) {
      continue
    }

    resolved.push({ type: rule.type, globs: [...rule.globs] })

    if (rule.fallthrough !== true) {
      completed.add(rule.type)
    }
  }

  for (const rule of defaultModuleRules) {
    if (!completed.has(rule.type)) {
      resolved.push(rule)
    }
  }

  return resolved
}

// The path a glob is matched against: relative to the root of the Worker, or to the root of the file system for the
// files outside of it, with forward slashes
function globSubject (root, path) {
  const subject = relative(root, path)
  const candidate = subject.startsWith('..') || isAbsolute(subject) ? relative(parse(path).root, path) : subject
  return candidate.split(sep).join('/')
}

// Loads the files imported by the Worker as Wrangler does: a .wasm file is a compiled WebAssembly.Module, a .txt or
// .html file is a string and a .bin file is an ArrayBuffer, with the globs of the rules deciding
export function registerModuleRules ({ root, rules }) {
  const resolved = resolveModuleRules(rules).filter(rule => loadedTypes.has(rule.type))

  if (globalThis[kModuleRulesRegistered]) {
    return
  }

  globalThis[kModuleRulesRegistered] = true
  const values = (globalThis[kStaticModuleValues] ??= new Map())

  function typeOf (path) {
    const subject = globSubject(root, path)

    for (const rule of resolved) {
      for (const glob of rule.globs) {
        if (matchesGlob(subject, glob)) {
          return rule.type
        }
      }
    }

    return null
  }

  registerHooks({
    load (url, context, nextLoad) {
      if (!url.startsWith('file:')) {
        return nextLoad(url, context)
      }

      const path = fileURLToPath(url)
      const type = typeOf(path)

      if (type === null) {
        return nextLoad(url, context)
      }

      const contents = readFileSync(path)
      let source

      if (type === 'Text') {
        source = `export default ${JSON.stringify(contents.toString('utf8'))}`
      } else {
        const buffer = contents.buffer.slice(contents.byteOffset, contents.byteOffset + contents.byteLength)
        values.set(url, type === 'CompiledWasm' ? new WebAssembly.Module(buffer) : buffer)
        source = `export default globalThis[Symbol.for('plt.lavoratore.staticModuleValues')].get(${JSON.stringify(url)})`
      }

      return { format: 'module', source, shortCircuit: true }
    }
  })
}
