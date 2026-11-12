import { loadApplicationsCommands } from '@platformatic/runtime'
import { deepStrictEqual, ok, strictEqual, throws } from 'node:assert'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { test } from 'node:test'
import { request } from 'undici'
import { defaultModuleRules, resolveModuleRules } from '../lib/hooks.js'
import { createRuntime, fixturesDir, linkPackage } from './helper.js'

async function getJSON (url, path) {
  const { statusCode, body } = await request(url + path)
  strictEqual(statusCode, 200)
  return body.json()
}

async function createStorage (t) {
  const storage = await mkdtemp(join(tmpdir(), 'lavoratore-modules-'))
  process.env.PLT_TESTS_DO_STORAGE = storage
  return storage
}

// After hooks run in order: the folder is removed after the runtime is closed and the databases released, which
// Windows requires
async function createModulesRuntime (t) {
  const storage = await createStorage(t)
  const result = await createRuntime(t, 'modules')
  t.after(() => rm(storage, { recursive: true, force: true, maxRetries: 10 }))
  return result
}

test('imports .wasm, .txt, .html, .sql and .bin files as Wrangler does, with the rules of the Wrangler configuration file', async t => {
  const { url } = await createModulesRuntime(t)

  deepStrictEqual(await getJSON(url, '/wasm'), { module: true, answer: 42 })
  deepStrictEqual(await getJSON(url, '/text'), { text: 'hello from a text module\n', html: '<h1>hello</h1>\n', query: 'SELECT 42 AS answer;\n', notes: '# notes\n' })
  deepStrictEqual(await getJSON(url, '/data'), { buffer: true, bytes: [1, 2, 3] })
  deepStrictEqual(await getJSON(url, '/stamp'), { text: 'hello from a text module\n', answer: 42 })
})

test('exposes the loopback bindings as the exports of cloudflare:workers', async t => {
  const { url } = await createModulesRuntime(t)

  deepStrictEqual(await getJSON(url, '/exports'), { keys: ['Greeter', 'Stamp'], greeting: 'Hello Alice' })
})

// The durable-objects:apply command imports the Worker outside of the Watt thread, with the same module rules
test('the durable-objects:apply command loads the modules of the Worker', async t => {
  const storage = await createStorage(t)
  t.after(() => rm(storage, { recursive: true, force: true, maxRetries: 10 }))
  await linkPackage()

  const cwd = process.cwd()
  process.chdir(join(fixturesDir, 'modules'))

  try {
    const { commands, applications } = await loadApplicationsCommands()
    const command = 'worker:durable-objects:apply'
    const messages = []
    const errors = []
    const logger = { info: message => messages.push(message), warn: message => messages.push(message), error: message => messages.push(message), debug () {} }

    await commands[command](logger, applications[command].config, [], {
      application: applications[command],
      logFatalError: (_, message) => errors.push(message)
    })

    deepStrictEqual(errors, [])
    ok(messages.some(message => message.includes('Created the class "Stamp"')), JSON.stringify(messages))
  } finally {
    process.chdir(cwd)
  }
})

test('resolveModuleRules applies the rules in order, then the default rules of the types not completed', () => {
  deepStrictEqual(resolveModuleRules(), defaultModuleRules)
  deepStrictEqual(resolveModuleRules([]), defaultModuleRules)

  // A rule without fallthrough completes its type: the default rule and the later rules of the type are ignored
  deepStrictEqual(resolveModuleRules([{ type: 'Text', globs: ['**/*.md'] }, { type: 'Text', globs: ['**/*.txt'] }]), [
    { type: 'Text', globs: ['**/*.md'] },
    ...defaultModuleRules.filter(rule => rule.type !== 'Text')
  ])

  deepStrictEqual(resolveModuleRules([{ type: 'Text', globs: ['**/*.md'], fallthrough: true }, { type: 'Data', globs: ['**/*.raw'], fallthrough: true }]), [
    { type: 'Text', globs: ['**/*.md'] },
    { type: 'Data', globs: ['**/*.raw'] },
    ...defaultModuleRules
  ])

  throws(() => resolveModuleRules({}), { message: 'The module rules must be an array.' })
  throws(() => resolveModuleRules([{ type: 'Wasm', globs: ['**/*.wasm'] }]), { message: /The module rule at index 0 must have a "type" among ESModule, CommonJS, CompiledWasm/ })
  throws(() => resolveModuleRules([{ type: 'Text', globs: [] }]), { message: 'The module rule at index 0 must have a non-empty "globs" array of strings.' })
  throws(() => resolveModuleRules([{ type: 'Text', globs: '*.md' }]), { message: 'The module rule at index 0 must have a non-empty "globs" array of strings.' })
})
