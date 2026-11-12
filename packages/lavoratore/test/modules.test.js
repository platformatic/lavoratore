import { deepStrictEqual, strictEqual, throws } from 'node:assert'
import { test } from 'node:test'
import { request } from 'undici'
import { defaultModuleRules, resolveModuleRules } from '../lib/hooks.js'
import { createRuntime } from './helper.js'

async function getJSON (url, path) {
  const { statusCode, body } = await request(url + path)
  strictEqual(statusCode, 200)
  return body.json()
}

test('imports .wasm, .txt, .html, .sql and .bin files as Wrangler does, with the rules of the Wrangler configuration file', async t => {
  const { url } = await createRuntime(t, 'modules')

  deepStrictEqual(await getJSON(url, '/wasm'), { module: true, answer: 42 })
  deepStrictEqual(await getJSON(url, '/text'), { text: 'hello from a text module\n', html: '<h1>hello</h1>\n', query: 'SELECT 42 AS answer;\n', notes: '# notes\n' })
  deepStrictEqual(await getJSON(url, '/data'), { buffer: true, bytes: [1, 2, 3] })
})

test('exposes the loopback bindings as the exports of cloudflare:workers', async t => {
  const { url } = await createRuntime(t, 'modules')

  deepStrictEqual(await getJSON(url, '/exports'), { keys: ['Greeter'], greeting: 'Hello Alice' })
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
