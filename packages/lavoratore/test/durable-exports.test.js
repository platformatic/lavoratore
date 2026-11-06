import { deepStrictEqual, strictEqual, throws } from 'node:assert'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { test } from 'node:test'
import { request } from 'undici'
import { resolveDurableObjectsConfig } from '../lib/durable/config.js'
import { applyMigrations } from '../lib/durable/host.js'
import { LocalRegistry } from '../lib/durable/registry.js'
import { createRuntime } from './helper.js'

function resolveConfig (wrangler, options = {}, root = tmpdir()) {
  return resolveDurableObjectsConfig({ application: 'app', root, wrangler, options: { storage: { path: '.' }, ...options } })
}

const sqlite = { type: 'durable-object', storage: 'sqlite' }

test('the live classes of the exports are hosted as if created by migrations', () => {
  const exported = resolveConfig({
    exports: {
      Counter: sqlite,
      Room: { type: 'durable-object', state: 'created', storage: 'sqlite' },
      Legacy: { type: 'durable-object', storage: 'legacy-kv' },
      Api: { type: 'worker' }
    }
  })
  const migrated = resolveConfig({ migrations: [{ tag: 'v1', new_sqlite_classes: ['Counter', 'Room'], new_classes: ['Legacy'] }] })

  deepStrictEqual([...exported.classes.keys()], ['Counter', 'Room', 'Legacy'])

  // Same namespaces, so the data is found when switching between the two
  for (const className of ['Counter', 'Room', 'Legacy']) {
    const { keyId, originalName, aliases, sql } = exported.classes.get(className)
    const expected = migrated.classes.get(className)
    deepStrictEqual({ keyId, originalName, aliases, sql }, { keyId: expected.keyId, originalName: expected.originalName, aliases: expected.aliases, sql: expected.sql })
  }

  strictEqual(exported.classes.get('Legacy').sql, false)

  // Nothing to apply
  deepStrictEqual(exported.steps, [])
})

test('renames and deletions of the exports are accepted, transfers and invalid entries are rejected', () => {
  // Without a catalog, the provisional records are those of the migrations with the same history
  const provisional = resolveConfig({ exports: { Room: sqlite, ChatRoom: { type: 'durable-object', state: 'renamed', renamed_to: 'Room' }, Gone: { type: 'durable-object', state: 'deleted' } } })
  deepStrictEqual([...provisional.classes.keys()], ['Room'])
  deepStrictEqual(provisional.classes.get('Room').aliases, ['ChatRoom'])

  for (const [state, entry] of [
    ['transferred', { state: 'transferred', transferred_to: 'other' }],
    ['expecting-transfer', { state: 'expecting-transfer', storage: 'sqlite', transfer_from: 'other' }]
  ]) {
    throws(() => resolveConfig({ exports: { A: { type: 'durable-object', ...entry }, B: sqlite } }), new RegExp(`"A" is ${state} in the exports: transfers between Workers are not supported`))
  }

  // Bindings cannot reference deleted or renamed classes
  throws(
    () => resolveConfig({ durable_objects: { bindings: [{ name: 'GONE', class_name: 'Gone' }] }, exports: { A: sqlite, Gone: { type: 'durable-object', state: 'deleted' } } }),
    /references the class "Gone", which is deleted in the exports/
  )
  throws(
    () => resolveConfig({ durable_objects: { bindings: [{ name: 'OLD', class_name: 'Old' }] }, exports: { A: sqlite, Old: { type: 'durable-object', state: 'renamed', renamed_to: 'A' } } }),
    /references the class "Old", which is renamed in the exports/
  )

  throws(() => resolveConfig({ exports: { A: { type: 'durable-object' } } }), /invalid storage "undefined"/)
  throws(() => resolveConfig({ exports: { A: sqlite }, migrations: [{ tag: 'v1', new_sqlite_classes: ['A'] }] }), /mutually exclusive/)
  throws(() => resolveConfig({ durable_objects: { bindings: [{ name: 'B', class_name: 'B' }] }, exports: { A: sqlite } }), /which no migration created/)

  // The migrations of the application configuration take precedence over both
  const { classes } = resolveConfig(
    { exports: { A: { type: 'durable-object', state: 'deleted' } }, migrations: [{ tag: 'v1', new_sqlite_classes: ['A'] }] },
    { migrations: [{ tag: 'v1', new_sqlite_classes: ['B'] }] }
  )
  deepStrictEqual([...classes.keys()], ['B'])
})

test('the exports record no migration tag, so that the application can move to migrations later', async t => {
  const storagePath = await mkdtemp(join(tmpdir(), 'lavoratore-exports-'))
  const registry = new LocalRegistry(join(storagePath, 'registry.db'))
  t.after(async () => {
    registry.close()
    await rm(storagePath, { recursive: true, force: true, maxRetries: 10 })
  })

  const warnings = []
  const logger = { warn: message => warnings.push(message) }

  strictEqual(applyMigrations(registry, resolveConfig({ exports: { Counter: sqlite } }, {}, storagePath), logger), null)
  strictEqual(applyMigrations(registry, resolveConfig({ migrations: [{ tag: 'v1', new_sqlite_classes: ['Counter'] }] }, {}, storagePath), logger), 'v1')
  deepStrictEqual(warnings, [])
})

test('a Worker declaring its Durable Objects in exports runs unchanged', async t => {
  const storage = await mkdtemp(join(tmpdir(), 'lavoratore-do-'))
  process.env.PLT_TESTS_DO_STORAGE = storage

  // after hooks run in the order they were added: the runtime is closed before its storage is removed
  const runtimes = []
  t.after(async () => {
    await Promise.all(runtimes.map(({ runtime }) => runtime.close()))
    await rm(storage, { recursive: true, force: true, maxRetries: 10 })
  })

  const runtime = await createRuntime(t, 'durable-exports')
  runtimes.push(runtime)

  async function call (method, path) {
    const { statusCode, body } = await request(runtime.url + path, { method })
    strictEqual(statusCode, 200)
    return body.json()
  }

  deepStrictEqual(await call('GET', '/counter/demo'), { name: 'demo', value: 0 })
  deepStrictEqual(await call('POST', '/counter/demo'), { name: 'demo', value: 1 })
  deepStrictEqual(await call('POST', '/counter/demo'), { name: 'demo', value: 2 })
  deepStrictEqual(await call('GET', '/counter/another'), { name: 'another', value: 0 })
  deepStrictEqual(await call('DELETE', '/counter/demo'), { name: 'demo', value: 0 })
})
