import { backends } from '@platformatic/lavoratore-replication/test/backends.js'
import { loadApplicationsCommands } from '@platformatic/runtime'
import { deepStrictEqual, ok, rejects, strictEqual } from 'node:assert'
import { randomUUID } from 'node:crypto'
import { existsSync } from 'node:fs'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { test } from 'node:test'
import { request } from 'undici'
import { catalogKeyId, completeDeletion } from '../lib/durable/catalog.js'
import { namespaceKeyId } from '../lib/durable/ids.js'
import { LocalRegistry } from '../lib/durable/registry.js'
import { createCluster, valkeyUrl, waitFor } from './cluster.js'
import { createRuntime, fixturesDir, linkPackage } from './helper.js'

const run = randomUUID().slice(0, 8)
const linuxOnly = process.platform !== 'linux' ? 'Linux only' : false

// Each start is a deployment of the fixture with one of its Wrangler configuration files
function lifecycle (t) {
  const storages = []

  async function createStorage () {
    const storage = await mkdtemp(join(tmpdir(), 'lavoratore-do-'))
    storages.push(storage)
    return storage
  }

  // The runtimes are closed before their storage is removed: after hooks run in the order they were added
  t.after(async () => {
    for (const storage of storages) {
      await rm(storage, { recursive: true, force: true, maxRetries: 10 })
    }
  })

  async function start (version, { storage, deployment } = {}) {
    storage ??= await createStorage()
    process.env.PLT_TESTS_DO_STORAGE = storage
    process.env.PLT_TESTS_WRANGLER = `wrangler-${version}.jsonc`

    if (deployment) {
      process.env.PLT_DEPLOYMENT_ID = deployment
    } else {
      delete process.env.PLT_DEPLOYMENT_ID
    }

    const subtest = { after: fn => t.after(fn) }
    const { runtime, url } = await createRuntime(subtest, 'durable-exports-lifecycle')

    async function call (path) {
      const { statusCode, body } = await request(url + path)
      return { statusCode, payload: await body.json() }
    }

    async function value (path) {
      const { statusCode, payload } = await call(path)
      strictEqual(statusCode, 200, JSON.stringify(payload))
      return payload.value
    }

    return { runtime, storage, call, value }
  }

  return { start, createStorage }
}

// Runs wattpm objects:durable-objects:status on the fixture, with the current environment
async function status (t) {
  await linkPackage()

  const cwd = process.cwd()
  process.chdir(join(fixturesDir, 'durable-exports-lifecycle'))
  t.after(() => process.chdir(cwd))

  const { commands, applications } = await loadApplicationsCommands()
  process.chdir(cwd)

  const command = 'objects:durable-objects:status'
  const messages = []
  const record = message => messages.push(message)
  const logger = { info: record, warn: record, error: record, debug () {} }

  await commands[command](logger, applications[command].config, [], { application: applications[command], logFatalError: (_, message) => record(message) })
  return messages
}

function folder (storage, keyId) {
  return join(storage, 'objects', keyId)
}

function localCatalog (storage) {
  const registry = new LocalRegistry(join(storage, 'registry.db'))

  try {
    return registry.loadCatalog('objects').document
  } finally {
    registry.close()
  }
}

test('the exports rename and delete classes with local storage', { skip: linuxOnly }, async t => {
  process.env.PLT_TESTS_REPLICA_URL = ''
  const { start, createStorage } = lifecycle(t)
  const storage = await createStorage()

  const chatRoomKey = namespaceKeyId('objects', 'ChatRoom')
  const counterKey = namespaceKeyId('objects', 'Counter')
  const counterKey2 = catalogKeyId('objects', 'Counter', 2)

  // v1: two classes
  const v1 = await start('v1', { storage })
  strictEqual(await v1.value('/COUNTER/a/increment'), 1)
  strictEqual(await v1.value('/COUNTER/a/increment'), 2)
  strictEqual(await v1.value('/ROOM/lobby/increment'), 1)
  await v1.runtime.close()
  ok(existsSync(folder(storage, counterKey)))

  // v2: ChatRoom is renamed to Room, Counter is deleted with its data
  const v2 = await start('v2', { storage })
  strictEqual(await v2.value('/ROOM/lobby/read'), 1)
  strictEqual((await v2.call('/COUNTER/a/read')).statusCode, 404)
  ok(await waitFor(() => !existsSync(folder(storage, counterKey))), 'The data of Counter was not deleted')
  await v2.runtime.close()

  let catalog = localCatalog(storage)
  deepStrictEqual(
    catalog.namespaces.map(({ name, aliases, state, keyId }) => ({ name, aliases, state, keyId })),
    [
      { name: 'Counter', aliases: [], state: 'deleted', keyId: counterKey },
      { name: 'Room', aliases: ['ChatRoom'], state: 'live', keyId: chatRoomKey }
    ]
  )

  // The status lists the namespaces, and the tombstones which can be removed
  deepStrictEqual(await status(t), [
    'Durable Objects catalog of the application "objects" (local), revision 3:',
    '  Counter: deleted, generation 1, sqlite',
    '  Room: live, generation 1, sqlite, previously ChatRoom',
    'The renamed entry of the class "ChatRoom" is applied, and can be removed from the exports.',
    'The deleted entry of the class "Counter" is applied, and can be removed from the exports.'
  ])

  // Before deploying v4, the status shows what it would change
  process.env.PLT_TESTS_WRANGLER = 'wrangler-v4.jsonc'
  const preview = await status(t)
  ok(preview.includes('This configuration would apply: {"type":"created","className":"Counter","generation":2}'), preview.join('\n'))

  // v3: the tombstones are removed, the data of Room is still found
  const v3 = await start('v3', { storage })
  strictEqual(await v3.value('/ROOM/lobby/increment'), 2)
  await v3.runtime.close()

  // v4: Counter is created again, as a new namespace: the deleted data does not come back
  const v4 = await start('v4', { storage })
  strictEqual(await v4.value('/COUNTER/a/read'), 0)
  strictEqual(await v4.value('/COUNTER/a/increment'), 1)
  strictEqual(await v4.value('/ROOM/lobby/read'), 2)
  await v4.runtime.close()
  ok(existsSync(folder(storage, counterKey2)))

  // v5: Counter is deleted again, the second generation this time
  const v5 = await start('v5', { storage })
  ok(await waitFor(() => !existsSync(folder(storage, counterKey2))), 'The data of the second Counter was not deleted')
  await v5.runtime.close()

  catalog = localCatalog(storage)
  deepStrictEqual(
    catalog.namespaces.filter(namespace => namespace.name === 'Counter').map(({ generation, state }) => ({ generation, state })),
    [
      { generation: 1, state: 'deleted' },
      { generation: 2, state: 'deleted' }
    ]
  )

  // v4 again, as a deployment older than v5: it does not bring Counter back
  const stale = await start('v4', { storage })
  const { statusCode, payload } = await stale.call('/COUNTER/a/read')
  strictEqual(statusCode, 503)
  strictEqual(payload.code, 'PLT_LAVORATORE_DO_CLASS_DELETED')
  strictEqual(await stale.value('/ROOM/lobby/read'), 2)
  await stale.runtime.close()
  strictEqual(localCatalog(storage).namespaces.filter(namespace => namespace.name === 'Counter').length, 2)

  // The same configuration with a new deployment ID creates it again
  const recreated = await start('v4', { storage, deployment: `v6-${run}` })
  strictEqual(await recreated.value('/COUNTER/a/read'), 0)
  await recreated.runtime.close()
  delete process.env.PLT_DEPLOYMENT_ID
})

for (const backend of backends) {
  test(`the exports rename and delete classes with replicas in ${backend.name}`, { skip: backend.skip || linuxOnly }, async t => {
    process.env.PLT_TESTS_REPLICA_URL = await backend.isolate(t, backend.url, `exports-${backend.name}-${run}`)
    const { start } = lifecycle(t)
    const replica = await backend.connect(t, process.env.PLT_TESTS_REPLICA_URL)
    const counter1 = `objects/${namespaceKeyId('objects', 'Counter')}/`
    const counter2 = `objects/${catalogKeyId('objects', 'Counter', 2)}/`
    const room = `objects/${namespaceKeyId('objects', 'ChatRoom')}/`

    // The files left under a namespace: a deleted one keeps only the tombstone generations of its replicas
    async function files (base) {
      let count = 0

      for (const prefix of await replica.replicas(base)) {
        for (const level of [0, 1, 2, 9]) {
          count += (await replica.files(prefix, level)).length
        }
      }

      return count
    }

    // Every start is a new pod with empty storage: the data and the catalog come from the replica
    const v1 = await start('v1')
    strictEqual(await v1.value('/COUNTER/a/increment'), 1)
    strictEqual(await v1.value('/COUNTER/a/increment'), 2)
    strictEqual(await v1.value('/ROOM/lobby/increment'), 1)
    await v1.runtime.close()
    strictEqual((await replica.replicas(counter1)).length, 1)
    ok((await files(counter1)) > 0)

    // The deletion completes before the new deployment serves
    const v2 = await start('v2')
    strictEqual(await v2.value('/ROOM/lobby/read'), 1)
    await v2.runtime.close()
    strictEqual(await files(counter1), 0)
    strictEqual((await replica.replicas(room)).length, 1)

    const v3 = await start('v3')
    strictEqual(await v3.value('/ROOM/lobby/increment'), 2)
    await v3.runtime.close()

    // Created again: the replicas of the deleted Counter are gone, nothing is restored
    const v4 = await start('v4')
    strictEqual(await v4.value('/COUNTER/a/read'), 0)
    strictEqual(await v4.value('/COUNTER/a/increment'), 1)
    strictEqual(await v4.value('/COUNTER/a/increment'), 2)
    await v4.runtime.close()
    strictEqual((await replica.replicas(counter2)).length, 1)

    // Deleted again: the cleanup reaches the second generation too
    const v5 = await start('v5')
    await v5.runtime.close()
    strictEqual(await files(counter2), 0)
    strictEqual((await replica.replicas(room)).length, 1)

    const v6 = await start('v4', { deployment: `v6-${run}` })
    strictEqual(await v6.value('/COUNTER/a/read'), 0)
    strictEqual(await v6.value('/ROOM/lobby/read'), 2)
    await v6.runtime.close()
    delete process.env.PLT_DEPLOYMENT_ID
  })
}

test('a deletion interrupted before its cleanup is resumed by the next start', { skip: linuxOnly }, async t => {
  process.env.PLT_TESTS_REPLICA_URL = ''
  const { start, createStorage } = lifecycle(t)
  const storage = await createStorage()
  const counterKey = namespaceKeyId('objects', 'Counter')

  const v1 = await start('v1', { storage })
  strictEqual(await v1.value('/COUNTER/a/increment'), 1)
  await v1.runtime.close()

  // The state a crash, or a failed cleanup, leaves: the deletion is committed, the data is still there
  const registry = new LocalRegistry(join(storage, 'registry.db'))
  const { document, version } = registry.loadCatalog('objects')
  const pending = structuredClone(document)
  const counter = pending.namespaces.find(namespace => namespace.name === 'Counter')
  counter.state = 'deleting'
  counter.deletedRevision = ++pending.revision
  pending.lastChange = { revision: pending.revision, deployment: 'crashed' }
  ok(registry.commitCatalog('objects', pending, version))
  registry.close()
  ok(existsSync(folder(storage, counterKey)))

  // The first deployment restarts: it is older than the deletion, so it finishes it without serving the class
  const next = await start('v1', { storage })
  ok(!existsSync(folder(storage, counterKey)))
  strictEqual((await next.call('/COUNTER/a/read')).payload.code, 'PLT_LAVORATORE_DO_CLASS_DELETED')
  strictEqual(await next.value('/ROOM/lobby/read'), 0)
  await next.runtime.close()

  strictEqual(localCatalog(storage).namespaces.find(namespace => namespace.name === 'Counter').state, 'deleted')
  strictEqual(completeDeletion(localCatalog(storage), counterKey), null)
})

test('members of an older deployment stop serving the classes a newer one deletes', { skip: !valkeyUrl ? 'PLT_TESTS_VALKEY_URL is not set' : linuxOnly }, async t => {
  const cluster = await createCluster(t, 'durable-exports-cluster')

  async function call (member, path) {
    const { statusCode, body } = await request(member.url + path)
    return { statusCode, payload: await body.json() }
  }

  // Two members of the first deployment start together: one of them commits the catalog
  process.env.PLT_TESTS_WRANGLER = 'wrangler-v1.jsonc'
  const [a, b] = await Promise.all([cluster.start(), cluster.start()])

  for (let i = 1; i <= 4; i++) {
    const { statusCode, payload } = await call(i % 2 ? a : b, '/COUNTER/a/increment')
    strictEqual(statusCode, 200, JSON.stringify(payload))
    strictEqual(payload.value, i)
  }

  strictEqual((await call(a, '/ROOM/lobby/increment')).payload.value, 1)

  // A member of the next deployment deletes Counter and renames ChatRoom, while the first ones keep running
  process.env.PLT_TESTS_WRANGLER = 'wrangler-v2.jsonc'
  const c = await cluster.start()
  strictEqual((await call(c, '/COUNTER/a/read')).statusCode, 404)
  const room = await call(c, '/ROOM/lobby/read')
  strictEqual(room.payload.value, 1, JSON.stringify(room.payload))

  // The older members learn about it at their next refresh: Counter is gone, ChatRoom is served by Room
  for (const member of [a, b]) {
    ok(
      await waitFor(async () => (await call(member, '/COUNTER/a/read')).payload.code === 'PLT_LAVORATORE_DO_CLASS_DELETED'),
      'An older member still serves the deleted class'
    )

    strictEqual((await call(member, '/ROOM/lobby/increment')).statusCode, 200)
  }

  strictEqual((await call(c, '/ROOM/lobby/read')).payload.value, 3)

  // Their local data is deleted too
  for (const member of [a, b]) {
    ok(await waitFor(() => !existsSync(join(member.storage, 'objects', namespaceKeyId('objects', 'Counter')))), 'The local data of Counter was not deleted')
  }

  // A member of the first deployment which restarts does not bring Counter back
  process.env.PLT_TESTS_WRANGLER = 'wrangler-v1.jsonc'
  const d = await cluster.start()
  strictEqual((await call(d, '/COUNTER/a/read')).payload.code, 'PLT_LAVORATORE_DO_CLASS_DELETED')
})

test('an application moves from migrations with renames to exports, and cannot move back', { skip: linuxOnly }, async t => {
  process.env.PLT_TESTS_REPLICA_URL = ''
  const { start, createStorage } = lifecycle(t)
  const storage = await createStorage()

  const m1 = await start('m1', { storage })
  strictEqual(await m1.value('/COUNTER/a/increment'), 1)
  strictEqual(await m1.value('/ROOM/lobby/increment'), 1)
  await m1.runtime.close()

  // Renamed by a migration
  const m2 = await start('m2', { storage })
  strictEqual(await m2.value('/ROOM/lobby/increment'), 2)
  await m2.runtime.close()

  // The exports list only the current classes: the catalog knows where the data of Room is
  const v4 = await start('v4', { storage })
  strictEqual(await v4.value('/ROOM/lobby/read'), 2)
  strictEqual(await v4.value('/COUNTER/a/read'), 1)
  await v4.runtime.close()

  // Deleted with the exports
  const v5 = await start('v5', { storage })
  await v5.runtime.close()

  // The migrations cannot take over anymore
  await rejects(start('m2', { storage, deployment: `m3-${run}` }), /cannot move back to migrations/)
  delete process.env.PLT_DEPLOYMENT_ID
})

test('a class cannot be deleted while another application binds to it, by any of its names', { skip: linuxOnly }, async t => {
  const storage = await mkdtemp(join(tmpdir(), 'lavoratore-do-'))
  t.after(() => rm(storage, { recursive: true, force: true, maxRetries: 10 }))
  process.env.PLT_TESTS_DO_STORAGE = storage

  // caller binds COUNTER in its application configuration, to Counter of the application named by counterApplication
  async function start (objects, caller, counterApplication = 'objects') {
    process.env.PLT_TESTS_WRANGLER = `wrangler-${objects}.jsonc`
    process.env.PLT_TESTS_CALLER_WRANGLER = `wrangler-${caller}.jsonc`
    process.env.PLT_TESTS_CALLER_COUNTER_APPLICATION = counterApplication
    const started = await createRuntime({ after: fn => t.after(fn) }, 'durable-exports-external')

    started.value = async path => {
      const { statusCode, body } = await request(started.url + path)
      const payload = await body.json()
      strictEqual(statusCode, 200, JSON.stringify(payload))
      return payload.value
    }

    return started
  }

  const first = await start('v1', 'bound')
  strictEqual(await first.value('/COUNTER/a/increment'), 1)
  await first.runtime.close()

  // caller still binds to Counter: the deletion is refused, and the data is kept
  await rejects(start('v2', 'bound'), /deleted in the exports of the application "objects" are still bound by: caller \(COUNTER: Counter\)/)
  ok(existsSync(folder(storage, namespaceKeyId('objects', 'Counter'))))

  // The Wrangler binding to Counter is overridden by the application configuration: it does not count
  const second = await start('v2', 'bound', 'elsewhere')
  ok(!existsSync(folder(storage, namespaceKeyId('objects', 'Counter'))))
  await second.runtime.close()

  // ChatRoom was renamed to Room by v2: caller binds it by its previous name, which still works
  const third = await start('v3', 'bound-old', 'elsewhere')
  strictEqual(await third.value('/ROOM/lobby/increment'), 1)
  await third.runtime.close()

  // So deleting Room is refused too
  await rejects(start('v6', 'bound-old', 'elsewhere'), /still bound by: caller \(ROOM: ChatRoom, now Room\)/)
  ok(existsSync(folder(storage, namespaceKeyId('objects', 'ChatRoom'))))

  const fourth = await start('v6', 'unbound', 'elsewhere')
  ok(!existsSync(folder(storage, namespaceKeyId('objects', 'ChatRoom'))))
  await fourth.runtime.close()
})
