import { parseArgs } from '@platformatic/foundation'
import { backends } from '@platformatic/lavoratore-replication/test/backends.js'
import { loadApplicationsCommands } from '@platformatic/runtime'
import { deepStrictEqual, ok, rejects, strictEqual } from 'node:assert'
import { randomUUID } from 'node:crypto'
import { existsSync } from 'node:fs'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { test } from 'node:test'
import { setTimeout as sleep } from 'node:timers/promises'
import { request } from 'undici'
import { catalogKeyId, completeDeletion } from '../lib/durable/catalog.js'
import { namespaceKeyId } from '../lib/durable/ids.js'
import { LocalRegistry } from '../lib/durable/registry.js'
import { createCluster, sendCommand, valkeyUrl, waitFor } from './cluster.js'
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

  async function start (version, { storage, deployment, apply = 'start' } = {}) {
    storage ??= await createStorage()
    process.env.PLT_TESTS_DO_STORAGE = storage
    process.env.PLT_TESTS_WRANGLER = `wrangler-${version}.jsonc`
    process.env.PLT_TESTS_APPLY = apply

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

// Runs wattpm objects:durable-objects:<name> in the folder of the fixture, as a deployment pipeline would, with the
// current environment. Returns the messages, and the fatal errors.
async function runCommand (t, fixture, name) {
  await linkPackage()

  const cwd = process.cwd()
  process.chdir(join(fixturesDir, fixture))

  try {
    const { commands, applications } = await loadApplicationsCommands()
    const command = `objects:durable-objects:${name}`
    const messages = []
    const record = message => messages.push(message)
    const logger = { info: record, warn: record, error: record, debug () {} }
    const errors = []

    await commands[command](logger, applications[command].config, [], {
      application: applications[command],
      parseArgs,
      logFatalError: (_, message) => errors.push(message)
    })

    return errors.length > 0 ? { messages, errors } : messages
  } finally {
    process.chdir(cwd)
  }
}

function status (t) {
  return runCommand(t, 'durable-exports-lifecycle', 'status')
}

// The pipeline of a deployment of the cluster fixture applies it before starting its Watt instances
async function applyCluster (t, cluster, version, deployment) {
  const storage = await mkdtemp(join(tmpdir(), 'lavoratore-apply-'))
  t.after(() => rm(storage, { recursive: true, force: true, maxRetries: 10 }))

  Object.assign(process.env, {
    PLT_TESTS_WRANGLER: `wrangler-${version}.jsonc`,
    PLT_TESTS_KEY_PREFIX: cluster.keyPrefix,
    PLT_TESTS_MEMBER_ID: 'pipeline',
    PLT_TESTS_DO_PORT: '0',
    PLT_TESTS_DO_STORAGE: storage,
    PLT_TESTS_WORKERS: '2',
    PLT_TESTS_PROMOTED: 'true'
  })

  if (deployment) {
    process.env.PLT_DEPLOYMENT_ID = deployment
  } else {
    delete process.env.PLT_DEPLOYMENT_ID
  }

  const messages = await runCommand(t, 'durable-exports-cluster', 'apply')
  ok(Array.isArray(messages), JSON.stringify(messages))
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
    'Durable Objects catalog of the application "objects" (local), revision 3, ordered by the apply command:',
    '  Counter: deleted, generation 1, sqlite',
    '  Room: live, generation 1, sqlite, previously ChatRoom',
    'The renamed entry of the class "ChatRoom" is applied, and can be removed from the exports.',
    'The deleted entry of the class "Counter" is applied, and can be removed from the exports.'
  ])

  // Before deploying v4, the status shows what it would change
  process.env.PLT_TESTS_WRANGLER = 'wrangler-v4.jsonc'
  const preview = await status(t)
  ok(preview.includes('Applying this configuration would change: {"type":"created","className":"Counter","generation":2}'), preview.join('\n'))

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
  await applyCluster(t, cluster, 'v1')
  process.env.PLT_TESTS_WRANGLER = 'wrangler-v1.jsonc'
  const [a, b] = await Promise.all([cluster.start(), cluster.start()])

  for (let i = 1; i <= 4; i++) {
    const { statusCode, payload } = await call(i % 2 ? a : b, '/COUNTER/a/increment')
    strictEqual(statusCode, 200, JSON.stringify(payload))
    strictEqual(payload.value, i)
  }

  strictEqual((await call(a, '/ROOM/lobby/increment')).payload.value, 1)

  // The next deployment deletes Counter and renames ChatRoom, applied by its pipeline, while the first ones keep running
  await applyCluster(t, cluster, 'v2')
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

  // So deleting Room is refused too, at startup and by the command, although caller has no explicit configuration file
  // in the runtime configuration
  await rejects(start('v6', 'bound-old', 'elsewhere'), /still bound by: caller \(ROOM: ChatRoom, now Room\)/)

  const refused = await runCommand(t, 'durable-exports-external', 'apply')
  ok(/still bound by: caller \(ROOM: ChatRoom, now Room\)/.test(refused.errors?.[0]), JSON.stringify(refused))
  ok(existsSync(folder(storage, namespaceKeyId('objects', 'ChatRoom'))))

  const fourth = await start('v6', 'unbound', 'elsewhere')
  ok(!existsSync(folder(storage, namespaceKeyId('objects', 'ChatRoom'))))
  await fourth.runtime.close()
})

test('with the command, Watt instances apply no rename nor deletion, and a late deployment cannot undo them', { skip: linuxOnly }, async t => {
  process.env.PLT_TESTS_REPLICA_URL = ''
  const { start, createStorage } = lifecycle(t)
  const storage = await createStorage()

  async function apply (version, deployment) {
    Object.assign(process.env, { PLT_TESTS_DO_STORAGE: storage, PLT_TESTS_WRANGLER: `wrangler-${version}.jsonc`, PLT_TESTS_APPLY: 'command' })
    process.env.PLT_DEPLOYMENT_ID = deployment
    return runCommand(t, 'durable-exports-lifecycle', 'apply')
  }

  // Before the first command, the status names who creates the catalog, and what the configuration would create
  async function firstStatus (mode) {
    Object.assign(process.env, { PLT_TESTS_DO_STORAGE: storage, PLT_TESTS_WRANGLER: 'wrangler-v1.jsonc', PLT_TESTS_APPLY: mode })
    const messages = await status(t)
    ok(Array.isArray(messages), JSON.stringify(messages))
    ok(messages.some(message => message.includes('would change: {"type":"created","className":"Counter"')), JSON.stringify(messages))
    return messages
  }

  ok((await firstStatus('start')).some(message => message.endsWith('it is created by the first start of the application.')))
  const created = 'it is created by the first "wattpm objects:durable-objects:apply".'
  ok((await firstStatus('command')).some(message => message.endsWith(created)))

  // Even the first deployment, which only creates classes, goes through the command
  const waiting = await start('v1', { storage, deployment: `a-${run}`, apply: 'command' })
  ok((await waiting.call('/COUNTER/a/read')).payload.message.includes('durable-objects:apply'))
  await waiting.runtime.close()
  ok((await firstStatus('command')).some(message => message.endsWith(created)), 'The Watt instance created the catalog')
  await apply('v1', `a-${run}`)

  const v1 = await start('v1', { storage, deployment: `a-${run}`, apply: 'command' })
  strictEqual(await v1.value('/COUNTER/a/increment'), 1)
  strictEqual(await v1.value('/ROOM/lobby/increment'), 1)
  await v1.runtime.close()

  // The next one renames and deletes: started before the command, it applies nothing and its renamed class waits
  const v2 = await start('v2', { storage, deployment: `b-${run}`, apply: 'command' })
  const { statusCode, payload } = await v2.call('/ROOM/lobby/read')
  strictEqual(statusCode, 503)
  ok(payload.message.includes('wattpm objects:durable-objects:apply'), payload.message)
  ok(existsSync(folder(storage, namespaceKeyId('objects', 'Counter'))))

  // The pipeline applies it while it runs: it serves the renamed class at its next read of the catalog
  const messages = await apply('v2', `b-${run}`)
  ok(messages.includes('Renamed the class "ChatRoom" to "Room".'), JSON.stringify(messages))
  ok(messages.includes('Deleting the class "Counter" and its data: the Watt instances complete the deletion.'), JSON.stringify(messages))

  ok(await waitFor(async () => (await v2.call('/ROOM/lobby/read')).statusCode === 200), 'The renamed class is still waiting')
  strictEqual(await v2.value('/ROOM/lobby/read'), 1)
  ok(await waitFor(() => !existsSync(folder(storage, namespaceKeyId('objects', 'Counter')))), 'The data of Counter was not deleted')
  await v2.runtime.close()

  // A rollout of the first configuration which reaches the catalog for the first time now, never applied: it cannot
  // create Counter again
  const late = await start('v1', { storage, deployment: `late-${run}`, apply: 'command' })
  ok((await late.call('/COUNTER/a/read')).payload.message.includes('durable-objects:apply'))
  ok((await late.call('/ROOM/lobby/read')).payload.message.includes('durable-objects:apply'))
  await late.runtime.close()
  strictEqual(localCatalog(storage).namespaces.filter(namespace => namespace.name === 'Counter').length, 1)

  // Applying it is refused too: it is older than the last deployment applied... unless it is a new deployment
  const refused = await apply('v1', `a-${run}`)
  ok(refused.errors?.[0]?.includes('older than the last deployment applied'), JSON.stringify(refused))
  delete process.env.PLT_DEPLOYMENT_ID
})

test('members of an older deployment never reach a class created again by a newer one', { skip: !valkeyUrl ? 'PLT_TESTS_VALKEY_URL is not set' : linuxOnly }, async t => {
  const cluster = await createCluster(t, 'durable-exports-cluster')
  const names = ['n1', 'n2', 'n3', 'n4', 'n5', 'n6']

  async function call (member, path) {
    const { statusCode, body } = await request(member.url + path)
    return { statusCode, payload: await body.json() }
  }

  async function startMember (version, deployment) {
    process.env.PLT_TESTS_WRANGLER = `wrangler-${version}.jsonc`
    process.env.PLT_DEPLOYMENT_ID = deployment
    return cluster.start()
  }

  // The first deployment writes Counter objects
  await applyCluster(t, cluster, 'v1', `a-${run}`)
  const a = await startMember('v1', `a-${run}`)

  for (const name of names) {
    for (let i = 0; i < 3; i++) {
      strictEqual((await call(a, `/COUNTER/${name}/increment`)).statusCode, 200)
    }
  }

  // The next ones delete Counter, then create it again, while the first one keeps running
  await applyCluster(t, cluster, 'v2', `b-${run}`)
  const b = await startMember('v2', `b-${run}`)
  await applyCluster(t, cluster, 'v4', `c-${run}`)
  const c = await startMember('v4', `c-${run}`)
  delete process.env.PLT_DEPLOYMENT_ID

  // The first member keeps the Counter it knew, which is deleted
  ok(await waitFor(async () => (await call(a, '/COUNTER/n1/read')).payload.code === 'PLT_LAVORATORE_DO_CLASS_DELETED'), 'The older member reached the new Counter')

  // Calls to the new Counter start from zero, wherever they are placed: a member which does not host its namespace
  // refuses them rather than running another class
  let served = 0

  for (const name of names) {
    const { statusCode, payload } = await call(c, `/COUNTER/${name}/increment`)

    if (statusCode === 200) {
      strictEqual(payload.value, 1, `${name} reached the deleted Counter`)
      served++
    } else {
      ok(/is not hosted by this deployment|was deleted/.test(payload.message), JSON.stringify(payload))
    }
  }

  ok(served > 0, 'No call reached the new Counter')
  strictEqual((await call(b, '/COUNTER/n1/read')).statusCode, 404)
})

test('calls forwarded between members of different deployments reach the namespace of the caller', { skip: !valkeyUrl ? 'PLT_TESTS_VALKEY_URL is not set' : linuxOnly }, async t => {
  const cluster = await createCluster(t, 'durable-exports-cluster')
  const names = ['n1', 'n2', 'n3', 'n4', 'n5', 'n6', 'n7', 'n8']

  async function call (member, path) {
    const { statusCode, body } = await request(member.url + path)
    return { statusCode, payload: await body.json() }
  }

  async function startMember (version, deployment) {
    process.env.PLT_TESTS_WRANGLER = `wrangler-${version}.jsonc`
    process.env.PLT_DEPLOYMENT_ID = deployment
    return cluster.start()
  }

  // The first deployment writes ChatRoom objects, through its ROOM binding
  await applyCluster(t, cluster, 'v1', `a-${run}`)
  const a = await startMember('v1', `a-${run}`)

  for (const name of names) {
    for (let i = 0; i < 3; i++) {
      strictEqual((await call(a, `/ROOM/${name}/increment`)).statusCode, 200)
    }
  }

  // ChatRoom is renamed to Room, then a new ChatRoom is created, while the first member keeps running: for it, ChatRoom
  // is still the namespace now named Room
  await applyCluster(t, cluster, 'v2', `b-${run}`)
  await startMember('v2', `b-${run}`)
  await applyCluster(t, cluster, 'v7', `c-${run}`)
  const c = await startMember('v7', `c-${run}`)
  delete process.env.PLT_DEPLOYMENT_ID

  // The new ChatRoom starts empty, wherever its objects are placed: the members which do not host its namespace refuse
  // the calls, instead of running them on the namespace they know by that name
  let served = 0

  for (const name of names) {
    const { statusCode, payload } = await call(c, `/CHAT/${name}/increment`)

    if (statusCode === 200) {
      strictEqual(payload.value, 1, `${name} reached the renamed class`)
      served++
    } else {
      ok(/is not hosted by this deployment/.test(payload.message), JSON.stringify(payload))
    }
  }

  ok(served > 0, 'No call reached the new ChatRoom')

  // The renamed one keeps its data, through both deployments
  strictEqual((await call(c, '/ROOM/n1/read')).payload.value, 3)
  strictEqual((await call(a, '/ROOM/n1/read')).payload.value, 3)
})

test('new objects are placed on the members which host their class', { skip: !valkeyUrl ? 'PLT_TESTS_VALKEY_URL is not set' : linuxOnly }, async t => {
  const cluster = await createCluster(t, 'durable-exports-cluster')
  const names = ['e1', 'e2', 'e3', 'e4', 'e5', 'e6', 'e7', 'e8']

  async function call (member, path) {
    const { statusCode, body } = await request(member.url + path)
    return { statusCode, payload: await body.json() }
  }

  async function startMember (version, deployment) {
    process.env.PLT_TESTS_WRANGLER = `wrangler-${version}.jsonc`
    process.env.PLT_DEPLOYMENT_ID = deployment
    return cluster.start()
  }

  // A member of the first deployment, and one of the next, which its pipeline has not applied yet: it is a member, but
  // hosts no class until then. The first member places objects while the second one joins, so that it has read the
  // members before the new one appears: a member it has not read yet is not eligible either.
  await applyCluster(t, cluster, 'v1', `a-${run}`)
  const a = await startMember('v1', `a-${run}`)
  const joining = startMember('v2', `b-${run}`)
  let placed = 0

  while (await Promise.race([joining.then(() => false), sleep(50).then(() => true)])) {
    const { statusCode, payload } = await call(a, `/ROOM/joining-${placed++}/increment`)
    strictEqual(statusCode, 200, JSON.stringify(payload))
  }

  const b = await joining

  // No new object goes to it
  for (const name of names) {
    const { statusCode, payload } = await call(a, `/ROOM/${name}/increment`)
    strictEqual(statusCode, 200, JSON.stringify(payload))
  }

  // Once it is applied, a newer deployment creates a class the other members lack: its objects all go to its member
  await applyCluster(t, cluster, 'v2', `b-${run}`)
  await applyCluster(t, cluster, 'v7', `c-${run}`)
  const c = await startMember('v7', `c-${run}`)
  delete process.env.PLT_DEPLOYMENT_ID

  for (const name of names) {
    const { statusCode, payload } = await call(c, `/CHAT/${name}/increment`)
    strictEqual(statusCode, 200, JSON.stringify(payload))
    strictEqual(payload.value, 1)
  }

  // The applied member serves the class it hosts now
  ok(await waitFor(async () => (await call(b, '/ROOM/e1/read')).statusCode === 200), 'The applied member does not serve Room')
  strictEqual((await call(b, '/ROOM/e1/read')).payload.value, 1)

  // The classes are those of the application: the member of the first deployment lists the class the newest one
  // created, which it does not host, and the one it hosts by the name it has now
  const listed = await sendCommand(a, 'objects', 'plt:lavoratore:classes', {})
  const counts = Object.fromEntries(listed.classes.filter(entry => !entry.internal).map(entry => [entry.className, entry.total]))
  strictEqual(listed.status, 'ok')
  deepStrictEqual(counts, { ChatRoom: names.length, Room: names.length + placed })
  deepStrictEqual((await sendCommand(c, 'objects', 'plt:lavoratore:classes', {})).classes, listed.classes)
})

test('alarms claimed by a member which does not host their namespace reach their object', { skip: !valkeyUrl ? 'PLT_TESTS_VALKEY_URL is not set' : linuxOnly }, async t => {
  const cluster = await createCluster(t, 'durable-exports-cluster')

  async function call (member, path) {
    const { statusCode, body } = await request(member.url + path)
    return { statusCode, payload: await body.json() }
  }

  async function startMember (version, deployment, options) {
    process.env.PLT_TESTS_WRANGLER = `wrangler-${version}.jsonc`
    process.env.PLT_DEPLOYMENT_ID = deployment
    return cluster.start(options)
  }

  // The first member knows ChatRoom as the namespace the later deployments rename to Room, and never learns about the
  // ChatRoom created afterwards. The member hosting the new one has a single worker, so that stalling one of its
  // objects stalls its alarm scheduler too.
  await applyCluster(t, cluster, 'v1', `a-${run}`)
  const a = await startMember('v1', `a-${run}`)
  await applyCluster(t, cluster, 'v2', `b-${run}`)
  await applyCluster(t, cluster, 'v7', `c-${run}`)
  const c = await startMember('v7', `c-${run}`, { workers: 1 })
  delete process.env.PLT_DEPLOYMENT_ID

  // Room objects are placed on both members in turn: the first member connects to the second one, and keeps the
  // connection for the alarm it forwards while the second one is stalled
  for (const name of ['s1', 's2', 's3', 's4']) {
    strictEqual((await call(a, `/ROOM/${name}/increment`)).statusCode, 200)
  }

  // An object of each namespace, with the same name
  strictEqual((await call(c, '/ROOM/x/increment')).statusCode, 200)
  strictEqual((await call(c, '/CHAT/x/increment')).statusCode, 200)

  // The alarm of the new ChatRoom comes due while its member is stalled: only the first member can claim it, and it
  // must deliver it to the object of the namespace it does not know, not to the Room it knows by that name
  deepStrictEqual((await call(c, '/CHAT/x/schedule')).payload, { scheduled: true })
  const stalled = call(c, '/CHAT/stall/stall')

  const status = await waitFor(async () => {
    const { payload } = await call(c, '/CHAT/x/status')
    return payload.runs?.length === 1 ? payload : null
  }, 15000)

  await stalled
  ok(status, 'The alarm did not run on its object')
  deepStrictEqual(status.runs, [{ member: c.memberId }])
  deepStrictEqual((await call(c, '/ROOM/x/status')).payload.runs, [])
  ok(a.logs.every(({ line }) => !line.includes('Cannot deliver the alarm')), 'The first member could not deliver the alarm')
})

for (const backend of backends) {
  test(`a deployment whose migrations are older or diverge does not apply their deletions (${backend.name})`, { skip: backend.skip || linuxOnly }, async t => {
    process.env.PLT_TESTS_REPLICA_URL = await backend.isolate(t, backend.url, `migrations-${backend.name}-${run}`)
    const { start } = lifecycle(t)

    // Every start is a new pod with empty storage
    const m1 = await start('m1')
    strictEqual(await m1.value('/COUNTER/a/increment'), 1)
    await m1.runtime.close()

    const m2 = await start('m2')
    strictEqual(await m2.value('/COUNTER/a/read'), 1)
    await m2.runtime.close()

    // Migrations diverging from the applied ones: the new pod would delete Counter, for every pod, through the replica
    const diverged = await start('m3')
    await diverged.runtime.close()

    const again = await start('m2')
    strictEqual(await again.value('/COUNTER/a/read'), 1)
    await again.runtime.close()
  })
}

for (const backend of backends) {
  test(`a deployment never applied does not run its migrations once the exports are used (${backend.name})`, { skip: backend.skip || linuxOnly }, async t => {
    process.env.PLT_TESTS_REPLICA_URL = await backend.isolate(t, backend.url, `unadmitted-${backend.name}-${run}`)
    const { start, createStorage } = lifecycle(t)

    async function apply (version) {
      Object.assign(process.env, { PLT_TESTS_DO_STORAGE: await createStorage(), PLT_TESTS_WRANGLER: `wrangler-${version}.jsonc`, PLT_TESTS_APPLY: 'command' })
      delete process.env.PLT_DEPLOYMENT_ID
      const messages = await runCommand(t, 'durable-exports-lifecycle', 'apply')
      ok(Array.isArray(messages), JSON.stringify(messages))
    }

    // Migrations create Counter and ChatRoom: they need no command
    const m1 = await start('m1', { apply: 'command' })
    strictEqual(await m1.value('/COUNTER/a/increment'), 1)
    await m1.runtime.close()

    // An exports deployment keeps both, through the command
    await apply('v1')
    const v1 = await start('v1', { apply: 'command' })
    strictEqual(await v1.value('/COUNTER/a/read'), 1)
    await v1.runtime.close()

    // A late pod of a deployment whose migrations delete Counter, never applied: it serves nothing and deletes nothing
    const late = await start('m3', { apply: 'command' })
    ok((await late.call('/ROOM/lobby/read')).payload.message.includes('durable-objects:apply'))
    await late.runtime.close()

    const again = await start('v1', { apply: 'command' })
    strictEqual(await again.value('/COUNTER/a/read'), 1)
    await again.runtime.close()
  })
}
