import { deepStrictEqual, strictEqual } from 'node:assert'
import { randomUUID } from 'node:crypto'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { test } from 'node:test'
import { setTimeout as sleep } from 'node:timers/promises'
import { Redis } from 'iovalkey'
import { commitDeletion, exportsDeclaration, reconcileCatalog } from '../lib/durable/catalog.js'
import { LocalRegistry } from '../lib/durable/registry.js'
import { ValkeyRegistry } from '../lib/durable/valkey.js'
import { valkeyUrl } from './cluster.js'

const silentLogger = { warn () {}, info () {}, debug () {} }
const sqlite = { type: 'durable-object', storage: 'sqlite' }

async function localStore (t) {
  const folder = await mkdtemp(join(tmpdir(), 'lavoratore-catalog-'))
  const registry = new LocalRegistry(join(folder, 'registry.db'))

  t.after(async () => {
    registry.close()
    await rm(folder, { recursive: true, force: true, maxRetries: 10 })
  })

  return {
    registry,
    store: {
      load: async () => registry.loadCatalog('app'),
      commit: async (document, version) => registry.commitCatalog('app', document, version)
    }
  }
}

async function valkeyStore (t, keyPrefix = `lavoratore-test-${randomUUID()}`) {
  const registry = new ValkeyRegistry({ url: valkeyUrl, keyPrefix, application: 'app', strategy: 'round-robin', commandTimeout: 2000, logger: silentLogger })
  t.after(() => registry.close())

  return {
    registry,
    keyPrefix,
    store: {
      load: () => registry.loadCatalog(),
      commit: (document, version) => registry.commitCatalog(document, version)
    }
  }
}

// Every load waits a little, so that concurrent reconciliations interleave and conflict
function slow (store) {
  return {
    load: async () => {
      const result = await store.load()
      await sleep(Math.random() * 10)
      return result
    },
    commit: store.commit
  }
}

async function checkCompareAndSwap (store) {
  const document = revision => ({ version: 1, revision, namespaces: [] })

  deepStrictEqual(await store.load(), { document: null, version: null })
  strictEqual(await store.commit(document(1), null), true)
  strictEqual(await store.commit(document(1), null), false)

  const { version } = await store.load()
  strictEqual(await store.commit(document(2), version), true)
  strictEqual(await store.commit(document(3), version), false)
  strictEqual((await store.load()).document.revision, 2)
}

// Several members of several deployments reconcile at the same time: each change is committed once
async function checkConcurrentReconciliations (store) {
  const declaration = exportsDeclaration(Object.entries({ Counter: sqlite, Room: sqlite }))
  const plans = await Promise.all(
    Array.from({ length: 8 }, (_, i) => reconcileCatalog({ store: slow(store), application: 'app', declaration, deployment: `d${i % 4}` }))
  )

  const { document } = await store.load()
  deepStrictEqual(document.namespaces.map(namespace => namespace.name).sort(), ['Counter', 'Room'])
  strictEqual(document.deployments.length, 4)

  // Every member got the same namespaces
  const keys = new Set(plans.map(plan => JSON.stringify(plan.records.map(record => record.keyId).sort())))
  strictEqual(keys.size, 1)
  strictEqual(plans.filter(plan => plan.changes.length > 0).length, 1)

  // A deletion is completed once
  const deletion = exportsDeclaration(Object.entries({ Room: sqlite, Counter: { type: 'durable-object', state: 'deleted' } }))
  const plan = await reconcileCatalog({ store, application: 'app', declaration: deletion, deployment: 'd9' })
  const [pending] = plan.pending
  const completions = await Promise.all(Array.from({ length: 4 }, () => commitDeletion({ store: slow(store), keyId: pending.keyId })))
  strictEqual(completions.filter(Boolean).length, 1)
}

test('the local catalog is written with compare-and-swap', async t => {
  const { store } = await localStore(t)
  await checkCompareAndSwap(store)
})

test('concurrent reconciliations commit each change once with the local catalog', async t => {
  const { store } = await localStore(t)
  await checkConcurrentReconciliations(store)
})

test('the local registry deletes the leases and alarms of a namespace', async t => {
  const { registry } = await localStore(t)

  const first = registry.acquireLease('app/ns1/a', 'owner', 10000)
  const second = registry.acquireLease('app/ns10/a', 'owner', 10000)
  registry.setAlarm({ objectKey: 'app/ns1/a', application: 'app', namespace: 'A', id: 'a', owner: 'owner', token: first.token }, Date.now())
  registry.setAlarm({ objectKey: 'app/ns10/a', application: 'app', namespace: 'B', id: 'a', owner: 'owner', token: second.token }, Date.now())

  registry.deleteObjects('app/ns1/')

  strictEqual(registry.getAlarm('app/ns1/a'), undefined)
  strictEqual(registry.getAlarm('app/ns10/a').retry, 0)
  strictEqual(registry.acquireLease('app/ns1/a', 'other', 10000).token, 1)
  strictEqual(registry.acquireLease('app/ns10/a', 'other', 10000).owner, 'owner')
})

const skipValkey = valkeyUrl ? false : 'PLT_TESTS_VALKEY_URL is not set'

test('the Valkey catalog is written with compare-and-swap', { skip: skipValkey }, async t => {
  const { store } = await valkeyStore(t)
  await checkCompareAndSwap(store)
})

test('concurrent reconciliations commit each change once with the Valkey catalog', { skip: skipValkey }, async t => {
  const { store } = await valkeyStore(t)
  await checkConcurrentReconciliations(store)
})

test('Valkey deletes the destinations, leases, fences and alarms of a namespace', { skip: skipValkey }, async t => {
  const { registry, keyPrefix } = await valkeyStore(t)
  const redis = new Redis(valkeyUrl)
  t.after(() => redis.quit())

  const first = await registry.acquireLease('app/ns1/a', 'owner', 10000)
  const second = await registry.acquireLease('app/ns10/a', 'owner', 10000)
  await registry.setAlarm({ objectKey: 'app/ns1/a', namespace: 'A', id: 'a', owner: 'owner', token: first.token }, Date.now())
  await registry.setAlarm({ objectKey: 'app/ns10/a', namespace: 'B', id: 'a', owner: 'owner', token: second.token }, Date.now())
  await redis.sadd(`${keyPrefix}:app:destination:app/ns1/a`, 'member')
  await redis.sadd(`${keyPrefix}:app:destination:app/ns10/a`, 'member')

  await registry.deleteObjects('app/ns1/')

  deepStrictEqual((await redis.keys(`${keyPrefix}:*`)).filter(key => key.includes('ns1/')), [])
  strictEqual(await registry.getAlarm('app/ns1/a'), undefined)
  strictEqual((await registry.getAlarm('app/ns10/a')).retry, 0)
  strictEqual(await redis.exists(`${keyPrefix}:app:destination:app/ns10/a`), 1)
  strictEqual((await registry.acquireLease('app/ns10/a', 'other', 10000, 'member')).owner, 'owner')

  await redis.del(...(await redis.keys(`${keyPrefix}:*`)))
})
