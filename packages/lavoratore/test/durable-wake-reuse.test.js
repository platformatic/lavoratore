import { Replicator } from '@platformatic/lavoratore-replication'
import { createTarget } from '@platformatic/lavoratore-replication/lib/targets.js'
import { backends } from '@platformatic/lavoratore-replication/test/backends.js'
import { deepStrictEqual, notStrictEqual, ok, rejects, strictEqual, throws } from 'node:assert'
import { createHmac, randomUUID } from 'node:crypto'
import { once } from 'node:events'
import { cp, mkdtemp, rm } from 'node:fs/promises'
import { createServer as createHttpServer } from 'node:http'
import { connect, createServer } from 'node:net'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { setTimeout as sleep } from 'node:timers/promises'
import { test } from 'node:test'
import { Redis } from 'iovalkey'
import { request } from 'undici'
import { ClusterNode } from '../lib/durable/cluster.js'
import { defaultSecret } from '../lib/durable/ids.js'
import { LocalRegistry } from '../lib/durable/registry.js'
import { ValkeyRegistry } from '../lib/durable/valkey.js'
import { createCluster, getJSON, sendCommand, valkeyUrl as clusterValkeyUrl, waitFor } from './cluster.js'
import { connectWebSocket, createRuntime } from './helper.js'
import { ObjectStorage } from '../lib/durable/storage.js'

// A wake of an object by the owner which released it: the lease and the fence of the database are new, and the
// generation of the replica is the one of before, once it is verified. See docs/design/wake-reuse.md.
const ttl = 60000
const ownerA = 'member-a#0#100#1'
const ownerB = 'member-b#0#100#1'

async function setup (t, backend, { createTarget: create } = {}) {
  const folder = await mkdtemp(join(tmpdir(), 'lavoratore-wake-reuse-'))
  const registries = []
  const storages = []
  const replicators = []
  // The registries a test closed itself
  const closed = new Set()

  t.after(async () => {
    for (const storage of storages) {
      try {
        storage.close()
      } catch (err) {
        // Closed by the test, or failed on purpose
        ok(err)
      }
    }

    for (const replicator of replicators) {
      await replicator.close()
    }

    for (const registry of registries) {
      if (!closed.has(registry)) {
        registry.close()
      }
    }

    await rm(folder, { recursive: true, force: true, maxRetries: 10 })
  })

  function registryAt (path) {
    const registry = new LocalRegistry(path)
    registries.push(registry)
    return registry
  }

  // The replication application of a process: another one is another process, or the same after a restart
  function replicatorFor () {
    const replicator = new Replicator(create ? { createTarget: create } : {})
    replicators.push(replicator)
    return replicator
  }

  const objectKey = `app/ns/${randomUUID()}`

  // The database of the object as its owner opens it, with the token of its lease as the fence
  function open (path, token, options = {}) {
    const storage = new ObjectStorage({ path, token, objectKey, replicated: true, ...options })
    storages.push(storage)
    return storage
  }

  const target = createTarget(backend.url)
  await target.init()
  t.after(() => target.close())

  function closeRegistry (registry) {
    registry.close()
    closed.add(registry)
  }

  return { folder, registryAt, closeRegistry, replicatorFor, open, objectKey, prefix: objectKey, url: backend.url, target }
}

// The owner A has the object under the lease 41, with one write replicated
async function ownedAt41 (context) {
  const { folder, registryAt, replicatorFor, open, objectKey, prefix, url } = context
  const registryPath = join(folder, 'registry.sqlite')
  const registry = registryAt(registryPath)
  const replicator = replicatorFor()
  const path = join(folder, 'a', 'object.sqlite')

  strictEqual(registry.acquireLease(objectKey, ownerA, ttl, undefined, { incarnation: 'a-1' }).token, 1)
  strictEqual(registry.raiseFence(objectKey, ownerA, 41), 41)

  await replicator.activate({ path, url, prefix, token: 41 })
  const storage = open(path, 41)
  storage.kv.put('value', 'written under 41')
  storage.flush()
  await replicator.sync({ path, activation: '41' })

  return { registry, registryPath, replicator, path, storage }
}

for (const backend of backends) {
  const { name, skip } = backend

  test(`a wake takes a new lease and a new fence, and keeps the generation of the replica: what the old activation sends late changes nothing (${name})`, { skip }, async t => {
    const context = await setup(t, backend)
    const { folder, replicatorFor, open, objectKey, prefix, url, target } = context
    const { registry, replicator, path, storage: old } = await ownedAt41(context)

    // The eviction: the last sync, then the lease. The handle of the database is left open on purpose, as one which
    // a late event still holds.
    deepStrictEqual(await replicator.release({ path, activation: '41' }), { clean: true })
    registry.releaseLease(objectKey, ownerA, { token: 41, incarnation: 'a-1' })

    // The wake: the lease is the next one, and the registry tells that this owner had the one before
    const lease = registry.acquireLease(objectKey, ownerA, ttl, undefined, { incarnation: 'a-1' })
    deepStrictEqual(lease, { token: 42, resumes: 41 })

    const activation = await replicator.activate({ path, url, prefix, token: 42, resumes: 41, steps: true })
    strictEqual(activation.reused, true)
    strictEqual(activation.generation, '41')
    strictEqual(activation.restored, false)
    // Neither claimed nor registered again: the generation is read, and the namespace checked
    deepStrictEqual(Object.keys(activation.steps).sort(), ['deleted', 'generation'])
    strictEqual(await target.readGeneration(prefix), 41n)

    const current = open(path, 42)
    const before = registry.getLease(objectKey)
    deepStrictEqual({ owner: before.owner, token: before.token }, { owner: ownerA, token: 42 })

    // The release of the activation of before arrives now: it closes nothing of the new one
    strictEqual(await replicator.release({ path, activation: '41' }), null)
    // Nor does one of its syncs upload anything
    await rejects(replicator.sync({ path, activation: '41' }), { code: 'PLT_LAVORATORE_REPLICATION_INACTIVE' })

    // The release and the renewal of its lease arrive now: the lease 42 is as it was
    registry.releaseLease(objectKey, ownerA, { token: 41, incarnation: 'a-1' })
    const { renewed } = registry.renewLeases(ownerA, ttl * 10, [objectKey], undefined, [], [41])
    deepStrictEqual([...renewed], [])
    deepStrictEqual(registry.getLease(objectKey), before)

    // The handle of before cannot write: the fence of the database is 42
    throws(() => old.kv.put('value', 'written by the old handle'), { code: 'PLT_LAVORATORE_DO_OWNERSHIP_LOST' })

    // The new activation writes, and its write is replicated under the generation 41
    strictEqual(current.kv.get('value'), 'written under 41')
    current.kv.put('value', 'written under 42')
    current.flush()
    const { txid } = await replicator.sync({ path, activation: '42' })
    strictEqual(await target.readGeneration(prefix), 41n)

    // Its own renewal and release work
    deepStrictEqual([...registry.renewLeases(ownerA, ttl, [objectKey], undefined, [], [42]).renewed], [objectKey])
    current.close()
    deepStrictEqual(await replicator.release({ path, activation: '42' }), { clean: true })
    registry.releaseLease(objectKey, ownerA, { token: 42, incarnation: 'a-1' })
    strictEqual(registry.getLease(objectKey), null)

    // Another member takes the object: it has the write of the lease 42
    const next = registry.acquireLease(objectKey, ownerB, ttl, undefined, { incarnation: 'b-1' })
    deepStrictEqual(next, { token: 43 })
    const other = join(folder, 'b', 'object.sqlite')
    const taken = await replicatorFor().activate({ path: other, url, prefix, token: 43 })
    strictEqual(taken.restored, true)
    strictEqual(taken.txid, txid)
    strictEqual(open(other, 43).kv.get('value'), 'written under 42')
    strictEqual(await target.readGeneration(prefix), 43n)
  })

  test(`an owner which comes back after another one wrote, with a registry which forgot it, activates in full and reads that write (${name})`, { skip }, async t => {
    const context = await setup(t, backend)
    const { folder, registryAt, closeRegistry, replicatorFor, open, objectKey, prefix, url, target } = context
    const { registry, registryPath, replicator, path, storage } = await ownedAt41(context)

    storage.close()
    await replicator.release({ path, activation: '41' })
    registry.releaseLease(objectKey, ownerA, { token: 41, incarnation: 'a-1' })

    // The registry as it is now, to bring back later
    closeRegistry(registry)
    const saved = join(folder, 'registry-saved.sqlite')
    await cp(registryPath, saved)

    // B takes the object and writes
    const registryOfB = registryAt(registryPath)
    deepStrictEqual(registryOfB.acquireLease(objectKey, ownerB, ttl, undefined, { incarnation: 'b-1' }), { token: 42 })
    const replicatorOfB = replicatorFor()
    const pathOfB = join(folder, 'b', 'object.sqlite')
    await replicatorOfB.activate({ path: pathOfB, url, prefix, token: 42 })
    const storageOfB = open(pathOfB, 42)
    storageOfB.kv.put('value', 'written by B')
    storageOfB.flush()
    await replicatorOfB.sync({ path: pathOfB, activation: '42' })
    storageOfB.close()
    await replicatorOfB.release({ path: pathOfB, activation: '42' })
    registryOfB.releaseLease(objectKey, ownerB, { token: 42, incarnation: 'b-1' })

    // The registry is restored to what it had before B: it tells A that nobody had the object since its release
    const restored = registryAt(saved)
    deepStrictEqual(restored.acquireLease(objectKey, ownerA, ttl, undefined, { incarnation: 'a-1' }), { token: 42, resumes: 41 })

    // The replica does not agree: its generation is the one of B. Nothing of the local copy is served: the
    // activation goes on in full, and its token, which B had too, is refused.
    await rejects(replicator.activate({ path, url, prefix, token: 42, resumes: 41 }), err => {
      strictEqual(err.code, 'ERR_GENERATION_SUPERSEDED')
      strictEqual(BigInt(err.generation), 42n)
      return true
    })

    // As the host does then: the token goes past the generation, and the database is restored
    strictEqual(restored.raiseFence(objectKey, ownerA, 43), 43)
    const activation = await replicator.activate({ path, url, prefix, token: 43, steps: true })
    strictEqual(activation.reused, undefined)
    strictEqual(activation.restored, true)
    ok('claim' in activation.steps)
    strictEqual(await target.readGeneration(prefix), 43n)

    // What A reads is the write of B, and A is the one which can write
    const current = open(path, 43)
    strictEqual(current.kv.get('value'), 'written by B')
    current.kv.put('value', 'written by A again')
    current.flush()
    await replicator.sync({ path, activation: '43' })

    // B, if it were still there, could not upload
    await rejects(replicatorOfB.activate({ path: pathOfB, url, prefix, token: 42 }), { code: 'ERR_GENERATION_SUPERSEDED' })
  })

  test(`a registry which gives the token 42 twice: the second activation gets a fence and a name of its own before it serves (${name})`, { skip }, async t => {
    const context = await setup(t, backend)
    const { folder, registryAt, closeRegistry, replicatorFor, open, objectKey, prefix, url, target } = context
    const { registry, registryPath, replicator, path, storage } = await ownedAt41(context)

    storage.close()
    await replicator.release({ path, activation: '41' })
    registry.releaseLease(objectKey, ownerA, { token: 41, incarnation: 'a-1' })

    // The registry as it is now, to bring back later
    closeRegistry(registry)
    const saved = join(folder, 'registry-saved.sqlite')
    await cp(registryPath, saved)

    // The first wake under 42, which keeps the generation 41, writes, and is released cleanly
    const current = registryAt(registryPath)
    deepStrictEqual(current.acquireLease(objectKey, ownerA, ttl, undefined, { incarnation: 'a-1', lease: 'first' }), { token: 42, resumes: 41, lease: 'first' })
    strictEqual((await replicator.activate({ path, url, prefix, token: 42, resumes: 41, activation: 'first' })).reused, true)
    const first = open(path, 42, { fresh: true })
    first.kv.put('value', 'written by the first 42')
    first.flush()
    await replicator.sync({ path, activation: 'first' })
    deepStrictEqual(await replicator.release({ path, activation: 'first' }), { clean: true })
    current.releaseLease(objectKey, ownerA, { token: 42, incarnation: 'a-1', lease: 'first' })
    strictEqual(await target.readGeneration(prefix), 41n)

    // The registry is restored: it gives 42 again, to another lease, and says again that 41 is resumed
    const restored = registryAt(saved)
    deepStrictEqual(restored.acquireLease(objectKey, ownerA, ttl, undefined, { incarnation: 'a-1', lease: 'second' }), { token: 42, resumes: 41, lease: 'second' })

    // The release and the renewals of the first 42 arrive now, before the token is raised: the owner and the token
    // are those of the new lease, its ID is not, and the lease stays, so that the wake goes on
    const held = restored.getLease(objectKey)
    restored.releaseLease(objectKey, ownerA, { token: 42, incarnation: 'a-1', lease: 'first' })
    strictEqual(restored.renewLease(objectKey, ownerA, ttl * 10, 42, 'first'), false)
    deepStrictEqual([...restored.renewLeases(ownerA, ttl * 10, [objectKey], undefined, [], [42], ['first']).renewed], [])
    deepStrictEqual(restored.getLease(objectKey), held)

    // The clean release is the one of the first 42, not of 41: the activation is in full, and claims 42, which the
    // replica, still at 41, accepts
    const second = await replicator.activate({ path, url, prefix, token: 42, resumes: 41, activation: 'second', steps: true })
    strictEqual(second.reused, undefined)
    ok('claim' in second.steps)

    // The database was written under 42 already: the lease is a new one, so the token is refused, as a higher fence
    throws(() => open(path, 42, { fresh: true }), err => {
      strictEqual(err.code, 'PLT_LAVORATORE_DO_OWNERSHIP_LOST')
      strictEqual(err.fence, 42)
      return true
    })

    // As the host does then: the token is raised, and the replica activated again under it
    strictEqual(restored.raiseFence(objectKey, ownerA, 43), 43)
    await replicator.activate({ path, url, prefix, token: 43, activation: 'second' })
    const repaired = open(path, 43, { fresh: true })
    strictEqual(repaired.kv.get('value'), 'written by the first 42')

    // What the first 42 sends now does nothing: its name is another one, and so is its token
    strictEqual(await replicator.release({ path, activation: 'first' }), null)
    await rejects(replicator.sync({ path, activation: 'first' }), { code: 'PLT_LAVORATORE_REPLICATION_INACTIVE' })
    restored.releaseLease(objectKey, ownerA, { token: 42, incarnation: 'a-1' })
    strictEqual(restored.renewLease(objectKey, ownerA, ttl, 42), false)
    strictEqual(restored.getLease(objectKey).token, 43)
    throws(() => first.kv.put('value', 'written by the handle of the first 42'), { code: 'PLT_LAVORATORE_DO_OWNERSHIP_LOST' })

    // The second one writes, and another member reads its write
    repaired.kv.put('value', 'written under 43')
    repaired.flush()
    await replicator.sync({ path, activation: 'second' })
    repaired.close()
    await replicator.release({ path, activation: 'second' })
    restored.releaseLease(objectKey, ownerA, { token: 43, incarnation: 'a-1' })

    deepStrictEqual(restored.acquireLease(objectKey, ownerB, ttl, undefined, { incarnation: 'b-1' }), { token: 44 })
    const other = join(folder, 'b', 'object.sqlite')
    strictEqual((await replicatorFor().activate({ path: other, url, prefix, token: 44 })).restored, true)
    strictEqual(open(other, 44, { fresh: true }).kv.get('value'), 'written under 43')
  })

  test(`a process which restarted under the same name does not reuse the generation (${name})`, { skip }, async t => {
    const context = await setup(t, backend)
    const { replicatorFor, open, objectKey, prefix, url, target } = context
    const { registry, replicator, path, storage } = await ownedAt41(context)

    storage.close()
    await replicator.release({ path, activation: '41' })
    registry.releaseLease(objectKey, ownerA, { token: 41, incarnation: 'a-1' })

    // The same owner name, i.e. the same pod, worker, PID and thread, in a process started later
    deepStrictEqual(registry.acquireLease(objectKey, ownerA, ttl, undefined, { incarnation: 'a-2' }), { token: 42 })

    // And whatever the registry said, the replication application of the new process has no release to go by
    const restarted = replicatorFor()
    const activation = await restarted.activate({ path, url, prefix, token: 42, resumes: 41, steps: true })
    strictEqual(activation.reused, undefined)
    ok('claim' in activation.steps && 'register' in activation.steps)
    strictEqual(await target.readGeneration(prefix), 42n)
    strictEqual(open(path, 42).kv.get('value'), 'written under 41')
  })

  test(`a wake after a release which was not clean, or with no release, activates in full (${name})`, { skip }, async t => {
    const context = await setup(t, backend)
    const { open, objectKey, prefix, url, target } = context
    const { registry, replicator, path, storage } = await ownedAt41(context)

    // The object is activated again without its release, as after an activation which failed half way
    storage.close()
    registry.releaseLease(objectKey, ownerA, { token: 41, incarnation: 'a-1' })
    deepStrictEqual(registry.acquireLease(objectKey, ownerA, ttl, undefined, { incarnation: 'a-1' }), { token: 42, resumes: 41 })

    const activation = await replicator.activate({ path, url, prefix, token: 42, resumes: 41, steps: true })
    strictEqual(activation.reused, undefined)
    ok('claim' in activation.steps)
    strictEqual(await target.readGeneration(prefix), 42n)

    // A release is used once: the one of 42 does not let a wake which names 41 through
    open(path, 42).close()
    deepStrictEqual(await replicator.release({ path, activation: '42' }), { clean: true })
    const stale = await replicator.activate({ path, url, prefix, token: 44, resumes: 41, steps: true })
    strictEqual(stale.reused, undefined)
    strictEqual(await target.readGeneration(prefix), 44n)
  })

  test(`a wake which cannot verify the replica starts nothing, and one of a deleted namespace neither (${name})`, { skip }, async t => {
    let failing = null

    const context = await setup(t, backend, {
      createTarget: url => {
        const target = createTarget(url)
        const readGeneration = target.readGeneration.bind(target)
        const isNamespaceDeleted = target.isNamespaceDeleted.bind(target)

        target.readGeneration = prefix => failing === 'generation' ? Promise.reject(new Error('The replica cannot be reached.')) : readGeneration(prefix)
        target.isNamespaceDeleted = prefix => failing === 'deleted' ? Promise.resolve(true) : isNamespaceDeleted(prefix)
        return target
      }
    })

    const { objectKey, prefix, url, target } = context
    const { registry, replicator, path, storage } = await ownedAt41(context)

    storage.close()
    await replicator.release({ path, activation: '41' })
    registry.releaseLease(objectKey, ownerA, { token: 41, incarnation: 'a-1' })
    deepStrictEqual(registry.acquireLease(objectKey, ownerA, ttl, undefined, { incarnation: 'a-1' }), { token: 42, resumes: 41 })

    // The generation cannot be read: the activation fails, and no database is there for a sync or a read
    failing = 'generation'
    await rejects(replicator.activate({ path, url, prefix, token: 42, resumes: 41 }), /cannot be reached/)
    await rejects(replicator.sync({ path, activation: '42' }), { code: 'PLT_LAVORATORE_REPLICATION_INACTIVE' })
    strictEqual(await target.readGeneration(prefix), 41n)

    // The failure used the release up: the next activation is in full, and finds the namespace deleted
    failing = 'deleted'
    await rejects(replicator.activate({ path, url, prefix, token: 42, resumes: 41 }), { code: 'PLT_LAVORATORE_NAMESPACE_DELETED' })
    await rejects(replicator.sync({ path, activation: '42' }), { code: 'PLT_LAVORATORE_REPLICATION_INACTIVE' })
  })

  test(`a wake of a deleted namespace is refused before the generation is reused (${name})`, { skip }, async t => {
    let deleted = false

    const context = await setup(t, backend, {
      createTarget: url => {
        const target = createTarget(url)
        const isNamespaceDeleted = target.isNamespaceDeleted.bind(target)

        target.isNamespaceDeleted = prefix => deleted ? Promise.resolve(true) : isNamespaceDeleted(prefix)
        return target
      }
    })

    const { objectKey, prefix, url } = context
    const { registry, replicator, path, storage } = await ownedAt41(context)

    storage.close()
    await replicator.release({ path, activation: '41' })
    registry.releaseLease(objectKey, ownerA, { token: 41, incarnation: 'a-1' })
    registry.acquireLease(objectKey, ownerA, ttl, undefined, { incarnation: 'a-1' })

    deleted = true
    await rejects(replicator.activate({ path, url, prefix, token: 42, resumes: 41 }), { code: 'PLT_LAVORATORE_NAMESPACE_DELETED' })
    await rejects(replicator.sync({ path, activation: '42' }), { code: 'PLT_LAVORATORE_REPLICATION_INACTIVE' })
  })
}

test('a database refuses the token it has as its fence when the lease is a new one, and takes it when the lease was kept', async t => {
  const folder = await mkdtemp(join(tmpdir(), 'lavoratore-wake-reuse-'))
  t.after(() => rm(folder, { recursive: true, force: true, maxRetries: 10 }))
  const path = join(folder, 'object.sqlite')

  new ObjectStorage({ path, token: 7, fresh: true, objectKey: 'app/ns/id' }).close()

  // An object which hibernated wakes under the lease it kept
  new ObjectStorage({ path, token: 7, objectKey: 'app/ns/id' }).close()

  throws(() => new ObjectStorage({ path, token: 7, fresh: true, objectKey: 'app/ns/id' }), err => err.code === 'PLT_LAVORATORE_DO_OWNERSHIP_LOST' && err.fence === 7)
  throws(() => new ObjectStorage({ path, token: 6, objectKey: 'app/ns/id' }), err => err.code === 'PLT_LAVORATORE_DO_OWNERSHIP_LOST' && err.fence === 7)
  new ObjectStorage({ path, token: 8, fresh: true, objectKey: 'app/ns/id' }).close()
})

test('a database which has the token of a lease which was kept as its fence is opened without a write, and one with a lower fence is written', async t => {
  const folder = await mkdtemp(join(tmpdir(), 'lavoratore-wake-reuse-'))
  const path = join(folder, 'object.sqlite')

  new ObjectStorage({ path, token: 7, fresh: true, objectKey: 'app/ns/id' }).close()

  // Another connection sees the commits of the others as a change of the version of the data
  const observer = new DatabaseSync(path)
  t.after(async () => {
    observer.close()
    await rm(folder, { recursive: true, force: true, maxRetries: 10 })
  })

  // An update which sets the fence to the value it has fails: the write this test is about, whatever else changes
  observer.exec(`
    CREATE TRIGGER fence_rewritten BEFORE UPDATE ON _plt_meta
    WHEN NEW.key = 'fence' AND NEW.value = OLD.value
    BEGIN
      SELECT RAISE(ABORT, 'The fence was written again with the value it had');
    END
  `)

  const version = () => observer.prepare('PRAGMA data_version').get().data_version
  const fence = () => observer.prepare("SELECT value FROM _plt_meta WHERE key = 'fence'").get().value
  const before = version()

  // The lease which was kept: the fence is the token already
  const kept = new ObjectStorage({ path, token: 7, objectKey: 'app/ns/id' })
  strictEqual(kept.kv.get('value'), undefined)
  kept.close()
  strictEqual(version(), before)
  strictEqual(fence(), 7)

  // A new lease with that token is refused as before, and writes nothing either
  throws(() => new ObjectStorage({ path, token: 7, fresh: true, objectKey: 'app/ns/id' }), err => err.code === 'PLT_LAVORATORE_DO_OWNERSHIP_LOST' && err.fence === 7)
  strictEqual(version(), before)

  // A higher token is recorded, kept or new: the writes of the lease of before are refused from then
  new ObjectStorage({ path, token: 8, objectKey: 'app/ns/id' }).close()
  notStrictEqual(version(), before)
  strictEqual(fence(), 8)

  const raised = version()
  new ObjectStorage({ path, token: 9, fresh: true, objectKey: 'app/ns/id' }).close()
  notStrictEqual(version(), raised)
  strictEqual(fence(), 9)

  // And the database under the kept lease still writes
  const writer = new ObjectStorage({ path, token: 9, objectKey: 'app/ns/id' })
  writer.kv.put('value', 'written')
  writer.flush()
  writer.close()
  strictEqual(observer.prepare('SELECT count(*) AS count FROM _cf_KV').get().count, 1)
})

test('a transaction which only creates what is there already is not a commit to replicate, and every other one is', async t => {
  const folder = await mkdtemp(join(tmpdir(), 'lavoratore-wake-reuse-'))
  const path = join(folder, 'object.sqlite')
  let commits = 0
  const storage = new ObjectStorage({ path, token: 7, fresh: true, objectKey: 'app/ns/id', hooks: { onCommit: () => commits++ } })

  // Another connection sees a change of the database as a change of the version of its data: what is true, whatever
  // the storage tells
  const observer = new DatabaseSync(path)
  t.after(async () => {
    storage.close()
    observer.close()
    await rm(folder, { recursive: true, force: true, maxRetries: 10 })
  })

  const version = () => observer.prepare('PRAGMA data_version').get().data_version

  // Runs the statements as one transaction, and tells whether it was counted and whether the database changed
  const run = (...statements) => {
    const before = { commits, version: version() }

    for (const statement of statements) {
      if (typeof statement === 'function') {
        statement()
      } else {
        storage.sql.exec(statement)
      }
    }

    storage.flush()
    return { counted: commits - before.commits, changed: version() !== before.version }
  }

  const table = 'CREATE TABLE IF NOT EXISTS entries (id INTEGER PRIMARY KEY, data TEXT NOT NULL)'
  const index = 'CREATE INDEX IF NOT EXISTS entries_data ON entries (data)'

  // Created: a commit
  deepStrictEqual(run(table), { counted: 1, changed: true })
  deepStrictEqual(run(index), { counted: 1, changed: true })

  // There already: nothing is written, and nothing is counted
  const nothing = [
    [table],
    [index],
    [table, index],
    [`${table}; ${index}`],
    ['create table if not exists entries (id INTEGER PRIMARY KEY)'],
    ['/* as an application writes it */ CREATE  TABLE\n IF NOT EXISTS entries (id INTEGER PRIMARY KEY) -- there'],
    ['CREATE UNIQUE INDEX IF NOT EXISTS entries_data ON entries (data)'],
    [table, 'SELECT count(*) FROM entries'],
    ['CREATE TABLE IF NOT EXISTS entries AS SELECT 1 AS id']
  ]

  for (const statements of nothing) {
    deepStrictEqual(run(...statements), { counted: 0, changed: false }, statements.join(' | '))
  }

  // Everything else is counted, whether it changes the database or not
  const counted = [
    [table, "INSERT INTO entries (data) VALUES ('a')"],
    ["INSERT INTO entries (data) VALUES ('b')", table],
    [`${table}; INSERT INTO entries (data) VALUES ('c')`],
    [table, () => storage.kv.put('key', 'value')],
    [() => storage.kv.put('key', 'other'), table],
    [table, 'CREATE TABLE IF NOT EXISTS others (id INTEGER PRIMARY KEY)'],
    [index, 'CREATE INDEX IF NOT EXISTS entries_id ON entries (id)'],
    [table, 'PRAGMA user_version = 3'],
    [table, 'DROP TABLE IF EXISTS others'],
    [table, 'DELETE FROM entries WHERE 0'],
    ['CREATE VIEW IF NOT EXISTS all_entries AS SELECT * FROM entries'],
    ['CREATE VIEW IF NOT EXISTS all_entries AS SELECT * FROM entries'],
    ['CREATE TEMP TABLE IF NOT EXISTS scratch (id INTEGER)'],
    [() => storage.transactionSync(() => storage.sql.exec(table))],
    ["WITH added (data) AS (VALUES ('d')) INSERT INTO entries (data) SELECT data FROM added"]
  ]

  for (const statements of counted) {
    const result = run(...statements)
    strictEqual(result.counted, 1, statements.join(' | '))
  }

  // And never the other way: no transaction changed the database without being counted
  strictEqual(storage.sql.exec('SELECT count(*) AS count FROM entries').one().count, 4)
})

test('the renewal of one lease of the local registry extends it under its token only', async t => {
  const folder = await mkdtemp(join(tmpdir(), 'lavoratore-wake-reuse-'))
  const registry = new LocalRegistry(join(folder, 'registry.sqlite'))

  t.after(async () => {
    registry.close()
    await rm(folder, { recursive: true, force: true, maxRetries: 10 })
  })

  registry.acquireLease('object', ownerA, ttl)
  registry.releaseLease('object', ownerA, { token: 1 })
  deepStrictEqual(registry.acquireLease('object', ownerA, ttl), { token: 2 })
  const lease = registry.getLease('object')

  // The renewal of the lease of before, which the host sends when a write finds its lease old
  strictEqual(registry.renewLease('object', ownerA, ttl * 10, 1), false)
  strictEqual(registry.renewLease('object', ownerB, ttl * 10, 2), false)
  deepStrictEqual(registry.getLease('object'), lease)

  strictEqual(registry.renewLease('object', ownerA, ttl * 10, 2), true)
  ok(registry.getLease('object').expiresAt > lease.expiresAt)
})

test('a write which finds its lease old renews it by its token, and extends nothing of a lease this owner has under another one', async t => {
  const storage = await mkdtemp(join(tmpdir(), 'lavoratore-wake-reuse-'))
  process.env.PLT_TESTS_DO_STORAGE = storage

  // The local registry, whose leases the host renews synchronously: leaseTtl is 2000 milliseconds
  const { url } = await createRuntime(t, 'durable')

  const registry = new DatabaseSync(join(storage, 'registry.db'))
  t.after(() => registry.close())
  registry.exec('PRAGMA busy_timeout = 10000')

  // The object calls this server right before it blocks its thread
  let onReady = () => {}
  const server = createHttpServer((req, res) => {
    onReady()
    res.end('ready')
  })

  server.listen(0, '127.0.0.1')
  await once(server, 'listening')
  t.after(() => server.close())

  // The hooks run in the order they were added, and one which fails skips the ones after it: the folder goes last,
  // as Windows does not remove the registry while this test has it open
  t.after(() => rm(storage, { recursive: true, force: true, maxRetries: 10 }))

  const stall = `${url}/objects/counter/stalled/stall?ms=2300&ready=${encodeURIComponent(`http://127.0.0.1:${server.address().port}/`)}`
  const held = () => registry.prepare('SELECT object_key, owner, token, expires_at, lease_id FROM leases WHERE owner IS NOT NULL').get()

  strictEqual((await (await request(`${url}/objects/counter/stalled/increment`)).body.json()).value, 1)
  const lease = held()

  // The thread is blocked past the validity of the lease: the write which follows renews it, by its token
  const renewed = await request(stall)
  strictEqual(renewed.statusCode, 200)
  strictEqual((await renewed.body.json()).value, 2)
  deepStrictEqual({ ...held(), expires_at: undefined }, { ...lease, expires_at: undefined })

  // Again, and meanwhile the lease becomes another one of the same owner, as if it had released and acquired it:
  // the write is refused, and the lease is not extended on its behalf
  const expiresAt = Date.now() + 600000

  onReady = () => {
    registry.prepare('UPDATE leases SET token = token + 1, lease_id = ?, expires_at = ? WHERE object_key = ?').run('another', expiresAt, lease.object_key)
  }

  const refused = await request(stall)
  await refused.body.dump()
  ok(refused.statusCode >= 500, `The write of the instance of before was answered with ${refused.statusCode}`)
  deepStrictEqual({ ...held() }, { ...lease, token: lease.token + 1, lease_id: 'another', expires_at: expiresAt })
})

// The two registries tell the same about the leases: what the tests above ask of the local one
const valkeyUrl = process.env.PLT_TESTS_VALKEY_URL

const registries = [
  {
    name: 'local',
    skip: false,
    create: async t => {
      const folder = await mkdtemp(join(tmpdir(), 'lavoratore-wake-reuse-'))
      const registry = new LocalRegistry(join(folder, 'registry.sqlite'))

      t.after(async () => {
        registry.close()
        await rm(folder, { recursive: true, force: true, maxRetries: 10 })
      })

      return registry
    }
  },
  {
    name: 'valkey',
    skip: valkeyUrl ? false : 'PLT_TESTS_VALKEY_URL is not set',
    create: async t => {
      const registry = new ValkeyRegistry({ url: valkeyUrl, keyPrefix: `lavoratore-test-${randomUUID()}`, application: 'app', strategy: 'least-loaded', commandTimeout: 1000, logger: { warn () {}, debug () {} } })
      t.after(() => registry.close())
      return registry
    }
  }
]

for (const { name, skip, create } of registries) {
  test(`the registry tells an owner that it had the lease before, once, and only when nobody had it since (${name})`, { skip }, async t => {
    const registry = await create(t)
    const key = `app/ns/${randomUUID()}`

    deepStrictEqual(await registry.acquireLease(key, ownerA, ttl, undefined, { incarnation: 'a-1' }), { token: 1 })
    await registry.releaseLease(key, ownerA, { token: 1, incarnation: 'a-1' })
    deepStrictEqual(await registry.acquireLease(key, ownerA, ttl, undefined, { incarnation: 'a-1' }), { token: 2, resumes: 1 })

    // Held by the owner, the lease is the same, and resumes nothing
    deepStrictEqual(await registry.acquireLease(key, ownerA, ttl, undefined, { incarnation: 'a-1' }), { token: 2 })

    // Another process of the same name
    await registry.releaseLease(key, ownerA, { token: 2, incarnation: 'a-1' })
    deepStrictEqual(await registry.acquireLease(key, ownerA, ttl, undefined, { incarnation: 'a-2' }), { token: 3 })

    // Another owner in between
    await registry.releaseLease(key, ownerA, { token: 3, incarnation: 'a-2' })
    deepStrictEqual(await registry.acquireLease(key, ownerB, ttl, undefined, { incarnation: 'b-1' }), { token: 4 })
    await registry.releaseLease(key, ownerB, { token: 4 })
    deepStrictEqual(await registry.acquireLease(key, ownerA, ttl, undefined, { incarnation: 'a-2' }), { token: 5 })

    // A release which does not tell who released, as the one of a host of before
    await registry.releaseLease(key, ownerA, { token: 5 })
    deepStrictEqual(await registry.acquireLease(key, ownerA, ttl, undefined, { incarnation: 'a-2' }), { token: 6 })

    // An owner which does not ask
    await registry.releaseLease(key, ownerA, { token: 6, incarnation: 'a-2' })
    deepStrictEqual(await registry.acquireLease(key, ownerA, ttl), { token: 7 })
  })

  test(`a release and a renewal which name another token leave the lease as it is (${name})`, { skip }, async t => {
    const registry = await create(t)
    const key = `app/ns/${randomUUID()}`

    await registry.acquireLease(key, ownerA, ttl, undefined, { incarnation: 'a-1' })
    await registry.releaseLease(key, ownerA, { token: 1, incarnation: 'a-1' })
    deepStrictEqual(await registry.acquireLease(key, ownerA, ttl, undefined, { incarnation: 'a-1' }), { token: 2, resumes: 1 })

    await registry.releaseLease(key, ownerA, { token: 1, incarnation: 'a-1' })
    deepStrictEqual([...(await registry.renewLeases(ownerA, ttl, [key], undefined, [], [1])).renewed], [])
    const lease = await registry.getLease(key)
    deepStrictEqual({ owner: lease.owner, token: lease.token }, { owner: ownerA, token: 2 })

    // The late release left no word either: the lease is still held, so nothing is resumed by anybody
    strictEqual((await registry.acquireLease(key, ownerB, ttl, undefined, { incarnation: 'b-1' })).owner, ownerA)

    deepStrictEqual([...(await registry.renewLeases(ownerA, ttl, [key], undefined, [], [2])).renewed], [key])
    // Without tokens, as a host of before
    deepStrictEqual([...(await registry.renewLeases(ownerA, ttl, [key])).renewed], [key])
    await registry.releaseLease(key, ownerA, { token: 2, incarnation: 'a-1' })
    strictEqual(await registry.getLease(key), null)
  })

  test(`a lease has the ID it was acquired with: the registry tells a lease which was extended from a new one, and one with the same token from another (${name})`, { skip }, async t => {
    const registry = await create(t)
    const key = `app/ns/${randomUUID()}`

    deepStrictEqual(await registry.acquireLease(key, ownerA, ttl, undefined, { lease: 'one' }), { token: 1, lease: 'one' })
    // Held already: it is extended, and it is still the lease it was
    deepStrictEqual(await registry.acquireLease(key, ownerA, ttl, undefined, { lease: 'two' }), { token: 1, lease: 'one' })

    // The same owner and the same token, of another lease
    await registry.releaseLease(key, ownerA, { token: 1, lease: 'two' })
    deepStrictEqual([...(await registry.renewLeases(ownerA, ttl, [key], undefined, [], [1], ['two'])).renewed], [])
    strictEqual((await registry.getLease(key)).token, 1)
    strictEqual(await registry.raiseFence(key, ownerA, 5), 5)

    // Its own, and one which names no ID
    deepStrictEqual([...(await registry.renewLeases(ownerA, ttl, [key], undefined, [], [5], ['one'])).renewed], [key])
    deepStrictEqual([...(await registry.renewLeases(ownerA, ttl, [key], undefined, [], [5], [null])).renewed], [key])
    await registry.releaseLease(key, ownerA, { token: 5, lease: 'one' })
    strictEqual(await registry.getLease(key), null)

    // The next one is acquired, with the ID given
    deepStrictEqual(await registry.acquireLease(key, ownerA, ttl, undefined, { lease: 'three' }), { token: 6, lease: 'three' })
    // A lease acquired without an ID has none
    await registry.releaseLease(key, ownerA)
    deepStrictEqual(await registry.acquireLease(key, ownerA, ttl), { token: 7 })
    deepStrictEqual(await registry.acquireLease(key, ownerA, ttl, undefined, { lease: 'four' }), { token: 7, lease: null })
  })
}

// A TCP proxy, to the replica or to Valkey, which can stop passing what the server answers: whoever waits for an
// answer then waits where it is. inspect is given what the client sends, before it is passed on, and can make it
// wait.
async function createPausableProxy (t, url, inspect = null) {
  const target = new URL(url)
  const upstreamPort = Number(target.port || 5432)
  const upstreamHost = target.hostname
  const sockets = new Set()
  const proxy = { url: null, paused: false, resume: () => {} }
  let waiting = []

  proxy.resume = () => {
    proxy.paused = false

    for (const flush of waiting) {
      flush()
    }

    waiting = []
  }

  const server = createServer(client => {
    const upstream = connect(upstreamPort, upstreamHost)

    for (const socket of [client, upstream]) {
      sockets.add(socket)
      socket.on('close', () => sockets.delete(socket))
      socket.on('error', () => {})
    }

    let passing = Promise.resolve()

    client.on('data', chunk => {
      passing = passing.then(() => inspect?.(chunk, proxy)).then(() => {
        if (!upstream.destroyed) {
          upstream.write(chunk)
        }
      }, () => {})
    })
    upstream.on('data', chunk => {
      const write = () => {
        if (!client.destroyed) {
          client.write(chunk)
        }
      }

      if (proxy.paused) {
        waiting.push(write)
      } else {
        write()
      }
    })
    client.on('close', () => upstream.destroy())
    upstream.on('close', () => client.destroy())
  })

  server.listen(0, '127.0.0.1')
  await once(server, 'listening')

  t.after(() => {
    for (const socket of sockets) {
      socket.destroy()
    }

    server.close()
  })

  target.hostname = '127.0.0.1'
  target.port = String(server.address().port)
  proxy.url = target.toString()
  return proxy
}

// Through a member: its host, the registry in Valkey and the replication application
for (const backend of backends) {
  const skip = backend.skip || (!clusterValkeyUrl ? 'PLT_TESTS_VALKEY_URL is not set' : process.platform !== 'linux' ? 'Linux only' : false)

  test(`an object which comes back on the member which had it has a new lease and the generation of before (${backend.name})`, { skip }, async t => {
    const replicaUrl = await backend.isolate(t, backend.url, `wake-${randomUUID()}`)
    const replica = await backend.connect(t, replicaUrl)
    process.env.PLT_TESTS_REPLICA_URL = replicaUrl

    const cluster = await createCluster(t, 'durable-replicated')
    // One worker: the thread which wakes the object is the one which had it
    const member = await cluster.start({ idleTimeout: 200, workers: 1 })

    const target = createTarget(replicaUrl)
    await target.init()
    const redis = new Redis(clusterValkeyUrl)

    t.after(async () => {
      await target.close()
      redis.disconnect()
    })

    const object = `woken-${randomUUID()}`
    strictEqual((await getJSON(member, `/counter/${object}/increment`)).value, 1)

    const [prefix] = await replica.replicas('objects/')
    const leaseKey = `${cluster.keyPrefix}:objects:do:lease:${prefix}`
    const fenceKey = `${cluster.keyPrefix}:objects:do:fence:${prefix}`
    const evicted = () => waitFor(async () => (await redis.exists(leaseKey)) === 0)

    const generation = await target.readGeneration(prefix)
    const fence = Number(await redis.get(fenceKey))
    strictEqual(generation, BigInt(fence))

    // Evicted for being idle, then called again, twice: the lease is new each time, the generation is not
    await evicted()
    strictEqual((await getJSON(member, `/counter/${object}/increment`)).value, 2)
    strictEqual(Number(await redis.get(fenceKey)), fence + 1)
    strictEqual(await target.readGeneration(prefix), generation)

    await evicted()
    strictEqual((await getJSON(member, `/counter/${object}/increment`)).value, 3)
    strictEqual(Number(await redis.get(fenceKey)), fence + 2)
    strictEqual(await target.readGeneration(prefix), generation)

    await evicted()
    await member.close()

    // The writes of the leases which kept the generation are in the replica: a member with the same identity and
    // an empty volume, i.e. another process, restores them, under a generation of its own
    const storage = await mkdtemp(join(tmpdir(), 'lavoratore-cluster-'))
    t.after(() => rm(storage, { recursive: true, force: true, maxRetries: 10 }))

    const restarted = await cluster.start({ memberId: member.memberId, port: member.port, storage, workers: 1 })
    strictEqual((await getJSON(restarted, `/counter/${object}/increment`)).value, 4)
    strictEqual(await target.readGeneration(prefix), BigInt(fence + 3))
  })

  // A member with one object which was evicted and called again `wakes` times, and what the registry had for it
  // right after its first release: its fence counter, and who released the lease
  async function wokenMember (t, wakes, options = {}) {
    const replicaUrl = await backend.isolate(t, backend.url, `wake-${randomUUID()}`)
    const replica = await backend.connect(t, replicaUrl)
    process.env.PLT_TESTS_REPLICA_URL = replicaUrl

    const cluster = await createCluster(t, 'durable-replicated')
    const member = await cluster.start({ idleTimeout: 200, workers: 1, ...options })
    const target = createTarget(replicaUrl)
    await target.init()
    const redis = new Redis(clusterValkeyUrl)

    t.after(async () => {
      await target.close()
      redis.disconnect()
    })

    const object = `woken-${randomUUID()}`
    strictEqual((await getJSON(member, `/counter/${object}/increment`)).value, 1)

    const [prefix] = await replica.replicas('objects/')
    const keys = {
      lease: `${cluster.keyPrefix}:objects:do:lease:${prefix}`,
      fence: `${cluster.keyPrefix}:objects:do:fence:${prefix}`,
      released: `${cluster.keyPrefix}:objects:do:released:${prefix}`
    }

    const evicted = () => waitFor(async () => (await redis.exists(keys.lease)) === 0)
    await evicted()
    const saved = { fence: await redis.get(keys.fence), released: await redis.get(keys.released) }
    ok(saved.released)

    for (let i = 0; i < wakes; i++) {
      strictEqual((await getJSON(member, `/counter/${object}/increment`)).value, i + 2)
      await evicted()
    }

    // Brings the registry back to what it had after the first release
    async function rollBack () {
      await redis.set(keys.fence, saved.fence)
      await redis.set(keys.released, saved.released)
    }

    // The object as a member with the same identity and an empty volume, i.e. another process, restores it
    async function restoredElsewhere () {
      await evicted()
      await member.close()
      const storage = await mkdtemp(join(tmpdir(), 'lavoratore-cluster-'))
      t.after(() => rm(storage, { recursive: true, force: true, maxRetries: 10 }))
      return cluster.start({ memberId: member.memberId, port: member.port, storage, workers: 1 })
    }

    return { member, object, prefix, target, redis, keys, fence: Number(saved.fence), value: wakes + 1, rollBack, restoredElsewhere }
  }

  test(`a registry which gives a token twice to a member: the object serves under a fence of its own, and its write is restored elsewhere (${backend.name})`, { skip }, async t => {
    const { member, object, prefix, target, redis, keys, fence, value, rollBack, restoredElsewhere } = await wokenMember(t, 1)

    // One wake so far: the lease after the first one, and the generation of the first
    strictEqual(Number(await redis.get(keys.fence)), fence + 1)
    strictEqual(await target.readGeneration(prefix), BigInt(fence))

    await rollBack()

    // The registry gives the token of the wake again: the database has it as its fence, so the host raises it
    // before the object serves
    strictEqual((await getJSON(member, `/counter/${object}/increment`)).value, value + 1)
    strictEqual(Number(await redis.get(keys.fence)), fence + 2)
    strictEqual(await target.readGeneration(prefix), BigInt(fence + 2))

    const restarted = await restoredElsewhere()
    strictEqual((await getJSON(restarted, `/counter/${object}/increment`)).value, value + 2)
  })

  test(`a database whose fence is past the token of a registry which lost data: the write after the repair is replicated (${backend.name})`, { skip }, async t => {
    const { member, object, prefix, target, redis, keys, fence, value, rollBack, restoredElsewhere } = await wokenMember(t, 3)

    // Three wakes: the fence of the database is three leases past the generation of the replica
    strictEqual(Number(await redis.get(keys.fence)), fence + 3)
    strictEqual(await target.readGeneration(prefix), BigInt(fence))

    await rollBack()

    // The token the registry gives is behind the database: the host raises it past the fence, and the replica is
    // activated again under it, so that the write is acknowledged
    strictEqual((await getJSON(member, `/counter/${object}/increment`)).value, value + 1)
    strictEqual(Number(await redis.get(keys.fence)), fence + 4)
    strictEqual(await target.readGeneration(prefix), BigInt(fence + 4))

    // And a second write, after the object stayed in memory
    strictEqual((await getJSON(member, `/counter/${object}/increment`)).value, value + 2)

    const restarted = await restoredElsewhere()
    strictEqual((await getJSON(restarted, `/counter/${object}/read`)).value, value + 2)
  })

  test(`the answer to a renewal which was sent before the token of the lease was raised does not stop the object which has the raised token (${backend.name})`, { skip }, async t => {
    // What the member sends to Valkey goes through a proxy. The request which raises the fence names the fence
    // counter and, unlike the acquisition of the lease, not who released it: from that request on, Valkey answers
    // nothing to the member, until the member sent the renewal of the lease. So Valkey raises the token, then
    // refuses the renewal, which names the token of before, and the member gets the two answers in that order.
    let keys = null
    let late = null

    const proxy = await createPausableProxy(t, clusterValkeyUrl, (chunk, proxy) => {
      const text = chunk.toString('latin1')

      if (keys === null || late !== null) {
        return
      }

      if (!proxy.paused) {
        proxy.paused = text.includes(keys.fence) && !text.includes(keys.released)
      } else if (text.includes(keys.lease)) {
        late = text
        // Once this request is passed on
        setImmediate(proxy.resume)
      }
    })

    t.after(() => proxy.resume())

    const { member, object, redis, keys: objectKeys, fence, value, rollBack } = await wokenMember(t, 1, { redis: proxy.url })
    await rollBack()

    // A host renews its leases every third of their validity, 5000 milliseconds here, and gives up a request to
    // Valkey after a fifth of it. The object is evicted, so the last renewal is over: once a third went by, the
    // next one is due as soon as the host has an object, i.e. while the token is being raised.
    await sleep(Math.ceil(5000 / 3))

    // The registry gives the token of the wake again, the database has it as its fence, and the host raises it
    keys = objectKeys
    const first = await getJSON(member, `/counter/${object}/increment`)
    strictEqual(first.value, value + 1)

    // A renewal was sent meanwhile, under the token the lease had then
    ok(late !== null, 'No renewal was sent while the token was being raised')
    strictEqual(Number(await redis.hget(keys.lease, 'token')), fence + 2)

    // The object is the one which was woken, and it goes on
    const next = await getJSON(member, `/counter/${object}/increment`)
    deepStrictEqual({ value: next.value, activation: next.activation }, { value: value + 2, activation: first.activation })
  })

  test(`the answer to the renewal of a hibernated object which comes while the object wakes does not close its sockets (${backend.name})`, { skip }, async t => {
    // What the member sends to Valkey goes through a proxy. Before the first renewal which tells that the object
    // hibernates is passed on, Valkey loses the lease of the object, so it refuses that renewal. From then on it
    // answers nothing to the member, until the member sent the first request of the activation of the object, the
    // one which verifies its placement, i.e. the object is waking: then the member gets the refusal.
    const redis = new Redis(clusterValkeyUrl)
    t.after(() => redis.disconnect())

    let leaseKey = null
    let objectKey = null
    let fenceKey = null
    let kept = null
    let renewalSent = () => {}
    let done = false

    const proxy = await createPausableProxy(t, clusterValkeyUrl, async (chunk, proxy) => {
      const text = chunk.toString('latin1')

      if (leaseKey === null || done || !text.includes(objectKey)) {
        return
      }

      if (proxy.paused) {
        done = true
        // Once this request is passed on
        setImmediate(proxy.resume)
      } else if (text.includes(leaseKey) && text.includes('hibernated')) {
        // Valkey as it was before it gave the token of the lease the host keeps
        kept = await redis.hgetall(leaseKey)
        await redis.multi().del(leaseKey).decr(fenceKey).exec()
        proxy.paused = true
        renewalSent()
      }
    })

    t.after(() => proxy.resume())

    process.env.PLT_TESTS_REPLICA_URL = await backend.isolate(t, backend.url, `wake-${randomUUID()}`)
    const cluster = await createCluster(t, 'durable-replicated')
    const member = await cluster.start({ idleTimeout: 200, workers: 1, redis: proxy.url })

    const refused = new Promise(resolve => {
      renewalSent = resolve
    })

    const socket = await connectWebSocket(t, `${member.url}/socket/hibernating-${randomUUID()}?hibernate=1`)
    const [key] = await redis.keys(`${cluster.keyPrefix}:objects:do:lease:*`)
    objectKey = key.slice(`${cluster.keyPrefix}:objects:do:lease:`.length)
    fenceKey = `${cluster.keyPrefix}:objects:do:fence:${objectKey}`
    leaseKey = key
    socket.ws.send('first')
    const first = JSON.parse(await socket.next())

    // Before it activates an object, a host asks Valkey which members are draining, unless it did a moment ago:
    // other objects are called until the renewal is sent, so that the wake has nothing to ask before its lease
    const state = { sent: false }
    refused.then(() => {
      state.sent = true
    })

    while (!state.sent) {
      await Promise.race([refused, request(`${member.url}/counter/other-${randomUUID()}/read`).then(({ body }) => body.dump(), () => {})])
    }

    // The event wakes the object, which gets the same token with another lease, and the refusal with it
    socket.ws.send('second')
    const second = JSON.parse(await socket.next())
    strictEqual(second.data, 'second')
    notStrictEqual(second.activation, first.activation)
    ok(done, 'The renewal was not answered while the object was waking')

    // The same socket goes on, under the token which was raised
    socket.ws.send('third')
    deepStrictEqual(JSON.parse(await socket.next()), { ...second, data: 'third' })
    strictEqual(Number(await redis.hget(key, 'token')), Number(kept.token) + 1)
  })

  // With Postgres: the proxy speaks TCP to the replica
  test(`Valkey loses the lease of a hibernated object and gives its token again: what the lease of before sends arrives before the token is raised, and the event runs under a higher fence (${backend.name})`, { skip: backend.name === 'postgres' ? skip : 'Postgres only' }, async t => {
    const proxy = await createPausableProxy(t, await backend.isolate(t, backend.url, `wake-${randomUUID()}`))
    process.env.PLT_TESTS_REPLICA_URL = proxy.url

    const cluster = await createCluster(t, 'durable-replicated')
    const member = await cluster.start({ idleTimeout: 200, workers: 1 })
    const redis = new Redis(clusterValkeyUrl)
    const registry = new ValkeyRegistry({ url: clusterValkeyUrl, keyPrefix: cluster.keyPrefix, application: 'objects', strategy: 'least-loaded', commandTimeout: 1000, logger: { warn () {}, debug () {} } })

    t.after(async () => {
      proxy.resume()
      await registry.close()
      redis.disconnect()
    })

    const socket = await connectWebSocket(t, `${member.url}/socket/hibernating-${randomUUID()}?hibernate=1`)
    socket.ws.send('first')
    const first = JSON.parse(await socket.next())

    const [leaseKey] = await redis.keys(`${cluster.keyPrefix}:objects:do:lease:*`)
    const objectKey = leaseKey.slice(`${cluster.keyPrefix}:objects:do:lease:`.length)
    const fenceKey = `${cluster.keyPrefix}:objects:do:fence:${objectKey}`
    const infoKey = `${cluster.keyPrefix}:objects:do:info:${objectKey}`

    ok(await waitFor(async () => (await redis.hget(infoKey, 'state')) === 'hibernated'), 'The object did not hibernate')

    // The lease the host keeps for the object
    const kept = await redis.hgetall(leaseKey)
    strictEqual(await redis.get(fenceKey), kept.token)

    // Valkey as it was before it gave that token: no lease, and the next token is the same one. From now on the
    // replica does not answer: the wake stops after its lease, before it opens the database.
    proxy.paused = true
    await redis.multi().del(leaseKey).decr(fenceKey).exec()

    socket.ws.send('second')

    const reissued = await waitFor(async () => {
      const lease = await redis.hgetall(leaseKey)
      return lease.id !== undefined && lease.id !== kept.id ? lease : null
    })

    // The same owner and the same token, of another lease
    deepStrictEqual({ owner: reissued.owner, token: reissued.token }, { owner: kept.owner, token: kept.token })

    // The release and the renewal of the lease of before arrive now: the new lease stays as it is
    await registry.releaseLease(objectKey, kept.owner, { token: Number(kept.token), lease: kept.id })
    deepStrictEqual([...(await registry.renewLeases(kept.owner, 60000, [objectKey], undefined, [], [Number(kept.token)], [kept.id])).renewed], [])
    deepStrictEqual(await redis.hgetall(leaseKey), reissued)

    // And so does the eviction of a move which rebound the object while it had the lease of before: it names that
    // lease, and stops nothing of the one which has its token now
    const node = new ClusterNode({
      application: 'objects',
      placement: { memberId: `tester-${randomUUID()}`, connectTimeout: 2000 },
      registry: {},
      router: {},
      logger: { warn () {}, debug () {}, info () {}, error () {} },
      metrics: { routed () {} },
      key: createHmac('sha256', defaultSecret('objects')).update('cluster/objects').digest()
    })
    t.after(() => node.close())

    deepStrictEqual(await node.evict(await registry.getMember(member.memberId), objectKey, Number(kept.token), kept.id), { evicted: false })
    deepStrictEqual(await redis.hgetall(leaseKey), reissued)

    // The wake goes on: the token is raised before the event runs, since the database has it as its fence
    proxy.resume()
    const second = JSON.parse(await socket.next())
    strictEqual(second.data, 'second')
    notStrictEqual(second.activation, first.activation)

    const raised = await redis.hgetall(leaseKey)
    deepStrictEqual({ owner: raised.owner, token: Number(raised.token), id: raised.id }, { owner: kept.owner, token: Number(kept.token) + 1, id: reissued.id })
    strictEqual(Number(await redis.get(fenceKey)), Number(kept.token) + 1)
  })
}

// Dormant objects: an object which is evicted keeps its lease for a while, and wakes under it without asking the
// registry or the replica anything. See docs/design/dormant-objects.md.
for (const backend of backends) {
  const { name, skip } = backend

  test(`an object which wakes under the lease its owner kept reads nothing from the replica (${name})`, { skip }, async t => {
    let unreachable = false

    const context = await setup(t, backend, {
      createTarget: url => {
        const target = createTarget(url)

        for (const method of ['readGeneration', 'claimGeneration', 'inspectFollowers', 'isNamespaceDeleted']) {
          // The targets which keep no record of followers have nothing to inspect
          if (typeof target[method] !== 'function') {
            continue
          }

          const original = target[method].bind(target)
          target[method] = (...args) => unreachable ? Promise.reject(new Error(`The replica cannot be asked: ${method}`)) : original(...args)
        }

        return target
      }
    })

    const { folder, replicatorFor, open, prefix, url, target } = context
    const { replicator, path, storage } = await ownedAt41(context)

    // The eviction: the last sync. The lease 41 is kept.
    storage.close()
    deepStrictEqual(await replicator.release({ path, activation: '41' }), { clean: true })

    unreachable = true
    const activation = await replicator.activate({ path, url, prefix, token: 41, kept: true, activation: 'again', steps: true })
    strictEqual(activation.reused, true)
    strictEqual(activation.generation, '41')
    strictEqual(activation.restored, false)
    deepStrictEqual(activation.steps, {})

    // The database has 41 as its fence, and the lease is the same one
    const current = open(path, 41)
    strictEqual(current.kv.get('value'), 'written under 41')
    current.kv.put('value', 'written after the wake')
    current.flush()
    const { txid } = await replicator.sync({ path, activation: 'again' })
    current.close()
    deepStrictEqual(await replicator.release({ path, activation: 'again' }), { clean: true })

    // Another member takes the object: it has the write
    unreachable = false
    strictEqual(await target.readGeneration(prefix), 41n)
    const other = join(folder, 'b', 'object.sqlite')
    const taken = await replicatorFor().activate({ path: other, url, prefix, token: 42 })
    strictEqual(taken.restored, true)
    strictEqual(taken.txid, txid)
    strictEqual(open(other, 42).kv.get('value'), 'written after the wake')
  })

  test(`a lease which was kept does not keep the generation without the clean release of that lease (${name})`, { skip }, async t => {
    const context = await setup(t, backend)
    const { open, prefix, url, target } = context
    const { replicator, path, storage } = await ownedAt41(context)

    // No release: as after an eviction whose last sync failed
    storage.close()
    const unreleased = await replicator.activate({ path, url, prefix, token: 41, kept: true, activation: 'second', steps: true })
    strictEqual(unreleased.reused, undefined)
    ok('register' in unreleased.steps)

    // The release of another lease: the token is not the one of the release
    open(path, 41).close()
    deepStrictEqual(await replicator.release({ path, activation: 'second' }), { clean: true })
    const another = await replicator.activate({ path, url, prefix, token: 43, kept: true, activation: 'third', steps: true })
    strictEqual(another.reused, undefined)
    ok('claim' in another.steps)
    strictEqual(await target.readGeneration(prefix), 43n)
  })
}

// Through a member, whose requests to Valkey go through a proxy which can hold the answers
for (const backend of backends) {
  const skip = backend.skip || (!clusterValkeyUrl ? 'PLT_TESTS_VALKEY_URL is not set' : process.platform !== 'linux' ? 'Linux only' : false)

  async function dormantMember (t, options = {}) {
    const replicaUrl = await backend.isolate(t, backend.url, `dormant-${randomUUID()}`)
    const replica = await backend.connect(t, replicaUrl)
    process.env.PLT_TESTS_REPLICA_URL = replicaUrl

    const { inspect = null, ...settings } = options
    const proxy = await createPausableProxy(t, clusterValkeyUrl, inspect)
    const cluster = await createCluster(t, 'durable-replicated')
    const member = await cluster.start({ idleTimeout: 200, workers: 1, redis: proxy.url, ...settings })
    const target = createTarget(replicaUrl)
    await target.init()
    const redis = new Redis(clusterValkeyUrl)

    t.after(async () => {
      proxy.resume()
      await target.close()
      redis.disconnect()
    })

    const object = `dormant-${randomUUID()}`
    strictEqual((await getJSON(member, `/counter/${object}/increment`)).value, 1)

    const [prefix] = await replica.replicas('objects/')
    const keys = {
      lease: `${cluster.keyPrefix}:objects:do:lease:${prefix}`,
      fence: `${cluster.keyPrefix}:objects:do:fence:${prefix}`,
      info: `${cluster.keyPrefix}:objects:do:info:${prefix}`
    }

    // Evicted, with its lease: the renewal after the eviction tells the index
    const dormant = async () => ok(await waitFor(async () => (await redis.hget(keys.info, 'state')) === 'dormant'), 'The object is not dormant')
    const released = async () => ok(await waitFor(async () => (await redis.exists(keys.lease)) === 0), 'The lease was not released')

    return { cluster, member, proxy, object, prefix, target, redis, keys, dormant, released }
  }

  test(`a dormant object is called again under the lease its thread kept, while the registry does not answer (${backend.name})`, { skip }, async t => {
    const { cluster, member, proxy, object, prefix, target, redis, keys, dormant, released } = await dormantMember(t, { dormantTimeout: 8000 })

    await dormant()
    const lease = await redis.hgetall(keys.lease)
    const fence = await redis.get(keys.fence)
    const generation = await target.readGeneration(prefix)
    strictEqual(lease.token, fence)

    // Nothing of Valkey answers from here: neither the placement, nor a lease, nor the alarm could be asked
    proxy.paused = true
    strictEqual((await getJSON(member, `/counter/${object}/increment`)).value, 2)
    proxy.resume()

    // The lease is the one of before, and so are the fence and the generation
    deepStrictEqual({ token: (await redis.hget(keys.lease, 'token')), id: (await redis.hget(keys.lease, 'id')) }, { token: lease.token, id: lease.id })
    strictEqual(await redis.get(keys.fence), fence)
    strictEqual(await target.readGeneration(prefix), generation)

    // Dormant again, and woken again
    await dormant()
    strictEqual((await getJSON(member, `/counter/${object}/increment`)).value, 3)
    strictEqual(await redis.get(keys.fence), fence)

    // Past its time the lease is released: the next call takes a new one, and keeps the generation
    await released()
    strictEqual((await getJSON(member, `/counter/${object}/increment`)).value, 4)
    strictEqual(Number(await redis.get(keys.fence)), Number(fence) + 1)
    strictEqual(await target.readGeneration(prefix), generation)

    // What was written under the lease which was kept is in the replica: another process restores it
    await member.close()
    const storage = await mkdtemp(join(tmpdir(), 'lavoratore-cluster-'))
    t.after(() => rm(storage, { recursive: true, force: true, maxRetries: 10 }))

    const restarted = await cluster.start({ memberId: member.memberId, port: member.port, storage, workers: 1 })
    strictEqual((await getJSON(restarted, `/counter/${object}/increment`)).value, 5)
  })

  test(`a dormant object which is moved is released by its thread, and wakes on its new member (${backend.name})`, { skip }, async t => {
    const { cluster, member, object, redis, keys, dormant } = await dormantMember(t, { dormantTimeout: 60000 })
    const other = await cluster.start({ idleTimeout: 200, workers: 1, dormantTimeout: 60000 })

    await dormant()
    const fence = Number(await redis.get(keys.fence))

    // The member drains: nothing stays dormant on it, and the object is rebound as an idle one
    const drained = await waitFor(async () => (await sendCommand(member, 'objects', 'plt:lavoratore:drain', {})).status === 'drained', 90000)
    ok(drained, 'The member did not drain')

    // The lease its thread kept is gone: the object has none, or the one of its new member, which prepared it
    ok(await waitFor(async () => !((await redis.hget(keys.lease, 'owner')) ?? '').startsWith(`${member.memberId}#`)), 'The lease was not released')

    strictEqual((await getJSON(other, `/counter/${object}/increment`)).value, 2)
    ok(Number(await redis.get(keys.fence)) > fence)
  })

  test(`the refusal of a renewal which was sent for a dormant object stops the instance which woke under that lease (${backend.name})`, { skip }, async t => {
    // What the member sends to Valkey goes through a proxy. Once the object is dormant, Valkey loses its lease right
    // before the next renewal which names it, so it refuses that renewal, and its answer is held. The object is
    // called meanwhile: it wakes under the lease it kept. Valkey gets the lease back before the refusal is
    // delivered: no later renewal is refused, and only that answer can stop the instance.
    const admin = new Redis(clusterValkeyUrl)
    t.after(() => admin.disconnect())

    const state = { leaseKey: null, lease: null, held: () => {} }

    const { member, proxy, object, redis, keys, dormant } = await dormantMember(t, {
      // The instance which wakes is still in memory when the refusal comes
      idleTimeout: 2000,
      dormantTimeout: 60000,
      inspect: async (chunk, proxy) => {
        if (state.leaseKey === null || state.lease !== null || !chunk.toString('latin1').includes(state.leaseKey)) {
          return
        }

        state.lease = await admin.hgetall(state.leaseKey)
        await admin.del(state.leaseKey)
        proxy.paused = true
        state.held()
      }
    })

    await dormant()
    const fence = await redis.get(keys.fence)

    const held = new Promise(resolve => {
      state.held = resolve
    })

    state.leaseKey = keys.lease
    await held

    const woken = await getJSON(member, `/counter/${object}/increment`)
    strictEqual(woken.value, 2)

    await redis.hset(keys.lease, state.lease)
    await redis.pexpire(keys.lease, 60000)
    proxy.resume()

    // The instance is reset for its lease, which it releases: the next call is served by another one, under a new
    // lease
    ok(await waitFor(() => member.logs.some(({ line }) => line.includes('Resetting a Durable Object') && line.includes('lease_lost'))), 'The instance which woke was not stopped')
    const next = await getJSON(member, `/counter/${object}/increment`)
    strictEqual(next.value, 3)
    notStrictEqual(next.activation, woken.activation)
    strictEqual(Number(await redis.get(keys.fence)), Number(fence) + 1)
  })

  test(`the refusal of a renewal which was sent for an object in memory stops its lease from being kept once the object is dormant (${backend.name})`, { skip }, async t => {
    // The other order: the renewal is sent while the object has an event in flight, and Valkey, which lost its lease
    // right before, refuses it. The event ends as soon as the renewal is sent, and the answer is held until the
    // object is evicted, and dormant, which is less than the member waits for an answer of Valkey: the record which
    // keeps the lease gets it, and the next call is not served under that lease. Valkey has the lease again by
    // then, so no later renewal is refused.
    const admin = new Redis(clusterValkeyUrl)
    t.after(() => admin.disconnect())

    const state = { leaseKey: null, lease: null, held: () => {} }

    const { member, proxy, object, redis, keys } = await dormantMember(t, {
      idleTimeout: 20,
      dormantTimeout: 60000,
      inspect: async (chunk, proxy) => {
        if (state.leaseKey === null || state.lease !== null || !chunk.toString('latin1').includes(state.leaseKey)) {
          return
        }

        state.lease = await admin.hgetall(state.leaseKey)
        await admin.del(state.leaseKey)
        proxy.paused = true
        state.held()
      }
    })

    // The objects of the member as its threads have them, which asks Valkey nothing
    const here = async () => (await sendCommand(member, 'objects', 'plt:lavoratore:objects', { className: 'Counter' })).objects[0] ?? null
    const fence = Number(await redis.get(keys.fence))

    const held = new Promise(resolve => {
      state.held = resolve
    })

    // An event in flight until the renewal is sent
    const gated = getJSON(member, `/counter/${object}/gated`)
    ok(await waitFor(async () => (await here())?.inflight === 1), 'The event is not in flight')
    state.leaseKey = keys.lease
    await held
    deepStrictEqual(await getJSON(member, `/counter/${object}/open`), { opened: true })
    strictEqual((await gated).value, 2)

    ok(await waitFor(async () => (await here())?.state === 'dormant'), 'The object is not dormant')
    await redis.hset(keys.lease, state.lease)
    await redis.pexpire(keys.lease, 60000)
    proxy.resume()

    // The lease is not kept anymore: the object is on no thread, and its next call takes a new lease
    ok(await waitFor(async () => (await here()) === null), 'The lease which was refused is still kept')
    strictEqual((await getJSON(member, `/counter/${object}/increment`)).value, 3)
    strictEqual(Number(await redis.get(keys.fence)), fence + 1)
  })

  test(`a dormant object whose time is over is not called under the lease which was kept, released or not yet (${backend.name})`, { skip }, async t => {
    // The time is shorter than what the renewals take to release the lease, and the object is evicted between two
    // of the calls below
    const { member, object, redis, keys } = await dormantMember(t, { idleTimeout: 20, dormantTimeout: 1 })
    let last = await getJSON(member, `/counter/${object}/read`)
    let fence = Number(await redis.get(keys.fence))

    // Each activation has a lease of its own
    for (let wake = 0; wake < 5; wake++) {
      const woken = await waitFor(async () => {
        const answer = await getJSON(member, `/counter/${object}/read`)
        return answer.activation === last.activation ? null : answer
      })

      ok(woken, 'The object was not evicted')
      const now = Number(await redis.get(keys.fence))
      ok(now > fence, `The activation ${wake} went on under the lease of the one before`)
      last = woken
      fence = now
    }
  })

  test(`past the dormant objects a thread may keep, the lease of the one evicted first is released (${backend.name})`, { skip }, async t => {
    const { member, redis, keys, cluster, dormant } = await dormantMember(t, { dormantTimeout: 60000, maxDormantObjects: 1 })

    await dormant()

    // The limit is the one of a thread, and the member has two: other objects are called until one is evicted on the
    // thread of the first
    const released = await waitFor(async () => {
      strictEqual((await getJSON(member, `/counter/other-${randomUUID()}/increment`)).value, 1)
      return (await redis.exists(keys.lease)) === 0
    })

    ok(released, 'The lease was not released')

    // The others are dormant in its place, one for each thread at most
    ok(await waitFor(async () => {
      const leases = await redis.keys(`${cluster.keyPrefix}:objects:do:lease:*`)
      return leases.length >= 1 && leases.length <= 2 && !leases.includes(keys.lease)
    }), 'More objects are dormant than the threads may keep')
  })
}
