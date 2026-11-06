import { deepStrictEqual, rejects, strictEqual } from 'node:assert'
import { randomUUID } from 'node:crypto'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { test } from 'node:test'
import { Replicator } from '../index.js'
import { createTarget } from '../lib/targets.js'
import { backends } from './backends.js'

const run = randomUUID().slice(0, 8)

async function isolatedTarget (t, backend, id) {
  const url = await backend.isolate(t, backend.url, `${id}-${run}`)
  const target = createTarget(url)
  t.after(() => target.close())
  await target.init()
  return { target, url }
}

for (const backend of backends) {
  const { name, skip } = backend

  test(`Watt instances starting together create the tables once (${name})`, { skip }, async t => {
    const url = await backend.isolate(t, backend.url, `init-${run}`)
    const targets = Array.from({ length: 6 }, () => createTarget(url))
    t.after(() => Promise.all(targets.map(target => target.close())))

    await Promise.all(targets.map(target => target.init()))
  })

  test(`the catalog is written with compare-and-swap (${name})`, { skip }, async t => {
    const { target } = await isolatedTarget(t, backend, 'catalog')
    const document = revision => ({ version: 1, revision, namespaces: [] })

    const empty = await target.loadCatalog('app')
    strictEqual(empty.document, null)
    strictEqual(empty.version, null)

    // Only one of two first writers wins
    strictEqual(await target.commitCatalog('app', document(1), null), true)
    strictEqual(await target.commitCatalog('app', document(1), null), false)

    const first = await target.loadCatalog('app')
    strictEqual(first.document.revision, 1)

    // A writer which loaded an older version loses
    strictEqual(await target.commitCatalog('app', document(2), first.version), true)
    strictEqual(await target.commitCatalog('app', document(3), first.version), false)

    const second = await target.loadCatalog('app')
    strictEqual(second.document.revision, 2)

    // Applications have their own catalogs
    strictEqual((await target.loadCatalog('other')).document, null)
  })

  test(`activations are refused in the namespaces deleted through the catalog only (${name})`, { skip }, async t => {
    const { target, url } = await isolatedTarget(t, backend, 'deleted')

    await target.deleteNamespace('app/ns1/', 'catalog:ns1')
    await target.deleteNamespace('app/ns2/', 'v2')

    strictEqual(await target.isNamespaceDeleted('app/ns1/'), true)
    strictEqual(await target.isNamespaceDeleted('app/ns2/'), false)
    strictEqual(await target.isNamespaceDeleted('app/ns3/'), false)

    const folder = await mkdtemp(join(tmpdir(), 'lavoratore-replication-'))
    const replicator = new Replicator({})
    t.after(async () => {
      await replicator.close()
      await rm(folder, { recursive: true, force: true })
    })

    await rejects(replicator.activate({ path: join(folder, 'a.sqlite'), url, prefix: 'app/ns1/a', token: '1' }), { code: 'PLT_LAVORATORE_NAMESPACE_DELETED' })

    // A migration can create a deleted class again, in the same namespace
    const { restored } = await replicator.activate({ path: join(folder, 'b.sqlite'), url, prefix: 'app/ns2/b', token: '1' })
    strictEqual(restored, false)
  })
}

// The files of every level of a replica: none must survive the deletion of its namespace
async function allFiles (replica, prefix) {
  const files = []

  for (const level of [0, 1, 2, 9]) {
    files.push(...(await replica.files(prefix, level)))
  }

  return files
}

function openDatabase (t, folder, name) {
  const path = join(folder, `${name}.sqlite`)
  const db = new DatabaseSync(path)
  db.exec('PRAGMA journal_mode = WAL; PRAGMA wal_autocheckpoint = 0; CREATE TABLE IF NOT EXISTS t (id INTEGER PRIMARY KEY)')
  t.after(() => db.isOpen && db.close())
  return { path, db }
}

async function raceSetup (t, backend, id, createTestTarget) {
  const url = await backend.isolate(t, backend.url, `${id}-${run}`)
  const target = createTestTarget ? createTestTarget(url) : null
  const folder = await mkdtemp(join(tmpdir(), 'lavoratore-replication-'))
  const replicator = new Replicator(createTestTarget ? { createTarget: () => target } : {})
  const deleter = createTarget(url)

  t.after(async () => {
    await replicator.close()
    await deleter.close()
    await rm(folder, { recursive: true, force: true })
  })

  await deleter.init()
  return { url, folder, replicator, deleter, replica: await backend.connect(t, url) }
}

for (const backend of backends) {
  const { name, skip } = backend

  test(`an owner active before the deletion of its namespace cannot upload afterwards (${name})`, { skip }, async t => {
    const { url, folder, replicator, deleter, replica } = await raceSetup(t, backend, 'owner')
    const { path, db } = openDatabase(t, folder, 'a')

    await replicator.activate({ path, url, prefix: 'app/nsA/a', token: '1' })
    db.exec('INSERT INTO t VALUES (1)')
    await replicator.sync({ path })

    await deleter.deleteNamespace('app/nsA/', 'catalog:nsA')
    deepStrictEqual(await allFiles(replica, 'app/nsA/a'), [])

    // The owner has not learned about the deletion yet, and keeps writing
    db.exec('INSERT INTO t VALUES (2)')
    await rejects(replicator.sync({ path }), { code: 'ERR_GENERATION_SUPERSEDED' })
    deepStrictEqual(await allFiles(replica, 'app/nsA/a'), [])

    // Neither it nor anyone else can activate the object again
    await rejects(replicator.activate({ path, url, prefix: 'app/nsA/a', token: '2' }))
    await rejects(replicator.activate({ path: join(folder, 'b.sqlite'), url, prefix: 'app/nsA/b', token: '1' }), { code: 'PLT_LAVORATORE_NAMESPACE_DELETED' })
  })

  test(`an activation paused between its registration and its check stops when the namespace is deleted meanwhile (${name})`, { skip }, async t => {
    let registered
    let resume
    const paused = new Promise(resolve => { registered = resolve })
    const gate = new Promise(resolve => { resume = resolve })

    // The activation pauses right after registering its generation
    const createPausingTarget = url => {
      const target = createTarget(url)
      const createClient = target.createClient.bind(target)

      target.createClient = prefix => {
        const client = createClient(prefix)
        const registerGeneration = client.registerGeneration.bind(client)

        client.registerGeneration = async generation => {
          await registerGeneration(generation)
          registered()
          await gate
        }

        return client
      }

      return target
    }

    const { url, folder, replicator, deleter, replica } = await raceSetup(t, backend, 'paused', createPausingTarget)
    const { path, db } = openDatabase(t, folder, 'a')
    db.exec('INSERT INTO t VALUES (1)')

    const activation = replicator.activate({ path, url, prefix: 'app/nsB/a', token: '1' })
    activation.catch(() => {})
    await paused

    // The deletion completes while the activation is paused
    await deleter.deleteNamespace('app/nsB/', 'catalog:nsB')
    resume()

    await rejects(activation, { code: 'PLT_LAVORATORE_NAMESPACE_DELETED' })
    await rejects(replicator.sync({ path }))
    deepStrictEqual(await allFiles(replica, 'app/nsB/a'), [])
  })
}
