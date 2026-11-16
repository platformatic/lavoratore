import { createTarget } from '@platformatic/lavoratore-replication/lib/targets.js'
import { backends } from '@platformatic/lavoratore-replication/test/backends.js'
import { deepStrictEqual, match, ok, strictEqual } from 'node:assert'
import { randomUUID } from 'node:crypto'
import { join } from 'node:path'
import { test } from 'node:test'
import { identityKey } from '../lib/durable/catalog.js'
import { createApplicationKey, defaultSecret, idFromName, namespaceKeyId, objectKey as objectKeyOf } from '../lib/durable/ids.js'
import { ValkeyRegistry } from '../lib/durable/valkey.js'
import { call, createCluster, getJSON, runCommand, valkeyUrl, waitFor } from './cluster.js'
import { fixturesDir } from './helper.js'

const run = randomUUID().slice(0, 8)
const linuxOnly = process.platform !== 'linux' ? 'Linux only' : false
const backend = backends.find(backend => !backend.skip) ?? null
const skip = !valkeyUrl ? 'PLT_TESTS_VALKEY_URL is not set' : backend === null ? 'No replica backend is configured' : linuxOnly
const logger = { warn () {}, debug () {} }
const applyCommand = 'objects:durable-objects:apply'
const statusCommand = 'objects:durable-objects:status'
const fixture = 'durable-exports-replicated'
const key = createApplicationKey(defaultSecret('objects'), 'objects')

function counterKey (name) {
  return objectKeyOf('objects', namespaceKeyId('objects', 'Counter'), idFromName(key, name))
}

// The admission of a deployment identified by ICC, i.e. with PLT_DEPLOYMENT_ID
function admissionOf (document, deployment) {
  return document.deployments.find(entry => entry.id === identityKey(`id:${deployment}`))?.admission ?? null
}

async function setup (t, name) {
  process.env.PLT_TESTS_REPLICA_URL = await backend.isolate(t, backend.url, `icc-${name}-${run}`)
  process.env.PLT_TESTS_WRANGLER = 'wrangler-v1.jsonc'
  const cluster = await createCluster(t, fixture)
  const registry = new ValkeyRegistry({ url: valkeyUrl, keyPrefix: cluster.keyPrefix, application: 'objects', commandTimeout: 1000, logger })
  t.after(() => registry.close())
  const pipeline = { memberId: 'pipeline', port: 0, storage: join(fixturesDir, fixture) }

  // With a replica, the catalog lives there
  const target = createTarget(process.env.PLT_TESTS_REPLICA_URL)
  await target.init()
  t.after(() => target.close())
  const catalog = async () => (await target.loadCatalog('objects')).document

  return { cluster, registry, pipeline, catalog }
}

test('the approvals of ICC order the deployments: a promotion applies the classes of a staged deployment and admits it', { skip }, async t => {
  const { cluster, registry, pipeline, catalog } = await setup(t, 'promote')

  // The first member adopts the catalog, which no command touched: its deployment is not admitted, so it hosts nothing
  const a = await cluster.start({ ordering: 'icc', deployment: 'A' })
  strictEqual((await catalog()).ordering, 'icc')
  strictEqual((await call(a, '/COUNTER/x/increment')).statusCode, 503)

  // The approval of A applies its classes and admits it
  deepStrictEqual(await getJSON(a, '/_promote?generation=1'), { promoted: true, status: 'applied', generation: 1, admission: 1 })
  strictEqual((await getJSON(a, '/COUNTER/x/increment')).value, 1)
  const approved = await catalog()
  strictEqual(approved.approval, 1)
  strictEqual(admissionOf(approved, 'A'), 1)
  deepStrictEqual((await registry.getMember(a.memberId)).deployment, { id: identityKey('id:A'), admission: 1 })

  // A staged member of the deployment B, with the same classes: it is not admitted, so it hosts nothing, but reaches the
  // live classes of the same names through their owners, and new objects are placed on the promoted members
  const b = await cluster.start({ ordering: 'icc', promoted: false, deployment: 'B' })
  strictEqual((await registry.getMember(b.memberId)).promoted, false)
  strictEqual((await getJSON(b, '/COUNTER/x/read')).value, 1)
  strictEqual((await getJSON(b, '/COUNTER/y/increment')).value, 1)
  strictEqual((await registry.getDestination(counterKey('y'))).memberId, a.memberId)

  // A promotion without a generation is refused; the generation applied already does not admit B
  deepStrictEqual(await getJSON(b, '/_promote'), { promoted: false, status: 'generation-required', generation: null, admission: null })
  deepStrictEqual(await getJSON(b, '/_promote?generation=1'), { promoted: false, status: 'duplicate', generation: 1, admission: null })
  strictEqual((await registry.getMember(b.memberId)).promoted, false)

  // The approval of B admits it above A: it is promoted, and the new objects go to it
  deepStrictEqual(await getJSON(b, '/_promote?generation=2'), { promoted: true, status: 'applied', generation: 2, admission: 2 })
  ok(await waitFor(async () => (await registry.getMember(b.memberId)).promoted), 'b was not promoted')
  ok(await waitFor(async () => (await registry.getMember(b.memberId)).deployment?.admission === 2), 'b does not advertise its admission')
  strictEqual((await getJSON(a, '/COUNTER/z/increment')).value, 1)
  strictEqual((await registry.getDestination(counterKey('z'))).memberId, b.memberId)

  // Repeated and delayed promotions change nothing, and promote the admitted deployments only
  deepStrictEqual(await getJSON(b, '/_promote?generation=2'), { promoted: true, status: 'duplicate', generation: 2, admission: 2 })
  deepStrictEqual(await getJSON(a, '/_promote?generation=1'), { promoted: true, status: 'superseded', generation: 1, admission: 1 })
  strictEqual((await catalog()).approval, 2)

  // The command needs an approval from now on, and follows the same gate
  let result = await runCommand(t, pipeline, cluster, applyCommand, [], { fixture, env: { PLT_DEPLOYMENT_ID: 'B' } })
  match(result.failures[0], /ordered by the approvals of ICC/)
  result = await runCommand(t, pipeline, cluster, applyCommand, ['--approval', 'two'], { fixture, env: { PLT_DEPLOYMENT_ID: 'B' } })
  match(result.failures[0], /positive integer/)
  result = await runCommand(t, pipeline, cluster, applyCommand, ['--approval', '2'], { fixture, env: { PLT_DEPLOYMENT_ID: 'B' } })
  deepStrictEqual(result.failures, [])
  match(result.messages[0], /applied .* already: nothing changed/)
  result = await runCommand(t, pipeline, cluster, applyCommand, ['--approval', '1'], { fixture, env: { PLT_DEPLOYMENT_ID: 'A' } })
  match(result.failures[0], /superseded.*applied the approval 2 already/)

  // A rollback to A, approved again: admitted above B, so the new objects go to it
  result = await runCommand(t, pipeline, cluster, applyCommand, ['--approval', '3'], { fixture, env: { PLT_DEPLOYMENT_ID: 'A' } })
  deepStrictEqual(result.failures, [])
  match(result.messages.at(-1), /^Applied the Durable Object classes/)
  const rolledBack = await catalog()
  strictEqual(rolledBack.approval, 3)
  strictEqual(admissionOf(rolledBack, 'A'), 3)
  strictEqual(admissionOf(rolledBack, 'B'), 2)
  ok(await waitFor(async () => (await registry.getMember(a.memberId)).deployment?.admission === 3), 'a does not advertise its new admission')
  strictEqual((await getJSON(b, '/COUNTER/w/increment')).value, 1)
  strictEqual((await registry.getDestination(counterKey('w'))).memberId, a.memberId)

  result = await runCommand(t, pipeline, cluster, statusCommand, [], { fixture })
  match(result.messages[0], /ordered by the approvals of ICC, last approval 3:$/)
})

test('a promotion of ICC is refused by a catalog ordered by the command', { skip }, async t => {
  const { cluster, registry, pipeline, catalog } = await setup(t, 'unadopted')
  deepStrictEqual((await runCommand(t, pipeline, cluster, applyCommand, [], { fixture })).failures, [])
  const a = await cluster.start({ promoted: false })

  deepStrictEqual(await getJSON(a, '/_promote?generation=1'), { promoted: false, status: 'unadopted', generation: 1, admission: null })
  strictEqual((await registry.getMember(a.memberId)).promoted, false)
  strictEqual((await catalog()).ordering, 'command')

  // Without ICC, the message promotes the member and nothing else
  deepStrictEqual(await getJSON(a, '/_promote'), { promoted: true, status: 'promoted', generation: null, admission: null })
  ok(await waitFor(async () => (await registry.getMember(a.memberId)).promoted), 'a was not promoted')

  const result = await runCommand(t, pipeline, cluster, applyCommand, ['--approval', '1'], { fixture })
  match(result.failures[0], /ordered by the command, not by the approvals of ICC/)
})
