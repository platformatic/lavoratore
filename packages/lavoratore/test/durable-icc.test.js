import { createTarget } from '@platformatic/lavoratore-replication/lib/targets.js'
import { backends } from '@platformatic/lavoratore-replication/test/backends.js'
import { deepStrictEqual, match, ok, strictEqual } from 'node:assert'
import { randomUUID } from 'node:crypto'
import { join } from 'node:path'
import { test } from 'node:test'
import { setTimeout as sleep } from 'node:timers/promises'
import { catalogKeyId, identityKey } from '../lib/durable/catalog.js'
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

  // No command touched the catalog: the deployment of the first member is not admitted, so it hosts nothing
  const a = await cluster.start({ deployment: 'A' })
  strictEqual((await call(a, '/COUNTER/x/increment')).statusCode, 503)

  // The approval of A adopts the catalog, applies its classes and admits it
  deepStrictEqual(await getJSON(a, '/_promote?generation=1'), { promoted: true, status: 'applied', generation: 1, admission: 1 })
  strictEqual((await getJSON(a, '/COUNTER/x/increment')).value, 1)
  const approved = await catalog()
  strictEqual(approved.ordering, 'icc')
  strictEqual(approved.approval, 1)
  strictEqual(admissionOf(approved, 'A'), 1)
  deepStrictEqual((await registry.getMember(a.memberId)).deployment, { id: identityKey('id:A'), admission: 1 })

  // A staged member of the deployment B, with the same classes: it is not admitted, so it hosts nothing, but reaches the
  // live classes of the same names through their owners, and new objects are placed on the promoted members
  const b = await cluster.start({ promoted: false, deployment: 'B' })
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

  // A retires. Its drain belongs to the approval of B: one sent before B applied waits, one delayed past a newer
  // approval is superseded, and neither marks the member as draining
  deepStrictEqual(await getJSON(a, '/_drain?generation=3'), { status: 'waiting', generation: 3, approval: 2 })
  deepStrictEqual(await getJSON(a, '/_drain?generation=1&wait=false'), { status: 'superseded', generation: 1, approval: 2 })
  strictEqual((await registry.getMember(a.memberId)).draining, false)

  // Drained, its objects move to B and it receives none; a poll gets the result of the drain from any thread
  strictEqual((await getJSON(a, '/_drain?generation=2')).status, 'drained')
  strictEqual((await getJSON(a, '/_drain?generation=2&wait=false')).status, 'drained')
  strictEqual((await getJSON(a, '/_drain?generation=2&wait=false')).status, 'drained')
  strictEqual((await registry.getMember(a.memberId)).draining, true)
  strictEqual((await registry.getDestination(counterKey('x'))).memberId, b.memberId)

  // A promotion of A delayed past the approval of B is superseded: A keeps retiring
  deepStrictEqual(await getJSON(a, '/_promote?generation=1'), { promoted: true, status: 'superseded', generation: 1, admission: 1 })
  await sleep(4000)
  strictEqual((await registry.getMember(a.memberId)).draining, true)

  // A rollback to A, approved again: admitted above B, and the member resumes, so the new objects go to it
  deepStrictEqual(await getJSON(a, '/_promote?generation=3'), { promoted: true, status: 'applied', generation: 3, admission: 3 })
  ok(await waitFor(async () => (await registry.getMember(a.memberId)).draining === false), 'a is still draining')
  const rolledBack = await catalog()
  strictEqual(rolledBack.approval, 3)
  strictEqual(admissionOf(rolledBack, 'A'), 3)
  strictEqual(admissionOf(rolledBack, 'B'), 2)
  ok(await waitFor(async () => (await registry.getMember(a.memberId)).deployment?.admission === 3), 'a does not advertise its new admission')
  // Every thread of a resumed: the flag is not written again by the heartbeats (every 3.3 seconds in the fixture), nor
  // by the drain of its retirement arriving late
  deepStrictEqual(await getJSON(a, '/_drain?generation=2&wait=false'), { status: 'superseded', generation: 2, approval: 3 })
  await sleep(4000)
  strictEqual((await registry.getMember(a.memberId)).draining, false)
  strictEqual((await getJSON(b, '/COUNTER/w/increment')).value, 1)
  strictEqual((await registry.getDestination(counterKey('w'))).memberId, a.memberId)

  // The command follows the same gate, and the status inspects the catalog without an approval
  result = await runCommand(t, pipeline, cluster, applyCommand, ['--approval', '3'], { fixture, env: { PLT_DEPLOYMENT_ID: 'A' } })
  deepStrictEqual(result.failures, [])
  match(result.messages[0], /applied .* already: nothing changed/)
  result = await runCommand(t, pipeline, cluster, statusCommand, [], { fixture })
  deepStrictEqual(result.warnings.filter(message => message.includes('invalid')), [])
  match(result.messages[0], /ordered by the approvals of ICC, last approval 3:$/)
})

test('a staged member follows the classes deleted and created again by the newer deployments', { skip }, async t => {
  const { cluster, registry } = await setup(t, 'recreate')
  const a = await cluster.start({ deployment: 'A' })
  deepStrictEqual((await getJSON(a, '/_promote?generation=1')).status, 'applied')
  const b = await cluster.start({ promoted: false, deployment: 'B' })
  strictEqual((await getJSON(b, '/COUNTER/x/increment')).value, 1)
  strictEqual((await getJSON(b, '/ROOM/lobby/increment')).value, 1)

  // C renames ChatRoom to Room and deletes Counter; D creates Counter again. The staged member, whose classes wait
  // for its approval, reaches the live ones of their names: ChatRoom through its new name, Counter in its new generation
  process.env.PLT_TESTS_WRANGLER = 'wrangler-v2.jsonc'
  const c = await cluster.start({ deployment: 'C' })
  deepStrictEqual((await getJSON(c, '/_promote?generation=2')).status, 'applied')
  ok(await waitFor(async () => (await call(b, '/ROOM/lobby/read')).statusCode === 200), 'The staged member does not reach the renamed class')
  strictEqual((await getJSON(b, '/ROOM/lobby/read')).value, 1)

  process.env.PLT_TESTS_WRANGLER = 'wrangler-v4.jsonc'
  const d = await cluster.start({ deployment: 'D' })
  deepStrictEqual((await getJSON(d, '/_promote?generation=3')).status, 'applied')
  process.env.PLT_TESTS_WRANGLER = 'wrangler-v1.jsonc'

  ok(await waitFor(async () => (await call(b, '/COUNTER/z/increment')).statusCode === 200), 'The staged member does not reach the class created again')
  const recreated = objectKeyOf('objects', catalogKeyId('objects', 'Counter', 2), idFromName(key, 'z'))
  strictEqual((await registry.getDestination(recreated)).memberId, d.memberId)
  strictEqual((await getJSON(b, '/COUNTER/z/read')).value, 1)
})

test('once adopted by ICC, a deployment using migrations waits for its approval too', { skip }, async t => {
  process.env.PLT_TESTS_REPLICA_URL = await backend.isolate(t, backend.url, `icc-migrations-${run}`)
  const cluster = await createCluster(t, 'durable-replicated')
  const registry = new ValkeyRegistry({ url: valkeyUrl, keyPrefix: cluster.keyPrefix, application: 'objects', commandTimeout: 1000, logger })
  t.after(() => registry.close())

  // Before any approval, migrations order themselves: the first member runs its own and hosts its classes
  const a = await cluster.start({ deployment: 'A' })
  strictEqual((await registry.getMember(a.memberId)).namespaces.length, 2)
  strictEqual((await getJSON(a, '/counter/x/increment')).value, 1)

  // A staged member applies nothing even now, before the catalog is adopted, and hosts its classes once promoted
  const s = await cluster.start({ promoted: false, deployment: 'S' })
  deepStrictEqual((await registry.getMember(s.memberId)).namespaces, [])
  strictEqual((await getJSON(s, '/counter/x/read')).value, 1)
  deepStrictEqual((await getJSON(s, '/promote')).status, 'promoted')
  ok(await waitFor(async () => (await registry.getMember(s.memberId)).namespaces?.length === 2), 's does not host its classes')
  deepStrictEqual((await getJSON(a, '/promote?generation=1')).status, 'applied')

  // A staged member of the same migrations, after the adoption, hosts nothing until approved, and reaches the live
  // classes through their owner meanwhile
  const b = await cluster.start({ promoted: false, deployment: 'B' })
  deepStrictEqual((await registry.getMember(b.memberId)).namespaces, [])
  strictEqual((await getJSON(b, '/counter/x/read')).value, 1)
  deepStrictEqual((await getJSON(b, '/promote?generation=2')).status, 'applied')
  ok(await waitFor(async () => (await registry.getMember(b.memberId)).namespaces?.length === 2), 'b does not host its classes')
})

test('the first approval adopts a catalog ordered by the command, which refuses the command without one from then on', { skip }, async t => {
  const { cluster, registry, pipeline, catalog } = await setup(t, 'adopt')
  deepStrictEqual((await runCommand(t, pipeline, cluster, applyCommand, [], { fixture })).failures, [])
  const a = await cluster.start({ promoted: false, deployment: 'A' })
  strictEqual((await catalog()).ordering, 'command')

  // Without ICC, the message promotes the member and nothing else
  deepStrictEqual(await getJSON(a, '/_promote'), { promoted: true, status: 'promoted', generation: null, admission: null })
  ok(await waitFor(async () => (await registry.getMember(a.memberId)).promoted), 'a was not promoted')

  // The first approval adopts the catalog: the command admitted the declaration before, A is admitted above it
  deepStrictEqual(await getJSON(a, '/_promote?generation=1'), { promoted: true, status: 'applied', generation: 1, admission: 2 })
  strictEqual((await catalog()).ordering, 'icc')
  deepStrictEqual(await getJSON(a, '/_promote'), { promoted: false, status: 'generation-required', generation: null, admission: null })
  match((await runCommand(t, pipeline, cluster, applyCommand, [], { fixture })).failures[0], /ordered by the approvals of ICC/)

  // The command with an approval adopts a catalog too
  const { cluster: other, pipeline: pipe, catalog: otherCatalog } = await setup(t, 'adopt-command')
  const applied = await runCommand(t, pipe, other, applyCommand, ['--approval', '1'], { fixture, env: { PLT_DEPLOYMENT_ID: 'A' } })
  deepStrictEqual(applied.failures, [])
  strictEqual((await otherCatalog()).ordering, 'icc')
  strictEqual((await otherCatalog()).approval, 1)
})
