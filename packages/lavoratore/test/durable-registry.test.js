import { deepStrictEqual, notStrictEqual, ok, strictEqual, throws } from 'node:assert'
import { existsSync } from 'node:fs'
import { mkdir, mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'
import { test } from 'node:test'
import { setTimeout as sleep } from 'node:timers/promises'
import { defaultMemberHost, kDeploymentContextVariable, readDeploymentContext, resolveDurableObjectsConfig, resolveMigrations, resolveStaged } from '../lib/durable/config.js'
import { applyMigrations } from '../lib/durable/host.js'
import { createApplicationKey, defaultSecret, idFromName, isValidId, newUniqueId } from '../lib/durable/ids.js'
import { LocalRegistry } from '../lib/durable/registry.js'

async function createRegistry (t, dir) {
  dir ??= await mkdtemp(join(tmpdir(), 'lavoratore-registry-'))
  const registry = new LocalRegistry(join(dir, 'registry.db'))

  t.after(async () => {
    registry.close()
    await rm(dir, { recursive: true, force: true, maxRetries: 10 })
  })

  return registry
}

test('IDs are derived from names, random or validated', () => {
  const key = createApplicationKey(defaultSecret('app'), 'app')
  const other = createApplicationKey(defaultSecret('other'), 'other')

  const id = idFromName(key, 'room')
  strictEqual(id, idFromName(key, 'room'))
  notStrictEqual(id, idFromName(other, 'room'))
  ok(isValidId(key, id))
  ok(!isValidId(other, id))

  const unique = newUniqueId(key)
  notStrictEqual(unique, newUniqueId(key))
  ok(isValidId(key, unique))

  // The top bit tells unique IDs from name derived IDs
  ok(parseInt(id.slice(0, 2), 16) < 0x80)
  ok(parseInt(unique.slice(0, 2), 16) >= 0x80)

  ok(!isValidId(key, 'not an id'))
  ok(!isValidId(key, id.slice(0, 62) + (id.endsWith('0') ? '1' : '0')))

  // A custom secret changes all IDs
  notStrictEqual(idFromName(createApplicationKey('secret', 'app'), 'room'), id)
})

test('migrations are replayed to find the hosted classes', () => {
  const { classes, steps } = resolveMigrations('app', [
    { tag: 'v1', new_sqlite_classes: ['Chat', 'Counter'], new_classes: ['Legacy'] },
    { tag: 'v2', renamed_classes: [{ from: 'Chat', to: 'Room' }] },
    { tag: 'v3', renamed_classes: [{ from: 'Room', to: 'Lobby' }], deleted_classes: ['Counter'] }
  ])

  deepStrictEqual([...classes.keys()], ['Legacy', 'Lobby'])

  const lobby = classes.get('Lobby')
  strictEqual(lobby.originalName, 'Chat')
  deepStrictEqual(lobby.aliases, ['Chat', 'Room'])
  strictEqual(lobby.sql, true)
  strictEqual(classes.get('Legacy').sql, false)

  deepStrictEqual(
    steps.map(({ tag, deleted }) => ({ tag, deleted: deleted.map(record => record.className) })),
    [
      { tag: 'v1', deleted: [] },
      { tag: 'v2', deleted: [] },
      { tag: 'v3', deleted: ['Counter'] }
    ]
  )

  throws(() => resolveMigrations('app', [{ tag: 'v1', renamed_classes: [{ from: 'A', to: 'B' }] }]), /no migration created it/)
  throws(() => resolveMigrations('app', [{ tag: 'v1', deleted_classes: ['A'] }]), /no migration created it/)
  throws(() => resolveMigrations('app', [{ tag: 'v1', new_sqlite_classes: ['A', 'A'] }]), /more than once/)
  throws(() => resolveMigrations('app', [{ tag: 'v1', transferred_classes: [{ from: 'A' }] }]), /not supported/)
})

test('replicas are stored in Postgres or S3', () => {
  const replica = url =>
    resolveDurableObjectsConfig({ application: 'app', root: '/root', wrangler: {}, options: { storage: { path: 'data', replica: url } } }).replication

  deepStrictEqual(replica('postgres://user:pass@host/db'), { url: 'postgres://user:pass@host/db', application: 'lavoratore-replication', followers: null })
  deepStrictEqual(replica('s3://bucket/prefix?region=eu-west-1'), { url: 's3://bucket/prefix?region=eu-west-1', application: 'lavoratore-replication', followers: null })

  throws(() => replica('s3://key:secret@bucket/prefix'), /cannot contain credentials/)
  throws(() => replica('s3:///prefix'), /must contain the bucket/)
  throws(() => replica('file:///tmp/replica'), /must be a Postgres or S3 URL/)
  throws(() => replica('not a url'), /must be a Postgres URL or an s3:\/\/bucket\/prefix URL/)

  // The replication application must be in the Watt instance, when its applications are known
  const withApplications = (applications, replication) =>
    resolveDurableObjectsConfig({ application: 'app', applications, root: '/root', wrangler: {}, options: { storage: { path: 'data', replica: 'postgres://host/db', replication } } }).replication

  deepStrictEqual(withApplications(['app', 'lavoratore-replication']).application, 'lavoratore-replication')
  deepStrictEqual(withApplications(['app', 'replicas'], 'replicas').application, 'replicas')
  throws(() => withApplications(['app']), /needs the application "lavoratore-replication" running @platformatic\/lavoratore-replication, but the Watt instance has no such application/)
  throws(() => withApplications(['app', 'lavoratore-replication'], 'replicas'), /needs the application "replicas"/)
})

test('SQLite synchronous mode defaults to NORMAL with a replica and FULL without one', () => {
  const synchronous = storage => resolveDurableObjectsConfig({ application: 'app', root: '/root', wrangler: {}, options: { storage } }).storageSynchronous
  const replica = 'postgres://host/db'

  strictEqual(synchronous(), 'FULL')
  strictEqual(synchronous({ replica }), 'NORMAL')
  strictEqual(synchronous({ replica, synchronous: 'FULL' }), 'FULL')
  throws(() => synchronous({ synchronous: 'NORMAL' }), /requires the "storage.replica" option/)
})

test('the configuration merges Wrangler and the application configuration', () => {
  const config = resolveDurableObjectsConfig({
    application: 'app',
    root: '/root',
    wrangler: {
      durable_objects: {
        bindings: [
          { name: 'ROOMS', class_name: 'Room' },
          { name: 'REMOTE', class_name: 'Counter', script_name: 'counters' }
        ]
      },
      migrations: [{ tag: 'v1', new_sqlite_classes: ['Room'] }]
    },
    options: {
      bindings: { OTHER: 'Room', FAR: { className: 'Thing', application: 'far' } },
      storage: { path: 'data' }
    }
  })

  deepStrictEqual(config.bindings, {
    ROOMS: { className: 'Room', application: 'app' },
    REMOTE: { className: 'Counter', application: 'counters' },
    OTHER: { className: 'Room', application: 'app' },
    FAR: { className: 'Thing', application: 'far' }
  })
  strictEqual(config.storagePath, resolve('/root', 'data'))
  strictEqual(config.idleTimeout, 70000)
  strictEqual(config.leaseTtl, 10000)
  ok(config.aliases.has('Room'))
  deepStrictEqual(config.getApplicationKey('app'), createApplicationKey(defaultSecret('app'), 'app'))

  // Bindings to local classes require a migration
  throws(
    () =>
      resolveDurableObjectsConfig({ application: 'app', root: '/root', wrangler: {}, options: { bindings: { ROOMS: 'Room' } } }),
    /which no migration created/
  )
})

test('the coordinator placement uses lavoratore-caposquadra when the Watt instance has it', () => {
  const placement = (applications, caposquadra) =>
    resolveDurableObjectsConfig({
      application: 'app',
      applications,
      root: '/root',
      wrangler: {},
      options: { placement: { type: 'coordinator', redis: 'redis://localhost', caposquadra } }
    }).placement.caposquadra

  strictEqual(placement(['app', 'lavoratore-caposquadra']), 'lavoratore-caposquadra')
  strictEqual(placement(['app', 'squad'], 'squad'), 'squad')

  // Without it, the threads of the application refresh the record and deliver the alarms, as in phase 2
  strictEqual(placement(['app']), null)
  strictEqual(placement(undefined), null)

  // An application set explicitly must exist
  throws(() => placement(['app'], 'squad'), /has no such application/)
})

test('members are reached at the first external IPv4 address by default', () => {
  const lo = { family: 'IPv4', internal: true, address: '127.0.0.1' }
  const v6 = { family: 'IPv6', internal: false, address: 'fd00::5' }
  const pod = { family: 'IPv4', internal: false, address: '10.42.0.7' }

  strictEqual(defaultMemberHost({ lo: [lo], eth0: [v6, pod] }, 'objects-0'), '10.42.0.7')

  // Without an external IPv4 address, the hostname, i.e. the DNS name of a StatefulSet pod
  strictEqual(defaultMemberHost({ lo: [lo], eth0: [v6] }, 'objects-0'), 'objects-0')
  strictEqual(defaultMemberHost({}, 'objects-0'), 'objects-0')

  // placement.address wins, and HTTP URLs are converted
  const address = (placement) => resolveDurableObjectsConfig({
    application: 'app',
    root: '/root',
    wrangler: {},
    options: { placement: { type: 'coordinator', redis: 'redis://localhost', ...placement } }
  }).placement.address

  strictEqual(address({ address: 'http://objects-0.objects:3043' }), 'ws://objects-0.objects:3043')
  strictEqual(address({ listen: { port: 4000 } }), `ws://${defaultMemberHost()}:4000`)
})

test('leases are exclusive and fenced', async t => {
  const registry = await createRegistry(t)

  deepStrictEqual(registry.acquireLease('object', 'a', 1000), { token: 1 })

  // The same owner gets the same token, others are rejected
  deepStrictEqual(registry.acquireLease('object', 'a', 1000), { token: 1 })
  const rejected = registry.acquireLease('object', 'b', 1000)
  strictEqual(rejected.owner, 'a')
  ok(rejected.expiresAt > Date.now())

  // Released leases get a new token
  registry.releaseLease('object', 'b')
  strictEqual(registry.acquireLease('object', 'b', 1000).owner, 'a')
  registry.releaseLease('object', 'a')
  deepStrictEqual(registry.acquireLease('object', 'b', 50), { token: 2 })

  // Expired leases can be taken over
  await sleep(100)
  deepStrictEqual(registry.acquireLease('object', 'a', 1000), { token: 3 })

  // Renewals report the leases the owner still holds
  registry.acquireLease('other', 'a', 1000)
  deepStrictEqual(registry.renewLeases('a', 1000), { renewed: new Set(['object', 'other']), moved: new Set() })
  deepStrictEqual(registry.renewLeases('b', 1000), { renewed: new Set(), moved: new Set() })

  // The fencing token can be moved past a token found in a database, by the owner only
  strictEqual(registry.raiseFence('object', 'b', 10), null)
  strictEqual(registry.raiseFence('object', 'a', 10), 10)
  strictEqual(registry.raiseFence('object', 'a', 5), 11)
  registry.releaseLease('object', 'a')
  deepStrictEqual(registry.acquireLease('object', 'b', 1000), { token: 12 })
})

test('alarms are claimed once and retried', async t => {
  const registry = await createRegistry(t)
  const now = Date.now()
  // The alarms are set by the owners of the objects, which hold their leases
  const lease = objectKey => ({ owner: 'owner', token: registry.acquireLease(objectKey, 'owner', 60000).token })
  const alarm = { objectKey: 'app/ns/1', application: 'app', namespace: 'Counter', id: '1', ...lease('app/ns/1') }

  strictEqual(registry.setAlarm(alarm, now - 10), true)
  strictEqual(registry.setAlarm({ ...alarm, objectKey: 'app/ns/2', id: '2', ...lease('app/ns/2') }, now + 60000), true)
  strictEqual(registry.setAlarm({ ...alarm, objectKey: 'other/ns/1', application: 'other', ...lease('other/ns/1') }, now - 10), true)

  // Only the owner holding the lease, with its token, changes the index
  strictEqual(registry.setAlarm({ ...alarm, owner: 'former' }, now), false)
  strictEqual(registry.setAlarm({ ...alarm, token: alarm.token + 1 }, now), false)
  strictEqual(registry.deleteAlarm('app/ns/1', { owner: 'former', token: alarm.token }), false)
  strictEqual(registry.getAlarm('app/ns/1').time, now - 10)

  deepStrictEqual(registry.claimDueAlarms('app', 1000), [
    { objectKey: 'app/ns/1', namespace: 'Counter', id: '1', time: now - 10, retry: 0 }
  ])

  // Claimed alarms are not delivered again until the claim expires
  deepStrictEqual(registry.claimDueAlarms('app', 1000), [])
  ok(registry.nextAlarmTime('app') > now)

  // Retries keep the scheduled time and move the next attempt
  registry.retryAlarm('app/ns/1', now - 5, 1)
  deepStrictEqual(registry.claimDueAlarms('app', 1000), [
    { objectKey: 'app/ns/1', namespace: 'Counter', id: '1', time: now - 10, retry: 1 }
  ])

  // Setting the alarm again resets retries and claims
  registry.setAlarm(alarm, now - 1)
  deepStrictEqual(registry.claimDueAlarms('app', 1000)[0].retry, 0)

  strictEqual(registry.deleteAlarm('app/ns/1', { owner: alarm.owner, token: alarm.token }), true)
  strictEqual(registry.getAlarm('app/ns/1'), undefined)

  registry.deleteNamespaceAlarms('app', 'Counter')
  strictEqual(registry.nextAlarmTime('app'), null)
  strictEqual(registry.claimDueAlarms('other', 1000).length, 1)
})

test('migration tags are tracked per application', async t => {
  const registry = await createRegistry(t)

  strictEqual(registry.applyMigrations('app', current => (current === null ? 'v1' : 'wrong')), 'v1')
  strictEqual(registry.applyMigrations('app', current => current), 'v1')
  strictEqual(registry.applyMigrations('app', current => (current === 'v1' ? 'v2' : 'wrong')), 'v2')
  strictEqual(registry.applyMigrations('other', current => current ?? 'v9'), 'v9')

  // Errors roll back
  throws(() => registry.applyMigrations('app', () => {
    throw new Error('failure')
  }), /failure/)
  strictEqual(registry.applyMigrations('app', current => current), 'v2')
})

test('deleted classes lose their data once', async t => {
  const storagePath = await mkdtemp(join(tmpdir(), 'lavoratore-migrations-'))
  const registry = await createRegistry(t, storagePath)
  const warnings = []
  const logger = { warn: message => warnings.push(message) }

  const v1 = [{ tag: 'v1', new_sqlite_classes: ['Counter', 'Room'] }]
  const config = migrations => resolveDurableObjectsConfig({ application: 'app', root: storagePath, wrangler: { migrations }, options: { storage: { path: '.' } } })

  const initial = config(v1)
  strictEqual(applyMigrations(registry, initial, logger), 'v1')

  const counterData = join(storagePath, 'app', initial.classes.get('Counter').keyId)
  const roomData = join(storagePath, 'app', initial.classes.get('Room').keyId)
  await mkdir(counterData, { recursive: true })
  await mkdir(roomData, { recursive: true })
  const { token } = registry.acquireLease('app/counter/1', 'owner', 60000)
  registry.setAlarm({ objectKey: 'app/counter/1', application: 'app', namespace: 'Counter', id: '1', owner: 'owner', token }, Date.now())

  const v2 = config([...v1, { tag: 'v2', deleted_classes: ['Counter'] }])
  strictEqual(applyMigrations(registry, v2, logger), 'v2')
  ok(!existsSync(counterData))
  ok(existsSync(roomData))
  strictEqual(registry.nextAlarmTime('app'), null)
  strictEqual(warnings.length, 1)

  // Already applied migrations are not applied again
  await mkdir(counterData, { recursive: true })
  strictEqual(applyMigrations(registry, v2, logger), 'v2')
  ok(existsSync(counterData))

  // An unknown tag is reported and nothing is applied
  strictEqual(applyMigrations(registry, config([{ tag: 'other', new_sqlite_classes: ['Room'] }]), logger), 'v2')
  strictEqual(warnings.length, 2)
})

test('a Watt instance starts staged when its configuration or the context of its deployment says so', () => {
  const resolve = (placement, env = {}) => resolveDurableObjectsConfig({
    application: 'app',
    root: '/root',
    wrangler: {},
    options: { storage: { path: 'data' }, placement: { type: 'coordinator', redis: 'redis://host', ...placement } },
    env
  })
  const context = value => ({ [kDeploymentContextVariable]: typeof value === 'string' ? value : JSON.stringify(value) })
  const state = config => [config.placement.staged, config.placement.promoted, config.deploymentContextError?.message ?? null]

  // On its own, the configuration decides, by the option or by its former name
  deepStrictEqual(state(resolve({})), [false, true, null])
  deepStrictEqual(state(resolve({ staged: true })), [true, false, null])
  deepStrictEqual(state(resolve({ promoted: false })), [true, false, null])
  deepStrictEqual(state(resolve({ promoted: true })), [false, true, null])
  deepStrictEqual(state(resolve({ staged: true, promoted: false })), [true, false, null])
  throws(() => resolve({ staged: true, promoted: true }), /contradict each other/)
  throws(() => resolve({ staged: false, promoted: false }), /contradict each other/)

  // A staged version starts staged, whatever the configuration says
  deepStrictEqual(state(resolve({}, context({ version: { staged: true, generation: 3 } }))), [true, false, null])
  deepStrictEqual(state(resolve({ staged: false }, context({ version: { staged: true } }))), [true, false, null])
  deepStrictEqual(state(resolve({ promoted: true }, context({ version: { staged: true } }))), [true, false, null])

  // Anything else in the context leaves the configuration to decide
  deepStrictEqual(state(resolve({}, context({ version: { staged: false } }))), [false, true, null])
  deepStrictEqual(state(resolve({ staged: true }, context({ version: { staged: false } }))), [true, false, null])
  deepStrictEqual(state(resolve({}, context({ version: { staged: 'true' } }))), [false, true, null])
  deepStrictEqual(state(resolve({}, context({ other: true }))), [false, true, null])
  deepStrictEqual(state(resolve({}, context(''))), [false, true, null])

  // A context which cannot be read is ignored, and told
  deepStrictEqual(state(resolve({}, context('{staged'))).slice(0, 2), [false, true])
  ok(/is not valid JSON/.test(resolve({}, context('{staged')).deploymentContextError.message))
  deepStrictEqual(state(resolve({}, context('[1]'))), [false, true, 'The PLT_DEPLOYMENT_CONTEXT variable is not a JSON object.'])
  deepStrictEqual(state(resolve({ staged: true }, context('null'))), [true, false, 'The PLT_DEPLOYMENT_CONTEXT variable is not a JSON object.'])

  deepStrictEqual(readDeploymentContext({}), { context: null, error: null })
  strictEqual(resolveStaged(undefined, null), false)
})
