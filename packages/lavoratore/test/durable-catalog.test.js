import { deepStrictEqual, notStrictEqual, ok, rejects, strictEqual, throws } from 'node:assert'
import { test } from 'node:test'
import { adoptCatalog, catalogKeyId, checkExternalBindings, deploymentIdentity, exportsDeclaration, identityKey, migrationsDeclaration, planCatalog, reconcileCatalog } from '../lib/durable/catalog.js'
import { externalBindings, needsDurableObjects, resolveDurableObjectsConfig, resolveMigrations } from '../lib/durable/config.js'
import { namespaceKeyId } from '../lib/durable/ids.js'

const sqlite = { type: 'durable-object', storage: 'sqlite' }
const renamed = to => ({ type: 'durable-object', state: 'renamed', renamed_to: to })
const deleted = { type: 'durable-object', state: 'deleted' }

function declare (exports) {
  return exportsDeclaration(Object.entries(exports))
}

// Plans with the exports of a deployment, and returns the plan with its committed catalog
function apply (document, exports, deployment = 'd1', mode = 'start', options = {}) {
  const plan = planCatalog({ application: 'app', declaration: declare(exports), document, deployment, mode, ...options })
  return { ...plan, document: plan.changed ? plan.document : document ?? plan.document }
}

// A catalog store in memory, with the compare-and-swap of the real ones
function memoryStore (document = null) {
  const store = {
    document,
    version: document === null ? null : document.revision,
    async load () {
      return { document: store.document === null ? null : structuredClone(store.document), version: store.version }
    },
    async commit (next, version) {
      if (version !== store.version) {
        return false
      }

      store.document = structuredClone(next)
      store.version = next.revision
      return true
    }
  }

  return store
}

function admissionOf (document, deployment) {
  return document.deployments.find(entry => entry.id === identityKey(deployment))?.admission
}

function names (plan) {
  return plan.records.map(record => record.className).sort()
}

test('live classes create the first generation, with the key derived from their name', () => {
  const plan = apply(null, { Counter: sqlite, Legacy: { type: 'durable-object', storage: 'legacy-kv' } })

  ok(plan.changed)
  strictEqual(plan.document.revision, 1)
  deepStrictEqual(names(plan), ['Counter', 'Legacy'])

  const counter = plan.records.find(record => record.className === 'Counter')
  strictEqual(counter.keyId, namespaceKeyId('app', 'Counter'))
  strictEqual(counter.generation, 1)
  strictEqual(counter.sql, true)
  strictEqual(plan.records.find(record => record.className === 'Legacy').sql, false)

  // The same declaration again changes nothing
  const again = apply(plan.document, { Counter: sqlite, Legacy: { type: 'durable-object', storage: 'legacy-kv' } })
  strictEqual(again.changed, false)
  deepStrictEqual(again.records, plan.records)
})

test('a rename keeps the namespace, and its tombstone can be removed once applied', () => {
  const first = apply(null, { ChatRoom: sqlite })
  const key = first.records[0].keyId

  const second = apply(first.document, { Room: sqlite, ChatRoom: renamed('Room') }, 'd2')
  deepStrictEqual(second.changes, [{ type: 'renamed', from: 'ChatRoom', to: 'Room', keyId: key }])
  deepStrictEqual(second.records.map(({ className, keyId, aliases }) => ({ className, keyId, aliases })), [{ className: 'Room', keyId: key, aliases: ['ChatRoom'] }])

  // Applied: the tombstone is reported as removable
  const third = apply(second.document, { Room: sqlite, ChatRoom: renamed('Room') }, 'd2')
  strictEqual(third.changed, false)
  deepStrictEqual(third.removable, [{ className: 'ChatRoom', state: 'renamed' }])

  // Removed: the data is still found
  const fourth = apply(second.document, { Room: sqlite }, 'd3')
  strictEqual(fourth.records[0].keyId, key)
  deepStrictEqual(fourth.records[0].aliases, ['ChatRoom'])
})

test('a rename without history creates the class with the original name, as migrations would', () => {
  const plan = apply(null, { Room: sqlite, ChatRoom: renamed('Room') })
  const migrated = resolveMigrations('app', [
    { tag: 'v1', new_sqlite_classes: ['ChatRoom'] },
    { tag: 'v2', renamed_classes: [{ from: 'ChatRoom', to: 'Room' }] }
  ])

  strictEqual(plan.records[0].keyId, migrated.classes.get('Room').keyId)
  deepStrictEqual(plan.records[0].aliases, ['ChatRoom'])
})

test('delete, create again and delete again use a new generation each time', () => {
  const first = apply(null, { Counter: sqlite })
  const firstKey = first.records[0].keyId

  const second = apply(first.document, { Counter: deleted }, 'd2')
  deepStrictEqual(second.changes, [{ type: 'deleted', className: 'Counter', keyId: firstKey, generation: 1 }])
  deepStrictEqual(second.records, [])
  deepStrictEqual(second.pending.map(namespace => namespace.keyId), [firstKey])
  deepStrictEqual(second.retired.map(namespace => namespace.keyId), [firstKey])

  // The cleanup completes
  const cleaned = structuredClone(second.document)
  cleaned.namespaces[0].state = 'deleted'
  cleaned.revision++

  const third = apply(cleaned, { Counter: sqlite }, 'd3')
  const secondKey = third.records[0].keyId
  strictEqual(third.records[0].generation, 2)
  strictEqual(secondKey, catalogKeyId('app', 'Counter', 2))
  notStrictEqual(secondKey, firstKey)

  const fourth = apply(third.document, { Counter: deleted }, 'd4')
  deepStrictEqual(fourth.changes, [{ type: 'deleted', className: 'Counter', keyId: secondKey, generation: 2 }])
  deepStrictEqual(fourth.pending.map(namespace => namespace.keyId), [secondKey])

  // Two different namespaces, two different deletions
  deepStrictEqual(
    fourth.document.namespaces.map(({ keyId, state }) => ({ keyId, state })),
    [
      { keyId: firstKey, state: 'deleted' },
      { keyId: secondKey, state: 'deleting' }
    ]
  )
})

test('a deletion of a class which does not exist is removable', () => {
  const plan = apply(null, { Counter: sqlite, Gone: deleted })
  deepStrictEqual(plan.removable, [{ className: 'Gone', state: 'deleted' }])
})

test('a new class can take the previous name of a renamed one', () => {
  const first = apply(apply(null, { A: sqlite }).document, { B: sqlite, A: renamed('B') }, 'd2')
  const plan = apply(first.document, { B: sqlite, A: sqlite }, 'd3')

  const a = plan.records.find(record => record.className === 'A')
  const b = plan.records.find(record => record.className === 'B')
  strictEqual(a.generation, 2)
  notStrictEqual(a.keyId, b.keyId)
  deepStrictEqual(b.aliases, [])
  ok(plan.warnings.some(warning => warning.includes('is not reachable by its previous name "A"')), plan.warnings.join('\n'))
})

test('invalid declarations are rejected before anything changes', () => {
  throws(() => declare({ A: renamed('A'), B: sqlite }), /renamed to itself/)
  throws(() => declare({ A: renamed('B') }), /"B", which is not a live class/)
  throws(() => declare({ A: renamed('B'), B: renamed('C'), C: sqlite }), /"C", which is not a live class|"B", which is not a live class/)
  throws(() => declare({ A: renamed('C'), B: renamed('C'), C: sqlite }), /both renamed to "C"/)
  throws(() => declare({ A: { type: 'durable-object', state: 'transferred', transferred_to: 'w' } }), /transfers between Workers are not supported/)
  throws(() => declare({ A: { type: 'durable-object', state: 'expecting-transfer', storage: 'sqlite', transfer_from: 'w' } }), /not supported/)
  throws(() => declare({ A: { type: 'durable-object' } }), /invalid storage/)
  throws(() => declare({ A: { type: 'durable-object', state: 'paused' } }), /unknown state/)

  const document = apply(null, { A: sqlite, B: sqlite }).document

  // Both the source and the target of a rename exist
  throws(() => apply(document, { B: sqlite, A: renamed('B') }, 'd2'), /both exist/)
  // A live namespace is missing from the declaration
  throws(() => apply(document, { A: sqlite }, 'd2'), /"B" exists: declare it/)
  // The storage cannot change
  throws(() => apply(document, { A: sqlite, B: { type: 'durable-object', storage: 'legacy-kv' } }, 'd2'), /cannot change from "sqlite" to "legacy-kv"/)
})

test('a deployment older than the last change applies nothing, and its deleted classes are unavailable', () => {
  const first = apply(null, { Counter: sqlite, Room: sqlite }, 'old')
  const second = apply(first.document, { Counter: deleted, Lobby: sqlite, Room: renamed('Lobby') }, 'new')
  ok(second.changed)

  // The old deployment restarts with its original declaration
  const stale = apply(second.document, { Counter: sqlite, Room: sqlite }, 'old')
  strictEqual(stale.stale, true)
  strictEqual(stale.changed, false)
  deepStrictEqual(stale.unavailable, ['Counter'])

  // Room is served by the renamed namespace
  deepStrictEqual(stale.records.map(({ className, keyId }) => ({ className, keyId })), [
    { className: 'Room', keyId: first.records.find(record => record.className === 'Room').keyId }
  ])

  // A newer deployment is not stale
  const newer = apply(second.document, { Lobby: sqlite, Counter: sqlite }, 'newer')
  strictEqual(newer.stale, false)
  strictEqual(newer.records.find(record => record.className === 'Counter').generation, 2)
})

test('a deployment stays stale after many newer deployments', () => {
  const first = apply(null, { Counter: sqlite, Room: sqlite }, 'old')
  let document = apply(first.document, { Room: sqlite, Counter: deleted }, 'new').document

  // Many deployments later, i.e. one per commit for months
  for (let i = 0; i < 500; i++) {
    document = apply(document, { Room: sqlite, Counter: deleted }, `d${i}`).document
  }

  strictEqual(document.deployments.length, 502)

  // An instance of the first deployment restarts: it recreates nothing
  const stale = apply(document, { Counter: sqlite, Room: sqlite }, 'old')
  strictEqual(stale.stale, true)
  strictEqual(stale.changed, false)
  deepStrictEqual(stale.unavailable, ['Counter'])

  // Identities are stored hashed, so that the history stays small
  ok(JSON.stringify(document).length < 502 * 100, `The catalog takes ${JSON.stringify(document).length} bytes`)
})

test('the deployment identity is the deployment ID, or the fingerprint of the declaration', () => {
  const declaration = declare({ Counter: sqlite })

  strictEqual(deploymentIdentity(declaration, { PLT_DEPLOYMENT_ID: 'v12' }), 'id:v12')
  strictEqual(deploymentIdentity(declaration, {}), `fingerprint:${declaration.fingerprint}`)

  // Order does not matter, content does
  strictEqual(declare({ A: sqlite, B: sqlite }).fingerprint, declare({ B: sqlite, A: sqlite }).fingerprint)
  notStrictEqual(declare({ A: sqlite }).fingerprint, declare({ A: sqlite, B: deleted }).fingerprint)
})

test('applications using migrations keep the catalog current, and can move to the exports', () => {
  const migrations = [
    { tag: 'v1', new_sqlite_classes: ['ChatRoom', 'Counter'] },
    { tag: 'v2', renamed_classes: [{ from: 'ChatRoom', to: 'Room' }], deleted_classes: ['Counter'] }
  ]
  const { classes, steps } = resolveMigrations('app', migrations)
  const plan = planCatalog({ application: 'app', declaration: migrationsDeclaration(classes, steps, migrations), document: null, deployment: 'm1' })

  deepStrictEqual(
    plan.document.namespaces.map(({ name, aliases, state, keyId }) => ({ name, aliases, state, keyId })),
    [
      { name: 'Room', aliases: ['ChatRoom'], state: 'live', keyId: namespaceKeyId('app', 'ChatRoom') },
      { name: 'Counter', aliases: [], state: 'deleted', keyId: namespaceKeyId('app', 'Counter') }
    ]
  )

  // The exports list only the current class: the data of the renamed class is found
  const moved = apply(plan.document, { Room: sqlite }, 'e1')
  strictEqual(moved.records[0].keyId, namespaceKeyId('app', 'ChatRoom'))

  // Counter created again is a new generation
  const recreated = apply(moved.document, { Room: sqlite, Counter: sqlite }, 'e2')
  strictEqual(recreated.records.find(record => record.className === 'Counter').generation, 2)

  // Once the exports changed the lifecycle, migrations are rejected
  throws(
    () => planCatalog({ application: 'app', declaration: migrationsDeclaration(classes, steps, migrations), document: recreated.document, deployment: 'm2' }),
    /cannot move back to migrations/
  )
})

test('bindings of other applications block the deletion of a class by any of its names', () => {
  const renamedToTotal = apply(apply(null, { Counter: sqlite }).document, { Total: sqlite, Counter: renamed('Total') }, 'd2').document
  const exports = { Total: deleted }
  const plan = planCatalog({ application: 'objects', declaration: declare(exports), document: renamedToTotal, deployment: 'd3' })

  // The other application still uses the previous name, which reaches Total through its alias
  throws(
    () => checkExternalBindings('objects', declare(exports), plan, [{ application: 'caller', name: 'COUNTER', className: 'Counter' }]),
    /still bound by: caller \(COUNTER: Counter, now Total\)/
  )
  throws(() => checkExternalBindings('objects', declare(exports), plan, [{ application: 'caller', name: 'TOTAL', className: 'Total' }]), /caller \(TOTAL: Total\)/)

  // Bindings to other classes do not matter
  checkExternalBindings('objects', declare(exports), plan, [{ application: 'caller', name: 'ROOM', className: 'Room' }])

  // A new class took the previous name: the binding reaches it, not the deleted one
  const taken = { Total: deleted, Counter: sqlite }
  const takenPlan = planCatalog({ application: 'objects', declaration: declare(taken), document: renamedToTotal, deployment: 'd4' })
  checkExternalBindings('objects', declare(taken), takenPlan, [{ application: 'caller', name: 'COUNTER', className: 'Counter' }])
})

test('the bindings of other applications are those in effect, with the application configuration overriding Wrangler', () => {
  const wrangler = {
    durable_objects: {
      bindings: [
        { name: 'COUNTER', class_name: 'Counter', script_name: 'objects' },
        { name: 'ROOM', class_name: 'Room', script_name: 'objects' },
        { name: 'OWN', class_name: 'Own' }
      ]
    }
  }

  // Without overrides, the Wrangler bindings to the target application count
  deepStrictEqual(externalBindings('caller', 'objects', wrangler, {}), [
    { application: 'caller', name: 'COUNTER', className: 'Counter' },
    { application: 'caller', name: 'ROOM', className: 'Room' }
  ])

  // COUNTER now references a class of the caller itself, ROOM another class of the target, and NEW is added
  const options = { bindings: { COUNTER: 'Local', ROOM: { className: 'Lobby', application: 'objects' }, NEW: { className: 'Total', application: 'objects' } } }
  deepStrictEqual(externalBindings('caller', 'objects', wrangler, options), [
    { application: 'caller', name: 'ROOM', className: 'Lobby' },
    { application: 'caller', name: 'NEW', className: 'Total' }
  ])

  // Overridden to another application
  deepStrictEqual(externalBindings('caller', 'objects', wrangler, { bindings: { COUNTER: { className: 'Counter', application: 'elsewhere' }, ROOM: 'Room' } }), [])
})

// Deletes Counter and marks the deletion as done, as the cleanup would
function deleteCounter (document, exports, deployment, mode) {
  const plan = apply(document, exports, deployment, mode)
  const cleaned = structuredClone(plan.document)

  for (const namespace of cleaned.namespaces) {
    if (namespace.state === 'deleting') {
      namespace.state = 'deleted'
    }
  }

  return cleaned
}

test('a stale deployment keeps the namespaces it had, never the ones created after it', () => {
  // Counter is deleted and created again
  const first = apply(null, { Counter: sqlite, A: sqlite }, 'old')
  const firstCounter = first.records.find(record => record.className === 'Counter').keyId
  const firstA = first.records.find(record => record.className === 'A').keyId

  let document = deleteCounter(first.document, { A: sqlite, Counter: deleted }, 'new')

  // A is renamed to B, and a new A is created
  document = apply(document, { B: sqlite, A: renamed('B') }, 'newer').document
  const recreated = apply(document, { B: sqlite, A: sqlite, Counter: sqlite }, 'newest')
  const secondCounter = recreated.records.find(record => record.className === 'Counter').keyId
  notStrictEqual(secondCounter, firstCounter)

  // The first deployment restarts: its Counter is gone, its A is the namespace now named B
  const stale = apply(recreated.document, { Counter: sqlite, A: sqlite }, 'old')
  strictEqual(stale.stale, true)
  deepStrictEqual(stale.unavailable, ['Counter'])
  deepStrictEqual(stale.records.map(({ className, keyId }) => ({ className, keyId })), [{ className: 'A', keyId: firstA }])
})

test('deployments using migrations are ordered by their migrations', () => {
  const declareMigrations = migrations => {
    const { classes, steps } = resolveMigrations('app', migrations)
    return migrationsDeclaration(classes, steps, migrations)
  }

  const v1 = [{ tag: 'v1', new_sqlite_classes: ['Counter', 'Room'] }]
  const v2 = [...v1, { tag: 'v2', deleted_classes: ['Counter'] }]

  const first = planCatalog({ application: 'app', declaration: declareMigrations(v1), document: null, deployment: 'm1' })
  const second = planCatalog({ application: 'app', declaration: declareMigrations(v2), document: first.document, deployment: 'm2' })
  deepStrictEqual(second.document.appliedMigrations, ['v1', 'v2'])

  // A deployment with only v1 starts for the first time now: its migrations show it is older
  const late = planCatalog({ application: 'app', declaration: declareMigrations(v1), document: second.document, deployment: 'never-seen' })
  strictEqual(late.stale, true)
  deepStrictEqual(late.unavailable, ['Counter'])

  // Diverging migrations cannot be ordered, and change nothing
  const diverged = planCatalog({ application: 'app', declaration: declareMigrations([...v1, { tag: 'other', deleted_classes: ['Room'] }]), document: second.document, deployment: 'm3' })
  strictEqual(diverged.stale, true)
})

test('an exports map without Durable Objects keeps the application on the exports', () => {
  const config = wrangler => resolveDurableObjectsConfig({ application: 'app', root: '/tmp', wrangler, options: { storage: { path: '.' } }, internalClasses: ['lavoratore:queue'] })

  // Once the last class was deleted and its entry removed, i.e. with a queue keeping the host
  strictEqual(config({ exports: {} }).declaration.kind, 'exports')
  strictEqual(config({ exports: { Api: { type: 'worker' } } }).declaration.kind, 'exports')
  strictEqual(config({}).declaration.kind, 'migrations')
  strictEqual(config({ exports: {}, migrations: [{ tag: 'v1', new_sqlite_classes: [] }] }).declaration.kind, 'migrations')

  // The catalog accepts it once every class is deleted, and rejects it while one is live
  const document = deleteCounter(apply(null, { Counter: sqlite }).document, { Counter: deleted }, 'd2')
  strictEqual(apply(document, {}, 'd3').records.length, 0)
  throws(() => apply(apply(null, { Counter: sqlite }).document, {}, 'd2'), /"Counter" exists: declare it/)
})

test('the command admits deployments in order, and their Watt instances follow it', () => {
  // Each deployment is applied by the command before its rollout
  const d1 = apply(null, { Counter: sqlite, Room: sqlite }, 'd1', 'admit')
  const d2 = deleteCounter(d1.document, { Room: sqlite, Counter: deleted }, 'd2', 'admit')
  strictEqual(d2.admissions, 2)

  // The Watt instances of d2 apply nothing more, those of d1 are stale
  const current = apply(d2, { Room: sqlite, Counter: deleted }, 'd2', 'follow')
  strictEqual(current.stale, false)
  deepStrictEqual(current.changes, [])
  const old = apply(d2, { Counter: sqlite, Room: sqlite }, 'd1', 'follow')
  strictEqual(old.stale, true)
  deepStrictEqual(old.unavailable, ['Counter'])

  // An older deployment cannot be applied again
  throws(() => apply(d2, { Counter: sqlite, Room: sqlite }, 'd1', 'admit'), /older than the last deployment applied/)
})

test('a deployment which was not admitted cannot rename, delete or create classes again', () => {
  const d1 = apply(null, { Counter: sqlite, ChatRoom: sqlite }, 'd1', 'admit').document

  // A rollout which reaches the catalog without the command, i.e. late: its deletion and its rename are not applied
  const late = apply(d1, { Room: sqlite, ChatRoom: renamed('Room'), Counter: deleted }, 'late', 'follow')
  strictEqual(late.changed, false)
  deepStrictEqual(late.unapplied, ['Room'])
  deepStrictEqual(late.unavailable, [])
  deepStrictEqual(late.records, [])
  ok(late.warnings.some(warning => warning.includes('wattpm app:durable-objects:apply')), late.warnings.join('\n'))

  // Once Counter is deleted, a deployment which was not admitted does not create it again: it serves nothing at all
  const d2 = deleteCounter(d1, { ChatRoom: sqlite, Counter: deleted }, 'd2', 'admit')
  const old = apply(d2, { Counter: sqlite, ChatRoom: sqlite }, 'never-admitted', 'follow')
  deepStrictEqual(old.unapplied, ['Counter', 'ChatRoom'])
  strictEqual(old.changed, false)

  // Creating a class needs the command too
  const added = apply(d2, { ChatRoom: sqlite, Counter: deleted, Lobby: sqlite }, 'd3', 'follow')
  strictEqual(added.changed, false)
  deepStrictEqual(added.unapplied, ['ChatRoom', 'Lobby'])
  deepStrictEqual(added.records, [])

  // Once applied, its Watt instances host it
  const applied = apply(d2, { ChatRoom: sqlite, Counter: deleted, Lobby: sqlite }, 'd3', 'admit')
  deepStrictEqual(apply(applied.document, { ChatRoom: sqlite, Counter: deleted, Lobby: sqlite }, 'd3', 'follow').records.map(record => record.className).sort(), ['ChatRoom', 'Lobby'])
})

test('a deployment creating a class cannot start after a newer one deleted it, even if the catalog never had it', () => {
  const d0 = apply(null, { Room: sqlite }, 'd0', 'admit').document

  // A creates Counter, but its Watt instances have not started; B deletes it, before the catalog ever had it
  const b = apply(d0, { Room: sqlite, Counter: deleted }, 'b', 'admit')
  deepStrictEqual(b.removable, [{ className: 'Counter', state: 'deleted' }])

  // A finally starts, without having been applied: it does not create Counter
  const a = apply(b.document, { Room: sqlite, Counter: sqlite }, 'a', 'follow')
  strictEqual(a.changed, false)
  deepStrictEqual(a.unapplied, ['Room', 'Counter'])

  // Applying it now makes it the newest deployment: the order of the commands is the order of the deployments
  strictEqual(apply(b.document, { Room: sqlite, Counter: sqlite }, 'a', 'admit').records.length, 2)
})

test('the Watt instances which apply the changes themselves order deployments by when they first see them', () => {
  const d1 = apply(null, { Counter: sqlite }, 'd1').document
  const d2 = deleteCounter(d1, { Counter: deleted }, 'd2')

  // A deployment never seen looks new: this is the limit of the order of first sight
  const late = apply(d2, { Counter: sqlite }, 'late')
  strictEqual(late.stale, false)
  strictEqual(late.records[0].generation, 2)
})

test('an admission older than the last one makes a deployment stale, whatever its migrations', () => {
  const declareMigrations = migrations => {
    const { classes, steps } = resolveMigrations('app', migrations)
    return migrationsDeclaration(classes, steps, migrations)
  }

  const v1 = [{ tag: 'v1', new_sqlite_classes: ['Counter'] }]
  const v2 = [...v1, { tag: 'v2', new_sqlite_classes: ['Room'] }]

  const first = planCatalog({ application: 'app', declaration: declareMigrations(v2), document: null, deployment: 'old', mode: 'admit' })
  const second = planCatalog({ application: 'app', declaration: declareMigrations(v2), document: first.document, deployment: 'new', mode: 'admit' })

  // The applied migrations go back to v1, i.e. recorded by a deployment applying them at startup
  const document = structuredClone(second.document)
  document.appliedMigrations = ['v1']

  // By its migrations, the old deployment would be newer: its admission says otherwise
  strictEqual(planCatalog({ application: 'app', declaration: declareMigrations(v2), document, deployment: 'old', mode: 'follow' }).stale, true)
})

test('an exports map makes the application follow the catalog, even without Durable Objects', () => {
  strictEqual(needsDurableObjects({ exports: {} }), true)
  strictEqual(needsDurableObjects({ exports: { Api: { type: 'worker' } } }), true)
  strictEqual(needsDurableObjects({ migrations: [] }), true)
  strictEqual(needsDurableObjects({}, { storage: { path: '.' } }), true)
  strictEqual(needsDurableObjects({}), false)
  strictEqual(needsDurableObjects({ exports: null }), false)
})

test('an older deployment never applied does not reach a class created again since', () => {
  const d1 = apply(null, { Counter: sqlite }, 'd1', 'admit').document
  const d2 = deleteCounter(d1, { Counter: deleted }, 'd2', 'admit')
  const d3 = apply(d2, { Counter: sqlite }, 'd3', 'admit')
  strictEqual(d3.records[0].generation, 2)

  // A deployment never seen, which also declares Counter, matches the current catalog: it still gets nothing
  const old = apply(d3.document, { Counter: sqlite }, 'old', 'follow')
  deepStrictEqual(old.records, [])
  deepStrictEqual(old.unapplied, ['Counter'])

  // A deployment which ran before the command was in use keeps the namespaces recorded for it, while they are live
  const started = apply(null, { Counter: sqlite, Room: sqlite }, 'early').document
  const later = apply(deleteCounter(started, { Room: sqlite, Counter: deleted }, 'd2', 'admit'), { Room: sqlite, Counter: sqlite }, 'd3', 'admit').document
  const early = apply(later, { Counter: sqlite, Room: sqlite }, 'early', 'follow')
  deepStrictEqual(early.records.map(record => record.className), ['Room'])
  deepStrictEqual(early.unapplied, ['Counter'])
})

test('once the exports were used, migrations are rejected, even with migrations never seen', () => {
  const declareMigrations = migrations => {
    const { classes, steps } = resolveMigrations('app', migrations)
    return migrationsDeclaration(classes, steps, migrations)
  }

  const m1 = [{ tag: 'm1', new_sqlite_classes: ['Counter', 'Room'] }]
  const m2 = [...m1, { tag: 'm2', deleted_classes: ['Counter'] }]

  const first = planCatalog({ application: 'app', declaration: declareMigrations(m1), document: null, deployment: 'm1', mode: 'admit' })

  // An exports deployment keeps both classes
  const exported = planCatalog({ application: 'app', declaration: declare({ Counter: sqlite, Room: sqlite }), document: first.document, deployment: 'exports', mode: 'admit' })
  strictEqual(exported.changes.length, 0)

  // An older deployment extending the migrations starts for the first time: it cannot delete Counter
  throws(() => planCatalog({ application: 'app', declaration: declareMigrations(m2), document: exported.document, deployment: 'late', mode: 'start' }), /cannot move back to migrations/)
  throws(() => planCatalog({ application: 'app', declaration: declareMigrations(m2), document: exported.document, deployment: 'late', mode: 'admit' }), /cannot move back to migrations/)

  // With the command, it serves nothing and writes nothing
  const followed = planCatalog({ application: 'app', declaration: declareMigrations(m2), document: exported.document, deployment: 'late', mode: 'follow' })
  strictEqual(followed.changed, false)
  deepStrictEqual(followed.records, [])
})

test('migrations need no command until the exports are used, and only then lose the permission to run', () => {
  const declareMigrations = migrations => {
    const { classes, steps } = resolveMigrations('app', migrations)
    return migrationsDeclaration(classes, steps, migrations)
  }

  const m1 = [{ tag: 'm1', new_sqlite_classes: ['Counter', 'Room'] }]
  const m2 = [...m1, { tag: 'm2', deleted_classes: ['Counter'] }]

  // An application using migrations with the coordinator placement starts as before
  const first = planCatalog({ application: 'app', declaration: declareMigrations(m1), document: null, deployment: 'm1', mode: 'follow' })
  deepStrictEqual(first.records.map(record => record.className).sort(), ['Counter', 'Room'])
  strictEqual(first.applyMigrations, true)
  const second = planCatalog({ application: 'app', declaration: declareMigrations(m2), document: first.document, deployment: 'm2', mode: 'follow' })
  strictEqual(second.applyMigrations, true)

  // Once the exports are used, a deployment extending the migrations, never admitted, may not run them
  const exported = planCatalog({ application: 'app', declaration: declare({ Counter: sqlite, Room: sqlite }), document: first.document, deployment: 'exports', mode: 'admit' })
  const late = planCatalog({ application: 'app', declaration: declareMigrations(m2), document: exported.document, deployment: 'late', mode: 'follow' })
  strictEqual(late.applyMigrations, false)
  strictEqual(late.changed, false)

  // Stale deployments may not either
  strictEqual(planCatalog({ application: 'app', declaration: declareMigrations(m1), document: second.document, deployment: 'never-seen', mode: 'follow' }).applyMigrations, false)
})

test('the start value of apply is for a single Watt instance', () => {
  const config = options => resolveDurableObjectsConfig({ application: 'app', root: '/tmp', wrangler: { exports: {} }, options: { storage: { path: '.' }, ...options } })
  const coordinator = { type: 'coordinator', redis: 'redis://localhost' }

  strictEqual(config({}).apply, 'start')
  strictEqual(config({ apply: 'command' }).apply, 'command')
  strictEqual(config({ placement: coordinator }).apply, 'command')
  throws(() => config({ placement: coordinator, apply: 'start' }), /requires the local placement/)
})

test('an adopted catalog is ordered by the approvals of ICC, applied once and in order', () => {
  // A command admitted A before the adoption: it stands, and the first approval applies above it
  const before = apply(null, { Counter: sqlite }, 'A', 'admit')
  strictEqual(before.gate, null)
  strictEqual(before.document.ordering, 'command')

  const adopted = { ...before.document, ordering: 'icc', revision: before.document.revision + 1 }

  // Two pods of B apply the approval generation 1: the second finds it applied
  const first = apply(adopted, { Counter: sqlite, Room: sqlite }, 'B', 'admit', { approval: 1 })
  strictEqual(first.gate, 'applied')
  ok(first.changed)
  strictEqual(first.document.approval, 1)
  strictEqual(admissionOf(first.document, 'B'), 2)
  deepStrictEqual(names(first), ['Counter', 'Room'])

  const second = apply(first.document, { Counter: sqlite, Room: sqlite }, 'B', 'admit', { approval: 1 })
  strictEqual(second.gate, 'duplicate')
  strictEqual(second.changed, false)
  deepStrictEqual(second.changes, [])
  deepStrictEqual(names(second), ['Counter', 'Room'])
  strictEqual(admissionOf(second.document, 'B'), 2)

  // A replacement pod of B receiving the existing approval becomes eligible without changing the admission: it serves
  // the recorded classes, as a follower does
  const replacement = apply(first.document, { Counter: sqlite, Room: sqlite }, 'B', 'admit', { approval: 1 })
  deepStrictEqual(names(replacement), ['Counter', 'Room'])
  strictEqual(replacement.document.admissions, 2)

  // B approved at 1, then C at 2: C applies first, then the delayed promotion of B is superseded, and C stays the newest
  const c = apply(first.document, { Counter: sqlite, Room: sqlite }, 'C', 'admit', { approval: 2 })
  strictEqual(c.gate, 'applied')
  strictEqual(admissionOf(c.document, 'C'), 3)

  const delayed = apply(c.document, { Counter: sqlite, Room: sqlite }, 'B', 'admit', { approval: 1 })
  strictEqual(delayed.gate, 'superseded')
  strictEqual(delayed.changed, false)
  strictEqual(admissionOf(delayed.document, 'B'), 2)
  deepStrictEqual(names(delayed), ['Counter', 'Room'])

  // The same when B never applied: it is recorded by nobody, so it hosts nothing, and C stays the newest
  const never = apply(c.document, { Counter: sqlite, Room: sqlite, Alarm: sqlite }, 'D', 'admit', { approval: 1 })
  strictEqual(never.gate, 'superseded')
  deepStrictEqual(names(never), [])
  deepStrictEqual(never.unapplied.sort(), ['Alarm', 'Counter', 'Room'])
  strictEqual(never.document.admissions, 3)

  // A rollback to B with a new generation admits it again, above C
  const rollback = apply(c.document, { Counter: sqlite, Room: sqlite }, 'B', 'admit', { approval: 3 })
  strictEqual(rollback.gate, 'applied')
  strictEqual(rollback.stale, false)
  strictEqual(admissionOf(rollback.document, 'B'), 4)
  strictEqual(rollback.document.approval, 3)
  deepStrictEqual(names(rollback), ['Counter', 'Room'])

  // Unless its exports miss a class created since: the approval is refused, as the command would be
  throws(() => apply(rollback.document, { Counter: sqlite }, 'F', 'admit', { approval: 4 }), /"Room" exists/)

  // At generation 10, a command without an approval is rejected; an approval 12 applies E, and a delayed 11 is superseded
  const ten = { ...rollback.document, approval: 10 }
  throws(() => apply(ten, { Counter: sqlite, Room: sqlite }, 'E', 'admit'), /ordered by the approvals of ICC/)
  const twelve = apply(ten, { Counter: sqlite, Room: sqlite }, 'E', 'admit', { approval: 12 })
  strictEqual(twelve.gate, 'applied')
  const eleven = apply(twelve.document, { Counter: sqlite, Room: sqlite }, 'B', 'admit', { approval: 11 })
  strictEqual(eleven.gate, 'superseded')
  strictEqual(eleven.document.approval, 12)

  // A promotion reaching a catalog ordered by the command is refused
  const unadopted = apply(before.document, { Counter: sqlite, Room: sqlite }, 'B', 'admit', { approval: 1 })
  strictEqual(unadopted.gate, 'unadopted')
  strictEqual(unadopted.changed, false)
  strictEqual(unadopted.document.ordering, 'command')
})

test('a deployment admitted before can be admitted again by the command, above the newer ones', () => {
  const b = apply(null, { Counter: sqlite, Room: sqlite }, 'B', 'admit')
  const c = apply(b.document, { Counter: sqlite, Room: sqlite }, 'C', 'admit')
  strictEqual(admissionOf(c.document, 'C'), 2)

  // Without readmission, B is older than the last deployment applied
  throws(() => apply(c.document, { Counter: sqlite, Room: sqlite }, 'B', 'admit'), /older than the last deployment applied/)

  const again = apply(c.document, { Counter: sqlite, Room: sqlite }, 'B', 'admit', { readmit: true })
  strictEqual(again.stale, false)
  strictEqual(admissionOf(again.document, 'B'), 3)
  deepStrictEqual(names(again), ['Counter', 'Room'])

  // C follows what it was admitted for, and is stale now
  const follower = apply(again.document, { Counter: sqlite, Room: sqlite }, 'C', 'follow')
  strictEqual(follower.stale, true)
  deepStrictEqual(names(follower), ['Counter', 'Room'])

  // A readmission whose exports miss a class created since is refused
  const d = apply(again.document, { Counter: sqlite, Room: sqlite, Chat: sqlite }, 'D', 'admit')
  throws(() => apply(d.document, { Counter: sqlite, Room: sqlite }, 'B', 'admit', { readmit: true }), /"Chat" exists/)
})

test('the adoption of the catalog by ICC happens once, and a command losing the race to it is refused when it retries', async () => {
  const store = memoryStore()
  const declaration = declare({ Counter: sqlite })

  // Adopting creates the catalog when there is none yet
  strictEqual(await adoptCatalog({ store, application: 'app' }), true)
  strictEqual(store.document.ordering, 'icc')
  strictEqual(store.document.revision, 1)
  strictEqual(await adoptCatalog({ store, application: 'app' }), false)

  // A command committed before the adoption stands, and the first approval applies above it
  const commanded = memoryStore()
  const admitted = await reconcileCatalog({ store: commanded, application: 'app', declaration, deployment: 'A', mode: 'admit' })
  strictEqual(admissionOf(admitted.document, 'A'), 1)
  strictEqual(await adoptCatalog({ store: commanded, application: 'app' }), true)
  const approved = await reconcileCatalog({ store: commanded, application: 'app', declaration: declare({ Counter: sqlite, Room: sqlite }), deployment: 'B', mode: 'admit', approval: 1 })
  strictEqual(approved.gate, 'applied')
  strictEqual(admissionOf(approved.document, 'A'), 1)
  strictEqual(admissionOf(approved.document, 'B'), 2)

  // A command which loaded the catalog before the adoption loses the compare-and-swap, and is refused when it retries
  const racing = memoryStore()
  const loads = racing.load.bind(racing)
  let adoptedMeanwhile = false
  racing.load = async () => {
    const loaded = await loads()

    if (!adoptedMeanwhile) {
      adoptedMeanwhile = true
      await adoptCatalog({ store: racing, application: 'app' })
    }

    return loaded
  }

  await rejects(reconcileCatalog({ store: racing, application: 'app', declaration, deployment: 'A', mode: 'admit' }), /ordered by the approvals of ICC/)
  strictEqual(racing.document.ordering, 'icc')
  deepStrictEqual(racing.document.deployments, [])
})

test('under the ordering of ICC, migrations wait for the approval too, and the status inspects without one', () => {
  const first = [{ tag: 'v1', new_sqlite_classes: ['Counter', 'Room'] }]
  const second = [...first, { tag: 'v2', deleted_classes: ['Room'] }]
  const declare = migrations => {
    const { classes, steps } = resolveMigrations('app', migrations)
    return migrationsDeclaration(classes, steps, migrations)
  }
  const v1 = declare(first)
  const v2 = declare(second)

  // Without ICC, migrations order themselves: a follower applies its own
  const own = planCatalog({ application: 'app', declaration: v1, document: null, deployment: 'A', mode: 'follow' })
  strictEqual(own.applyMigrations, true)
  deepStrictEqual(names(own), ['Counter', 'Room'])

  // A staged member changes nothing and runs no migration, even before any approval adopted the catalog
  const early = planCatalog({ application: 'app', declaration: v2, document: own.document, deployment: 'B', mode: 'follow', staged: true })
  strictEqual(early.changed, false)
  strictEqual(early.applyMigrations, false)
  deepStrictEqual(names(early), [])
  strictEqual(own.document.namespaces.find(namespace => namespace.name === 'Room').state, 'live')
  // Promoted without ICC, it plans as any member of its deployment
  strictEqual(planCatalog({ application: 'app', declaration: v2, document: own.document, deployment: 'B', mode: 'follow' }).applyMigrations, true)

  // Adopted by ICC: a staged deployment with a deletion changes nothing and runs no migration until approved
  const adopted = { ...own.document, ordering: 'icc', revision: own.document.revision + 1 }
  const staged = planCatalog({ application: 'app', declaration: v2, document: adopted, deployment: 'B', mode: 'follow' })
  strictEqual(staged.changed, false)
  strictEqual(staged.applyMigrations, false)
  deepStrictEqual(names(staged), [])
  deepStrictEqual(staged.unapplied, ['Counter'])
  strictEqual(adopted.namespaces.find(namespace => namespace.name === 'Room').state, 'live')

  // Approved: the migrations run, with their deletion
  const approved = planCatalog({ application: 'app', declaration: v2, document: adopted, deployment: 'B', mode: 'admit', approval: 1 })
  strictEqual(approved.gate, 'applied')
  strictEqual(approved.applyMigrations, true)
  strictEqual(approved.document.namespaces.find(namespace => namespace.name === 'Room').state, 'deleted')
  deepStrictEqual(names(approved), ['Counter'])

  // The status looks at what an apply would do, without an approval and without the gate
  const inspected = planCatalog({ application: 'app', declaration: v2, document: adopted, deployment: 'B', mode: 'admit', inspect: true })
  strictEqual(inspected.gate, null)
  strictEqual(inspected.changes.length, approved.changes.length)
  strictEqual(inspected.document.approval, 0)
})
