import { deepStrictEqual, notStrictEqual, ok, strictEqual, throws } from 'node:assert'
import { test } from 'node:test'
import { catalogKeyId, checkExternalBindings, deploymentIdentity, exportsDeclaration, migrationsDeclaration, planCatalog } from '../lib/durable/catalog.js'
import { externalBindings, resolveMigrations } from '../lib/durable/config.js'
import { namespaceKeyId } from '../lib/durable/ids.js'

const sqlite = { type: 'durable-object', storage: 'sqlite' }
const renamed = to => ({ type: 'durable-object', state: 'renamed', renamed_to: to })
const deleted = { type: 'durable-object', state: 'deleted' }

function declare (exports) {
  return exportsDeclaration(Object.entries(exports))
}

// Plans with the exports of a deployment, and returns the plan with its committed catalog
function apply (document, exports, deployment = 'd1') {
  const plan = planCatalog({ application: 'app', declaration: declare(exports), document, deployment })
  return { ...plan, document: plan.changed ? plan.document : document ?? plan.document }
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
  strictEqual(plan.warnings.length, 1)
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
  ok(JSON.stringify(document).length < 502 * 60, `The catalog takes ${JSON.stringify(document).length} bytes`)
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
