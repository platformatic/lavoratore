import { createHash } from 'node:crypto'
import { namespaceKeyId } from './ids.js'

// The catalog records every Durable Object namespace an application ever had, so that the location of its data does not
// depend on the configuration alone: the exports of the Wrangler configuration can drop the history (rename tombstones
// are removed once applied, and a class can be deleted, created again and deleted again with the same name). See
// docs/design/exports-lifecycle.md.

const kCatalogVersion = 1

// Every deployment is recorded, forever: a deployment which was forgotten would look new when one of its Watt instances
// restarts, and could undo the changes made since. Identities are stored hashed, about 40 bytes per deployment.
function identityKey (deployment) {
  return createHash('sha256').update(deployment).digest('hex').slice(0, 16)
}

export class CatalogError extends Error {
  constructor (message) {
    super(message)
    this.code = 'PLT_LAVORATORE_DO_CATALOG'
  }
}

export function emptyCatalog () {
  return { version: kCatalogVersion, revision: 0, namespaces: [], deployments: [], lastChange: null, exportsLifecycle: false }
}

// The first generation keeps the key derived from the original name, so the data of existing applications is found. Later
// generations, created after a deletion, get a key of their own, which the cleanup of a previous generation never reaches.
export function catalogKeyId (application, originalName, generation) {
  return generation === 1 ? namespaceKeyId(application, originalName) : namespaceKeyId(application, `${originalName}#${generation}`)
}

// The identity of a deployment: the ID baked into the image by ICC when available, otherwise the declaration itself
export function deploymentIdentity (declaration, env = process.env) {
  if (env.PLT_DEPLOYMENT_ID) {
    return `id:${env.PLT_DEPLOYMENT_ID}`
  }

  return `fingerprint:${declaration.fingerprint}`
}

function fingerprint (value) {
  return createHash('sha256').update(JSON.stringify(value)).digest('hex').slice(0, 16)
}

// Normalizes the Durable Object entries of the exports and validates them on their own, before the catalog is involved
export function exportsDeclaration (entries) {
  const live = new Map()
  const renames = new Map()
  const deleted = new Set()

  for (const [className, entry] of entries) {
    const state = entry.state ?? 'created'

    switch (state) {
      case 'created':
        if (entry.storage !== 'sqlite' && entry.storage !== 'legacy-kv') {
          throw new CatalogError(`The Durable Object class "${className}" in the exports has an invalid storage "${entry.storage}": use "sqlite" or "legacy-kv".`)
        }

        live.set(className, { storage: entry.storage })
        break
      case 'renamed':
        if (typeof entry.renamed_to !== 'string' || entry.renamed_to.length === 0) {
          throw new CatalogError(`The Durable Object class "${className}" is renamed in the exports without "renamed_to".`)
        }

        renames.set(className, entry.renamed_to)
        break
      case 'deleted':
        deleted.add(className)
        break
      case 'transferred':
      case 'expecting-transfer':
        throw new CatalogError(`The Durable Object class "${className}" is ${state} in the exports: transfers between Workers are not supported.`)
      default:
        throw new CatalogError(`The Durable Object class "${className}" has an unknown state "${state}" in the exports.`)
    }
  }

  const targets = new Map()

  for (const [from, to] of renames) {
    if (from === to) {
      throw new CatalogError(`The Durable Object class "${from}" is renamed to itself in the exports.`)
    }

    // As on Cloudflare, the target must be live: renames are not chained
    if (!live.has(to)) {
      throw new CatalogError(`The Durable Object class "${from}" is renamed to "${to}", which is not a live class of the exports.`)
    }

    if (targets.has(to)) {
      throw new CatalogError(`The Durable Object classes "${targets.get(to)}" and "${from}" are both renamed to "${to}" in the exports.`)
    }

    targets.set(to, from)
  }

  const sorted = map => [...map].sort(([a], [b]) => a.localeCompare(b))

  return {
    kind: 'exports',
    live,
    renames,
    deleted,
    fingerprint: fingerprint({ live: sorted(live), renames: sorted(renames), deleted: [...deleted].sort() })
  }
}

// The classes hosted after replaying the migrations, and those they deleted
export function migrationsDeclaration (classes, steps, migrations) {
  return {
    kind: 'migrations',
    classes: [...classes.values()].filter(record => !record.internal),
    deleted: steps.flatMap(step => step.deleted),
    fingerprint: fingerprint(migrations)
  }
}

function recordOf (namespace) {
  return {
    className: namespace.name,
    originalName: namespace.originalName,
    aliases: [...namespace.aliases],
    keyId: namespace.keyId,
    sql: namespace.storage === 'sqlite',
    generation: namespace.generation
  }
}

// Computes the next catalog from the current one and the declaration of a deployment. It is pure, and throws before
// anything is written when the declaration is invalid against the catalog. Returns:
// - document: the next catalog, to commit when changed is true;
// - records: the classes the deployment hosts, with their namespace keys;
// - unavailable: the classes a stale deployment declares but the catalog does not have anymore;
// - retired: the namespaces which are not live, whose local data every member deletes;
// - pending: the namespaces whose deletion still needs its shared cleanup;
// - changes, removable, warnings: what to report.
export function planCatalog ({ application, declaration, document, deployment }) {
  const next = structuredClone(document ?? emptyCatalog())

  if (next.version !== kCatalogVersion) {
    throw new CatalogError(`The Durable Objects catalog of the application "${application}" has the unsupported version ${next.version}.`)
  }

  const result = { document: next, changed: false, stale: false, records: [], unavailable: [], retired: [], pending: [], changes: [], removable: [], warnings: [] }
  const revision = next.revision + 1
  const identity = identityKey(deployment)

  let seen = next.deployments.find(entry => entry.id === identity)

  if (!seen) {
    seen = { id: identity, revision }
    next.deployments.push(seen)
    result.changed = true
  }

  // A deployment first seen before a change committed by another one must not undo it
  result.stale = next.lastChange !== null && next.lastChange.deployment !== identity && next.lastChange.revision > seen.revision

  const live = () => next.namespaces.filter(namespace => namespace.state === 'live')
  const byName = name => live().find(namespace => namespace.name === name)

  const change = (type, details) => {
    result.changes.push({ type, ...details })
    result.changed = true
    next.lastChange = { revision, deployment: identity }
  }

  if (result.stale) {
    planStale(declaration, live, byName, result)
  } else if (declaration.kind === 'exports') {
    planExports(application, declaration, next, live, byName, change, result, revision)
  } else {
    planMigrations(application, declaration, next, change, result, revision)
  }

  for (const namespace of next.namespaces) {
    if (namespace.state !== 'live') {
      result.retired.push({ keyId: namespace.keyId, name: namespace.name, originalName: namespace.originalName, state: namespace.state })
    }

    if (namespace.state === 'deleting') {
      result.pending.push({ keyId: namespace.keyId, name: namespace.name, originalName: namespace.originalName, revision: namespace.deletedRevision })
    }
  }

  if (result.changed) {
    next.revision = revision
  }

  return result
}

// A stale deployment changes nothing: it hosts the live namespaces matching the classes it declares, by name or by a
// previous name, and the other classes are unavailable
function planStale (declaration, live, byName, result) {
  const names = declaration.kind === 'exports' ? [...declaration.live.keys()] : declaration.classes.map(record => record.className)

  for (const name of names) {
    const namespace = byName(name) ?? live().find(candidate => candidate.aliases.includes(name))

    if (namespace) {
      const record = recordOf(namespace)
      record.className = name
      record.aliases = [...new Set([namespace.name, ...namespace.aliases])].filter(alias => alias !== name)
      result.records.push(record)
    } else {
      result.unavailable.push(name)
    }
  }

  result.warnings.push('This deployment is older than the last change of the Durable Object classes: it applies no change.')
}

function planExports (application, declaration, next, live, byName, change, result, revision) {
  const origins = new Map()

  for (const [from, to] of declaration.renames) {
    const source = byName(from)
    const target = byName(to)

    if (source && target) {
      throw new CatalogError(`The Durable Object class "${from}" cannot be renamed to "${to}": both exist.`)
    }

    if (source) {
      source.name = to
      source.aliases = [...new Set([...source.aliases, from])]
      next.exportsLifecycle = true
      change('renamed', { from, to, keyId: source.keyId })
    } else if (target?.aliases.includes(from)) {
      result.removable.push({ className: from, state: 'renamed' })
    } else if (target) {
      result.warnings.push(`The Durable Object class "${from}" is renamed to "${to}", but "${to}" was not created by renaming it: the entry has no effect.`)
      result.removable.push({ className: from, state: 'renamed' })
    } else {
      // No history: the target is created with the original name of the rename, as the migrations would
      origins.set(to, from)
    }
  }

  for (const name of declaration.deleted) {
    const namespace = byName(name)

    if (namespace) {
      namespace.state = 'deleting'
      namespace.deletedRevision = revision
      next.exportsLifecycle = true
      change('deleted', { className: name, keyId: namespace.keyId, generation: namespace.generation })
    } else if (!next.namespaces.some(candidate => candidate.name === name && candidate.state === 'deleting')) {
      result.removable.push({ className: name, state: 'deleted' })
    }
  }

  for (const [name, { storage }] of declaration.live) {
    const namespace = byName(name)

    if (namespace) {
      if (namespace.storage !== storage) {
        throw new CatalogError(`The storage of the Durable Object class "${name}" cannot change from "${namespace.storage}" to "${storage}".`)
      }

      continue
    }

    // A previous name of another class is taken by the new class
    for (const other of live()) {
      if (other.aliases.includes(name)) {
        other.aliases = other.aliases.filter(alias => alias !== name)
        result.warnings.push(`The Durable Object class "${other.name}" is not reachable by its previous name "${name}" anymore: a new class has that name.`)
      }
    }

    const originalName = origins.get(name) ?? name
    const generation = 1 + Math.max(0, ...next.namespaces.filter(candidate => candidate.originalName === originalName).map(candidate => candidate.generation))

    next.namespaces.push({
      keyId: catalogKeyId(application, originalName, generation),
      name,
      aliases: originalName === name ? [] : [originalName],
      originalName,
      storage,
      generation,
      state: 'live',
      createdRevision: revision
    })

    if (generation > 1) {
      next.exportsLifecycle = true
    }

    change('created', { className: name, generation })
  }

  for (const namespace of live()) {
    if (!declaration.live.has(namespace.name)) {
      throw new CatalogError(
        `The Durable Object class "${namespace.name}" exists: declare it in the exports, or declare it with "state": "deleted" to delete it and its data.`
      )
    }
  }

  for (const namespace of live()) {
    result.records.push(recordOf(namespace))
  }
}

// Applications using migrations keep the catalog current, so that they can move to the exports later. The migrations
// stay the source of truth: their classes keep the keys derived from their original names.
function planMigrations (application, declaration, next, change, result, revision) {
  if (next.exportsLifecycle) {
    throw new CatalogError(
      'The Durable Object classes were renamed or deleted with the exports of the Wrangler configuration: the application cannot move back to migrations.'
    )
  }

  for (const record of declaration.classes) {
    const namespace = next.namespaces.find(candidate => candidate.keyId === record.keyId)
    const storage = record.sql ? 'sqlite' : 'legacy-kv'

    if (!namespace) {
      next.namespaces.push({
        keyId: record.keyId,
        name: record.className,
        aliases: [...record.aliases],
        originalName: record.originalName,
        storage,
        generation: 1,
        state: 'live',
        createdRevision: revision
      })
      change('created', { className: record.className, generation: 1 })
    } else if (namespace.name !== record.className || namespace.state !== 'live' || JSON.stringify(namespace.aliases) !== JSON.stringify(record.aliases)) {
      if (namespace.name !== record.className) {
        change('renamed', { from: namespace.name, to: record.className, keyId: namespace.keyId })
      } else {
        change('updated', { className: record.className, keyId: namespace.keyId })
      }

      namespace.name = record.className
      namespace.aliases = [...record.aliases]
      namespace.state = 'live'
      delete namespace.deletedRevision
    }
  }

  // The migrations delete the data of their deleted classes themselves, with their tags
  for (const record of declaration.deleted) {
    const namespace = next.namespaces.find(candidate => candidate.keyId === record.keyId)
    const alive = declaration.classes.some(candidate => candidate.keyId === record.keyId)

    if (namespace && namespace.state === 'live' && !alive) {
      namespace.state = 'deleted'
      namespace.deletedRevision = revision
      change('deleted', { className: namespace.name, keyId: namespace.keyId, generation: 1 })
    } else if (!namespace && !alive) {
      next.namespaces.push({
        keyId: record.keyId,
        name: record.className,
        aliases: [...record.aliases],
        originalName: record.originalName,
        storage: record.sql ? 'sqlite' : 'legacy-kv',
        generation: 1,
        state: 'deleted',
        createdRevision: revision,
        deletedRevision: revision
      })
      result.changed = true
    }
  }

  for (const namespace of next.namespaces) {
    if (namespace.state === 'live' && !declaration.classes.some(record => record.keyId === namespace.keyId)) {
      result.warnings.push(`The Durable Object class "${namespace.name}" is in the catalog but not in the migrations.`)
    }
  }

  for (const record of declaration.classes) {
    result.records.push({ ...record, aliases: [...record.aliases], generation: 1 })
  }
}

// Marks the deletion of a namespace as completed, once its shared cleanup is done
export function completeDeletion (document, keyId) {
  const next = structuredClone(document)
  const namespace = next.namespaces.find(candidate => candidate.keyId === keyId)

  if (!namespace || namespace.state !== 'deleting') {
    return null
  }

  namespace.state = 'deleted'
  next.revision++
  return next
}

// The bindings of other applications which reference a class the exports delete, by its current name or a previous one.
// A previous name taken by a live class does not count: the binding reaches that class.
export function checkExternalBindings (application, declaration, plan, bindings = []) {
  if (declaration.kind !== 'exports' || bindings.length === 0) {
    return
  }

  const live = new Set(plan.document.namespaces.filter(namespace => namespace.state === 'live').map(namespace => namespace.name))
  const deleted = new Map()

  for (const namespace of plan.document.namespaces) {
    if (namespace.state !== 'live' && declaration.deleted.has(namespace.name)) {
      for (const name of [namespace.name, ...namespace.aliases]) {
        if (!live.has(name)) {
          deleted.set(name, namespace.name)
        }
      }
    }
  }

  const references = bindings.filter(binding => deleted.has(binding.className))

  if (references.length > 0) {
    const list = references.map(({ application, name, className }) => `${application} (${name}: ${className === deleted.get(className) ? className : `${className}, now ${deleted.get(className)}`})`)
    throw new CatalogError(`The Durable Object classes deleted in the exports of the application "${application}" are still bound by: ${list.join(', ')}. Remove the bindings first.`)
  }
}

// Loads the catalog, plans against it and commits the plan when it changes the catalog, retrying when another member
// committed in the meantime. A stale deployment commits nothing. store is { load(), commit(document, version) }. The
// plan is validated against the bindings of the other applications before anything is written.
export async function reconcileCatalog ({ store, application, declaration, deployment, externalBindings, attempts = 20 }) {
  for (let attempt = 0; attempt < attempts; attempt++) {
    const { document, version } = await store.load()
    const plan = planCatalog({ application, declaration, document, deployment })

    if (!plan.stale) {
      checkExternalBindings(application, declaration, plan, externalBindings)
    }

    if (!plan.changed || plan.stale) {
      return { ...plan, changed: false }
    }

    if (await store.commit(plan.document, version)) {
      return plan
    }
  }

  throw new CatalogError(`Cannot update the Durable Objects catalog of the application "${application}": too many concurrent changes.`)
}

// Plans against the current catalog without committing anything, i.e. to learn about changes of newer deployments
export async function readCatalog ({ store, application, declaration, deployment }) {
  const { document } = await store.load()
  return planCatalog({ application, declaration, document, deployment })
}

// Marks the deletion of a namespace as done, once its shared cleanup completed. Returns false when it was already done.
export async function commitDeletion ({ store, keyId, attempts = 20 }) {
  for (let attempt = 0; attempt < attempts; attempt++) {
    const { document, version } = await store.load()
    const next = document && completeDeletion(document, keyId)

    if (!next) {
      return false
    }

    if (await store.commit(next, version)) {
      return true
    }
  }

  throw new CatalogError('Cannot record the deletion of a Durable Object namespace: too many concurrent changes.')
}
