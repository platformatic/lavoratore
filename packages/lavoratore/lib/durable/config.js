import { createHmac } from 'node:crypto'
import { hostname, networkInterfaces } from 'node:os'
import { resolve } from 'node:path'
import { defaultCaposquadra } from './caposquadra.js'
import { exportsDeclaration, migrationsDeclaration, planCatalog } from './catalog.js'
import { createApplicationKey, defaultSecret, namespaceKeyId } from './ids.js'
import { kMemoryInterval, kPressureCalm, kPressureFloor, kPressureMargin, kPressurePeakChecks, kPressureStep, kSaturationObjects, kSaturationThreshold, kSaturationWindow } from './memory.js'

export const defaultStoragePath = '.lavoratore/durable-objects'

// The limits of SQLite-backed Durable Objects on Cloudflare, so that objects fail in the same way. The queue limits are
// not published by Cloudflare.
export const defaultLimits = {
  maxStorageBytes: 10 * 1024 ** 3,
  maxValueBytes: 2 * 1024 * 1024,
  maxRowBytes: 2 * 1024 * 1024,
  maxStatementLength: 100 * 1024,
  maxBoundParameters: 100,
  maxColumns: 100,
  maxFunctionArguments: 32,
  maxLikePatternLength: 50,
  maxQueuedEvents: 1000,
  maxQueueTime: 30000
}

// false disables all the limits, and null disables one
export function resolveLimits (limits = {}) {
  if (limits === false) {
    return Object.fromEntries(Object.keys(defaultLimits).map(name => [name, null]))
  }

  return { ...defaultLimits, ...limits }
}

// Replication of the objects databases, see Replication
function resolveReplication (storage = {}, applications) {
  if (!storage.replica) {
    return null
  }

  const application = storage.replication ?? 'lavoratore-replication'

  if (applications && !applications.includes(application)) {
    throw new Error(`The Durable Objects replica needs the application "${application}" running @platformatic/lavoratore-replication, but the Watt instance has no such application.`)
  }

  let url

  try {
    url = new URL(storage.replica)
  } catch {
    throw new Error('The Durable Objects replica must be a Postgres URL or an s3://bucket/prefix URL.')
  }

  if (url.protocol === 's3:') {
    if (!url.hostname) {
      throw new Error('The Durable Objects S3 replica URL must contain the bucket, i.e. "s3://bucket/prefix".')
    }

    if (url.username || url.password) {
      throw new Error('The Durable Objects S3 replica URL cannot contain credentials: use the AWS environment variables or roles.')
    }
  } else if (url.protocol !== 'postgres:' && url.protocol !== 'postgresql:') {
    throw new Error(`The Durable Objects replica must be a Postgres or S3 URL, got "${url.protocol}//…".`)
  }

  // Whether this member is able to confirm writes on a follower, and to follow: whether it does is the switch of the
  // application, see DurableObjectHost.followersSwitch()
  const followers = storage.confirmation === 'followers'
    ? { maxFileSize: storage.followers?.maxFileSize ?? 16 * 1024 * 1024, maxPending: storage.followers?.maxPending ?? 64 * 1024 * 1024 }
    : null

  return { url: storage.replica, application, followers }
}

// The host other members reach this one at, when placement.address is not set: the first external IPv4 address,
// which is the pod IP in Kubernetes, and works for Deployments as well as StatefulSets. The hostname only resolves
// for the pods of a StatefulSet with a headless Service, so it is the fallback when there is no such address.
export function defaultMemberHost (interfaces = networkInterfaces(), fallback = hostname()) {
  for (const entries of Object.values(interfaces)) {
    for (const entry of entries ?? []) {
      if (entry.family === 'IPv4' && !entry.internal) {
        return entry.address
      }
    }
  }

  return fallback
}

// What whoever runs the deployment tells about it when the Watt instance starts, i.e. ICC through watt-extra: a JSON
// object in this variable, of which each capability reads what it needs. Lavoratore reads whether the version is
// staged, see resolveStaged().
export const kDeploymentContextVariable = 'PLT_DEPLOYMENT_CONTEXT'

// The context of the deployment, as { context, error }: null without one, and with the error when it is not a JSON
// object, which is then ignored: a deployment started without its context starts as it would on its own
export function readDeploymentContext (env = process.env) {
  const value = env[kDeploymentContextVariable]

  if (value === undefined || value === '') {
    return { context: null, error: null }
  }

  try {
    const context = JSON.parse(value)

    if (context === null || typeof context !== 'object' || Array.isArray(context)) {
      return { context: null, error: new Error(`The ${kDeploymentContextVariable} variable is not a JSON object.`) }
    }

    return { context, error: null }
  } catch (err) {
    return { context: null, error: new Error(`The ${kDeploymentContextVariable} variable is not valid JSON: ${err.message}`) }
  }
}

// Whether the Watt instance starts staged, i.e. receives no objects until it is promoted. A context which says that
// the version is staged wins over the configuration: whoever stages a version must not find its Watt instances
// receiving objects because of what their configuration says. Otherwise the configuration decides, with
// "placement.staged", or with "placement.promoted", its former name, which says the opposite.
export function resolveStaged (placement = {}, context = null) {
  if (placement.staged !== undefined && placement.promoted !== undefined && placement.staged === placement.promoted) {
    throw new Error('The "placement.staged" and "placement.promoted" options of Durable Objects contradict each other: set "placement.staged" only.')
  }

  if (context?.version?.staged === true) {
    return true
  }

  return placement.staged ?? (placement.promoted === undefined ? false : !placement.promoted)
}

// Placement of objects across the members (Watt instances) of an application, see ClusterNode. The member is run by
// lavoratore-caposquadra when the Watt instance has it, and by the threads of the application otherwise.
function resolvePlacement (placement = {}, replicated, applications, context = null) {
  const type = placement.type ?? 'local'

  if (type === 'local') {
    return { type }
  }

  if (placement.orphanPolicy === 'restore' && !replicated) {
    throw new Error('The "restore" orphan policy of Durable Objects requires the "storage.replica" option.')
  }

  if (!placement.redis) {
    throw new Error('The "coordinator" placement of Durable Objects requires the "placement.redis" option.')
  }

  const staged = resolveStaged(placement, context)
  const listen = { host: placement.listen?.host ?? '0.0.0.0', port: Number(placement.listen?.port ?? 3043) }
  const memberId = placement.memberId ?? hostname()
  let address = placement.address ?? `ws://${defaultMemberHost()}:${listen.port}`

  // Addresses can be given as HTTP URLs
  address = address.replace(/^http(s?):/, 'ws$1:')

  return {
    type,
    redis: placement.redis,
    keyPrefix: placement.keyPrefix ?? 'lavoratore',
    memberId,
    address,
    listen,
    connectTimeout: placement.connectTimeout ?? 2000,
    strategy: placement.strategy ?? 'least-loaded',
    ttl: placement.ttl ?? 30,
    orphanPolicy: placement.orphanPolicy ?? (replicated ? 'restore' : 'wait'),
    // Draining moves the objects to other members, which restore them from the replica: without one, the objects stay
    drainOnStop: replicated && (placement.drainOnStop ?? true),
    drainTimeout: placement.drainTimeout ?? 10000,
    // A staged deployment receives no objects until it is promoted, see DurableObjectHost.promote()
    staged,
    promoted: !staged,
    // The objects of each namespace are indexed in Valkey, to be listed, see docs/design/objects-index.md
    objectsIndex: placement.objectsIndex ?? true,
    rebalance: resolveRebalance(placement.rebalance, replicated),
    caposquadra: resolveCaposquadra(placement.caposquadra, applications)
  }
}

// The rebalancer moves objects between members, which restore them from the replica: without one, it is disabled
function resolveRebalance (rebalance = {}, replicated) {
  return {
    enabled: replicated && (rebalance.enabled ?? true),
    policy: rebalance.policy ?? 'even',
    interval: rebalance.interval ?? 30000,
    tolerance: rebalance.tolerance ?? 0.2,
    maxMovesPerRound: rebalance.maxMovesPerRound ?? 20,
    maxReliefMovesPerRound: rebalance.maxReliefMovesPerRound ?? 100,
    maxInactiveMovesPerRound: rebalance.maxInactiveMovesPerRound ?? 200,
    minMembers: rebalance.minMembers ?? 2,
    cooldown: rebalance.cooldown ?? 300000,
    activeObjects: rebalance.activeObjects ?? 'idle',
    minLoad: rebalance.minLoad ?? 0.05,
    // The event loop utilization above which a member is busy, see docs/design/busy-members.md
    busyUtilization: rebalance.busyUtilization ?? 0.8
  }
}

// Returns the ID of the lavoratore-caposquadra application, or null when the Watt instance does not have it. An ID set
// explicitly must exist. When the list of applications is not known, the default is assumed to be missing.
export function resolveCaposquadra (id, applications) {
  const target = id ?? defaultCaposquadra

  if (applications?.includes(target)) {
    return target
  }

  if (id !== undefined) {
    throw new Error(`The Durable Objects placement uses the application "${id}" as lavoratore-caposquadra, but the Watt instance has no such application.`)
  }

  return null
}

// The Durable Object entries of the declarative "exports" map of the Wrangler configuration file, the alternative to
// migrations
export function durableObjectExports (wrangler) {
  return Object.entries(wrangler.exports ?? {}).filter(([, entry]) => entry?.type === 'durable-object')
}

// Whether the application has Durable Objects to host or to reconcile. An exports map without Durable Objects counts:
// it is what remains once the last class was deleted and its entry removed, and the catalog must still be followed.
export function needsDurableObjects (wrangler, options) {
  return Boolean(
    wrangler.durable_objects ||
      wrangler.migrations ||
      (wrangler.exports !== null && typeof wrangler.exports === 'object') ||
      options
  )
}

// The Durable Object bindings of an application: those of the Wrangler configuration file, overridden by name by those of
// the application configuration file. Each one references a class of an application, by default the one binding it.
export function resolveBindings (application, wrangler, options = {}) {
  const bindings = {}

  for (const { name, class_name: className, script_name: scriptName } of wrangler.durable_objects?.bindings ?? []) {
    bindings[name] = { className, application: scriptName ?? application }
  }

  for (const [name, binding] of Object.entries(options.bindings ?? {})) {
    bindings[name] =
      typeof binding === 'string'
        ? { className: binding, application }
        : { className: binding.className, application: binding.application ?? application }
  }

  return bindings
}

// The bindings of another application which reference the classes of target
export function externalBindings (application, target, wrangler, options) {
  return Object.entries(resolveBindings(application, wrangler, options))
    .filter(([, binding]) => binding.application === target)
    .map(([name, { className }]) => ({ application, name, className }))
}

// Replays the migrations and returns the classes hosted by the application, plus the classes deleted by each tag
export function resolveMigrations (application, migrations = []) {
  const classes = new Map()
  const steps = []

  const create = (className, sql) => {
    if (classes.has(className)) {
      throw new Error(`The Durable Object class "${className}" is created more than once in the migrations.`)
    }

    classes.set(className, { className, originalName: className, keyId: namespaceKeyId(application, className), sql, aliases: [] })
  }

  for (const migration of migrations) {
    const deleted = []

    if (migration.transferred_classes?.length) {
      throw new Error('The "transferred_classes" migration directive is not supported.')
    }

    for (const className of migration.new_sqlite_classes ?? []) {
      create(className, true)
    }

    for (const className of migration.new_classes ?? []) {
      create(className, false)
    }

    for (const { from, to } of migration.renamed_classes ?? []) {
      const record = classes.get(from)

      if (!record) {
        throw new Error(`Cannot rename the Durable Object class "${from}" since no migration created it.`)
      }

      classes.delete(from)
      classes.set(to, { ...record, className: to, aliases: [...record.aliases, from] })
    }

    for (const className of migration.deleted_classes ?? []) {
      const record = classes.get(className)

      if (!record) {
        throw new Error(`Cannot delete the Durable Object class "${className}" since no migration created it.`)
      }

      classes.delete(className)
      deleted.push(record)
    }

    steps.push({ tag: migration.tag, deleted })
  }

  return { classes, steps }
}

// Merges the Wrangler configuration with the application configuration, which takes precedence
// internalClasses are the names of the classes Lavoratore registers to implement other bindings on Durable Objects, such
// as queues. Their names are not valid JavaScript identifiers, so they never clash with the classes of the Worker.
// Who applies the changes of the exports. Several Watt instances can run several deployments at once, which only the
// command orders: "start" is for a single Watt instance.
function resolveApply (apply, placement) {
  if (placement.type === 'coordinator') {
    if (apply === 'start') {
      throw new Error('The "start" value of "durableObjects.apply" requires the local placement: with the coordinator placement, Watt instances of several deployments run at once, and only the durable-objects:apply command orders them.')
    }

    return 'command'
  }

  return apply ?? 'start'
}

export function resolveDurableObjectsConfig ({ application, applications, root, wrangler, options = {}, internalClasses = [], env = process.env }) {
  const bindings = resolveBindings(application, wrangler, options)

  const exported = durableObjectExports(wrangler)

  if (exported.length > 0 && wrangler.migrations?.length > 0 && !options.migrations) {
    throw new Error('The Wrangler configuration file declares Durable Objects both in "exports" and in "migrations", which are mutually exclusive.')
  }

  // An exports map without Durable Objects, i.e. once the last class was deleted and its entry removed, keeps the
  // application on the exports: the catalog forbids going back to migrations
  const declaresExports = wrangler.exports !== null && typeof wrangler.exports === 'object' && !(wrangler.migrations?.length > 0)
  const useExports = !options.migrations && (exported.length > 0 || declaresExports)
  let classes
  let steps
  let declaration

  if (useExports) {
    // The records are provisional: the host resolves them against the catalog of the namespaces before serving. These
    // are the ones of an empty catalog, which tools without access to the catalog use.
    declaration = exportsDeclaration(exported)
    const { records } = planCatalog({ application, declaration, document: null, deployment: 'configuration' })
    classes = new Map(records.map(record => [record.className, record]))
    steps = []
  } else {
    const migrations = options.migrations ?? wrangler.migrations ?? []
    const resolved = resolveMigrations(application, migrations)
    classes = resolved.classes
    steps = resolved.steps
    declaration = migrationsDeclaration(classes, steps, migrations)
  }

  for (const className of internalClasses) {
    classes.set(className, { className, originalName: className, keyId: namespaceKeyId(application, className), sql: true, aliases: [], internal: true })
  }

  for (const [name, { className, application: target }] of Object.entries(bindings)) {
    if (target === application && declaration.kind === 'exports' && (declaration.deleted.has(className) || declaration.renames.has(className))) {
      throw new Error(
        `The Durable Object binding "${name}" references the class "${className}", which is ${declaration.deleted.has(className) ? 'deleted' : 'renamed'} in the exports.`
      )
    }

    if (target === application && !classes.has(className)) {
      throw new Error(
        `The Durable Object binding "${name}" references the class "${className}", which no migration created. Add it to "new_sqlite_classes" in the migrations, or to the exports.`
      )
    }
  }

  // Every name a class had is accepted, so that callers which are not yet aware of a rename keep working
  const aliases = new Map()

  for (const record of classes.values()) {
    aliases.set(record.className, record)

    for (const alias of record.aliases) {
      aliases.set(alias, record)
    }
  }

  const secret = options.secret
  const keys = new Map()
  const replication = resolveReplication(options.storage, applications)
  const storageSynchronous = options.storage?.synchronous ?? (replication ? 'NORMAL' : 'FULL')

  if (storageSynchronous === 'NORMAL' && !replication) {
    throw new Error('The "NORMAL" SQLite synchronous mode of Durable Objects requires the "storage.replica" option.')
  }

  // What whoever runs the deployment told about it, see readDeploymentContext()
  const deployment = readDeploymentContext(env)
  const placement = resolvePlacement(options.placement, replication !== null, applications, deployment.context)

  return {
    application,
    // Why the context of the deployment was ignored, for whoever logs it, or null
    deploymentContextError: deployment.error,
    bindings,
    classes,
    aliases,
    steps,
    declaration,
    catalogRefreshInterval: options.catalogRefreshInterval ?? 10000,
    storagePath: resolve(root, options.storage?.path ?? defaultStoragePath),
    storageSynchronous,
    idleTimeout: options.idleTimeout ?? 70000,
    // How long a thread keeps the lease of an object it evicted, and how many of them at most: 0 keeps none
    dormantTimeout: options.dormantTimeout ?? 60000,
    maxDormantObjects: options.maxDormantObjects ?? 10000,
    limits: resolveLimits(options.limits),
    // The objects each thread keeps in memory, see memory.js: null disables the cap on their number, or the eviction
    // under memory pressure
    memory: {
      maxObjects: options.memory?.maxObjects ?? null,
      pressure: options.memory?.pressure === undefined ? 0.8 : options.memory.pressure,
      limit: options.memory?.limit ?? null,
      step: options.memory?.step ?? kPressureStep,
      margin: options.memory?.margin ?? kPressureMargin,
      minObjects: options.memory?.minObjects ?? kPressureFloor,
      calmChecks: options.memory?.calmChecks ?? kPressureCalm,
      peakChecks: options.memory?.peakChecks ?? kPressurePeakChecks,
      checkInterval: options.memory?.checkInterval ?? kMemoryInterval,
      saturation: {
        threshold: options.memory?.saturation?.threshold ?? kSaturationThreshold,
        window: options.memory?.saturation?.window ?? kSaturationWindow,
        maxObjects: options.memory?.saturation?.maxObjects ?? kSaturationObjects
      }
    },
    leaseTtl: options.placement?.leaseTtl ?? 10000,
    replication,
    placement,
    apply: resolveApply(options.apply, placement),
    // The key used to derive and validate the IDs of the namespaces hosted by an application
    getApplicationKey (target) {
      let key = keys.get(target)

      if (!key) {
        key = createApplicationKey(secret ?? defaultSecret(target), target)
        keys.set(target, key)
      }

      return key
    },
    // The key used to authenticate the connections between the members of the application
    getClusterKey () {
      return createHmac('sha256', secret ?? defaultSecret(application)).update(`cluster/${application}`).digest()
    }
  }
}
