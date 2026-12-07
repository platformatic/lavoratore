import { ensureLoggableError } from '@platformatic/foundation'
import { getITC, getMessaging, getSendHealthSignal, getWorkerId } from '@platformatic/globals'
import { newMessagePortRpcSession, RpcTarget } from 'capnweb'
import { existsSync, rmSync } from 'node:fs'
import { hostname } from 'node:os'
import { createHash, randomUUID } from 'node:crypto'
import { join } from 'node:path'
import { setTimeout as sleep } from 'node:timers/promises'
import { threadId } from 'node:worker_threads'
import { PortAdapter } from '../port.js'
import { Rebalancer } from './balance/rebalancer.js'
import { isCold, isMovable, selectByLoad, selectObjects, selectRelief } from './balance/select.js'
import { kUtilizationInterval, kUtilizationStaleIntervals, memberUtilization, UtilizationSampler } from './utilization.js'
import { joinCaposquadra, kAlarmMessage, kPlacementMessage, memberOptions } from './caposquadra.js'
import { adoptCatalog, commitDeletion, deploymentIdentity, identityKey, readCatalog, reconcileCatalog } from './catalog.js'
import { ClusterNode, kPingTimeout, withDeadline } from './cluster.js'
import { classDeleted, kOwnershipLost, kReservationExpired, misrouted, notOwner, overloaded, ownershipLost, unavailable } from './errors.js'
import { kPressureInterval, MemoryGovernor, Saturation, threadPressure } from './memory.js'
import { HibernationRecord } from './hibernation.js'
import { idFromName, isValidId, objectKey as objectKeyOf } from './ids.js'
import { afterOutputGate } from './gate.js'
import { Instance } from './instance.js'
import { drainObjects, performMove } from './move.js'
import { DurableObjectId } from './namespace.js'
import { indexUpdatesOf } from './objects-index.js'
import { LocalRegistry } from './registry.js'
import { kDurableObjectMessage } from './router.js'
import { Replication } from './replication.js'
import { BurstLog, ResetLog, ResetQueue } from './resets.js'
import { featuresOf, kIndexPageLimit, namespacesInterval, processIncarnation, ValkeyRegistry } from './valkey.js'
import { flushWebSocketCloses, toRpcResult } from './websocket.js'

const kFetchWrapped = Symbol.for('plt.lavoratore.durableObjects.fetchWrapped')
// The waiters left on other members are renewed this often, well within their lifetime there, and given up when no
// round or pass asked for their move for this many intervals of the rebalancer, a minute at least
const kWaiterRenewal = 5000
// The other members tried for an object which its member cannot keep, when the first one restores too much already
const kAlternateTargets = 3
// A thread asked for its event loop utilization answers within this time, or is taken for one which cannot tell
const kUtilizationTimeout = 2000
const kWaiterIdleRounds = 3
const kWaiterIdleMin = 60000

// Moves an object to another member, see moveObject(): sent to the application by the tools of the Watt instance
// The health signal which tells Watt the saturation of a thread, see #reportSaturation(). The type is prefixed, not to
// be taken for a signal of the same name of another application, or of Watt.
export const kSaturationSignal = 'lavoratore_saturation'
export const kMoveMessage = 'plt:lavoratore:durable-objects:move'
// Asks the member to move its objects away, see DurableObjectHost.drainMember()
export const kDrainMessage = 'plt:lavoratore:drain'
// Asks a thread for the work it has in flight, see DurableObjectHost.pendingMember()
export const kPendingMessage = 'plt:lavoratore:durable-objects:pending'
// Sent by the replication application to reach a member which follows the objects of this one, or which this one
// took an object over from: { member, method, request }, see docs/design/follower-writes.md
export const kFollowerCallMessage = 'plt:lavoratore:follower:call'
// How long the choice of the follower of this member, and its copy of the switch, are used before they are read again
const followerChoiceLifetime = 5000
// Asks a member to move objects of a namespace to another member, for the rebalancer: { from, keyId, count, to }, where
// from is this member or another one, which it asks in turn
export const kMoveObjectsMessage = 'plt:lavoratore:durable-objects:move-objects'
// Asks a member for the load of its objects by namespace, for the rebalancer: { from }, this member or another one, which
// it asks in turn, see DurableObjectHost.requestLoads()
export const kMemberLoadsMessage = 'plt:lavoratore:durable-objects:member-loads'
// The load of the objects of a thread, by namespace key, see DurableObjectHost.loadsMember()
export const kLoadsMessage = 'plt:lavoratore:durable-objects:loads'
// The event loop utilization of a thread, see UtilizationSampler.report(), and the one of the member, which any thread
// answers for lavoratore-caposquadra, see DurableObjectHost.utilizationMember()
export const kUtilizationMessage = 'plt:lavoratore:durable-objects:utilization'
export const kMemberUtilizationMessage = 'plt:lavoratore:durable-objects:member-utilization'
// The objects active in a thread, with their activity, for the choice of the objects to move
export const kInstancesMessage = 'plt:lavoratore:durable-objects:instances'
// The objects a thread left out for lack of room, see Saturation, and those of them which moved to another member
export const kLeftOutMessage = 'plt:lavoratore:durable-objects:left-out'
export const kForgetLeftOutMessage = 'plt:lavoratore:durable-objects:forget-left-out'
// Promotes a staged deployment: from then on the member receives objects
export const kPromoteMessage = 'plt:lavoratore:promote'
// Lists the objects of this member, see DurableObjectHost.listObjects()
export const kObjectsMessage = 'plt:lavoratore:objects'
// The objects of a thread, see DurableObjectHost.listObjects()
export const kThreadObjectsMessage = 'plt:lavoratore:durable-objects:objects'
// How many objects a thread holds, by class, see DurableObjectHost.listClasses()
export const kThreadClassCountsMessage = 'plt:lavoratore:durable-objects:class-counts'
// A page of the objects of a namespace, from the index in Valkey, see DurableObjectHost.listIndex()
export const kObjectsIndexMessage = 'plt:lavoratore:objects:index'
// The classes of the application, with how many objects each has, see DurableObjectHost.listClasses()
export const kClassesMessage = 'plt:lavoratore:classes'
// The live members, with the objects placed on each, see DurableObjectHost.listMembers()
export const kMembersMessage = 'plt:lavoratore:members'
// What this member reaches, see DurableObjectHost.diagnoseMember()
export const kDiagnoseMessage = 'plt:lavoratore:diagnose'
// Stops the drain of this member and lets it receive objects again, see DurableObjectHost.resumeMember()
export const kResumeMessage = 'plt:lavoratore:resume'
// Stops the drain a thread runs, without resuming the member: the first step of a resume, see resumeMember()
export const kStopDrainMessage = 'plt:lavoratore:durable-objects:stop-drain'
// Asks a thread to read the catalog again now, i.e. after another thread applied the deployment
export const kRefreshMessage = 'plt:lavoratore:durable-objects:refresh'

// watt-extra forwards the promotions and the drains requested by ICC through the ITC of the runtime, with the same names
// and payloads as the messages. Every Lavoratore application answers them, so that no answer always means that the
// application was not reached: one which has nothing to promote or drain, i.e. without Durable Objects or without the
// "coordinator" placement, answers { status: 'unsupported' }, and whoever asks has nothing to wait for.
export function handleOrchestration (host) {
  const itc = getITC({ throwOnMissing: false })

  if (!itc) {
    return
  }

  const placed = host?.placed === true

  itc.handle(kPromoteMessage, message => (placed ? host.promote(message ?? {}) : { promoted: false, status: 'unsupported' }))
  itc.handle(kDrainMessage, message => (placed ? host.requestDrain(message ?? {}) : { status: 'unsupported' }))
  itc.handle(kResumeMessage, () => (placed ? host.resumeMember() : { resumed: false, status: 'unsupported' }))
  // The objects are listed with any placement: only an application without Durable Objects has none to list
  itc.handle(kObjectsMessage, message => (host ? host.listObjects(message ?? {}) : { status: 'unsupported' }))
  itc.handle(kObjectsIndexMessage, message => (host ? host.listIndex(message ?? {}) : { status: 'unsupported' }))
  itc.handle(kClassesMessage, () => (host ? host.listClasses() : { status: 'unsupported' }))
  itc.handle(kMembersMessage, message => (placed ? host.listMembers(message ?? {}) : { status: 'unsupported' }))
  itc.handle(kDiagnoseMessage, () => (placed ? host.diagnoseMember() : { status: 'unsupported' }))
}

// Runs a check, and tells whether it passed and how long it took, in milliseconds, or why it failed. A check which
// does not end in time failed.
async function check (fn, timeout = kPingTimeout) {
  const start = process.hrtime.bigint()

  try {
    await withDeadline(fn(), timeout, `No answer in ${timeout} milliseconds`)
    return { ok: true, ms: Math.round(Number(process.hrtime.bigint() - start) / 1e4) / 100 }
  } catch (err) {
    return { ok: false, error: err.message }
  }
}

// The most objects a member lists, unless asked for fewer
const maxListedObjects = 1000

// Orders the objects by name, those without one first, as the index in Valkey does
function compareNames (a, b) {
  const left = a ?? ''
  const right = b ?? ''
  return left < right ? -1 : left > right ? 1 : 0
}

// Why objects are moved, i.e. by whom
const moveReasons = new Set(['command', 'drain', 'rebalance'])

// An affinity key which the messaging maps to the worker: the keys are hashed, so a few attempts find one
function affinityFor (messaging, application, worker) {
  for (let i = 0; i < 1000; i++) {
    const affinity = `${worker.thread}:${i}`

    if (messaging.getWorkerForAffinity(application, affinity)?.thread === worker.thread) {
      return affinity
    }
  }

  throw new Error(`No affinity key maps to the thread ${worker.thread} of the application "${application}".`)
}

// As on Cloudflare: 6 retries with exponential backoff starting at 2 seconds
const alarmMaxRetries = 6
const alarmRetryBase = 2000
const alarmMaxPollInterval = 1000

// Output gate for outgoing requests: writes made before a fetch() must be durable before the request is sent
function wrapFetch () {
  if (globalThis[kFetchWrapped]) {
    return
  }

  globalThis[kFetchWrapped] = true
  const originalFetch = globalThis.fetch

  globalThis.fetch = function fetch (...args) {
    return afterOutputGate(() => originalFetch.apply(this, args))
  }
}

// Applies the migrations which were not applied yet. All the threads of the application run this at startup: the first
// one applies them while holding the registry lock, the others find them applied. Migrations are tracked in the local
// registry even when objects are placed across multiple members, since every member deletes the data on its own volume.
export function applyMigrations (registry, config, logger, onDeleted) {
  const { application, steps, storagePath } = config

  return registry.applyMigrations(application, current => {
    const start = current === null ? 0 : steps.findIndex(step => step.tag === current) + 1

    if (current !== null && start === 0) {
      logger.warn(`The last applied Durable Objects migration "${current}" is not in the migrations anymore.`)
      return current
    }

    for (const { tag, deleted } of steps.slice(start)) {
      for (const record of deleted) {
        logger.warn(`Deleting the data of the Durable Object class "${record.className}" (migration "${tag}").`)
        rmSync(join(storagePath, application, record.keyId), { recursive: true, force: true })
        registry.deleteNamespaceAlarms(application, record.originalName)
        onDeleted?.(record)
      }
    }

    return steps.at(-1)?.tag ?? current
  })
}

// The main object of the sessions accepted by the host
class HostGateway extends RpcTarget {
  #host

  constructor (host) {
    super()
    this.#host = host
  }

  invoke (className, id, name, method, ...args) {
    return this.#host.invoke(className, id, name, method, args)
  }

  alarm (className, id, scheduledTime, retryCount) {
    return this.#host.alarm(className, id, scheduledTime, retryCount)
  }

  // Calls received from another member, which must not be forwarded again
  forwardedInvoke (className, id, name, method, ...args) {
    return this.#host.invoke(className, id, name, method, args, true)
  }

  forwardedAlarm (className, id, scheduledTime, retryCount) {
    return this.#host.alarm(className, id, scheduledTime, retryCount, true)
  }

  // The same, with the namespace of the object, which takes precedence over the class name
  invokeNamespace (keyId, className, id, name, method, ...args) {
    return this.#host.invoke(className, id, name, method, args, false, keyId)
  }

  alarmNamespace (keyId, className, id, scheduledTime, retryCount) {
    return this.#host.alarm(className, id, scheduledTime, retryCount, false, keyId)
  }

  forwardedInvokeNamespace (keyId, className, id, name, method, ...args) {
    return this.#host.invoke(className, id, name, method, args, true, keyId)
  }

  forwardedAlarmNamespace (keyId, className, id, scheduledTime, retryCount) {
    return this.#host.alarm(className, id, scheduledTime, retryCount, true, keyId)
  }

  // The steps of a move run in the thread owning the object, see moveObject()
  evict (objectKey, token, lease = null) {
    return this.#host.evictObject(objectKey, token, lease)
  }

  prepare (objectKey, reservation, load) {
    return this.#host.prepareObject(objectKey, reservation ?? null, load ?? null)
  }

  reserveRestore (objectKey, bytes, wait, waiter, attempt) {
    return this.#host.reserveRestore({ objectKey, bytes, wait, waiter, attempt })
  }

  renewReservation (id) {
    return this.#host.renewReservation(id)
  }

  follower (method, request) {
    return this.#host.followerCall(method, request)
  }

  cancelReservation (id) {
    return this.#host.cancelReservation(id)
  }

  pending () {
    return this.#host.pendingMember()
  }

  diagnose () {
    return this.#host.diagnoseMember()
  }

  moveObjects (keyId, count, to, owner, evacuation, load, maxLoad, inactive, relief, active) {
    return this.#host.moveObjects({ keyId, count, to, owner, evacuation, load, maxLoad, inactive, relief, active })
  }

  loads () {
    return this.#host.loadsMember()
  }
}

// What a host serves: its classes with their namespaces and previous names, and the classes waiting for the command
function classesSignature (records, unapplied) {
  const classes = records.map(record => `${record.className}=${record.keyId}:${[...record.aliases].sort().join(',')}`).sort()
  return JSON.stringify([classes, [...unapplied].sort()])
}

// As on Cloudflare, the live classes must be exported by the Worker, and the deleted ones must not anymore. Used by the
// hosts and by the durable-objects:apply command.
export function validateWorkerModule (config, module, internalClasses = new Map()) {
  const { declaration } = config

  for (const { className, internal } of config.classes.values()) {
    if (internal ? !internalClasses.has(className) : typeof module[className] !== 'function') {
      throw new Error(`The Durable Object class "${className}" is not exported by the Worker.`)
    }
  }

  if (declaration?.kind === 'exports') {
    for (const className of declaration.deleted) {
      if (typeof module[className] === 'function') {
        throw new Error(`The Durable Object class "${className}" is deleted in the exports, but the Worker still exports it. Remove the class from the Worker first.`)
      }
    }
  }
}

// Hosts the instances of the Durable Object classes of the application which this thread owns
export class DurableObjectHost {
  #config
  #application
  #module
  #env
  #exports
  #logger
  #metrics
  #router
  #local
  #registry
  #replication
  #followerChoice = null
  #releasing
  // The release of the lease of the instance last evicted, by object, while it is pending
  #releases
  #cluster
  #memberId
  #owner
  // This host, among those which had the same owner name: a restart of the process, or of the thread, makes another
  #incarnation = randomUUID()
  #key
  #instances
  #closing
  #draining
  #moving
  #waiters
  #sampler
  #utilization
  #memory
  // The saturation of this thread, see Saturation in memory.js, and its last value
  #saturation
  #saturated
  // When this thread last published its pressure, see #publishPressure()
  #pressureAt
  #memoryTimer
  // The objects being evicted, which are still in #instances until they are closed
  #evicting
  // The objects which were reset and wait to be closed, see ResetQueue, and the log of the resets
  #resets
  #resetLog
  #releaseLog
  #utilizationTimer
  #drainCutoff
  #waiterTimer
  #stopping
  #onRuntimeEvent
  #warnedPending
  #renewTimer
  #alarmTimer
  #unsubscribeWorkers
  #renewing
  #lastRenewal
  #indexCursor
  #hibernations
  // The records of the objects which are dormant, the one evicted first comes first: see #evict()
  #dormant
  // Whether this member drains, as this thread last read it: nothing stays dormant on a member which drains
  #memberDraining
  #internalClasses
  #catalogStore
  #deployment
  #deletedClasses
  #unappliedClasses
  #clientNamespaces
  #drainController
  #staged
  #retired
  #recordsByKeyId
  #refreshTimer
  #refreshing
  #lastRefresh
  #cleaning
  #pending
  #rebalancer
  #deploymentInfo

  constructor ({ config, module, env, exports, logger, metrics, router, internalClasses = new Map() }) {
    this.#config = config
    this.#internalClasses = internalClasses
    this.#application = config.application
    this.#module = module
    this.#env = env
    this.#exports = exports
    this.#logger = logger
    this.#metrics = metrics
    this.#router = router
    this.#key = config.getApplicationKey(config.application)
    this.#instances = new Map()
    this.#hibernations = new Map()
    this.#dormant = new Set()
    this.#memberDraining = false
    this.#releasing = new Set()
    this.#releases = new Map()
    this.#closing = false
    this.#draining = null
    this.#moving = 0
    this.#waiters = new Map()
    this.#sampler = new UtilizationSampler()
    this.#utilization = { value: null, at: 0 }
    this.#memory = new MemoryGovernor({ ...config.memory, logger })
    this.#saturation = new Saturation(config.memory.saturation)
    this.#saturated = 0
    this.#pressureAt = 0
    this.#evicting = 0
    this.#resets = new ResetQueue()
    this.#resetLog = new ResetLog(logger)
    this.#releaseLog = new BurstLog(logger, 'error', 'Cannot release the lease of a Durable Object.', count => `Cannot release the lease of ${count} more Durable Objects.`)
    this.#utilizationTimer = null
    this.#drainCutoff = null
    this.#waiterTimer = null
    this.#stopping = false
    this.#onRuntimeEvent = null
    this.#warnedPending = false
    this.#renewing = false
    this.#lastRenewal = 0
    this.#deletedClasses = new Set()
    this.#unappliedClasses = new Set()
    this.#clientNamespaces = new Map()
    this.#drainController = null
    // A member started unpromoted waits for its promotion: it applies nothing to the catalog and runs no migration,
    // see planCatalog()
    this.#staged = config.placement?.staged === true
    this.#retired = new Map()
    this.#recordsByKeyId = new Map()
    this.#refreshing = null
    this.#lastRefresh = 0
    this.#cleaning = null
    this.#rebalancer = null
    this.#deploymentInfo = null
    this.#memberId = config.placement.type === 'coordinator' ? config.placement.memberId : hostname()

    // Unique for each thread, even when the same worker is restarted
    this.#owner = `${this.#memberId}#${getWorkerId({ throwOnMissing: false }) ?? 0}#${process.pid}#${threadId}`
  }

  get instances () {
    return this.#instances.values()
  }

  // The records of the objects which were evicted while the host keeps their lease: those whose hibernatable
  // WebSockets stay open, and those which are dormant, see #evict()
  get hibernated () {
    return Array.from(this.#hibernations.values()).filter(record => record.hibernated)
  }

  // How many of them are dormant
  get dormant () {
    return this.#dormant.size
  }

  async start () {
    this.#validateModule()

    // Started without what the deployment told, i.e. as it would on its own: a version meant to start staged is not
    if (this.#config.deploymentContextError && this.#isFirstWorker()) {
      this.#logger.warn({ err: ensureLoggableError(this.#config.deploymentContextError) }, 'Cannot read the context of the deployment: it is ignored.')
    }

    // The objects in memory are bounded by their number and by the memory of the Watt instance, see memory.js
    if (this.#config.memory.maxObjects !== null || this.#config.memory.pressure !== null) {
      this.#memoryTimer = setInterval(() => this.#checkMemory(), this.#config.memory.checkInterval).unref()
    }

    const { placement, leaseTtl } = this.#config
    const deleted = []

    if (this.#config.replication) {
      this.#replication = new Replication(this.#config.replication)
    }

    this.#local = new LocalRegistry(join(this.#config.storagePath, 'registry.db'))
    this.#registry = this.#local

    if (placement.type === 'coordinator') {
      const commandTimeout = Math.max(Math.floor(leaseTtl / 5), 200)

      this.#registry = new ValkeyRegistry({
        url: placement.redis,
        keyPrefix: placement.keyPrefix,
        application: this.#application,
        strategy: placement.strategy,
        commandTimeout,
        logger: this.#logger,
        busyUtilization: placement.rebalance.busyUtilization,
        objectsIndex: placement.objectsIndex
      })
    }

    // The classes are resolved against the catalog of the namespaces before anything else uses them
    const plan = await this.#reconcile()

    // The migrations of the deployment, with their deletions of local data, alarms and replicas, run only when the plan
    // allows it: a stale deployment, or one the command did not admit, could delete classes the catalog keeps
    await this.#runMigrations(plan, deleted)

    if (placement.type === 'coordinator') {
      this.#cluster = new ClusterNode({
        application: this.#application,
        placement,
        registry: this.#registry,
        router: this.#router,
        logger: this.#logger,
        metrics: this.#metrics,
        key: this.#config.getClusterKey(),
        // Objects are spread evenly across the threads, so this estimates the load of the member. lavoratore-caposquadra
        // sums the active instances of all the threads instead.
        getLoad: () => (this.#instances.size + this.hibernated.length - this.#dormant.size) * Math.max(getMessaging().getWorkers(this.#application).length, 1),
        // The event loop utilization of the busiest thread of the member, as this thread last gathered it
        getUtilization: () => this.#publishedUtilization(),
        getAdvertisement: () => this.#advertisement(),
        join: placement.caposquadra ? () => joinCaposquadra(this.#config, this.#advertisement()) : null
      })
    }

    wrapFetch()

    const messaging = getMessaging()
    messaging.handle(kDurableObjectMessage, ({ port }) => this.accept(port))
    this.#unsubscribeWorkers = messaging.onWorkersChange(() => this.#rebalance())
    // With any placement: for the other applications of the Watt instance, as handleOrchestration() for its runtime
    messaging.handle(kObjectsMessage, message => this.listObjects(message ?? {}))
    messaging.handle(kThreadObjectsMessage, message => this.#objectsHere(message?.keys ?? null))
    messaging.handle(kThreadClassCountsMessage, () => this.#classCountsHere())
    messaging.handle(kObjectsIndexMessage, message => this.listIndex(message ?? {}))
    messaging.handle(kClassesMessage, () => this.listClasses())

    if (this.#cluster) {
      messaging.handle(kMoveMessage, message => this.moveObject(message))
      messaging.handle(kDrainMessage, message => this.requestDrain(message ?? {}))
      messaging.handle(kPendingMessage, () => this.#pendingHere())
      messaging.handle(kFollowerCallMessage, message => this.callFollower(message))
      messaging.handle(kMoveObjectsMessage, message => this.requestMoves(message))
      messaging.handle(kMemberLoadsMessage, message => this.requestLoads(message ?? {}))
      messaging.handle(kLoadsMessage, () => this.#loadsHere())
      messaging.handle(kUtilizationMessage, () => this.#sampler.report())
      messaging.handle(kMemberUtilizationMessage, () => this.utilizationMember())
      this.#sampler.start()

      // A thread which refreshes the record of the member itself gathers the utilization of the threads before each
      // heartbeat could need it, without ever making a heartbeat wait: see #publishedUtilization()
      if (!placement.caposquadra) {
        const gather = () => {
          this.utilizationMember().then(value => {
            this.#utilization = { value, at: Date.now() }
          }, () => {})
        }

        this.#utilizationTimer = setInterval(gather, kUtilizationInterval)
        this.#utilizationTimer.unref()
      }
      messaging.handle(kInstancesMessage, ({ objectKey }) => this.#instancesHere(objectKey))
      messaging.handle(kLeftOutMessage, () => this.#saturation.missing())
      messaging.handle(kForgetLeftOutMessage, ({ objectKeys }) => this.#forgetLeftOutHere(objectKeys))
      messaging.handle(kPromoteMessage, message => this.promote(message ?? {}))
      messaging.handle(kResumeMessage, () => this.resumeMember())
      messaging.handle(kMembersMessage, message => this.listMembers(message ?? {}))
      messaging.handle(kDiagnoseMessage, () => this.diagnoseMember())
      messaging.handle(kStopDrainMessage, () => this.#stopDrain())
      messaging.handle(kRefreshMessage, message => {
        // The member was promoted by another thread: this one is not staged anymore
        if (message?.promoted) {
          this.#staged = false
        }

        return this.#refreshCatalog()
      })

      // The runtime tells its workers when the whole Watt instance stops: only then does this thread move its objects
      // to the other members when it closes, not when a worker is replaced or removed while the others keep running,
      // whose objects move to the other threads of this member
      this.#onRuntimeEvent = ({ event }) => {
        if (event === 'stopping' || event === 'closing') {
          this.#stopping = true
        }
      }

      getITC({ throwOnMissing: false })?.on('runtime:event', this.#onRuntimeEvent)
    }

    // lavoratore-caposquadra asks for the options of the member when it restarts, and delivers the alarms it claims
    if (placement.caposquadra) {
      messaging.handle(kPlacementMessage, () => ({ ...memberOptions(this.#config), ...this.#advertisement() }))
      messaging.handle(kAlarmMessage, alarm => this.#deliverAlarm(alarm))
    }

    // A thread which learns from its heartbeat that the member resumed stops the drain it runs, see resumeMember()
    if (this.#cluster) {
      this.#registry.onResume(() => this.#stopDrain())
    }

    // The first heartbeat records the process of the member and whether it is promoted before the record is live, see
    // ValkeyRegistry.heartbeat(): a member which drained, then restarted within the TTL of its record, receives objects
    // again, and a staged one receives none from its first moment
    await this.#cluster?.start()

    if (this.#cluster) {
      await this.#ensureOwnedIndex()
    }

    // Expired leases are checked more often than they are renewed, so that instances stop before the lease expires
    const checkInterval = Math.max(Math.floor(leaseTtl / 10), 10)
    this.#renewTimer = setInterval(() => this.#renewLeases(), checkInterval).unref()

    if (!placement.caposquadra) {
      this.#scheduleAlarms(0)
    }

    // Deletions of namespaces are cleaned up before serving, and deletions committed later by newer deployments are
    // learned periodically
    await this.#cleanup()
    this.#refreshTimer = setInterval(() => this.#refreshCatalog(), this.#config.catalogRefreshInterval).unref()

    // The objects are rebalanced between the members from the thread which schedules the alarms, unless
    // lavoratore-caposquadra does both for the Watt instance
    if (this.#cluster && placement.rebalance.enabled && !placement.caposquadra) {
      this.#rebalancer = new Rebalancer({
        registry: this.#registry,
        logger: this.#logger,
        options: placement.rebalance,
        requestMoves: move => this.requestMoves(move),
        requestLoads: member => this.requestLoads(member),
        isLeader: () => this.#isAlarmScheduler()
      })
      this.#rebalancer.start()
    }
  }

  // The classes of a staged member, i.e. one started unpromoted by ICC and waiting for its approval, run on the members
  // of the admitted deployments: the live namespaces of the catalog bearing their names, now or before a rename, are
  // reached through their owners, see #getInstance(). The classes the deployment creates or renames wait for the
  // approval. A member started promoted with unapplied classes, i.e. a deployment rolled out without the command, is
  // not served so: a name proves nothing about the namespace it meant. Read again with every refresh of the catalog,
  // since a class can be deleted and created again meanwhile.
  #indexClientNamespaces (plan) {
    this.#clientNamespaces = new Map()

    const { declaration } = this.#config
    const declared = new Set(declaration?.kind === 'exports' ? declaration.live.keys() : (declaration?.classes ?? []).map(record => record.className))

    for (const className of this.#staged ? this.#unappliedClasses : []) {
      const live = (plan.document?.namespaces ?? []).filter(namespace => namespace.state === 'live')
      // By name first. By a previous name only when the deployment does not declare the current name of the namespace
      // too: then the class is a new one which takes a name the other left, and has no data to reach yet.
      const namespace = live.find(namespace => namespace.name === className) ??
        live.find(namespace => namespace.aliases.includes(className) && !declared.has(namespace.name))

      if (namespace) {
        this.#clientNamespaces.set(className, namespace.keyId)
      }
    }
  }

  // Runs the migrations of the deployment when the plan allows it, with their deletions of local data, replicas and
  // alarms: at startup, and when a promotion of ICC applies the deployment
  async #runMigrations (plan, deleted = [], { replay = false } = {}) {
    const applied = plan && !plan.applyMigrations ? null : applyMigrations(this.#local, this.#config, this.#logger, record => deleted.push(record))

    if (this.#replication) {
      await this.#deleteReplicas(applied)
    }

    // The local registry reports the deletions of the tags it applies now only: a retry after a failure below finds
    // them applied. With replay, the alarms of every class the applied migrations deleted are deleted again, unless a
    // class of this deployment lives in the same namespace, i.e. was created again.
    if (replay && applied !== null) {
      const { steps } = this.#config
      const last = steps.findIndex(step => step.tag === applied)
      deleted = steps.slice(0, last + 1).flatMap(step => step.deleted).filter(record => !this.#recordsByKeyId.has(record.keyId))
    }

    if (this.#config.placement.type === 'coordinator') {
      for (const record of deleted) {
        await this.#registry.deleteAlarms(`${this.#application}/${record.keyId}/`)
      }
    }
  }

  #validateModule () {
    validateWorkerModule(this.#config, this.#module, this.#internalClasses)
  }

  // Builds the index of the objects of each member when it does not exist yet, i.e. for the placements made by the
  // versions of Lavoratore without it, once every live member maintains it: a member of an older version could still
  // place objects without indexing them. One member builds it, under a claim; the others find the marker. Checked when
  // the thread starts and with every refresh of the catalog, by the first worker: the drains scan the placements until
  // then. Failures are logged, since the index is an optimization of the drains, which scan the placements until it is
  // built.
  async #ensureOwnedIndex () {
    if (!this.#isFirstWorker()) {
      return
    }

    try {
      if (await this.#registry.indexReady()) {
        return
      }

      if (!(await this.#registry.indexSupported())) {
        this.#logger.debug('The index of the Durable Objects of each member is not built yet: a live member runs a version of Lavoratore without it.')
        return
      }

      const result = await this.#registry.rebuildIndex()

      if (result.status === 'built') {
        this.#logger.info(result, 'Built the index of the Durable Objects of each member.')
      }
    } catch (err) {
      this.#logger.warn({ err: ensureLoggableError(err) }, 'Cannot build the index of the Durable Objects of each member.')
    }
  }

  // The catalog lives where the data is: in the replica, in Valkey with the coordinator placement, in the local
  // registry otherwise
  #createCatalogStore () {
    const application = this.#application

    if (this.#replication) {
      return {
        load: () => this.#replication.loadCatalog(application),
        commit: (document, version) => this.#replication.commitCatalog(application, document, version)
      }
    }

    if (this.#registry !== this.#local) {
      return {
        load: () => this.#registry.loadCatalog(),
        commit: (document, version) => this.#registry.commitCatalog(document, version)
      }
    }

    return {
      load: async () => this.#local.loadCatalog(application),
      commit: async (document, version) => this.#local.commitCatalog(application, document, version)
    }
  }

  async #reconcile () {
    const { declaration } = this.#config

    if (!declaration) {
      this.#indexRecords()
      return
    }

    this.#catalogStore = this.#createCatalogStore()
    this.#deployment = deploymentIdentity(declaration)

    const plan = await reconcileCatalog({
      store: this.#catalogStore,
      application: this.#application,
      declaration,
      deployment: this.#deployment,
      mode: this.#config.apply === 'command' ? 'follow' : 'start',
      staged: this.#staged,
      externalBindings: this.#config.externalBindings
    })
    this.#applyPlan(plan)

    // Reported once per Watt instance
    if (this.#isFirstWorker()) {
      this.#report(plan)
    }

    return plan
  }

  // Replaces the records of the classes with the ones of the catalog. Internal classes, such as queues, are not in it.
  #applyPlan (plan) {
    const { classes, aliases, declaration } = this.#config

    for (const [className, record] of classes) {
      if (!record.internal) {
        classes.delete(className)
      }
    }

    for (const record of plan.records) {
      classes.set(record.className, record)
    }

    aliases.clear()

    for (const record of classes.values()) {
      aliases.set(record.className, record)

      for (const alias of record.aliases) {
        if (!classes.has(alias)) {
          aliases.set(alias, record)
        }
      }
    }

    this.#deletedClasses = new Set(plan.unavailable)
    this.#unappliedClasses = new Set(plan.unapplied ?? [])
    this.#indexClientNamespaces(plan)

    if (declaration?.kind === 'exports') {
      for (const className of declaration.deleted) {
        this.#deletedClasses.add(className)
      }
    }

    this.#retired = new Map(plan.retired.map(namespace => [namespace.keyId, namespace]))
    this.#pending = plan.pending
    this.#indexRecords()
    this.#readDeployment(plan)
  }

  // The deployment is advertised with the member, with the order the command admitted it in, so that new and moved
  // objects go to the members of the newest deployment, see ValkeyRegistry. Read from every plan, since the command can
  // admit this deployment while it runs without changing its classes. Returns whether the advertisement changed.
  #readDeployment (plan) {
    if (!this.#deployment) {
      return false
    }

    const id = identityKey(this.#deployment)
    const seen = (plan.document?.deployments ?? []).find(entry => entry.id === id)
    const admission = seen?.admission ?? null
    const changed = this.#deploymentInfo?.admission !== admission
    this.#deploymentInfo = { id, admission }
    return changed
  }

  // What the member advertises with its record, see ValkeyRegistry.setMemberNamespaces()
  #advertisement () {
    // The features are those of this version of Lavoratore, which is the one which serves the requests of the others
    return { namespaces: this.#hostedNamespaces(), deployment: this.#deploymentInfo, features: featuresOf(this.#config.placement, { followers: Boolean(this.#config.replication?.followers) }) }
  }

  // Whether the objects are placed across members, i.e. the placement is "coordinator": only then is there something
  // to promote, drain or resume
  get placed () {
    return this.#cluster != null
  }

  // Promotes this member, i.e. the staged deployment it belongs to: from now on it receives new, orphaned and moved
  // objects. The flag is kept in the record of the member, for all its threads, which learn it at their next heartbeat,
  // until the Watt instance restarts staged again.
  //
  // Under ICC, the promotion carries the generation of the approval behind it. The first one adopts the catalog, see
  // adoptCatalog(): the approvals of ICC order the deployments from then on, and the command needs one. The promotion
  // applies the classes of this deployment to the catalog under its gate, see planCatalog(): a generation above the
  // last one applied applies them and admits the deployment, the same one was applied already (by another thread or
  // Watt instance of the deployment), and a lower one is superseded by a newer approval and changes nothing. In every
  // case the member is promoted only if its deployment is admitted, by this promotion or an earlier one: otherwise it
  // keeps forwarding the calls to the owners. A promotion without a generation is refused on an adopted catalog. ICC
  // repeats a promotion until it is acknowledged, so a refused or failed one is retried.
  //
  // Returns { promoted, status, generation, admission }, where status is "promoted" (no generation), "applied",
  // "duplicate", "superseded" or "generation-required".
  async promote ({ generation = null } = {}) {
    if (!this.#cluster) {
      throw new Error('Only the members of a "coordinator" placement can be promoted.')
    }

    if (generation === null) {
      // A catalog which cannot be read does not stop the promotion of an operator: only Valkey is needed for it
      const adopted = this.#catalogStore
        ? await this.#catalogStore.load().then(({ document }) => document?.ordering === 'icc', () => false)
        : false

      if (adopted) {
        this.#logger.warn('A promotion without the generation of an approval reached this member, whose deployments are ordered by ICC: it is ignored.')
        return { promoted: false, status: 'generation-required', generation: null, admission: null }
      }

      // A staged member applied nothing at startup: it plans as any member of its deployment now, and runs its migrations
      if (this.#staged) {
        this.#staged = false

        if (this.#catalogStore) {
          const plan = await this.#reconcile()
          await this.#runMigrations(plan)
          this.#advertiseNamespaces()
        }

        await this.#refreshThreads({ promoted: true })
      }

      await this.#registry.setMemberPromoted(this.#memberId)
      this.#logger.info('This member is promoted: it receives Durable Objects from now on.')
      return { promoted: true, status: 'promoted', generation: null, admission: null }
    }

    if (!Number.isInteger(generation) || generation < 1) {
      throw new TypeError('The generation of an approval is a positive integer.')
    }

    // Without classes there is nothing to apply: the generation only promotes
    if (!this.#catalogStore) {
      await this.#registry.setMemberPromoted(this.#memberId)
      this.#logger.info({ generation }, 'This member is promoted: it receives Durable Objects from now on.')
      return { promoted: true, status: 'applied', generation, admission: null }
    }

    if (await adoptCatalog({ store: this.#catalogStore, application: this.#application })) {
      this.#logger.info({ application: this.#application, generation }, 'The Durable Objects catalog is ordered by the approvals of ICC from now on.')
    }

    const plan = await reconcileCatalog({
      store: this.#catalogStore,
      application: this.#application,
      declaration: this.#config.declaration,
      deployment: this.#deployment,
      mode: 'admit',
      approval: generation,
      externalBindings: this.#config.externalBindings
    })
    const status = plan.gate

    if (status === 'applied') {
      this.#applyPlan(plan)
      this.#report(plan)
      this.#logger.info({ generation, changes: plan.changes.length }, 'Applied the Durable Object classes of this deployment with the approval of ICC.')
    } else if (status === 'superseded') {
      this.#logger.warn({ generation, approval: plan.document.approval }, 'A promotion of ICC reached this member after a newer approval was applied: it changes nothing.')
    }

    const admission = plan.document.deployments.find(entry => entry.id === identityKey(this.#deployment))?.admission ?? null

    if (admission === null) {
      this.#logger.info({ generation, status }, 'This deployment is not admitted: this member keeps forwarding the calls to the owners of the objects.')
      return { promoted: false, status, generation, admission }
    }

    const newest = admission === plan.document.admissions

    // Admitted: no thread of the member is staged anymore, and all serve its classes now, not at their next refresh
    this.#staged = false

    if (status !== 'applied') {
      this.#applyPlan(await readCatalog({ store: this.#catalogStore, application: this.#application, declaration: this.#config.declaration, deployment: this.#deployment, mode: 'follow' }))
    }

    await this.#refreshThreads({ promoted: true })

    // The migrations of the newest admitted deployment, i.e. its deletions of local data, replicas and alarms, run with
    // every promotion of it, replayed: the local registry records the tags applied, the replica the deletions done, and
    // the alarms are deleted again, so a promotion which failed them, in any thread, is completed by the retry of ICC,
    // in any thread, before the member is promoted. A deployment superseded by a newer one runs none, as at startup: the
    // newer one may have created its deleted classes again. The exports have no migrations: their deletions are cleaned
    // up by every member, see #cleanup().
    if (newest && this.#config.declaration.kind === 'migrations') {
      await this.#runMigrations({ applyMigrations: true }, [], { replay: true })
    }

    // A member promoted again after it started draining toward a newer deployment, i.e. a rollback, resumes: its drains
    // stop, in every thread, and it receives objects again. Only the newest admission resumes: a promotion delayed past
    // a newer approval leaves the retirement of this member alone.
    if (newest) {
      await this.resumeMember()
    }

    // The namespaces and the admission are advertised with the record now, so that new and moved objects come here
    this.#refreshDeployment(plan)
    this.#advertiseNamespaces()
    await this.#registry.setMemberPromoted(this.#memberId)
    this.#logger.info({ generation, admission }, 'This member is promoted: it receives Durable Objects from now on.')
    return { promoted: true, status, generation, admission }
  }

  // Asks the other threads of the member to read the catalog again, best effort: they refresh on their interval anyway
  async #refreshThreads (message = {}) {
    const messaging = getMessaging()

    for (const worker of messaging.getWorkers(this.#application)) {
      if (worker.thread === threadId) {
        continue
      }

      try {
        await messaging.send(this.#application, kRefreshMessage, message, { affinity: affinityFor(messaging, this.#application, worker) })
      } catch (err) {
        this.#logger.warn({ err: ensureLoggableError(err) }, 'Cannot ask a thread of this member to read the catalog again: it does so at its next refresh.')
      }
    }
  }

  // Stops the drain of this thread, if one runs: its result is not recorded. Returns { stopped }.
  async #stopDrain () {
    this.#drainController?.abort()

    if (this.#draining) {
      await this.#draining.catch(() => {})
    }

    return { stopped: true }
  }

  // Resumes the member: it receives objects again. The drains stop first, in every thread, and only once every thread
  // acknowledged is the draining flag of the member cleared, so that a thread which did not answer cannot keep moving
  // objects away from a member which receives them. A thread which does not answer fails the resume, and the promotion
  // behind it, which ICC repeats: the member stays draining meanwhile. Returns { resumed }.
  async resumeMember () {
    if (!this.#cluster) {
      throw new Error('Only the members of a "coordinator" placement can be resumed.')
    }

    const messaging = getMessaging()

    for (const worker of messaging.getWorkers(this.#application)) {
      if (worker.thread === threadId) {
        continue
      }

      try {
        await messaging.send(this.#application, kStopDrainMessage, {}, { affinity: affinityFor(messaging, this.#application, worker) })
      } catch (err) {
        throw new Error(`Cannot stop the drain of the thread ${worker.thread} of this member: ${err.message}`, { cause: err })
      }
    }

    await this.#stopDrain()
    // Its store of followed objects takes assignments again, before the other members are told that it does: a drain
    // closed it, and it would refuse every assignment until the replication application is restarted
    await this.#setFollowerDraining(false)
    await this.#registry.setMemberDraining(this.#memberId, false)
    this.#memberDraining = false
    return { resumed: true }
  }

  // Whether this member follows at all, and where its store is
  #followerStore () {
    if (!this.#replication || !this.#config.replication.followers) {
      return null
    }

    return { path: join(this.#config.storagePath, '.followers'), application: this.#application }
  }

  // Closes the store of the objects this member follows to new assignments and new files, or opens it again
  async #setFollowerDraining (draining) {
    const where = this.#followerStore()

    if (where !== null) {
      await this.#replication.follower('draining', { ...where, draining })
    }
  }

  #indexRecords () {
    this.#recordsByKeyId = new Map(Array.from(this.#config.classes.values(), record => [record.keyId, record]))
  }

  // The namespaces this member hosts, advertised with its record so that new objects are placed on members which can run
  // them: not on a deployment which was not applied yet, which hosts none, nor on an older one which lacks their class
  // (see ValkeyRegistry)
  #hostedNamespaces () {
    return Array.from(this.#recordsByKeyId.keys()).sort()
  }

  // Advertises them again when they change, i.e. once the command applied this deployment
  #advertiseNamespaces () {
    if (!this.#cluster) {
      return
    }

    const advertised = this.#config.placement.caposquadra ? joinCaposquadra(this.#config, this.#advertisement()) : this.#cluster.refresh()

    Promise.resolve(advertised).catch(err => {
      this.#logger.warn({ err: ensureLoggableError(err) }, 'Cannot advertise the Durable Object classes hosted by this member.')
    })
  }

  #report (plan) {
    const application = this.#application

    for (const change of plan.changes) {
      switch (change.type) {
        case 'created':
          this.#logger.info({ application, ...change }, `Created the Durable Object class "${change.className}" (generation ${change.generation}).`)
          break
        case 'renamed':
          this.#logger.info({ application, ...change }, `Renamed the Durable Object class "${change.from}" to "${change.to}".`)
          break
        case 'deleted':
          this.#logger.warn({ application, ...change }, `Deleting the Durable Object class "${change.className}" and its data.`)
          break
        default:
          this.#logger.debug({ application, ...change }, 'Updated the Durable Objects catalog.')
      }
    }

    for (const { className, state } of plan.removable) {
      this.#logger.info({ application, className, state }, `The ${state} entry of the Durable Object class "${className}" is applied, and can be removed from the exports.`)
    }

    for (const warning of plan.warnings) {
      this.#logger.warn({ application }, warning)
    }

    if (plan.unavailable.length > 0) {
      this.#logger.warn({ application, classes: plan.unavailable }, 'Durable Object classes deleted by a newer deployment are unavailable.')
    }
  }

  // The admission of this deployment can change while its classes do not, when the command admits it: the member
  // advertises it as soon as the catalog is read
  #refreshDeployment (plan) {
    if (this.#readDeployment(plan)) {
      this.#advertiseNamespaces()
    }
  }

  #isFirstWorker () {
    return (getWorkerId({ throwOnMissing: false }) ?? 0) === 0
  }

  // Learns about the changes committed by newer deployments, which make this one stale: their deleted classes stop
  // being served, their renamed classes are found by their new names, and their pending cleanups are retried.
  // Concurrent callers share the same refresh.
  #refreshCatalog () {
    if (this.#closing || !this.#catalogStore) {
      return
    }

    this.#refreshing ??= this.#runRefresh().finally(() => {
      this.#refreshing = null
    })

    return this.#refreshing
  }

  async #runRefresh () {
    try {
      const plan = await readCatalog({
        store: this.#catalogStore,
        application: this.#application,
        declaration: this.#config.declaration,
        deployment: this.#deployment,
        mode: this.#config.apply === 'command' ? 'follow' : 'start',
        staged: this.#staged
      })

      // The plan describes the catalog as it is when it changes nothing: then its classes replace the current ones, i.e.
      // after a newer deployment made this one stale, or after the command applied this one while it was waiting
      if (plan.stale || plan.changes.length === 0) {
        const previous = Array.from(this.#config.classes.values()).filter(record => !record.internal)

        if (classesSignature(previous, this.#unappliedClasses) !== classesSignature(plan.records, plan.unapplied ?? [])) {
          const live = new Set(plan.records.map(record => record.keyId))
          const known = new Set(previous.map(record => record.keyId))

          this.#applyPlan(plan)
          this.#advertiseNamespaces()

          for (const record of previous) {
            if (!live.has(record.keyId)) {
              this.#logger.warn({ application: this.#application, className: record.className }, `The Durable Object class "${record.className}" was deleted by a newer deployment.`)
            }
          }

          for (const record of plan.records) {
            if (!known.has(record.keyId)) {
              this.#logger.info({ application: this.#application, className: record.className }, `The Durable Object class "${record.className}" is available.`)
            }
          }
        } else {
          this.#retired = new Map(plan.retired.map(namespace => [namespace.keyId, namespace]))
          this.#pending = plan.pending
          this.#indexClientNamespaces(plan)
          this.#refreshDeployment(plan)
        }
      } else {
        this.#retired = new Map(plan.retired.map(namespace => [namespace.keyId, namespace]))
        this.#pending = plan.pending
        this.#indexClientNamespaces(plan)
        this.#refreshDeployment(plan)
      }

      this.#evictRetired()
      await this.#cleanup()
    } catch (err) {
      this.#logger.warn({ err: ensureLoggableError(err) }, 'Cannot refresh the Durable Objects catalog.')
    }

    if (this.#cluster) {
      await this.#ensureOwnedIndex()
    }
  }

  // Calls forwarded by other members, and alarms, name the namespace of the object: the class of this deployment hosting
  // it is found by that, since deployments can name classes differently. Returns null for a namespace this deployment
  // does not host, i.e. a class created by a newer deployment, see #unhosted.
  async #findRecordByKey (keyId) {
    let record = this.#recordsByKeyId.get(keyId)

    if (!record && this.#catalogStore && !this.#retired.has(keyId) && Date.now() - this.#lastRefresh > 1000) {
      this.#lastRefresh = Date.now()
      await this.#refreshCatalog()
      record = this.#recordsByKeyId.get(keyId)
    }

    return record ?? null
  }

  // A member of a newer deployment can call a class by a name this one does not know yet, i.e. after a rename: the
  // catalog is read again, at most once per second, before the class is reported as missing
  async #findRecord (className) {
    let record = this.#config.aliases.get(className)

    if (!record && this.#catalogStore && !this.#deletedClasses.has(className) && !this.#unappliedClasses.has(className) && Date.now() - this.#lastRefresh > 1000) {
      this.#lastRefresh = Date.now()
      await this.#refreshCatalog()
      record = this.#config.aliases.get(className)
    }

    return record
  }

  // Closes the local instances of the namespaces which are not live anymore
  #evictRetired () {
    for (const instance of this.#instances.values()) {
      if (this.#retired.has(instance.record.keyId) && !instance.closing) {
        instance.fail(classDeleted(this.#application, instance.record.className), 'class_deleted')
      }
    }

    for (const record of this.#hibernations.values()) {
      const keyId = record.objectKey.split('/')[1]

      if (this.#retired.has(keyId)) {
        this.#dropHibernation(record)
      }
    }
  }

  // Deletes the data of the namespaces which are not live: the local folders, by every Watt instance, and the shared
  // data (registry entries and replicas) of the deletions still pending, by any Watt instance. One worker per Watt
  // instance does it.
  #cleanup () {
    if (!this.#isFirstWorker()) {
      return
    }

    this.#cleaning ??= this.#runCleanup().finally(() => {
      this.#cleaning = null
    })

    return this.#cleaning
  }

  async #runCleanup () {
    const application = this.#application

    for (const namespace of this.#retired.values()) {
      const folder = join(this.#config.storagePath, application, namespace.keyId)

      if (existsSync(folder)) {
        rmSync(folder, { recursive: true, force: true })
        this.#local.deleteObjects(`${application}/${namespace.keyId}/`)
        this.#logger.info({ application, keyId: namespace.keyId }, `Deleted the local data of the Durable Object class "${namespace.name}".`)
      }
    }

    for (const namespace of this.#pending ?? []) {
      const prefix = `${application}/${namespace.keyId}/`

      try {
        this.#local.deleteObjects(prefix)

        if (this.#registry !== this.#local) {
          await this.#registry.deleteObjects(prefix)
        }

        let replicas = null

        if (this.#replication) {
          replicas = await this.#replication.deleteNamespace({ application, keyId: namespace.keyId, tag: `catalog:${namespace.keyId}` })
        }

        if (await commitDeletion({ store: this.#catalogStore, keyId: namespace.keyId })) {
          this.#logger.warn(
            { application, keyId: namespace.keyId, replicas },
            `Deleted the Durable Object class "${namespace.name}" and its data${replicas === null ? '' : `, including ${replicas} replicas`}.`
          )
        }
      } catch (err) {
        this.#logger.warn(
          { err: ensureLoggableError(err), application, keyId: namespace.keyId },
          `The deletion of the Durable Object class "${namespace.name}" is pending: it will be retried.`
        )
      }
    }
  }

  accept (port) {
    if (this.#closing) {
      port.close()
      return
    }

    port.unref()
    newMessagePortRpcSession(new PortAdapter(port), new HostGateway(this))
  }

  async invoke (className, id, name, method, args, forwarded = false, keyId = null) {
    const instance = await this.#getInstance(className, id, name, forwarded, keyId)

    if (instance.owner) {
      return this.#cluster.invoke(instance.owner, instance.objectKey, className, id, name, method, args)
    }

    const namespace = instance.record.className
    const start = process.hrtime.bigint()

    try {
      const result = await instance.call(method, args)
      this.#metrics.called(namespace, 'success', start)

      // A 101 Response with a webSocket cannot cross Cap'n Web sessions
      return method === 'fetch' ? toRpcResult(result) : result
    } catch (err) {
      this.#metrics.called(namespace, 'error', start)
      throw err
    } finally {
      instance.unpin()
    }
  }

  // Runs an alarm delivered by a scheduler. Retries are tracked in the alarm index rather than in memory, so that
  // they survive restarts.
  async alarm (className, id, scheduledTime, retryCount, forwarded = false, keyId = null) {
    const instance = await this.#getInstance(className, id, undefined, forwarded, keyId)

    if (instance.owner) {
      return this.#cluster.alarm(instance.owner, instance.objectKey, className, id, scheduledTime, retryCount)
    }

    // The instance is unpinned whichever way the delivery ends: also when no handler ran, i.e. the alarm was moved
    // since, so that an object activated for nothing is evicted when it is idle, and can be to make room
    try {
      await this.#runAlarmOf(instance, scheduledTime, retryCount)
    } finally {
      instance.unpin()
    }
  }

  async #runAlarmOf (instance, scheduledTime, retryCount) {
    // The check follows the activation: two deliveries waiting for a slow restoration would otherwise both pass it, and
    // run the handler at the same time. runAlarm() sets the flag in the same tick, so no other delivery can slip in
    // between. A previous delivery whose claim expired is still running.
    await instance.ready

    if (instance.alarmRunning) {
      return
    }

    const current = instance.peekAlarm()

    // The alarm was deleted or moved after being indexed
    if (current !== scheduledTime) {
      await this.#updateAlarmIndex(instance, current)
      return
    }

    this.#metrics.alarmLag(Date.now() - scheduledTime)

    try {
      await instance.runAlarm(retryCount)
    } catch (err) {
      if (retryCount < alarmMaxRetries && !instance.closing) {
        const delay = alarmRetryBase * 2 ** retryCount
        this.#logger.warn({ err: ensureLoggableError(err), objectKey: instance.objectKey, retryCount }, `The alarm of a Durable Object failed, retrying in ${delay} milliseconds.`)
        await this.#registry.retryAlarm(instance.objectKey, Date.now() + delay, retryCount + 1)
        return
      }

      this.#logger.error({ err: ensureLoggableError(err), objectKey: instance.objectKey }, 'The alarm of a Durable Object failed too many times, giving up.')
    }

    // Clear the alarm, unless the handler set a new one
    await instance.clearAlarm(scheduledTime)
  }

  async close () {
    this.#closing = true
    clearInterval(this.#memoryTimer)
    clearInterval(this.#renewTimer)
    clearInterval(this.#refreshTimer)
    clearTimeout(this.#alarmTimer)
    this.#unsubscribeWorkers?.()
    this.#rebalancer?.stop()

    if (this.#onRuntimeEvent) {
      getITC({ throwOnMissing: false })?.removeListener('runtime:event', this.#onRuntimeEvent)
    }

    const { drainOnStop, drainTimeout } = this.#config.placement

    // The objects of this thread move to the other members while this one still answers for them, within the timeout:
    // the objects left are evicted below, and restart elsewhere on demand once the record of the member expires
    if (this.#cluster && drainOnStop && this.#stopping) {
      try {
        // A drain requested earlier, and joined here, has no deadline of its own: the wait is bounded all the same.
        // Halfway to the deadline the drain gives up reserving the restores on the other members, and rebinds what is
        // left, see drainObjects(): at the deadline no move starts anymore, and the connections to the others close.
        const drain = this.drainMember({ own: true, deadline: Date.now() + drainTimeout })
        const cutoff = setTimeout(() => this.#drainCutoff?.resolve(), Math.floor(drainTimeout / 2))
        cutoff.unref()

        const deadline = Date.now() + drainTimeout
        let result = null

        try {
          result = await Promise.race([drain, sleep(drainTimeout, null, { ref: false })])
        } finally {
          clearTimeout(cutoff)
        }

        // A drain requested earlier, joined above, has no deadline, so it does not wait for the cutoff: it can return
        // with the objects the other members would not restore still here. They are rebound now, while there is time.
        if (result && result.status !== 'drained' && result.remaining > 0 && Date.now() < deadline) {
          await Promise.race([this.drainMember({ own: true, deadline, force: true }), sleep(Math.max(deadline - Date.now(), 0), null, { ref: false })])
        }

        // A drain which is still running, i.e. the one joined, which had no deadline, starts no more moves: the
        // connections to the other members close below
        this.#drainController?.abort()
      } catch (err) {
        this.#logger.warn({ err: ensureLoggableError(err) }, 'Cannot move the Durable Objects of this member away before stopping.')
      }
    } else if (this.#cluster && drainOnStop) {
      this.#logger.debug('This thread stops while the Watt instance keeps running: its Durable Objects stay on this member.')
    }

    this.#sampler.stop()
    clearInterval(this.#utilizationTimer)

    // The objects which waited to move to another member do not move anymore
    clearInterval(this.#waiterTimer)
    this.#waiterTimer = null

    for (const objectKey of Array.from(this.#waiters.keys())) {
      this.#forgetWaiter(objectKey)
    }

    this.#cluster?.stop()

    const instances = Array.from(this.#instances.values())

    // The objects which were reset do not wait for their turn anymore
    this.#resets.lift()
    this.#resetLog.flush()
    this.#releaseLog.flush()

    // Let in-flight events, and calls forwarded to or from other members, complete, up to the lease duration
    const timeout = sleep(this.#config.leaseTtl, null, { ref: false })
    const idle = [...instances.map(instance => instance.idle()), this.#cluster?.idle()]
    await Promise.race([Promise.all(idle), timeout])
    await Promise.all(instances.map(instance => this.#evict(instance, 'shutdown')))

    for (const record of this.#hibernations.values()) {
      this.#dropHibernation(record)
    }

    // The WebSockets of the instances were closed with 1012: let the callers receive the close
    await Promise.race([flushWebSocketCloses(), sleep(1000, null, { ref: false })])

    // The last writes are replicated, and the leases released, before the registry is closed. Uploads which outlive the
    // wait complete in the replication application, which reports them to the drains of the member until they do.
    await Promise.race([Promise.allSettled(this.#releasing), sleep(this.#config.leaseTtl, null, { ref: false })])
    this.#cluster?.close()

    // Accepted sessions are kept open until the thread exits: until then, late calls are rejected as not started, so
    // callers retry them on the new owner instead of seeing a broken session
    if (this.#registry !== this.#local) {
      await this.#registry?.close()
    }

    this.#local?.close()
  }

  // Moves an object to another member, from the member it is placed on, see performMove(). The object is given by its
  // key, or by its class (name or namespace key) and ID. A move needs the replica, which the new member restores the
  // object from.
  async moveObject ({ objectKey = null, className = null, keyId = null, id = null, to, reason = 'command', prepare = true }) {
    const { placement } = this.#config

    if (!this.#cluster) {
      throw new Error('Durable Objects can only be moved between Watt instances with the "coordinator" placement.')
    }

    if (!this.#replication || placement.orphanPolicy !== 'restore') {
      throw new Error('Moving a Durable Object requires the "storage.replica" option and the "restore" orphan policy: without them, the new Watt instance would start the object with empty storage.')
    }

    if (typeof to !== 'string' || to.length === 0) {
      throw new TypeError('The member to move the Durable Object to is required.')
    }

    // The reason is a label of the metrics
    if (!moveReasons.has(reason)) {
      throw new TypeError(`The reason of the move must be one of ${Array.from(moveReasons).join(', ')}.`)
    }

    let record = null

    if (objectKey === null) {
      record = keyId ? await this.#findRecordByKey(keyId) : await this.#findRecord(className)

      if (!record) {
        throw new TypeError(`The application "${this.#application}" has no Durable Object class named "${keyId ?? className}".`)
      }

      if (!isValidId(this.#key, id)) {
        throw new TypeError('Invalid Durable Object ID.')
      }

      objectKey = objectKeyOf(this.#application, record.keyId, id)
    } else {
      record = await this.#findRecordByKey(objectKey.split('/')[1])
    }

    return this.#performMove(objectKey, record?.className ?? objectKey.split('/')[1], { to, reason, prepare })
  }

  // Rebinds an idle object of this draining member to another member, see #getInstance(). Returns the new owner, or
  // null when no other member can receive the object, or when it was activated meanwhile: it is served here then.
  async #rebindDraining (objectKey, record) {
    const target = await this.#registry.pickMember(objectKey, [this.#memberId])

    if (!target) {
      return null
    }

    const { outcome, token, lease = null } = await this.#registry.rebindDestination(objectKey, this.#memberId, target.memberId)

    if (outcome !== 'rebound') {
      return null
    }

    this.#cluster.invalidate(objectKey)
    this.#metrics.moved(record.className, 'drain', 'moved')
    this.#logger.info({ objectKey, to: target.memberId }, 'A Durable Object placed on this draining member was moved before its activation.')

    // Activated by a thread of this member meanwhile: that thread evicts it, as moved. The eviction names the lease
    // by its ID too, as the one of a move: see evictObject().
    if (token !== null) {
      this.#router.evict(this.#application, objectKey, token, lease).catch(() => {})
    }

    return { memberId: target.memberId, address: target.address }
  }

  // The waiters this thread left on other members, see performMove(): by object, the member and the ID of the waiter.
  // A waiter lives a few seconds, and is renewed here for as long as the move is still asked for: its life does not
  // depend on when the next round of the rebalancer, or the next pass of a drain, comes. It is given up when nobody
  // asked for the move for a while, i.e. the member which rebalances is gone, and when this thread stops.
  #rememberWaiter (objectKey, to, id) {
    this.#waiters.set(objectKey, { to, id, askedAt: Date.now() })

    this.#waiterTimer ??= setInterval(() => {
      const idle = Math.max(this.#config.placement.rebalance.interval * kWaiterIdleRounds, kWaiterIdleMin)

      for (const [objectKey, waiter] of this.#waiters) {
        if (Date.now() - waiter.askedAt > idle) {
          this.#forgetWaiter(objectKey)
          continue
        }

        this.#waiterCall(waiter.to, (application, id) => this.#router.renewReservation(application, id), (member, id) => this.#cluster.renewReservation(member, id), waiter.id).then(answer => {
          // It expired on its member, i.e. this thread was held for too long
          if (answer?.renewed === false && this.#waiters.get(objectKey) === waiter) {
            this.#waiters.delete(objectKey)
          }
        })
      }

      if (this.#waiters.size === 0) {
        clearInterval(this.#waiterTimer)
        this.#waiterTimer = null
      }
    }, kWaiterRenewal)

    this.#waiterTimer.unref()
  }

  #forgetWaiter (objectKey, cancel = true) {
    const waiter = this.#waiters.get(objectKey)

    if (!waiter) {
      return
    }

    this.#waiters.delete(objectKey)

    if (cancel) {
      this.#waiterCall(waiter.to, (application, id) => this.#router.cancelReservation(application, id), (member, id) => this.#cluster.cancelReservation(member, id), waiter.id)
    }
  }

  // Reaches the member of a waiter, which can be this one or be gone: a waiter which cannot be reached expires
  async #waiterCall (memberId, local, remote, id) {
    try {
      if (memberId === this.#memberId) {
        return await local(this.#application, id)
      }

      const member = await this.#registry.getMember(memberId)
      return member ? await remote(member, id) : null
    } catch (err) {
      this.#logger.debug({ err: ensureLoggableError(err), memberId }, 'Cannot reach the member a Durable Object waits to move to.')
      return null
    }
  }

  // Runs the steps of a move, see performMove(), counting it with the name of the namespace. With local, the object is
  // held by this thread, which evicts it itself: when the Watt instance stops, the list of the workers does not route
  // to this thread anymore
  //
  // A move with prepare reserves the restore on the target first, see performMove(): bytes is the size of the database,
  // when known, and with wait a move which needs the target to restore nothing else leaves a waiter there, which this
  // thread remembers and keeps alive, see #rememberWaiter(). An object has one waiter: a move with wait to another
  // member gives up the one it had, and a move without wait, which only asks another member whether it has room now,
  // leaves it where it is.
  //
  // load is the load of the object, when it has one, which goes with it: see Instance.seedLoad().
  async #performMove (objectKey, namespace, { to, from = null, reason, prepare, local = false, bytes = null, wait = false, isCutoff = null, load = null }) {
    const start = process.hrtime.bigint()
    let result

    let known = this.#waiters.get(objectKey) ?? null
    // The waiter the object has on this target, which the reservation gives back
    const here = known?.to === to ? known : null

    // The object waits on another member, and is now to wait here, or is moved without being restored
    if (known && !here && (wait || !prepare)) {
      this.#forgetWaiter(objectKey)
      known = null
    }

    const reaching = (target, local, remote) => (this.#cluster.isSelf(target) ? local() : remote())

    this.#moving++

    try {
      result = await performMove({
        registry: this.#registry,
        objectKey,
        to,
        from,
        prepare,
        reason,
        cooldown: this.#config.placement.rebalance.cooldown,
        logger: this.#logger,
        // From now on the object belongs to the target: callers with a stale placement learn it on their next call
        rebound: () => this.#cluster.invalidate(objectKey),
        // The steps run in the thread owning the object on each member: through the router on this member
        evict: (source, token, lease) => {
          if (local) {
            return this.evictObject(objectKey, token, lease)
          }

          return this.#cluster.isSelf(source) ? this.#router.evict(this.#application, objectKey, token, lease) : this.#cluster.evict(source, objectKey, token, lease)
        },
        activate: (target, reservation) => reaching(target, () => this.#router.prepare(this.#application, objectKey, reservation, load), () => this.#cluster.prepare(target, objectKey, reservation, load)),
        bytes,
        wait: wait || here !== null,
        waiter: here?.id ?? null,
        isCutoff,
        reserve: (target, { bytes, wait, waiter, attempt }) => reaching(target, () => this.#router.reserveRestore(this.#application, objectKey, bytes, wait, waiter, attempt), () => this.#cluster.reserveRestore(target, objectKey, bytes, wait, waiter, attempt)),
        cancel: (target, id) => reaching(target, () => this.#router.cancelReservation(this.#application, id), () => this.#cluster.cancelReservation(target, id))
      })
    } catch (err) {
      this.#metrics.moved(namespace, reason, 'failed')
      throw err
    } finally {
      this.#moving--
    }

    if (result.outcome === 'refused' && result.reason === 'restoring' && result.waiter) {
      this.#rememberWaiter(objectKey, to, result.waiter)
    } else if (here && !(result.outcome === 'refused' && result.reason === 'unreachable')) {
      // The waiter became the reservation of the move, or the move to this member is not to be made: either way it is
      // not kept. A member which did not answer still holds it.
      this.#forgetWaiter(objectKey, result.outcome !== 'moved')
    } else if (known && result.outcome === 'moved') {
      // The object went to another member, which had room
      this.#forgetWaiter(objectKey)
    } else if (known && result.outcome === 'refused' && result.reason === 'restoring') {
      // Still wanted
      known.askedAt = Date.now()
    }

    if (result.outcome !== 'unchanged') {
      this.#metrics.moved(namespace, reason, result.outcome, result.outcome === 'moved' ? start : null)
    }

    return result
  }

  // Moves objects of a namespace away from this member, for the rebalancer, which chooses counts, see Rebalancer: up to
  // count objects of the namespace placed on this member go to the given member. The objects which are not active go
  // first, since they only need their placement rebound; then the active ones which have no event in flight and no open
  // WebSocket, the least recently used first; then the others. The objects moved recently, see markMoved(), and those
  // being moved or evicted, are left alone. The rebalancer names itself as the owner of the rebalancing claim: no move
  // starts once it lost the claim, since another member plans from the current distribution then, and the moves not
  // started are counted as lost. Returns { requested, moved, refused, failed, skipped, lost }.
  async moveObjects ({ keyId, count, to, owner = null, evacuation = true, load = null, maxLoad = null, inactive = false, relief = false, active = null }) {
    if (!this.#cluster) {
      throw new Error('Durable Objects can only be moved between Watt instances with the "coordinator" placement.')
    }

    if (!Number.isInteger(count) || count <= 0 || typeof keyId !== 'string' || typeof to !== 'string') {
      throw new TypeError('Moving objects requires a namespace key, a positive count and a member to move them to.')
    }

    const memberId = this.#memberId
    const owned = (await this.#registry.listOwned(memberId)).filter(objectKey => objectKey.split('/')[1] === keyId)
    const activity = await this.#instancesMember()
    const recent = await this.#registry.recentlyMoved(owned)
    // A request without the flag comes from a rebalancer which predates it, and moves the objects as it always did
    const limits = { evacuation: evacuation !== false, activeObjects: this.#config.placement.rebalance.activeObjects }
    // A move with a load, of the "load" policy, gives away that much load: the source picks the objects which carry it.
    // Any other move gives away a number of objects, the ones which are not in memory first.
    // With the "load" policy the moves which even out the number of the objects carry a load of zero: they give away
    // none, so only the objects without load are moved, see selectObjects().
    const byLoad = !limits.evacuation && typeof load === 'number' && load > 0
    const cold = !limits.evacuation && load === 0
    // A move to a member which is busy, or whose utilization is not known, gives only the objects which are not in
    // memory, see docs/design/busy-members.md: inMemory counts those which stay for being in memory
    const onlyInactive = inactive === true && !limits.evacuation && !byLoad
    // A move which makes room on this member, which is saturated: the objects it left out for lack of room go first,
    // then the ones in memory nobody uses, see selectRelief()
    const forRoom = relief === true && !limits.evacuation && !byLoad
    const { selected: wanted, skipped, kept, inMemory = 0 } = forRoom
      ? selectRelief({ owned, activity, recent, count, leftOut: await this.#leftOutMember(), activeObjects: limits.activeObjects })
      : byLoad
        ? selectByLoad({ owned, activity, recent, count, load, maxLoad: maxLoad ?? load, activeObjects: limits.activeObjects })
        : selectObjects({ owned, activity, recent, count, ...limits, cold, inactive: onlyInactive })
    // active is the most objects in memory the request may move, see placement.rebalance.maxMovesPerRound: moving one
    // restores it on its new member, while the others only change their placement, and many more of them can move.
    // null is a request of a rebalancer which predates it, with no such limit.
    let activeLeft = Number.isInteger(active) ? active : Infinity
    const selected = wanted.filter(objectKey => !activity.has(objectKey) || activeLeft-- > 0)
    // The objects which moved to make room: the threads which left them out stop counting them
    const relieved = []
    // deferred counts the objects which stay because their new member restores too much already, see performMove()
    // active counts, among the objects moved, the ones which were in memory
    const result = { requested: count, moved: 0, active: 0, refused: 0, failed: 0, skipped, kept, lost: 0, deferred: 0, ...(byLoad ? { load: 0 } : {}), ...(onlyInactive ? { inMemory } : {}) }
    // The members other than the one asked which received objects, see below: the rebalancer planned without them
    const others = new Set()
    // Whether the objects in memory can be left in place: then their activity is read again as each move begins
    const limited = !limits.evacuation && limits.activeObjects !== 'move'
    const namespace = this.#recordsByKeyId.get(keyId)?.className ?? keyId
    let next = 0

    // Each worker takes the index of its object before it checks the claim, since the other workers take theirs during
    // the check: a worker which finds the claim lost counts its own object and the ones nobody took yet, and leaves none
    // to take
    const worker = async () => {
      while (next < selected.length) {
        const index = next++

        if (owner !== null && !(await this.#registry.rebalanceHeldBy(owner))) {
          result.lost += 1 + Math.max(selected.length - next, 0)
          next = selected.length
          break
        }

        const objectKey = selected[index]
        let current = activity

        // The moves before this one took time, i.e. restores: an object chosen as inactive or idle can have been
        // activated, or have accepted a WebSocket, meanwhile. It is checked again here, in the threads owning the
        // objects, which narrows the window to the move itself: an object which wakes up after this point still moves.
        // The activity is read once, in the threads which own the objects, for the checks which follow
        if (limited || onlyInactive) {
          try {
            current = await this.#instancesMember(objectKey)
          } catch (err) {
            this.#logger.warn({ err: ensureLoggableError(err), objectKey, to }, 'Cannot read the activity of the Durable Objects before a move.')
            result.failed++
            continue
          }
        }

        // An object chosen for not being in memory which was activated meanwhile stays: moving it now would activate it
        // on a member which is to receive no work. It is what the restriction of its target prevented, whatever the
        // object is doing, so it is counted here and not as an object kept for being in use.
        if (onlyInactive && current.has(objectKey)) {
          result.inMemory++
          continue
        }

        if (limited && !isMovable(current.get(objectKey), limits)) {
          result.kept++
          continue
        }

        // An object chosen for having no load which was called meanwhile stays too
        if (cold && !onlyInactive) {
          try {
            current = limited ? current : await this.#instancesMember(objectKey)
          } catch (err) {
            this.#logger.warn({ err: ensureLoggableError(err), objectKey, to }, 'Cannot read the activity of the Durable Objects before a move.')
            result.failed++
            continue
          }

          if (!isCold(current.get(objectKey))) {
            result.kept++
            continue
          }
        }

        try {
          const move = { from: memberId, reason: 'rebalance', prepare: current.has(objectKey), bytes: current.get(objectKey)?.bytes ?? null, wait: true, load: current.get(objectKey)?.load ?? null }
          // A member which is emptied goes first to the member its object waits on, if it can still take it
          const waiting = limits.evacuation ? this.#waiters.get(objectKey)?.to ?? null : null
          const preferred = waiting !== null && waiting !== to ? (await this.#registry.pickMember(objectKey, [memberId], { prefer: waiting }))?.memberId ?? null : null
          const first = preferred !== null && preferred === waiting ? waiting : to
          let outcome = await this.#performMove(objectKey, namespace, { to: first, ...move })

          // A member is emptied to any member which can take its objects: when the one the policy chose restores too
          // much already, the others are tried. The moves which balance go where the policy planned them, from the
          // load and the objects of that member, or wait for the next round.
          // The object waits on the first member which refused it, and the others are only asked whether they have
          // room now: a waiter left on each in turn would give up the one before it, and never get its turn. The
          // members are those of the deployment the object should go to, see ValkeyRegistry.pickMember(): refused by all
          // of them, it does not go to an older one.
          //
          // The members which are not restricted, i.e. neither busy nor of unknown utilization, are tried first, then
          // the restricted ones, see ValkeyRegistry.pickMember(). When every attempt went to a member which is not
          // restricted, and they all refused, the object is offered once more, to a restricted one.
          if (limits.evacuation) {
            const refused = [first]
            const refusedForRestores = () => outcome.outcome === 'refused' && outcome.reason === 'restoring'
            let free = (await this.#registry.isMemberRestricted(first)) ? 0 : 1

            const attempt = async options => {
              const other = await this.#registry.pickMember(objectKey, [memberId], { refused, ...options })

              if (other === null) {
                return false
              }

              refused.push(other.memberId)
              free += other.restricted ? 0 : 1
              outcome = await this.#performMove(objectKey, namespace, { to: other.memberId, ...move, wait: false })
              return true
            }

            while (refusedForRestores() && refused.length < kAlternateTargets && (await attempt({}))) {
              // Another one
            }

            if (refusedForRestores() && refused.length === kAlternateTargets && free === kAlternateTargets) {
              await attempt({ restrictedOnly: true })
            }
          }

          if (outcome.outcome === 'moved') {
            result.moved++

            if (move.prepare) {
              result.active++
            }

            if (forRoom) {
              relieved.push(objectKey)
            }

            if (outcome.to !== to) {
              others.add(outcome.to)
            }

            if (byLoad) {
              result.load += current.get(objectKey)?.load ?? 0
            }
          } else if (outcome.outcome === 'refused' && outcome.reason === 'restoring') {
            result.deferred++
          } else if (outcome.outcome === 'refused') {
            result.refused++
          }
        } catch (err) {
          this.#logger.warn({ err: ensureLoggableError(err), objectKey, to }, 'Cannot move a Durable Object to another member.')
          result.failed++
        }
      }
    }

    await Promise.all(Array.from({ length: Math.min(4, selected.length) }, worker))

    if (relieved.length > 0) {
      await this.#forgetLeftOut(relieved)
    }

    if (others.size > 0) {
      result.others = Array.from(others)
    }

    return result
  }

  // Asks a member to move objects away, see moveObjects(): this member directly, another one through its gateway. For
  // the rebalancer, in this thread or in lavoratore-caposquadra. Returns { moved, refused, failed, lost }.
  async requestMoves ({ from, keyId, count, to, owner = null, evacuation = true, load = null, maxLoad = null, inactive = false, relief = false, active = null }) {
    if (from === this.#memberId) {
      return this.moveObjects({ keyId, count, to, owner, evacuation, load, maxLoad, inactive, relief, active })
    }

    const member = await this.#registry.getMember(from)

    if (!member) {
      return { requested: count, moved: 0, refused: count, failed: 0, skipped: 0, kept: 0, lost: 0 }
    }

    return this.#cluster.moveObjects(member, keyId, count, to, owner, evacuation, load, maxLoad, inactive, relief, active)
  }

  // The load of the objects in memory in this thread, by namespace key: { [keyId]: cores }, see Instance.sampleLoad()
  #loadsHere () {
    const loads = {}

    for (const [objectKey, instance] of this.#instances) {
      const keyId = objectKey.split('/')[1]
      loads[keyId] = (loads[keyId] ?? 0) + instance.sampleLoad()
    }

    return loads
  }

  // The event loop utilization of this member: the one of its busiest thread, or null when it cannot be told, see
  // memberUtilization(). Each thread is asked for its own, and a thread which does not answer in time, i.e. it is
  // blocked, makes it unknown: that thread could be the saturated one.
  async utilizationMember () {
    const messaging = getMessaging()

    // All at once: several threads which do not answer cost one timeout, not one each
    const ask = async worker => {
      const affinity = affinityFor(messaging, this.#application, worker)
      let timer
      const late = new Promise(resolve => {
        timer = setTimeout(() => resolve(null), kUtilizationTimeout)
        timer.unref()
      })

      try {
        return await Promise.race([messaging.send(this.#application, kUtilizationMessage, {}, { affinity }), late])
      } catch {
        return null
      } finally {
        clearTimeout(timer)
      }
    }

    const others = messaging.getWorkers(this.#application).filter(worker => worker.thread !== threadId)
    return memberUtilization([this.#sampler.report(), ...(await Promise.all(others.map(ask)))])
  }

  // What this thread writes in the record of the member with a heartbeat: the utilization it last gathered, unless that
  // is too old, i.e. gathering it is stuck. The heartbeat itself never waits for the threads: a thread which does not
  // answer must not let the record expire, which would hand the objects of the member to the others.
  #publishedUtilization () {
    return Date.now() - this.#utilization.at <= kUtilizationInterval * kUtilizationStaleIntervals ? this.#utilization.value : null
  }

  // The same, summed over the running threads of this member
  async loadsMember () {
    const messaging = getMessaging()
    const loads = this.#loadsHere()

    for (const worker of messaging.getWorkers(this.#application)) {
      if (worker.thread === threadId) {
        continue
      }

      const affinity = affinityFor(messaging, this.#application, worker)

      for (const [keyId, load] of Object.entries(await messaging.send(this.#application, kLoadsMessage, {}, { affinity }))) {
        loads[keyId] = (loads[keyId] ?? 0) + load
      }
    }

    return loads
  }

  // Asks a member for the load of its objects, see loadsMember(): this member directly, another one through its gateway.
  // For the rebalancer with the "load" policy, in this thread or in lavoratore-caposquadra. Returns null for a member
  // which is gone, and fails for one which runs a version of Lavoratore without the load.
  async requestLoads ({ from }) {
    if (from === undefined || from === this.#memberId) {
      return this.loadsMember()
    }

    const member = await this.#registry.getMember(from)
    return member ? this.#cluster.loads(member) : null
  }

  #activityHere (objectKey) {
    const instance = this.#instances.get(objectKey)
    const record = this.#hibernations.get(objectKey)
    if (instance) {
      const webSockets = instance.webSockets + (record?.size ?? 0)
      // bytes is the size of its database, for the restore its move asks its new member for: null while the database
      // is not open, i.e. during the activation
      return { objectKey, inflight: instance.inflight, webSockets, lastUsed: instance.lastUsed, load: instance.sampleLoad(), bytes: instance.knownDatabaseSize, moving: instance.draining || instance.closing }
    }
    // A dormant object is not in memory, and moves as an idle one: its lease is released by the move
    if (record?.hibernated && !record.dormant) {
      // No database is open: the size is not known
      return { objectKey, inflight: 0, webSockets: record.size, lastUsed: 0, load: 0, bytes: null, moving: false }
    }
    return null
  }

  #instancesHere (objectKey) {
    if (objectKey !== undefined) {
      const entry = this.#activityHere(objectKey)
      return entry ? [entry] : []
    }

    const instances = []
    for (const key of this.#instances.keys()) {
      instances.push(this.#activityHere(key))
    }
    for (const [key, record] of this.#hibernations) {
      if (record.hibernated && !record.dormant && !this.#instances.has(key)) {
        instances.push(this.#activityHere(key))
      }
    }
    return instances
  }

  // The objects the threads of this member left out for lack of room, see Saturation, as a Set of their keys
  async #leftOutMember () {
    const messaging = getMessaging()
    const leftOut = new Set(this.#saturation.missing())

    for (const worker of messaging.getWorkers(this.#application)) {
      if (worker.thread === threadId) {
        continue
      }

      const affinity = affinityFor(messaging, this.#application, worker)

      for (const objectKey of await messaging.send(this.#application, kLeftOutMessage, {}, { affinity })) {
        leftOut.add(objectKey)
      }
    }

    return leftOut
  }

  #forgetLeftOutHere (objectKeys) {
    for (const objectKey of objectKeys) {
      this.#saturation.kept(objectKey)
    }
  }

  // The objects moved to another member are not left out anymore, in whichever thread counted them: the saturation of
  // this member goes down at once, and not when they are forgotten, a minute later
  async #forgetLeftOut (objectKeys) {
    const messaging = getMessaging()
    this.#forgetLeftOutHere(objectKeys)

    for (const worker of messaging.getWorkers(this.#application)) {
      if (worker.thread === threadId) {
        continue
      }

      try {
        await messaging.send(this.#application, kForgetLeftOutMessage, { objectKeys }, { affinity: affinityFor(messaging, this.#application, worker) })
      } catch (err) {
        this.#logger.debug({ err: ensureLoggableError(err) }, 'Cannot tell a thread the Durable Objects which moved to make room.')
      }
    }
  }

  // Query a single key when rechecking a move. Only the initial selection needs every object's activity.
  async #instancesMember (objectKey) {
    const messaging = getMessaging()
    const activity = new Map()

    for (const instance of this.#instancesHere(objectKey)) {
      activity.set(instance.objectKey, instance)
    }

    for (const worker of messaging.getWorkers(this.#application)) {
      if (worker.thread === threadId) {
        continue
      }

      const affinity = affinityFor(messaging, this.#application, worker)

      for (const instance of await messaging.send(this.#application, kInstancesMessage, { objectKey }, { affinity })) {
        activity.set(instance.objectKey, instance)
      }
    }

    return activity
  }

  // The objects this thread holds: the active ones, and those evicted while their hibernatable WebSockets stay open
  //
  // keys, when given, are the keys of the objects to look up: the others are not enumerated.
  #objectsHere (keys = null) {
    const objects = []
    let instances = this.#instances.values()
    let records = this.#hibernations

    if (Array.isArray(keys)) {
      instances = []
      records = new Map()

      for (const objectKey of new Set(keys)) {
        const instance = this.#instances.get(objectKey)
        const hibernation = this.#hibernations.get(objectKey)

        if (instance) {
          instances.push(instance)
        }

        if (hibernation) {
          records.set(objectKey, hibernation)
        }
      }
    }

    for (const instance of instances) {
      objects.push({
        className: instance.record.className,
        internal: instance.record.internal === true,
        id: instance.id.toString(),
        name: instance.id.name ?? null,
        state: 'active',
        storageBytes: instance.databaseSize,
        // Those accepted with ws.accept(), and the hibernatable ones, which the host keeps
        webSockets: instance.webSockets + (this.#hibernations.get(instance.objectKey)?.size ?? 0),
        inflight: instance.inflight,
        lastUsed: instance.lastUsed,
        // The CPU time of its events, in cores, averaged over a minute
        load: instance.sampleLoad()
      })
    }

    for (const [objectKey, record] of records) {
      if (record.hibernated && !this.#instances.has(objectKey)) {
        objects.push({
          className: record.className,
          internal: this.#internalClasses.has(record.className),
          id: record.id,
          name: record.name ?? null,
          state: record.dormant ? 'dormant' : 'hibernated',
          storageBytes: null,
          webSockets: record.size,
          inflight: 0,
          lastUsed: null,
          load: 0
        })
      }
    }

    return objects
  }

  // The objects of this member, over its running threads, for whoever shows where the objects are, i.e. ICC through
  // watt-extra: { status: 'ok', memberId, total, truncated, objects }, where each object has its class, its ID, its
  // name when it is known, its state (active, hibernated, or dormant), the size of its database, its open WebSockets,
  // its calls in flight and when it was last used. An object whose lease was released is on no member, and is not
  // listed.
  // At most limit objects are returned, the most recently used first, and total counts them all.
  //
  // The list can be narrowed, for whoever shows a page of the objects of this member, or one object: objects keeps
  // the given ones, as { className, id }; className the objects of a class; prefix those whose name starts with it, or
  // whose ID is it. order is "lastUsed", or "name", and offset skips the first objects. total then counts the objects
  // which match.
  async listObjects ({ limit = maxListedObjects, objects: wanted = null, className = null, prefix = null, order = 'lastUsed', offset = 0 } = {}) {
    // The given objects are looked up by their keys in each thread, each once however many times it is given: the
    // others are not enumerated. All of them are looked up, and the limit applies to those which are found.
    let keys = null

    if (Array.isArray(wanted)) {
      keys = new Set()

      for (const object of wanted) {
        const record = this.#config.aliases.get(object?.className)

        if (record && typeof object.id === 'string') {
          keys.add(objectKeyOf(this.#application, record.keyId, object.id))
        }
      }
    }

    let objects = await this.#memberObjects(keys === null ? null : Array.from(keys))

    if (typeof className === 'string') {
      objects = objects.filter(object => object.className === className)
    }

    if (typeof prefix === 'string' && prefix !== '') {
      objects = objects.filter(object => object.name?.startsWith(prefix) || object.id === prefix)
    }

    if (order === 'name') {
      objects.sort((a, b) => compareNames(a.name, b.name) || a.className.localeCompare(b.className) || a.id.localeCompare(b.id))
    } else {
      objects.sort((a, b) => (b.lastUsed ?? 0) - (a.lastUsed ?? 0) || a.className.localeCompare(b.className) || a.id.localeCompare(b.id))
    }

    const max = Number.isInteger(limit) && limit > 0 ? Math.min(limit, maxListedObjects) : maxListedObjects
    const from = Number.isInteger(offset) && offset > 0 ? offset : 0

    return { status: 'ok', memberId: this.#memberId, total: objects.length, truncated: objects.length > from + max, objects: objects.slice(from, from + max) }
  }

  // The objects of this member, over its running threads, see #objectsHere()
  //
  // keys, when given, are the keys of the objects to look up, each given once: the threads are asked for them a
  // batch at a time, so that no message grows with the request.
  async #memberObjects (keys = null) {
    const messaging = getMessaging()
    const objects = this.#objectsHere(keys)
    const messages = []

    if (keys === null) {
      messages.push({})
    } else {
      for (let i = 0; i < keys.length; i += maxListedObjects) {
        messages.push({ keys: keys.slice(i, i + maxListedObjects) })
      }
    }

    for (const worker of messaging.getWorkers(this.#application)) {
      if (worker.thread === threadId) {
        continue
      }

      const affinity = affinityFor(messaging, this.#application, worker)

      for (const message of messages) {
        objects.push(...(await messaging.send(this.#application, kThreadObjectsMessage, message, { affinity })))
      }
    }

    return objects
  }

  // A page of the objects of a class, for whoever lists them, i.e. ICC through watt-extra, see
  // docs/design/objects-index.md. It is read from the index in Valkey, by any member: no member is asked for its
  // objects, and the objects which are not in memory are listed too.
  //
  // className is the class. prefix keeps the objects whose name starts with it; name, or id, answers for one object.
  // inMemory keeps the objects in memory, the newest activation first: the others are ordered by name. memberId lists
  // the objects of the class placed on a member instead, in memory or not, by ID, see ValkeyRegistry.listIndex().
  // offset and limit, 100 at most, give the page.
  //
  // Returns { status: 'ok', className, total, inMemory, truncated, nextOffset, complete, objects }: total counts the
  // objects which match, inMemory the objects of the class which are in memory, nextOffset is the offset of the page
  // after this one, null when there is none, and complete tells whether every live member writes the index. Each object is { id, name, memberId, state, storageBytes, webSockets, activatedAt, evictedAt }. The
  // status is "unknown_class" for a class the application does not have, "invalid_id" for an ID which is not one of
  // the application, and "unsupported" when the index is turned off.
  //
  // Without the "coordinator" placement there is no index, and one member: its objects in memory are listed.
  async listIndex ({ className, prefix = null, name = null, id = null, inMemory = false, memberId = null, offset = 0, limit = 20 } = {}) {
    const record = typeof className === 'string' ? await this.#findRecord(className) : null

    if (!record) {
      return { status: 'unknown_class' }
    }

    if (typeof name === 'string') {
      id = idFromName(this.#key, name)
    } else if (id !== null && !isValidId(this.#key, id)) {
      return { status: 'invalid_id' }
    }

    if (!this.#cluster) {
      return this.#listLocalIndex(record, { prefix, id, inMemory: inMemory === true, offset, limit })
    }

    if (!this.#registry.objectsIndex) {
      return { status: 'unsupported' }
    }

    const page = await this.#registry.listIndex({ keyId: record.keyId, prefix, id, inMemory: inMemory === true, memberId: typeof memberId === 'string' ? memberId : null, offset, limit })
    return { status: 'ok', className: record.className, ...page, complete: await this.#registry.objectsIndexComplete() }
  }

  // The classes of the application, for whoever lists them, i.e. ICC through watt-extra, by name: every class, with
  // or without objects. It is answered by any member, and no member is asked for its objects, so a class whose objects
  // are all out of memory, or which has none yet, is listed too.
  //
  // The classes are those of the application, not of this deployment: the live namespaces of the catalog, which every
  // deployment shares, so that a member of an older deployment lists the classes a newer one added, and not those it
  // deleted. The classes Lavoratore keeps for itself are not in the catalog: they are those of this member.
  //
  // Returns { status: 'ok', classes, complete }, where each class is { className, internal, total, inMemory }: total
  // counts the objects of the class which were ever activated, inMemory those which are in memory, and internal tells
  // a class Lavoratore keeps for itself. complete tells whether every live member writes the index, i.e. whether the
  // counts miss nothing. When the index is turned off the classes are listed without their counts: total and
  // inMemory are null.
  //
  // Without the "coordinator" placement there is no index, and one member: inMemory counts its objects, and total is
  // null, since the objects which left memory are counted nowhere.
  async listClasses () {
    const records = await this.#applicationClasses()
    const classes = []

    if (!this.#cluster) {
      const here = await this.#memberClassCounts()

      for (const record of records) {
        classes.push({ className: record.className, internal: record.internal, total: null, inMemory: here.get(record.hosted ?? record.className) ?? 0 })
      }

      return { status: 'ok', classes, complete: false }
    }

    const indexed = this.#registry.objectsIndex
    const counts = indexed ? await this.#registry.countIndex(records.map(record => record.keyId)) : new Map()

    for (const record of records) {
      const count = counts.get(record.keyId)
      classes.push({ className: record.className, internal: record.internal, total: count?.total ?? null, inMemory: count?.inMemory ?? null })
    }

    return { status: 'ok', classes, complete: indexed ? await this.#registry.objectsIndexComplete() : false }
  }

  // The classes of the application, as { keyId, className, internal, hosted }, by name: the live namespaces of the
  // catalog, with the classes Lavoratore keeps for itself, see listClasses(). hosted is the name this deployment has
  // for the class, when it hosts it: deployments can name a class differently. Without a catalog, or when it cannot be
  // read, the classes are those this member hosts.
  async #applicationClasses () {
    const classes = new Map()
    let document = null

    if (this.#catalogStore) {
      try {
        document = (await this.#catalogStore.load()).document
      } catch (err) {
        this.#logger.warn({ err: ensureLoggableError(err) }, 'The catalog of the Durable Objects could not be read: the classes listed are those of this deployment.')
      }
    }

    for (const namespace of document?.namespaces ?? []) {
      if (namespace.state === 'live') {
        const own = this.#recordsByKeyId.get(namespace.keyId)
        classes.set(namespace.keyId, { keyId: namespace.keyId, className: namespace.name, internal: own?.internal === true, hosted: own?.className ?? null })
      }
    }

    for (const record of this.#recordsByKeyId.values()) {
      if ((record.internal || !document) && !classes.has(record.keyId)) {
        classes.set(record.keyId, { keyId: record.keyId, className: record.className, internal: record.internal === true, hosted: record.className })
      }
    }

    return Array.from(classes.values()).sort((a, b) => a.className.localeCompare(b.className))
  }

  // How many objects this thread holds, by class: the active ones, and those evicted while their hibernatable
  // WebSockets stay open. It reads no database, unlike #objectsHere(), which describes each object with its size.
  #classCountsHere () {
    const counts = {}

    for (const instance of this.#instances.values()) {
      counts[instance.record.className] = (counts[instance.record.className] ?? 0) + 1
    }

    // A dormant object holds a lease and nothing in memory
    for (const [objectKey, record] of this.#hibernations) {
      if (record.hibernated && !record.dormant && !this.#instances.has(objectKey)) {
        counts[record.className] = (counts[record.className] ?? 0) + 1
      }
    }

    return counts
  }

  // The same for this member, over its running threads, as a Map of the class to the number of its objects
  async #memberClassCounts () {
    const messaging = getMessaging()
    const counts = new Map(Object.entries(this.#classCountsHere()))

    for (const worker of messaging.getWorkers(this.#application)) {
      if (worker.thread === threadId) {
        continue
      }

      const affinity = affinityFor(messaging, this.#application, worker)

      for (const [className, count] of Object.entries(await messaging.send(this.#application, kThreadClassCountsMessage, {}, { affinity }))) {
        counts.set(className, (counts.get(className) ?? 0) + count)
      }
    }

    return counts
  }

  // The same from the objects this member has in memory, by name: all there is to list without Valkey
  //
  // A dormant object is listed, and is not in memory: it is not counted as such, and inMemory leaves it out.
  async #listLocalIndex (record, { prefix, id, inMemory: only = false, offset, limit }) {
    let objects = (await this.#memberObjects()).filter(object => object.className === record.className)
    const inMemory = objects.filter(object => object.state !== 'dormant').length

    if (only) {
      objects = objects.filter(object => object.state !== 'dormant')
    }

    if (id !== null) {
      objects = objects.filter(object => object.id === id)
    } else if (typeof prefix === 'string' && prefix !== '') {
      objects = objects.filter(object => object.name?.startsWith(prefix))
    }

    objects.sort((a, b) => compareNames(a.name, b.name) || a.id.localeCompare(b.id))

    const max = Number.isInteger(limit) && limit > 0 ? Math.min(limit, kIndexPageLimit) : kIndexPageLimit
    const from = Number.isInteger(offset) && offset > 0 ? offset : 0
    const page = []

    for (const object of objects.slice(from, from + max)) {
      page.push({ id: object.id, name: object.name, memberId: this.#memberId, state: object.state, storageBytes: object.storageBytes, webSockets: object.webSockets, activatedAt: null, evictedAt: null })
    }

    return { status: 'ok', className: record.className, total: objects.length, inMemory, truncated: false, nextOffset: from + page.length < objects.length ? from + page.length : null, complete: false, objects: page }
  }

  // The live members of the application, with the objects placed on each, from Valkey: what
  // "wattpm <application>:durable-objects:status" prints, for whoever shows it, i.e. ICC through watt-extra
  //
  // With memberId, only that member is returned, with the objects placed on it counted by class, as placedByClass:
  // it reads the set of the objects of the member, so it is asked for the member somebody looks at. The set is read up
  // to a bound, see ValkeyRegistry.membersStatus(): placedByClassPartial tells that the member has more objects than
  // those counted.
  async listMembers ({ memberId = null } = {}) {
    const members = await this.#registry.membersStatus({ memberId: typeof memberId === 'string' ? memberId : null })

    for (const member of members) {
      if (member.placedByNamespace === undefined) {
        continue
      }

      // By the name of the class here, or by the key of a namespace this deployment does not have
      const placedByClass = {}

      for (const [keyId, count] of Object.entries(member.placedByNamespace)) {
        placedByClass[this.#recordsByKeyId.get(keyId)?.className ?? keyId] = count
      }

      member.placedByClass = placedByClass
      member.placedByClassPartial = member.placedPartial === true
      delete member.placedByNamespace
      delete member.placedPartial
    }

    return { status: 'ok', memberId: this.#memberId, members }
  }

  // What this member reaches: Valkey, the replica, and each of the other live members, with the time each took to
  // answer. For "wattpm <application>:durable-objects:diagnose", which asks every member, and for whoever watches the
  // application. The members cannot be listed when Valkey is not reached: members is then null, and membersError
  // tells why, so that nobody takes the member for one which reaches every other.
  async diagnoseMember () {
    const application = this.#application
    const result = { status: 'ok', memberId: this.#memberId, valkey: await check(() => this.#registry.ping()), replica: null, members: null }

    if (this.#replication) {
      result.replica = await check(() => this.#replication.loadCatalog(application), kPingTimeout * 2)
    }

    let members

    try {
      members = (await this.#registry.listLiveMembers()).filter(member => member.memberId !== this.#memberId)
    } catch (err) {
      this.#logger.debug({ err: ensureLoggableError(err) }, 'Cannot list the members to reach.')
      return { ...result, membersError: err.message }
    }

    result.members = await Promise.all(members.map(async ({ memberId, address }) => ({ memberId, address, ...(await check(() => this.#cluster.ping({ memberId, address }))) })))
    return result
  }

  // The work in flight in this thread which a drain of the member must wait for: the leases held by its active and
  // hibernated objects, the releases of the evicted ones (the upload of their last writes, then the release of the
  // lease, which can expire meanwhile), and the moves running
  #pendingHere () {
    let leases = 0

    for (const instance of this.#instances.values()) {
      if (instance.token !== null) {
        leases++
      }
    }

    for (const record of this.hibernated) {
      if (record.token !== null) {
        leases++
      }
    }

    return { leases, releasing: this.#releasing.size, moving: this.#moving }
  }

  // The same, summed over the running threads of this member, asked through the messaging with an affinity key which
  // maps to each, plus the uploads in flight in the replication application: those of the threads which stopped
  // meanwhile, which the messaging does not reach anymore and whose leases can expire before their uploads complete,
  // are among them. Throws when a thread cannot answer.
  async pendingMember () {
    const messaging = getMessaging()
    const own = this.#pendingHere()
    let total = own.leases + own.releasing + own.moving

    for (const worker of messaging.getWorkers(this.#application)) {
      if (worker.thread === threadId) {
        continue
      }

      const affinity = affinityFor(messaging, this.#application, worker)
      const pending = await messaging.send(this.#application, kPendingMessage, {}, { affinity })
      total += pending.leases + pending.releasing + pending.moving
    }

    const { uploads, unsupported = false } = await this.#replication.pending()

    if (unsupported && !this.#warnedPending) {
      this.#warnedPending = true
      this.#logger.warn('The replication application runs a version of Lavoratore which does not report the uploads in flight: upgrade it, or the drains of this member can complete before its last writes are replicated.')
    }

    return total + uploads
  }

  // The drain requested by a message, or by ICC through watt-extra. By default the request waits for the drain, as an
  // operator does. With wait false, for a poller, it answers at once: { status: 'draining' } while a drain runs in this
  // thread, otherwise the result of the last drain of the member, shared by its threads since a poll reaches any of
  // them, and starts a new drain unless that one drained everything: a draining member receives no new objects, so a
  // drained member stays drained. A drain which cannot run at all answers { status: 'unsupported', error }, and one which
  // fails { status: 'partial', error }.
  //
  // ICC gives the approval generation its drain belongs to, the one of the version which replaced this one. The drain
  // runs only when it is the last one applied to the catalog: before, the newer version does not receive objects yet
  // ({ status: 'waiting' }); after, this version was approved again meanwhile, i.e. a rollback, and a drain delayed past
  // it must not retire the member ({ status: 'superseded' }).
  async requestDrain ({ wait = true, generation = null, force = false } = {}) {
    if (generation !== null && this.#catalogStore) {
      const approval = (await this.#catalogStore.load()).document?.approval ?? 0

      if (approval !== generation) {
        return { status: approval < generation ? 'waiting' : 'superseded', generation, approval }
      }
    }

    if (wait) {
      return this.drainMember({ force })
    }

    if (this.#draining) {
      // Forcing applies to the drain which runs
      if (force) {
        this.#drainCutoff?.resolve()
      }

      return { status: 'draining' }
    }

    const last = await this.#registry?.getDrainResult(this.#memberId) ?? null

    if (last?.status === 'drained') {
      return last
    }

    let drain

    try {
      drain = this.drainMember({ force })
    } catch (err) {
      return { status: 'unsupported', error: err.message }
    }

    drain.catch(async err => {
      this.#logger.warn({ err: ensureLoggableError(err) }, 'Cannot drain this member.')
      await this.#registry.setDrainResult(this.#memberId, { status: 'partial', error: err.message }).catch(() => {})
    })

    return last ?? { status: 'draining' }
  }

  // Moves the objects placed on this member to the other members, see drainObjects(): the member is marked as draining
  // first, so that it receives no new objects, and stays so until it restarts. With own, only the objects of this
  // thread are moved, each thread moving its own when the Watt instance stops; otherwise all the objects of the member
  // are, through the threads owning them, i.e. on request. Active objects are activated on their new member; the
  // others are rebound only, and their next event restores them there. Requests made while a drain runs join it.
  //
  // An active object stays on this member when the members it can go to restore too much already, and the drain is
  // "blocked" for it, see drainObjects(). With force they are rebound all the same, and restored by their next events:
  // forcing a drain which runs applies to what it has left. A member which stops forces its drain some time before
  // its deadline, see close().
  drainMember ({ own = false, deadline = Infinity, force = false } = {}) {
    const { placement } = this.#config

    if (!this.#cluster) {
      throw new Error('Only the members of a "coordinator" placement can be drained.')
    }

    if (!this.#replication || placement.orphanPolicy !== 'restore') {
      throw new Error('Draining a member requires the "storage.replica" option and the "restore" orphan policy: without them, the other Watt instances would start its objects with empty storage.')
    }

    if (this.#draining) {
      if (force) {
        this.#drainCutoff?.resolve()
      }

      return this.#draining
    }

    const controller = new AbortController()
    const cutoff = Promise.withResolvers()
    this.#drainController = controller
    this.#drainCutoff = cutoff

    this.#draining = this.#drain({ own, deadline, signal: controller.signal, cutoff: cutoff.promise, force }).then(async result => {
      // A drain stopped by a resume leaves no result to report, and neither does the one of a thread at shutdown
      if (!controller.signal.aborted && !own) {
        await this.#registry.setDrainResult(this.#memberId, result).catch(() => {})
      }

      return result
    }).finally(() => {
      this.#draining = null

      if (this.#drainController === controller) {
        this.#drainController = null
      }

      if (this.#drainCutoff === cutoff) {
        this.#drainCutoff = null
      }
    })

    return this.#draining
  }

  async #drain ({ own, deadline, signal, cutoff, force }) {
    const memberId = this.#memberId
    await this.#registry.setMemberDraining(memberId, true)
    this.#memberDraining = true
    // Before the objects are looked at: one whose lease is still there would be moved as one in memory
    await Promise.allSettled(this.#releaseDormant(true))

    // Active objects are known to this thread when it moves its own, and by their lease otherwise
    const isActive = async objectKey => own
      ? this.#instances.has(objectKey) || this.#hibernations.get(objectKey)?.hibernated === true
      : (await this.#registry.getLease(objectKey)) !== null

    const result = await drainObjects({
      logger: this.#logger,
      deadline,
      signal,
      // The strategies of the members read the flag at most once per namespacesInterval
      settle: () => sleep(Math.min(namespacesInterval + 100, Math.max(deadline - Date.now(), 0)), null, { ref: false }),
      // Each thread releases the leases of its own objects before reporting: a drain of the whole member waits for the
      // leases of the other threads and for their evictions, uploads and moves in flight, i.e. for a drain run by another
      // thread
      held: own ? null : async () => (await this.#registry.countLeases(memberId)) + (await this.pendingMember()),
      holdTimeout: this.#config.leaseTtl,
      // From the owned set of the member once the index is built, by scanning the placements otherwise
      scan: async () => {
        const objectKeys = []

        for (const objectKey of await this.#registry.placedOn(memberId)) {
          // When the Watt instance stops, each thread moves the objects it holds and rebinds the idle ones, which any
          // thread can do, leaving those held by the other threads to them: the list of the workers, which says which
          // thread owns an object, might be gone already
          if (!own || this.#instances.has(objectKey) || this.#hibernations.get(objectKey)?.hibernated === true || (await this.#registry.getLease(objectKey)) === null) {
            objectKeys.push(objectKey)
          }
        }

        return objectKeys
      },
      cutoff,
      force,
      // The members which refused the object are left out once the deployment it goes to is chosen, and the member it
      // waits on comes first
      // An object which is not in memory goes to a member which just started as to any other: its move is no work for
      // the member, see ValkeyRegistry.pickMember(). A member which is emptied when a new version
      // is rolled out would send all of them to the first member of the new one whose utilization is known otherwise.
      pick: async (objectKey, exclude = [], { restrictedOnly = false } = {}) => {
        const inactive = !(await isActive(objectKey))
        const member = await this.#registry.pickMember(objectKey, [memberId], { refused: exclude, prefer: this.#waiters.get(objectKey)?.to ?? null, restrictedOnly, inactive })
        return member === null ? null : { to: member.memberId, restricted: member.restricted }
      },
      move: async (objectKey, to, { forced = false, isCutoff = null, alternate = false } = {}) => {
        const keyId = objectKey.split('/')[1]
        const active = await isActive(objectKey)
        // A forced move rebinds the object and leaves its restore to its next event, see drainObjects()
        const prepare = active && !forced
        let bytes = null

        // The size of its database, for the restore its new member is asked for: the thread which holds the object
        // knows it, and a hibernated object has none
        // And its load, which goes with it, see Instance.seedLoad()
        let load = null

        if (prepare) {
          const instance = this.#instances.get(objectKey)
          bytes = instance?.knownDatabaseSize ?? null
          load = instance?.sampleLoad() ?? null

          if (instance === undefined && !own) {
            const activity = (await this.#instancesMember(objectKey).catch(() => null))?.get(objectKey)
            bytes = activity?.bytes ?? null
            load = activity?.load ?? null
          }
        }

        // Only the first member tried is left a waiter
        return this.#performMove(objectKey, this.#recordsByKeyId.get(keyId)?.className ?? keyId, { to, from: memberId, reason: 'drain', prepare, local: own, bytes, wait: !alternate, isCutoff, load })
      }
    })

    // What this member holds as a follower of the others goes too: once for the Watt instance, whose store it is
    if (!own || (getWorkerId({ throwOnMissing: false }) ?? 0) === 0) {
      const followed = await this.#drainFollowed({ deadline, signal })

      if (followed !== null) {
        result.followed = followed

        if (followed > 0 && result.status === 'drained') {
          result.status = 'partial'
        }
      }
    }

    const level = result.status === 'drained' ? 'info' : 'warn'
    this.#logger[level]({ ...result, own }, result.status === 'drained' ? 'Moved the Durable Objects of this member away.' : 'Some Durable Objects of this member were not moved away.')
    return result
  }

  // The second part of a drain: what this member holds for the owners which use it as their follower, see
  // docs/design/follower-writes.md. A member which is removed with an entry leaves an object which cannot start, so
  // the member takes no new object to follow and saves no more file, then waits until its store has no entry:
  //
  // - the owners which are alive upload what it holds and release their assignments, as they are asked to;
  // - the objects whose owner is gone are activated on another member, which recovers what this one holds.
  //
  // Returns the entries which are left when the time of the drain is over, or null when this member follows nothing.
  async #drainFollowed ({ deadline, signal }) {
    const where = this.#followerStore()

    if (where === null) {
      return null
    }

    let remaining = []

    try {
      await this.#setFollowerDraining(true)

      for (;;) {
        ;({ remaining } = await this.#replication.follower('cleanup', where))

        if (remaining.length === 0 || Date.now() >= deadline || signal?.aborted) {
          break
        }

        for (const { objectKey, orphan } of remaining) {
          if (orphan) {
            await this.#takeOverElsewhere(objectKey)
          }
        }

        await sleep(Math.min(500, Math.max(deadline - Date.now(), 0)), null, { ref: false })
      }
    } catch (err) {
      this.#logger.warn({ err: ensureLoggableError(err) }, 'Cannot empty what this member holds as a follower of other members.')
      return Math.max(remaining.length, 1)
    }

    if (remaining.length > 0) {
      this.#logger.warn({ objects: remaining.map(entry => entry.objectKey).slice(0, 20), count: remaining.length }, 'This member still holds the last writes of Durable Objects of other members: they cannot start without it.')
    }

    return remaining.length
  }

  // Has an object whose owner is gone activated, by the member it is placed on now: that member recovers what this
  // one holds for it. The resolution applies the orphan policy, so an object whose member died is placed on a live
  // one first; a move would not do, since it refuses an object which has no placement left.
  async #takeOverElsewhere (objectKey) {
    try {
      const owner = await this.#resolveOwner(objectKey, true)

      // Placed here: it is activated here, recovered from the store of this member, and moved with the others
      if (owner.memberId === this.#memberId) {
        await this.#router.prepare(this.#application, objectKey, null, null)
      } else {
        await this.#cluster.prepare(owner, objectKey)
      }
    } catch (err) {
      this.#logger.debug({ err: ensureLoggableError(err), objectKey }, 'Cannot have a Durable Object this member follows activated on another member.')
    }
  }

  // Stops an object which was moved to another member, in the thread owning it, see #evictMoved(). The token is the
  // one of the lease held when the placement was rebound: an eviction delivered late, after the object moved back and
  // was activated here again with a new lease, changes nothing. Returns { evicted } once the lease is released; false
  // when the activation to stop was not found.
  async evictObject (objectKey, token, leaseId = null) {
    this.#cluster?.invalidate(objectKey)

    // The ID of the lease, when the eviction names it: a registry which lost data gives a token twice, and the
    // eviction of the activation which had it first must not stop the one which has it now
    const another = held => leaseId !== null && (held.leaseId ?? null) !== leaseId
    const instance = this.#instances.get(objectKey)

    if (!instance) {
      const record = this.#hibernations.get(objectKey)

      if (!record?.hibernated || record.token !== token || another(record)) {
        return { evicted: false }
      }

      await this.#dropHibernation(record)
      return { evicted: true }
    }

    if (instance.token !== token || another(instance)) {
      return { evicted: false }
    }

    await this.#evictMoved(instance)
    return { evicted: true }
  }

  // Stops an instance whose object was moved to another member: new events are refused and retried by the callers on
  // the new member, those in flight complete within the validity of the lease, which cannot be renewed anymore (see
  // ValkeyRegistry), then the hibernatable WebSockets are closed with 1012, the last writes are replicated and the lease
  // released. Called by the move, and by the lease renewal when the move did not reach this member. Resolves once the
  // lease is released.
  #evictMoved (instance) {
    if (instance.evicting) {
      return instance.evicting
    }

    instance.draining = true
    instance.drainReason = 'moved'

    instance.evicting = (async () => {
      if (!instance.closing) {
        const validity = Math.max(instance.leaseValidUntil - Date.now(), 0)
        await Promise.race([instance.idle(), sleep(validity, null, { ref: false })])
        this.#evict(instance, 'moved')
      }

      await instance.closed
      await instance.releasing
    })()

    return instance.evicting
  }

  // Reserves the restore of an object which is about to move to this member, of bytes bytes when its source knows
  // them, in the budget of the restores of the Watt instance (see Replication.reserve()). Returns { reservation }, to
  // give to prepareObject(), or { refused: true, waiter }: with wait, an object which needs this member to restore
  // nothing else leaves a waiter, which its source renews and gives back when it asks again.
  async reserveRestore ({ objectKey, bytes = null, wait = false, waiter = null, attempt = null }) {
    if (!this.#replication) {
      return { reservation: null, unsupported: true }
    }

    return this.#replication.reserve({ objectKey, bytes, wait, waiter, attempt })
  }

  async renewReservation (id) {
    return this.#replication ? this.#replication.renewReservation(id) : { renewed: false }
  }

  async cancelReservation (id) {
    return this.#replication ? this.#replication.cancelReservation(id) : { cancelled: false }
  }

  // Activates an object which was moved to this member, in the thread owning it, so that it serves its next event
  // without restoring first. Returns { prepared }: false when this deployment does not host its namespace, or when the
  // activation failed, in which case the next event activates it as usual.
  //
  // reservation is the one the move made for the restore, see reserveRestore(): when it expired, the object is not
  // activated, since the room for its restore might have been given away.
  //
  // load is the load the object had on the member it comes from, the CPU time of its events in cores: its average
  // starts from it here, see Instance.seedLoad().
  async prepareObject (objectKey, reservation = null, load = null) {
    if (this.#closing) {
      return { prepared: false, reason: 'closing' }
    }

    const [, keyId, id] = objectKey.split('/')
    const record = await this.#findRecordByKey(keyId)

    if (!record) {
      return { prepared: false, reason: 'unhosted' }
    }

    // Every object in memory has an ID which was validated, here and in #getInstance: the calls to an object which is
    // in memory do not validate it again
    if (!isValidId(this.#key, id)) {
      return { prepared: false, reason: 'invalid' }
    }

    if (!this.#isOwner(id)) {
      return { prepared: false, reason: 'thread' }
    }

    let instance = this.#instances.get(objectKey)

    while (instance?.closing) {
      this.#resets.hurry(objectKey)
      await instance.closed
      instance = this.#instances.get(objectKey)
    }

    if (instance?.draining) {
      return { prepared: false, reason: 'draining' }
    }

    try {
      instance ??= this.#activate(record, id, undefined, objectKey, reservation)
    } catch (err) {
      // No room for the object in memory: the restore which was reserved for it does not start, and its bytes are
      // given back at once instead of when the reservation expires. The next event of the object activates it.
      if (reservation !== null) {
        await this.cancelReservation(reservation).catch(() => {})
      }

      return { prepared: false, reason: err.overloaded ? 'memory' : err.message }
    }

    try {
      await instance.ready
      instance.seedLoad(load)
      // No event follows the activation: the object is evicted if none comes
      instance.startIdleTimeout()
      return { prepared: true }
    } catch (err) {
      return { prepared: false, reason: err.code === kReservationExpired ? 'expired' : err.message }
    }
  }

  // Returns the local instance of the object, or { owner, objectKey } when another member owns it
  async #getInstance (className, id, name, forwarded, keyId = null) {
    if (this.#closing) {
      throw notOwner(`${this.#application}/${id}`)
    }

    const record = keyId ? await this.#findRecordByKey(keyId) : await this.#findRecord(className)

    if (!record && keyId) {
      return this.#unhosted(keyId, className, id, forwarded)
    }

    if (!record && this.#deletedClasses.has(className)) {
      throw classDeleted(this.#application, className)
    }

    if (!record && this.#unappliedClasses.has(className)) {
      const clientKeyId = this.#clientNamespaces.get(className)

      // A staged member reaches the live class of that name through its owners
      if (clientKeyId !== undefined) {
        return this.#unhosted(clientKeyId, className, id, forwarded)
      }

      throw unavailable(
        `The Durable Object class "${className}" of the application "${this.#application}" needs the changes of this deployment, which are applied when ICC promotes its version, or by "wattpm ${this.#application}:durable-objects:apply" without ICC.`
      )
    }

    if (!record) {
      throw new TypeError(`The application "${this.#application}" has no Durable Object class named "${className}".`)
    }

    const key = objectKeyOf(this.#application, record.keyId, id)

    // The ID of an object which is in memory was validated before the object was activated, here or in
    // prepareObject(), the two ways into #activate(): the validation is an HMAC, not paid again by each call
    if (!this.#instances.has(key) && !isValidId(this.#key, id)) {
      throw new TypeError('Invalid Durable Object ID.')
    }

    if (!this.#isOwner(id)) {
      throw notOwner(key)
    }

    let instance = this.#instances.get(key)

    // Wait for an instance which is being evicted, then start a new one
    while (instance?.closing) {
      this.#resets.hurry(key)
      await instance.closed
      instance = this.#instances.get(key)
    }

    if (instance?.draining) {
      throw notOwner(key)
    }

    // The instance is pinned from here until its event is over, see Instance.pin(): the caller unpins it
    if (instance) {
      instance.adoptName(name)
      instance.pin()
      return instance
    }

    if (!this.#cluster) {
      return this.#pinned(this.#activate(record, id, name, key))
    }

    // An object which is dormant here, under a lease which is still valid, is activated as it is called in
    // memory: the lease is what tells that it is of this member, see #startInstance()
    if (this.#keeps(key)) {
      return this.#pinned(this.#activate(record, id, name, key))
    }

    // Active instances hold the lease, so the placement is only checked before activating
    let owner = await this.#resolveOwner(key)

    // An object placed on this member while it is draining (placed before the flag was seen by every member, or left by
    // an interrupted drain) is not activated here, but moved to another member first, when there is one: the caller
    // follows it there
    if (this.#cluster.isSelf(owner) && !this.#instances.has(key) && (await this.#registry.isMemberDraining(this.#memberId))) {
      owner = (await this.#rebindDraining(key, record)) ?? owner
    }

    if (!this.#cluster.isSelf(owner)) {
      if (forwarded) {
        throw misrouted(key, owner.memberId)
      }

      return { owner, objectKey: key }
    }

    // Another call might have activated the object in the meantime, and that instance can be on its way out already:
    // the same checks as before the placement was resolved apply. Pinning an instance which is closing would not
    // stop it from closing.
    let active = this.#instances.get(key)

    while (active?.closing) {
      this.#resets.hurry(key)
      await active.closed
      active = this.#instances.get(key)
    }

    if (active?.draining) {
      throw notOwner(key)
    }

    if (active) {
      active.adoptName(name)
      active.pin()
      return active
    }

    return this.#pinned(this.#activate(record, id, name, key))
  }

  #pinned (instance) {
    instance.pin()
    return instance
  }

  // What bounds the objects in memory of this thread, for the metrics: the memory of the Watt instance as a fraction
  // of its limit, and the cap on the objects, both null when there is none
  get memory () {
    return { ratio: this.#memory.ratio, cap: this.#memory.cap, saturation: this.#saturated }
  }

  // The objects in memory which are not being evicted
  get #held () {
    return this.#instances.size - this.#evicting
  }

  // Evicts the least recently used idle objects, `count` of them at most: those which wait for their idle timeout,
  // see Instance.evictable, so an object is never evicted here in a state the timeout would not evict it in. Their state
  // is on disk, and with a replica in it, so the next event of each one activates it again, here or on another
  // member. Returns how many were evicted.
  #shed (count, reason) {
    if (count <= 0) {
      return 0
    }

    const idle = []

    for (const instance of this.#instances.values()) {
      if (instance.evictable) {
        idle.push(instance)
      }
    }

    idle.sort((a, b) => a.lastUsed - b.lastUsed)

    const evicted = idle.slice(0, count)

    for (const instance of evicted) {
      this.#evict(instance, reason)
    }

    // These objects would have stayed in memory
    for (const instance of evicted) {
      this.#saturation.missed(instance.objectKey)
    }

    return evicted.length
  }

  // Called on a timer: reads the memory of the Watt instance, and evicts the objects over the cap it gives
  #checkMemory () {
    if (this.#closing) {
      return
    }

    const pressed = this.#memory.underPressure
    const cap = this.#memory.check(this.#held)

    if (this.#memory.underPressure && !pressed) {
      this.#logger.warn({ memory: this.#memory.ratio, objects: this.#held, cap }, 'The Watt instance is running out of memory: evicting the idle Durable Objects used least recently.')
    }

    if (cap !== null && this.#held > cap) {
      this.#shed(this.#held - cap, this.#memory.underPressure ? 'pressure' : 'capacity')
    }

    this.#reportSaturation(cap)
  }

  // Tells the rebalancer the room of the objects of this thread, every kPressureInterval: what it wants on another
  // member when it is saturated, and how many objects it can receive otherwise, see threadPressure(). The rebalancer
  // moves the first to the members which have the second, see docs/design/saturation-relief.md.
  #publishPressure (cap) {
    const now = Date.now()

    if (!this.#cluster || now - this.#pressureAt < kPressureInterval) {
      return
    }

    this.#pressureAt = now
    const held = {}

    for (const objectKey of this.#instances.keys()) {
      const keyId = objectKey.split('/')[1]
      held[keyId] = (held[keyId] ?? 0) + 1
    }

    const pressure = threadPressure({ cap, saturation: this.#saturated, threshold: this.#config.memory.saturation.threshold, held, leftOut: this.#saturation.missing() })

    // With the saturation of the thread, for whoever lists the members, see ValkeyRegistry.membersStatus()
    this.#registry.setPressure(this.#memberId, threadId, { ...pressure, saturation: Math.round(this.#saturated * 100) / 100 }, now).catch(err => {
      this.#logger.debug({ err: ensureLoggableError(err) }, 'Cannot publish the room of the Durable Objects of this thread.')
    })
  }

  // Sends the saturation of this thread to Watt as a health signal, see Saturation in memory.js. ICC scales the
  // application up on it: it cannot see the memory of the objects otherwise, which is outside the heap of JavaScript.
  // A thread which never had a cap sends nothing. Outside Watt there is nobody to send it to.
  #reportSaturation (cap) {
    const previous = this.#saturated
    this.#saturated = this.#saturation.value(this.#held, cap)
    this.#publishPressure(cap)

    if (cap === null && previous === 0) {
      return
    }

    const send = getSendHealthSignal({ throwOnMissing: false })

    if (typeof send !== 'function') {
      return
    }

    Promise.resolve()
      .then(() => send({
        type: kSaturationSignal,
        value: Math.round(this.#saturated * 100) / 100,
        threshold: this.#config.memory.saturation.threshold,
        description: 'How full the thread is: Durable Objects in memory, plus those evicted or refused for lack of room, over the maximum it may hold.'
      }))
      .catch(err => {
        this.#logger.debug({ err: ensureLoggableError(err) }, 'Cannot send the saturation of the Durable Objects to Watt.')
      })
  }

  // Before an object is activated: makes room for it when the thread holds as many objects as it may. Some idle
  // objects are evicted at once, a few more than the one needed, so that the next activations do not each look for
  // one. With no idle object to evict the activation fails as overloaded: every object in memory is busy, and one
  // more would take the Watt instance down with all of them.
  #admit (record, key) {
    const cap = this.#memory.cap

    if (cap === null || this.#held < cap) {
      return
    }

    const room = Math.max(1, Math.ceil(cap * 0.02))
    this.#shed(this.#held - cap + room, this.#memory.underPressure ? 'pressure' : 'capacity')

    // Still at the cap: too few objects were idle
    if (this.#held >= cap) {
      this.#saturation.missed(key)
      this.#metrics.overloaded(record.className, 'memory')
      throw overloaded('The Watt instance holds as many Durable Objects as it can, and too few are idle.')
    }
  }

  // A namespace this deployment does not host cannot run here, but its objects run on the members which host it: the
  // alarms this member claims for them are delivered to their owner, found by the key of the object, never by the name
  // stored with the alarm, which can belong to another namespace in this deployment. Calls forwarded by other members
  // are not forwarded again.
  async #unhosted (keyId, className, id, forwarded) {
    if (this.#retired.has(keyId)) {
      throw classDeleted(this.#application, className)
    }

    if (!isValidId(this.#key, id)) {
      throw new TypeError('Invalid Durable Object ID.')
    }

    const key = objectKeyOf(this.#application, keyId, id)

    if (this.#cluster) {
      if (!forwarded) {
        const owner = await this.#resolveOwner(key)

        if (!this.#cluster.isSelf(owner)) {
          return { owner, objectKey: key }
        }
      }

      // The object was placed on this member, which cannot run it: the placement is released, so that the next call
      // places it on a member hosting its namespace. Nothing of the object runs here, since its namespace is unknown.
      await this.#cluster.release(key)
    }

    throw unavailable(`The Durable Object class "${className}" (namespace ${keyId}) of the application "${this.#application}" is not hosted by this deployment.`, true)
  }

  async #resolveOwner (key, fresh = false) {
    const owner = await this.#cluster.resolve(key, fresh)

    if (!owner) {
      throw unavailable(`The member owning the Durable Object "${key}" is not available.`, true)
    }

    return owner
  }

  // reservation is the one of the restore, when the activation is the one of a move, see prepareObject()
  #activate (record, id, name, key, reservation = null) {
    this.#admit(record, key)

    let hibernation = this.#hibernations.get(key)

    // A dormant object whose time is over, which the renewals did not release yet: its lease is released, and the
    // activation waits for that and asks for a new one, see #startInstance()
    if (hibernation?.hibernated === true && hibernation.dormant && Date.now() >= hibernation.dormantUntil) {
      this.#dropHibernation(hibernation)
      hibernation = undefined
    }

    // The lease this host kept for the object while it hibernated
    const keptLease = hibernation?.hibernated === true ? hibernation.leaseId : null
    // And that lease itself, for a dormant object, which goes on under it: see #startInstance(). An object which
    // hibernated with its WebSockets asks the registry for it again, as before: a registry which lost the lease gives
    // a new one, and the sockets are kept.
    const kept = hibernation?.hibernated === true && hibernation.dormant && hibernation.token !== null
      ? { token: hibernation.token, leaseId: hibernation.leaseId, leaseValidUntil: hibernation.leaseValidUntil }
      : null

    if (hibernation) {
      hibernation.hibernated = false
      hibernation.dormant = false
      this.#dormant.delete(hibernation)
    }

    const instance = new Instance({
      record,
      objectKey: key,
      id: new DurableObjectId(id, name),
      Class: record.internal ? this.#internalClasses.get(record.className) : this.#module[record.className],
      env: this.#env,
      exports: this.#exports,
      idleTimeout: this.#config.idleTimeout,
      limits: this.#config.limits,
      metrics: this.#metrics,
      logger: this.#logger,
      onIdle: instance => this.#evict(instance, instance.draining ? instance.drainReason : 'idle'),
      onReset: (instance, reason, err) => {
        if (!err.notStarted) {
          this.#resetLog.add(instance.objectKey, reason, ensureLoggableError(err))
        }

        this.#evict(instance, reason)
      },
      onAlarmChange: (instance, time) => this.#indexAlarm(instance, time),
      renewLease: instance => this.#renewLease(instance),
      hibernation: (instance, create) => this.#hibernationRecord(instance, create),
      replicate: this.#replication ? (instance, options) => this.#replicate(instance, options) : null
    })

    instance.keptLease = keptLease
    instance.kept = kept
    this.#instances.set(key, instance)
    this.#saturation.kept(key)
    instance.ready = this.#startInstance(instance, id, reservation)

    // Errors are reported to the callers waiting for the activation
    instance.ready.catch(() => {})
    return instance
  }

  async #startInstance (instance, id, reservation = null) {
    const { record, objectKey: key } = instance

    // How long each step of the activation took, in milliseconds: placement (the owner is verified), waiting (for
    // what the last instance of the object still had to do), lease, replica (its steps are in replica), storage (the
    // database is opened) and alarm (its index is checked). Observed as a metric, and logged at the debug level.
    const steps = {}
    let replicaSteps = null
    let since = process.hrtime.bigint()
    const step = name => {
      const now = process.hrtime.bigint()
      steps[name] = (steps[name] ?? 0) + Number(now - since) / 1e6
      since = now
    }

    // The object was dormant, under a lease this host kept and renewed since: while that lease is valid the object is
    // as one in memory, whose calls ask neither the placement nor the registry, and whose replica is the one this
    // owner wrote last. The instance has the lease from now, so its renewals go on through the instance. A lease
    // which ran out is acquired again below, as before.
    let held = instance.kept !== null && Date.now() < instance.kept.leaseValidUntil

    if (held) {
      instance.token = instance.kept.token
      instance.leaseId = instance.kept.leaseId
      instance.leaseValidUntil = instance.kept.leaseValidUntil
    }

    // The data of the object lives on the volume of its member, so the placement is verified without the cache
    const place = async () => {
      if (this.#cluster) {
        const owner = await this.#resolveOwner(key, true)

        if (!this.#cluster.isSelf(owner)) {
          this.#cluster.invalidate(key)
          throw misrouted(key, owner.memberId)
        }
      }
    }

    try {
      if (!held) {
        await place()
      }

      step('placement')

      // The last writes of the hibernated instance are replicated before the object is activated again
      await this.#hibernations.get(key)?.releasing

      // And so is the lease of an instance of the object which was just evicted released: it is the lease of this
      // thread, which the activation takes again, and a release which came after would take it away
      await this.#releases.get(key)
      step('waiting')

      // The renewals did not reach the registry while the activation waited: the lease is asked for again
      if (held && Date.now() >= instance.leaseValidUntil) {
        held = false
        await place()
      }

      let token = held ? instance.token : await this.#acquireLease(instance)
      step('lease')
      // A lease which was just acquired, and not the one kept for a hibernated object: its token is new, and the
      // database cannot have it as its fence yet, see ObjectStorage. Told by the ID of the lease, not by its token: a
      // registry which lost data while the object hibernated gives the token it kept to a new lease.
      const fresh = instance.keptLease === null || instance.leaseId !== instance.keptLease
      const path = this.#databasePath(record, id)
      // The URI to open the database with, when it is restored page by page
      let uri = null
      let synchronous = 'FULL'

      if (this.#replication) {
        ;({ token, uri, synchronous, steps: replicaSteps = null } = await this.#activateReplica(instance, path, token, reservation, held))
        step('replica')
      }

      try {
        await instance.start(path, token, uri, synchronous, fresh)
      } catch (err) {
        // The database has the token of the lease or a newer one, which can only happen if the registry lost data,
        // since this thread holds the lease
        const raised = err.fence === undefined ? null : await this.#registry.raiseFence(key, this.#owner, err.fence + 1)

        if (raised === null) {
          throw err
        }

        this.#logger.warn({ objectKey: key }, 'The fencing token of a Durable Object was behind its database. The registry might have lost data.')
        token = raised
        instance.token = raised
        instance.resumes = null

        // The replica is activated again under the token which was raised, in full: what the replication application
        // has for this object is the token of before. The reservation of a move was used by the first activation.
        if (this.#replication) {
          ;({ token, uri, synchronous } = await this.#activateReplica(instance, path, raised))
        }

        await instance.start(path, token, uri, synchronous, true)
      }

      step('storage')

      // Rebuild the alarm index entry if it was lost, or left behind by an update which failed. Under a lease which
      // was kept, the entry is the one the instance of before left, as for an object which stayed in memory.
      if (!held) {
        const alarm = instance.peekAlarm()
        const indexed = (await this.#registry.getAlarm(key)) ?? null

        if (alarm === null ? indexed !== null : indexed?.time !== alarm) {
          await this.#updateAlarmIndex(instance, alarm)
        }
      }

      step('alarm')
      instance.markStarted()
      this.#metrics.activated(record.className)

      for (const name of Object.keys(steps)) {
        this.#metrics.activationStep(name, steps[name])
      }

      this.#logger.debug({ objectKey: key, steps, replica: replicaSteps }, 'Activated a Durable Object.')
    } catch (err) {
      instance.fail(err, 'error')
      throw err
    }
  }

  // Waits for the current owner to release the lease, which happens when ownership moves between threads
  async #acquireLease (instance) {
    const { leaseTtl } = this.#config
    const started = Date.now()
    const deadline = started + leaseTtl + 1000
    let delay = 25

    // The ID of the lease, if this call is the one which acquires it
    const leaseId = randomUUID()

    while (true) {
      const acquiredAt = Date.now()
      let lease

      try {
        lease = await this.#registry.acquireLease(instance.objectKey, this.#owner, leaseTtl, this.#memberId, { name: instance.id.name ?? null, incarnation: this.#incarnation, lease: leaseId })
      } catch (err) {
        // The cause is not attached, since errors are serialized across Cap'n Web sessions
        throw unavailable(`Cannot acquire the lease of the Durable Object "${instance.objectKey}": ${err.message}`, true)
      }

      // The object was moved to another member between the resolution and the lease
      if (lease.misrouted) {
        this.#cluster?.invalidate(instance.objectKey)
        throw misrouted(instance.objectKey)
      }

      if (lease.token !== undefined) {
        instance.token = lease.token
        instance.leaseId = lease.lease ?? null
        // The lease before, when this host released it and nobody had it since: see Replicator.activate()
        instance.resumes = lease.resumes ?? null
        instance.leaseValidUntil = acquiredAt + leaseTtl - leaseTtl / 5
        this.#metrics.leaseWait(Date.now() - started)
        return lease.token
      }

      if (this.#closing || instance.closing || Date.now() >= deadline) {
        throw notOwner(instance.objectKey)
      }

      await sleep(Math.min(delay * (0.5 + Math.random()), Math.max(lease.expiresAt - Date.now(), 1)))
      delay = Math.min(delay * 2, 500)
    }
  }

  #databasePath (record, id) {
    return join(this.#config.storagePath, this.#application, record.keyId, id.slice(0, 2), `${id}.sqlite`)
  }

  // Registers the lease token with the replica, and restores the database unless the local copy is current. Returns
  // the token, which is raised past the generation of the replica if the registry lost data, and the URI to open the
  // database with when it is restored page by page (or null).
  //
  // kept: the token is the one of a lease this host kept since it released the database, see #startInstance()
  async #activateReplica (instance, path, token, reservation = null, kept = false) {
    const { objectKey, record } = instance

    try {
      const followers = await this.#followersFor()
      const { restored, paged = false, uri = null, supportsNormal, steps = null } = await this.#replication.activate({ objectKey, path, token, activation: instance.activation, resumes: instance.resumes ?? null, kept, reservation, followers, application: this.#application })

      if (restored) {
        this.#metrics.restored(record.className, paged)
      }

      // An older replication application can reuse a local copy after a restart without checking its WAL.
      const synchronous = supportsNormal === true ? this.#config.storageSynchronous : 'FULL'
      return { token, uri, synchronous, steps }
    } catch (err) {
      const raised = err.generation === undefined ? null : await this.#registry.raiseFence(objectKey, this.#owner, err.generation + 1)

      if (raised === null) {
        throw err
      }

      this.#logger.warn({ objectKey }, 'The fencing token of a Durable Object was behind its replica. The registry might have lost data.')
      instance.token = raised
      instance.resumes = null
      // The reservation of the restore, when the activation is the one of a move, was kept for this
      return this.#activateReplica(instance, path, raised, reservation)
    }
  }

  // What the replication application needs to confirm the writes of an object of this member on a follower: the
  // member which follows, the number of the switch which allows it, and the process of this owner. Null when this
  // member is not configured for it, or the switch of the application is off: the writes wait for the replica.
  //
  // A member has one follower for all its objects, the same for all its threads, chosen by a hash among the other
  // members which are alive, promoted, not draining and able to follow. The member is null when there is none.
  async #followersFor () {
    const limits = this.#config.replication?.followers

    if (!limits || !this.#cluster) {
      return null
    }

    if (this.#followerChoice === null || Date.now() - this.#followerChoice.at > followerChoiceLifetime) {
      this.#followerChoice = { at: Date.now(), choice: this.#chooseFollower() }
    }

    let choice

    try {
      choice = await this.#followerChoice.choice
    } catch (err) {
      this.#logger.debug({ err: ensureLoggableError(err) }, 'Cannot choose the follower of this member: its writes wait for the replica.')
      this.#followerChoice = null
      return null
    }

    return choice.on ? { member: choice.member, switchNumber: choice.number, owner: { member: this.#memberId, ...processIncarnation() }, ...limits } : null
  }

  async #chooseFollower () {
    const { on, number } = await this.#replication.loadFollowersSwitch(this.#application)

    if (!on) {
      return { on, number, member: null }
    }

    let chosen = null
    let highest = ''

    for (const { memberId } of await this.#registry.listLiveMembers()) {
      if (memberId === this.#memberId) {
        continue
      }

      const member = await this.#registry.getMember(memberId)

      if (member === null || member.draining || !member.promoted || !member.features.includes('followers')) {
        continue
      }

      const score = createHash('sha256').update(`${this.#memberId}/${memberId}`).digest('hex')

      if (score > highest) {
        highest = score
        chosen = memberId
      }
    }

    return { on, number, member: chosen }
  }

  // A call of the replication application of this Watt instance to another member, as its follower or as the
  // follower of the previous owner of an object
  async callFollower ({ member: memberId, method, request }) {
    // The follower of the previous owner of an object can be the member which takes it over
    if (memberId === this.#memberId) {
      return this.followerCall(method, request)
    }

    const member = await this.#registry.getMember(memberId)

    if (member === null) {
      throw unavailable(`The member "${memberId}", which follows Durable Objects of this one, is not alive.`, true)
    }

    return this.#cluster.follower(member, method, request)
  }

  // A call of another member to this one as its follower: it is served by the store of the replication application
  // of the Watt instance, under the storage path of this application
  async followerCall (method, request) {
    if (!this.#replication || !this.#config.replication.followers) {
      throw unavailable('This member does not follow Durable Objects.', true)
    }

    return this.#replication.follower(method, { path: join(this.#config.storagePath, '.followers'), application: this.#application, request })
  }

  // Deletes the replicas of the namespaces deleted by the applied migrations. Unlike local data, replicas are shared by
  // all the Watt instances, so the replication application records the deletions in the replica: each happens once,
  // whichever thread or Watt instance gets there first, and is retried at the next start if it failed. Checking them at
  // every start is cheap, since the replication application remembers the deletions it saw.
  async #deleteReplicas (applied) {
    const { application, steps } = this.#config
    const last = steps.findIndex(step => step.tag === applied)

    for (const { tag, deleted } of steps.slice(0, last + 1)) {
      for (const record of deleted) {
        const count = await this.#replication.deleteNamespace({ application, keyId: record.keyId, tag })

        if (count !== null) {
          this.#logger.warn(`Deleted the replicas of the Durable Object class "${record.className}" (migration "${tag}", ${count} objects).`)
        }
      }
    }
  }

  // Resolves to a checkpoint token when requested
  async #replicate (instance, { checkpoint = false } = {}) {
    const start = process.hrtime.bigint()
    const path = this.#databasePath(instance.record, instance.id.toString())
    const token = await this.#replication.sync({ objectKey: instance.objectKey, path, checkpoint, activation: instance.activation })
    this.#metrics.replicated(instance.record.className, start)
    return token
  }

  // Replicates the last writes of an evicted instance, then releases its lease
  async #release (instance) {
    const { objectKey } = instance

    // The lease is read now: the instance is the one of this release, whatever the object becomes meanwhile
    const { token, leaseId } = instance

    await this.#replicateLast(instance)
    await this.#releaseLease(objectKey, false, instance.closedDatabaseSize ?? null, token, leaseId)
  }

  async #replicateLast (instance) {
    const { objectKey, record } = instance

    try {
      await this.#replication?.release({ objectKey, path: this.#databasePath(record, instance.id.toString()), activation: instance.activation })
    } catch (err) {
      // A former owner cannot replicate anymore, as expected
      const level = err.code === kOwnershipLost ? 'debug' : 'error'
      this.#logger[level]({ err: ensureLoggableError(err), objectKey }, 'Cannot replicate the last writes of a Durable Object.')
    }
  }

  // With lost, the lease was lost already, i.e. the registry could not be reached: it expires on its own, and a
  // release which fails too is not an error of each object. storageBytes is the size the database of the object had
  // when it left memory, for the index of the objects.
  //
  // token is the one of the lease which is released: a release which arrives after this host acquired the lease
  // again, under the next token, leaves that one alone.
  // leaseId tells it from another lease with the same token, which a registry which lost data gives.
  async #releaseLease (objectKey, lost = false, storageBytes = null, token = null, leaseId = null) {
    try {
      await this.#registry.releaseLease(objectKey, this.#owner, { storageBytes, token, incarnation: this.#incarnation, lease: leaseId })
    } catch (err) {
      if (lost) {
        this.#logger.debug({ err: ensureLoggableError(err), objectKey }, 'Cannot release the lease of a Durable Object.')
      } else {
        this.#releaseLog.add({ err: ensureLoggableError(err), objectKey })
      }
    }
  }

  #evict (instance, reason) {
    const record = this.#hibernations.get(instance.objectKey)
    // Counted as on its way out from now, see #held
    const counted = !instance.closing && this.#instances.get(instance.objectKey) === instance

    // An object which was reset is closed at its turn, see ResetQueue: until then it is counted as in memory, where
    // its database is. Its events failed already, and so do the next ones.
    const queued = counted && instance.failed && instance.started && !this.#closing
    let turn = null
    let waiting = queued

    if (queued) {
      turn = async () => {
        await this.#resets.acquire(instance.objectKey)
        waiting = false
        this.#evicting++
      }
    } else if (counted) {
      this.#evicting++
    }

    // An idle object whose hibernatable WebSockets are open hibernates: the host keeps its record and its lease, so
    // the next event activates it again on this thread. So does one evicted to make room, which is idle too. Any
    // other eviction closes the sockets.
    const idle = (reason === 'idle' || reason === 'pressure' || reason === 'capacity') && !this.#closing && !instance.closing
    const hibernate = idle && record?.size > 0

    // An idle object without such sockets becomes dormant: the host keeps its lease as well, for dormantTimeout, with a record
    // which holds nothing else. Until then its next call activates it on this thread without asking the registry
    // or the replica anything, see #startInstance(). Not on a member which drains, whose objects are to leave.
    const dormant = idle && !hibernate && this.#config.dormantTimeout > 0 && this.#config.maxDormantObjects > 0 && instance.started && !instance.failed && !instance.draining && this.#draining === null && !this.#memberDraining && this.#isOwner(instance.id.toString())
    const kept = hibernate || dormant

    if (record && !kept) {
      this.#dropHibernation(record)
    }

    return instance.close(() => {
      // A lease whose renewal was refused while the instance was closing is not kept
      const keep = kept && instance.leaseRefused !== true

      if (kept && !keep) {
        const left = this.#hibernations.get(instance.objectKey)

        if (left) {
          this.#dropHibernation(left)
        }
      }

      if (instance.token !== null) {
        // The next reset object is closed once the last writes of this one are replicated
        const replicated = queued ? this.#replicateLast(instance).finally(() => this.#resets.release()) : null
        const releasing = queued ? replicated.then(() => this.#releaseLease(instance.objectKey, reason === 'lease_lost', instance.closedDatabaseSize ?? null, instance.token, instance.leaseId)) : keep ? this.#replicateLast(instance) : this.#release(instance)
        this.#releasing.add(releasing)
        this.#releases.set(instance.objectKey, releasing)
        releasing.finally(() => {
          this.#releasing.delete(releasing)

          if (this.#releases.get(instance.objectKey) === releasing) {
            this.#releases.delete(instance.objectKey)
          }
        })
        instance.releasing = releasing

        if (keep) {
          const record = this.#hibernations.get(instance.objectKey) ?? this.#createHibernation(instance)
          record.hibernated = true
          record.token = instance.token
          record.leaseId = instance.leaseId
          record.leaseValidUntil = instance.leaseValidUntil
          record.releasing = releasing
          // For the index of the objects, see #indexUpdates(): the next renewal says that the object hibernated
          record.storageBytes = instance.closedDatabaseSize ?? null
          record.indexed = undefined

          if (dormant) {
            record.dormant = true
            record.dormantUntil = Date.now() + this.#config.dormantTimeout
            this.#dormant.add(record)

            // Past the limit, the one which is dormant since longer is released
            if (this.#dormant.size > this.#config.maxDormantObjects) {
              this.#dropHibernation(this.#dormant.values().next().value)
            }
          }
        }
      }

      if (this.#instances.get(instance.objectKey) === instance) {
        this.#instances.delete(instance.objectKey)

        if (counted && !waiting) {
          this.#evicting--
        }
      }

      if (instance.token !== null) {
        this.#metrics.evicted(instance.record.className, reason)
      } else if (queued) {
        this.#resets.release()
      }
    }, turn)
  }

  // The record of the hibernatable WebSockets of an instance, created by the first ctx.acceptWebSocket()
  #hibernationRecord (instance, create) {
    const { objectKey } = instance
    let record = this.#hibernations.get(objectKey)

    if (!record && create) {
      if (instance.closing) {
        throw new Error('The Durable Object is being evicted.')
      }

      record = this.#createHibernation(instance)
    }

    return record ?? null
  }

  #createHibernation (instance) {
    const record = new HibernationRecord({
      objectKey: instance.objectKey,
      className: instance.record.className,
      id: instance.id.toString(),
      name: instance.id.name,
      onEvent: (record, ws, type, args) => this.#deliverWebSocketEvent(record, ws, type, args),
      onLost: record => this.#dropHibernation(record)
    })

    this.#hibernations.set(instance.objectKey, record)
    return record
  }

  // Whether an object is dormant on this thread, under a lease which is still valid
  #keeps (objectKey) {
    const record = this.#hibernations.get(objectKey)

    const now = Date.now()

    return record?.hibernated === true && record.dormant && record.token !== null && now < record.dormantUntil && now < record.leaseValidUntil && this.#draining === null && !this.#memberDraining
  }

  // Releases the leases of the dormant objects: all of them, or those whose time is over. Returns the releases.
  #releaseDormant (all = false) {
    const now = Date.now()
    const releases = []

    // The one evicted first comes first, and they all stay dormant as long
    for (const record of this.#dormant) {
      if (!all && now < record.dormantUntil) {
        break
      }

      const releasing = this.#dropHibernation(record)

      if (releasing !== null) {
        releases.push(releasing)
      }
    }

    return releases
  }

  // Nothing stays dormant on a member which drains: its idle objects are moved by rebinding them, which a lease would make
  // wait. The flag is read as the strategy knows it, while it matters.
  async #refreshDraining () {
    if (!this.#cluster || (this.#dormant.size === 0 && !this.#memberDraining)) {
      return
    }

    try {
      this.#memberDraining = await this.#registry.isMemberDraining(this.#memberId)
    } catch (err) {
      this.#logger.debug({ err: ensureLoggableError(err) }, 'Cannot read whether this member drains.')
      return
    }

    if (this.#memberDraining) {
      this.#releaseDormant(true)
    }
  }

  // Closes the WebSockets of an object whose ownership the host gives up, with 1012 as on Cloudflare, and releases the
  // lease if the object was hibernated. Returns the release, or null.
  #dropHibernation (record) {
    if (this.#hibernations.get(record.objectKey) === record) {
      this.#hibernations.delete(record.objectKey)
    }

    record.dormant = false
    this.#dormant.delete(record)

    if (record.dropped) {
      return null
    }

    record.close(1012, 'Durable Object reset')

    if (record.hibernated && record.token !== null) {
      record.hibernated = false
      const { objectKey, token, leaseId } = record

      const releasing = Promise.resolve(record.releasing).then(() => this.#releaseLease(objectKey, false, record.storageBytes ?? null, token, leaseId))
      this.#releasing.add(releasing)
      // The next activation of the object waits for it, as for the release of an eviction: it would otherwise take
      // the lease which is being released, and lose it
      this.#releases.set(objectKey, releasing)
      releasing.finally(() => {
        this.#releasing.delete(releasing)

        if (this.#releases.get(objectKey) === releasing) {
          this.#releases.delete(objectKey)
        }
      })
      return releasing
    }

    return null
  }

  // Delivers the events of hibernatable WebSockets through the input and output gates of the instance, activating it
  // first if it hibernated. Activations are chained, so the events of the object start in order.
  async #deliverWebSocketEvent (record, ws, type, args) {
    const activation = record.queue.then(() => {
      if (record.dropped) {
        return null
      }

      return this.#getInstance(record.className, record.id, record.name, true)
    })

    record.queue = activation.then(
      () => {},
      () => {}
    )

    let instance

    try {
      instance = await activation
    } catch (err) {
      this.#logger.warn({ err: ensureLoggableError(err), objectKey: record.objectKey }, 'Cannot activate a Durable Object to deliver a WebSocket event.')
      this.#dropHibernation(record)
      return
    }

    if (!instance) {
      return
    }

    if (record.dropped) {
      instance.unpin()
      return
    }

    const namespace = instance.record.className
    const start = process.hrtime.bigint()
    let timer

    try {
      const event = instance.webSocketEvent(type, ws, args)

      // The handler cannot be interrupted: the host stops waiting for it
      const timeout = record.eventTimeout
        ? new Promise((resolve, reject) => {
          timer = setTimeout(() => reject(new Error(`The WebSocket event handler did not complete in ${record.eventTimeout} milliseconds.`)), record.eventTimeout)
        })
        : null

      await (timeout ? Promise.race([event, timeout]) : event)
      this.#metrics.called(namespace, 'success', start)
    } catch (err) {
      this.#metrics.called(namespace, 'error', start)
      this.#logger.error({ err: ensureLoggableError(err), objectKey: record.objectKey }, 'A WebSocket event handler of a Durable Object failed.')
    } finally {
      clearTimeout(timer)
      instance.unpin()
    }
  }

  #isOwner (id) {
    const messaging = getMessaging()
    const workers = messaging.getWorkers(this.#application)

    // The list of workers is not available yet, or it does not include this thread yet. The lease still guarantees
    // that the object is never active in two threads.
    if (!workers.some(worker => worker.thread === threadId)) {
      return true
    }

    return messaging.getWorkerForAffinity(this.#application, id)?.thread === threadId
  }

  // When workers are added or removed, objects whose owner changed are drained: new calls are rejected, so callers
  // retry on the new owner, which acquires the lease once this thread has released it
  #rebalance () {
    for (const record of this.hibernated) {
      if (!this.#isOwner(record.id)) {
        this.#dropHibernation(record)
      }
    }

    for (const instance of this.#instances.values()) {
      if (instance.draining || instance.closing || this.#isOwner(instance.id.toString())) {
        continue
      }

      instance.draining = true

      if (instance.inflight === 0) {
        this.#evict(instance, 'rebalance')
        continue
      }

      setTimeout(() => this.#evict(instance, 'rebalance'), this.#config.leaseTtl).unref()
    }
  }

  async #renewLeases () {
    const now = Date.now()
    const instances = []
    const expiring = []

    this.#releaseDormant()
    this.#refreshDraining()

    // Hibernated objects keep their lease, so that their next WebSocket event activates them on this thread
    for (const instance of [...this.#instances.values(), ...this.hibernated]) {
      if (instance.token === null || instance.closing) {
        continue
      }

      ;(now > instance.leaseValidUntil ? expiring : instances).push(instance)
    }

    // The event loop was blocked, or the registry could not be reached, for too long: renew synchronously when the
    // registry is local, or stop before the lease might be acquired by someone else
    if (expiring.length > 0) {
      this.#renewSync(expiring)
    }

    const { leaseTtl } = this.#config

    if (instances.length === 0 || this.#renewing || now - this.#lastRenewal < leaseTtl / 3) {
      return
    }

    const renewedAt = Date.now()
    const updates = this.#registry.objectsIndex ? this.#indexUpdates(instances) : []
    // The lease each one has now: the answer is about that lease, and is dropped for one which has another when it
    // comes, e.g. after its token was raised
    const sent = []

    for (const instance of instances) {
      sent.push({ token: instance.token, leaseId: instance.leaseId ?? null })
    }

    let renewed
    let moved

    this.#renewing = true
    this.#lastRenewal = renewedAt

    try {
      // With the token of each lease: the renewal of an instance does not extend the lease of the next one
      ;({ renewed, moved } = await this.#registry.renewLeases(this.#owner, leaseTtl, instances.map(instance => instance.objectKey), this.#memberId, updates.map(({ update }) => update), sent.map(({ token }) => token), sent.map(({ leaseId }) => leaseId)))
    } catch (err) {
      // The instances stop writing on their own once the lease could have expired
      this.#logger.error({ err: ensureLoggableError(err) }, 'Cannot renew the leases of the Durable Objects.')
      return
    } finally {
      this.#renewing = false
    }

    // What the index of the objects has now
    for (const { instance, signature } of updates) {
      if (renewed.has(instance.objectKey)) {
        instance.indexed = signature
      }
    }

    for (let i = 0; i < instances.length; i++) {
      const { objectKey } = instances[i]
      const { token, leaseId } = sent[i]

      // The answer is about the lease which was sent, and is for who holds that lease now, see #leaseHolder(): the
      // object can have woken, or gone dormant, while the renewal was pending. Another lease is renewed by the next
      // renewal.
      const holder = this.#leaseHolder(objectKey, token, leaseId)

      if (holder === null) {
        // An instance which is being evicted, and whose lease the host is about to keep: a lease which was refused
        // is not kept, see #evict()
        const leaving = this.#instances.get(objectKey)

        if (!renewed.has(objectKey) && leaving?.closing && leaving.token === token && (leaving.leaseId ?? null) === leaseId) {
          leaving.leaseRefused = true
        }

        continue
      }

      if (renewed.has(objectKey)) {
        holder.leaseValidUntil = Math.max(holder.leaseValidUntil, renewedAt + leaseTtl - leaseTtl / 5)
      } else if (moved.has(objectKey)) {
        // The object moved to another member, and the move did not reach this thread (yet): the lease is still held, so
        // the activation holding it is stopped as the move would, rather than reset. The activation is resolved again,
        // by the token of the lease
        this.evictObject(objectKey, token, leaseId).catch(err => {
          this.#logger.error({ err: ensureLoggableError(err), objectKey }, 'Cannot stop a moved Durable Object.')
        })
      } else {
        holder.fail(ownershipLost(objectKey), 'lease_lost')
      }
    }
  }

  // Who holds a lease of this thread now, told by its token and its ID: the instance of the object, or the record
  // which keeps the lease while the object hibernates or is dormant. Null when nobody does: the object has another
  // lease, or none yet, as one which wakes from hibernation and asks for its lease again, whose WebSockets a refusal
  // of the lease of before must not close.
  #leaseHolder (objectKey, token, leaseId) {
    const instance = this.#instances.get(objectKey)

    if (instance) {
      return !instance.closing && instance.token === token && (instance.leaseId ?? null) === leaseId ? instance : null
    }

    const record = this.#hibernations.get(objectKey)
    return record?.hibernated === true && !record.dropped && record.token === token && (record.leaseId ?? null) === leaseId ? record : null
  }

  // What changed since the renewal before in the objects whose leases are renewed, for the index of the objects, see
  // indexUpdatesOf(): the sizes of the databases which changed are read for a bounded time, and the next renewal
  // starts from the first object this one left. Returns [{ instance, signature, update }].
  #indexUpdates (instances) {
    const { updates, next } = indexUpdatesOf(instances, {
      start: this.#indexCursor ?? 0,
      webSocketsOf: instance => instance.webSockets + (this.#hibernations.get(instance.objectKey)?.size ?? 0)
    })

    this.#indexCursor = next
    return updates
  }

  // Called by writes and by the output gate once the lease might have expired. Long synchronous work can delay the
  // renewal timer, so with the local registry the lease is renewed synchronously; renewing as the same owner fails if
  // another owner acquired the lease in the meantime. With Valkey, the instance is reset and the call fails.
  #renewLease (instance) {
    this.#renewSync([instance])

    // fail() returns the first failure, i.e. the one recorded when the renewal failed
    if (Date.now() > instance.leaseValidUntil) {
      throw instance.fail(ownershipLost(instance.objectKey), 'lease_lost')
    }
  }

  #renewSync (instances) {
    const { leaseTtl } = this.#config
    const renewedAt = Date.now()
    const owned = new Set()

    try {
      if (this.#registry.synchronous) {
        // By its token: the renewal of an instance does not extend the lease this owner has for the next one
        for (const instance of instances) {
          if (this.#registry.renewLease(instance.objectKey, this.#owner, leaseTtl, instance.token, instance.leaseId ?? null)) {
            owned.add(instance.objectKey)
          }
        }
      }
    } catch (err) {
      this.#logger.error({ err: ensureLoggableError(err) }, 'Cannot renew the leases of the Durable Objects.')
    }

    for (const instance of instances) {
      if (owned.has(instance.objectKey)) {
        instance.leaseValidUntil = Math.max(instance.leaseValidUntil, renewedAt + leaseTtl - leaseTtl / 5)
      } else if (!instance.closing) {
        instance.fail(ownershipLost(instance.objectKey), 'lease_lost')
      }
    }
  }

  // The registry changes the index only while the lease is held by this owner, with the token of the instance: a
  // delayed update of a former owner, i.e. one retried after its lease expired, cannot change the alarm of the new one
  async #updateAlarmIndex (instance, time) {
    const lease = { owner: this.#owner, token: instance.token }
    let updated

    if (time === null) {
      updated = await this.#registry.deleteAlarm(instance.objectKey, lease)
    } else {
      updated = await this.#registry.setAlarm(
        {
          objectKey: instance.objectKey,
          application: this.#application,
          namespace: instance.record.originalName,
          id: instance.id.toString(),
          ...lease
        },
        time
      )
    }

    if (updated === false) {
      throw ownershipLost(instance.objectKey)
    }
  }

  // Updates the alarm index for an instance, as part of the output gate of the event which changed the alarm (see
  // Instance): the event is acknowledged once the alarm is indexed, as once its writes are replicated, since an alarm
  // stored but not indexed never fires. The update is retried until the lease could have expired, so a short outage of
  // the registry loses nothing. If it still fails, the instance is reset and the event fails; the next activation
  // indexes the alarm.
  async #indexAlarm (instance, time) {
    let delay = 50

    while (true) {
      try {
        return await this.#updateAlarmIndex(instance, time)
      } catch (err) {
        // Retried while the lease is known to be held, and not once the instance stopped or lost it
        if (err.code === kOwnershipLost || this.#closing || instance.closing || Date.now() + delay > instance.leaseValidUntil) {
          throw err
        }

        this.#logger.warn({ err: ensureLoggableError(err), objectKey: instance.objectKey }, `Cannot update the alarm index of a Durable Object, retrying in ${delay} milliseconds.`)
        await sleep(delay)

        if (this.#closing || instance.closing) {
          throw err
        }

        delay = Math.min(delay * 2, 1000)
      }
    }
  }

  // Runs an operation on the registry, which might be synchronous or not, logging failures
  #background (fn, message, objectKey) {
    try {
      Promise.resolve(fn()).catch(err => this.#logger.error({ err: ensureLoggableError(err), objectKey }, message))
    } catch (err) {
      this.#logger.error({ err: ensureLoggableError(err), objectKey }, message)
    }
  }

  // The worker with the lowest index delivers the alarms of the application
  #isAlarmScheduler () {
    const workers = getMessaging().getWorkers(this.#application)

    if (workers.length === 0) {
      return (getWorkerId({ throwOnMissing: false }) ?? 0) === 0
    }

    return workers.reduce((min, worker) => (worker.worker < min.worker ? worker : min)).thread === threadId
  }

  #scheduleAlarms (delay) {
    clearTimeout(this.#alarmTimer)
    this.#alarmTimer = setTimeout(() => this.#deliverAlarms(), delay).unref()
  }

  // Delivers a claimed alarm to the owner of the object, without waiting for the handler. The class is found from the
  // namespace key of the object, which survives renames, rather than from the name stored with the alarm.
  #deliverAlarm ({ objectKey, namespace, id, time, retry }) {
    const keyId = objectKey.split('/')[1]

    if (this.#retired.has(keyId)) {
      this.#background(() => this.#registry.deleteAlarm(objectKey), 'Cannot delete the alarm of a deleted Durable Object.', objectKey)
      return
    }

    // Always by the namespace key: the name stored with the alarm can belong to another namespace in this deployment,
    // after a rename and a creation with the same name. A namespace this member does not host is delivered to the owner
    // of the object, see #unhosted.
    const className = this.#recordsByKeyId.get(keyId)?.className ?? namespace

    this.#router.alarm(this.#application, className, id, time, retry, false, keyId).catch(err => {
      this.#logger.error({ err: ensureLoggableError(err), objectKey }, 'Cannot deliver the alarm of a Durable Object.')
    })
  }

  async #deliverAlarms () {
    if (this.#closing) {
      return
    }

    let delay = alarmMaxPollInterval

    try {
      if (this.#isAlarmScheduler()) {
        // The claim prevents other deliveries while the handler runs. If the owner crashes, the alarm is delivered again.
        const claimTtl = Math.max(this.#config.leaseTtl * 3, 30000)

        for (const alarm of await this.#registry.claimDueAlarms(this.#application, claimTtl)) {
          this.#deliverAlarm(alarm)
        }

        const next = await this.#registry.nextAlarmTime(this.#application)

        if (next !== null) {
          delay = Math.min(Math.max(next - Date.now(), 0), alarmMaxPollInterval)
        }
      }
    } catch (err) {
      this.#logger.error({ err: ensureLoggableError(err) }, 'Cannot deliver the alarms of the Durable Objects.')
    }

    if (!this.#closing) {
      this.#scheduleAlarms(delay)
    }
  }
}
