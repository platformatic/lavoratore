import { ensureLoggableError } from '@platformatic/foundation'
import { getMessaging, getWorkerId } from '@platformatic/globals'
import { newMessagePortRpcSession, RpcTarget } from 'capnweb'
import { rmSync } from 'node:fs'
import { hostname } from 'node:os'
import { join } from 'node:path'
import { setTimeout as sleep } from 'node:timers/promises'
import { threadId } from 'node:worker_threads'
import { PortAdapter } from '../port.js'
import { notOwner, ownershipLost } from './errors.js'
import { isValidId, objectKey } from './ids.js'
import { Instance, instanceStorage } from './instance.js'
import { DurableObjectId } from './namespace.js'
import { LocalRegistry } from './registry.js'
import { kDurableObjectMessage } from './router.js'

const kFetchWrapped = Symbol.for('plt.lavoratore.durableObjects.fetchWrapped')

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
    try {
      instanceStorage.getStore()?.flush()
    } catch (err) {
      return Promise.reject(err)
    }

    return originalFetch.apply(this, args)
  }
}

// Applies the migrations which were not applied yet. All the threads of the application run this at startup: the first
// one applies them while holding the registry lock, the others find them applied.
export function applyMigrations (registry, config, logger) {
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
  #registry
  #owner
  #key
  #instances
  #closing
  #renewTimer
  #alarmTimer
  #unsubscribeWorkers

  constructor ({ config, module, env, exports, logger, metrics, router }) {
    this.#config = config
    this.#application = config.application
    this.#module = module
    this.#env = env
    this.#exports = exports
    this.#logger = logger
    this.#metrics = metrics
    this.#router = router
    this.#key = config.getApplicationKey(config.application)
    this.#instances = new Map()
    this.#closing = false

    // Unique for each thread, even when the same worker is restarted
    this.#owner = `${hostname()}#${getWorkerId({ throwOnMissing: false }) ?? 0}#${process.pid}#${threadId}`
  }

  get instances () {
    return this.#instances.values()
  }

  start () {
    for (const { className } of this.#config.classes.values()) {
      if (typeof this.#module[className] !== 'function') {
        throw new Error(`The Durable Object class "${className}" is not exported by the Worker.`)
      }
    }

    this.#registry = new LocalRegistry(join(this.#config.storagePath, 'registry.db'))
    applyMigrations(this.#registry, this.#config, this.#logger)

    wrapFetch()

    const messaging = getMessaging()
    messaging.handle(kDurableObjectMessage, ({ port }) => this.accept(port))
    this.#unsubscribeWorkers = messaging.onWorkersChange(() => this.#rebalance())

    const renewInterval = Math.max(Math.floor(this.#config.leaseTtl / 3), 10)
    this.#renewTimer = setInterval(() => this.#renewLeases(), renewInterval).unref()

    this.#scheduleAlarms(0)
  }

  accept (port) {
    if (this.#closing) {
      port.close()
      return
    }

    port.unref()
    newMessagePortRpcSession(new PortAdapter(port), new HostGateway(this))
  }

  async invoke (className, id, name, method, args) {
    const instance = await this.#getInstance(className, id, name)
    const namespace = instance.record.className
    const start = process.hrtime.bigint()

    try {
      const result = await instance.call(method, args)
      this.#metrics.called(namespace, 'success', start)
      return result
    } catch (err) {
      this.#metrics.called(namespace, 'error', start)
      throw err
    }
  }

  // Runs an alarm delivered by a scheduler. Retries are tracked in the alarm index rather than in memory, so that
  // they survive restarts.
  async alarm (className, id, scheduledTime, retryCount) {
    const instance = await this.#getInstance(className, id)

    // A previous delivery whose claim expired is still running
    if (instance.alarmRunning) {
      return
    }

    await instance.ready
    const current = instance.peekAlarm()

    // The alarm was deleted or moved after being indexed
    if (current !== scheduledTime) {
      this.#updateAlarmIndex(instance, current)
      return
    }

    this.#metrics.alarmLag(Date.now() - scheduledTime)

    try {
      await instance.runAlarm(retryCount)
    } catch (err) {
      if (retryCount < alarmMaxRetries && !instance.closing) {
        const delay = alarmRetryBase * 2 ** retryCount
        this.#logger.warn({ err: ensureLoggableError(err), objectKey: instance.objectKey, retryCount }, `The alarm of a Durable Object failed, retrying in ${delay} milliseconds.`)
        this.#registry.retryAlarm(instance.objectKey, Date.now() + delay, retryCount + 1)
        return
      }

      this.#logger.error({ err: ensureLoggableError(err), objectKey: instance.objectKey }, 'The alarm of a Durable Object failed too many times, giving up.')
    }

    // Clear the alarm, unless the handler set a new one
    await instance.clearAlarm(scheduledTime)
  }

  async close () {
    this.#closing = true
    clearInterval(this.#renewTimer)
    clearTimeout(this.#alarmTimer)
    this.#unsubscribeWorkers?.()

    const instances = Array.from(this.#instances.values())

    // Let in-flight events complete, up to the lease duration
    const timeout = sleep(this.#config.leaseTtl, null, { ref: false })
    await Promise.race([Promise.all(instances.map(instance => instance.idle())), timeout])
    await Promise.all(instances.map(instance => this.#evict(instance, 'shutdown')))

    // Accepted sessions are kept open until the thread exits: until then, late calls are rejected as not started, so
    // callers retry them on the new owner instead of seeing a broken session
    this.#registry?.close()
  }

  async #getInstance (className, id, name) {
    if (this.#closing) {
      throw notOwner(`${this.#application}/${id}`)
    }

    const record = this.#config.aliases.get(className)

    if (!record) {
      throw new TypeError(`The application "${this.#application}" has no Durable Object class named "${className}".`)
    }

    if (!isValidId(this.#key, id)) {
      throw new TypeError('Invalid Durable Object ID.')
    }

    const key = objectKey(this.#application, record.keyId, id)

    if (!this.#isOwner(id)) {
      throw notOwner(key)
    }

    let instance = this.#instances.get(key)

    // Wait for an instance which is being evicted, then start a new one
    while (instance?.closing) {
      await instance.closed
      instance = this.#instances.get(key)
    }

    if (instance?.draining) {
      throw notOwner(key)
    }

    return instance ?? this.#activate(record, id, name, key)
  }

  #activate (record, id, name, key) {
    const instance = new Instance({
      record,
      objectKey: key,
      id: new DurableObjectId(id, name),
      Class: this.#module[record.className],
      env: this.#env,
      exports: this.#exports,
      idleTimeout: this.#config.idleTimeout,
      logger: this.#logger,
      onIdle: instance => this.#evict(instance, instance.draining ? 'rebalance' : 'idle'),
      onReset: (instance, reason, err) => {
        if (!err.notStarted) {
          this.#logger.warn({ err: ensureLoggableError(err), objectKey: instance.objectKey }, 'Resetting a Durable Object.')
        }

        this.#evict(instance, reason)
      },
      onAlarmChange: (instance, time) => this.#updateAlarmIndex(instance, time),
      renewLease: instance => this.#renewLease(instance)
    })

    this.#instances.set(key, instance)
    instance.ready = this.#startInstance(instance, id)

    // Errors are reported to the callers waiting for the activation
    instance.ready.catch(() => {})
    return instance
  }

  async #startInstance (instance, id) {
    const { record, objectKey: key } = instance

    try {
      const token = await this.#acquireLease(instance)
      const path = join(this.#config.storagePath, this.#application, record.keyId, id.slice(0, 2), `${id}.sqlite`)

      await instance.start(path, token)

      // Rebuild the alarm index entry if it was lost
      const alarm = instance.peekAlarm()

      if (alarm !== null && !this.#registry.getAlarm(key)) {
        this.#updateAlarmIndex(instance, alarm)
      }

      this.#metrics.activated(record.className)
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

    while (true) {
      const acquiredAt = Date.now()
      const lease = this.#registry.acquireLease(instance.objectKey, this.#owner, leaseTtl)

      if (lease.token !== undefined) {
        instance.token = lease.token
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

  #evict (instance, reason) {
    return instance.close(() => {
      if (instance.token !== null) {
        try {
          this.#registry.releaseLease(instance.objectKey, this.#owner)
        } catch (err) {
          this.#logger.error({ err: ensureLoggableError(err), objectKey: instance.objectKey }, 'Cannot release the lease of a Durable Object.')
        }
      }

      if (this.#instances.get(instance.objectKey) === instance) {
        this.#instances.delete(instance.objectKey)
      }

      if (instance.token !== null) {
        this.#metrics.evicted(instance.record.className, reason)
      }
    })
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

  #renewLeases () {
    const instances = Array.from(this.#instances.values()).filter(instance => instance.token !== null && !instance.closing)

    if (instances.length === 0) {
      return
    }

    const { leaseTtl } = this.#config
    const renewedAt = Date.now()
    let owned

    try {
      owned = this.#registry.renewLeases(this.#owner, leaseTtl)
    } catch (err) {
      // The instances stop writing on their own once the lease could have expired
      this.#logger.error({ err: ensureLoggableError(err) }, 'Cannot renew the leases of the Durable Objects.')
      return
    }

    for (const instance of instances) {
      if (owned.has(instance.objectKey)) {
        instance.leaseValidUntil = renewedAt + leaseTtl - leaseTtl / 5
      } else {
        instance.fail(ownershipLost(instance.objectKey), 'lease_lost')
      }
    }
  }

  // Long synchronous work can delay the renewal timer, so writes close to the deadline renew the lease synchronously.
  // Renewing as the same owner fails if another owner acquired the lease in the meantime.
  #renewLease (instance) {
    const { leaseTtl } = this.#config
    const renewedAt = Date.now()
    const lease = this.#registry.acquireLease(instance.objectKey, this.#owner, leaseTtl)

    if (lease.token !== instance.token) {
      throw instance.fail(ownershipLost(instance.objectKey), 'lease_lost')
    }

    instance.leaseValidUntil = renewedAt + leaseTtl - leaseTtl / 5
  }

  #updateAlarmIndex (instance, time) {
    if (time === null) {
      this.#registry.deleteAlarm(instance.objectKey)
    } else {
      this.#registry.setAlarm(
        {
          objectKey: instance.objectKey,
          application: this.#application,
          namespace: instance.record.originalName,
          id: instance.id.toString()
        },
        time
      )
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

  #deliverAlarms () {
    if (this.#closing) {
      return
    }

    let delay = alarmMaxPollInterval

    try {
      if (this.#isAlarmScheduler()) {
        // The claim prevents other deliveries while the handler runs. If the owner crashes, the alarm is delivered again.
        const claimTtl = Math.max(this.#config.leaseTtl * 3, 30000)

        for (const alarm of this.#registry.claimDueAlarms(this.#application, claimTtl)) {
          this.#router.alarm(this.#application, alarm.namespace, alarm.id, alarm.time, alarm.retry).catch(err => {
            this.#logger.error({ err: ensureLoggableError(err), objectKey: alarm.objectKey }, 'Cannot deliver the alarm of a Durable Object.')
          })
        }

        const next = this.#registry.nextAlarmTime(this.#application)

        if (next !== null) {
          delay = Math.min(Math.max(next - Date.now(), 0), alarmMaxPollInterval)
        }
      }
    } catch (err) {
      this.#logger.error({ err: ensureLoggableError(err) }, 'Cannot deliver the alarms of the Durable Objects.')
    }

    this.#scheduleAlarms(delay)
  }
}
