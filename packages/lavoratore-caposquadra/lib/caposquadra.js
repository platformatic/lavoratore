import { ensureLoggableError } from '@platformatic/foundation'
import { kAlarmMessage, kMemberLoadsMessage, kMemberUtilizationMessage, kMoveObjectsMessage, kPlacementMessage, Rebalancer, ValkeyRegistry } from '@platformatic/lavoratore/durable'
import { setTimeout as sleep } from 'node:timers/promises'
import { isDeepStrictEqual } from 'node:util'

const liveStatuses = new Set(['starting', 'started'])
// Hibernated objects hold their lease, so they count as load too
const loadMetrics = new Set(['lavoratore_do_active_instances', 'lavoratore_do_hibernated_instances'])
// The application gathers the event loop utilization of its threads within this time: each has 2 seconds to answer
const utilizationTimeout = 5000
// It is gathered as often as the threads sample it
const utilizationInterval = 5000
// What was gathered is published for this long: three sampling intervals of the threads
const utilizationMaxAge = 15000
const alarmMaxPollInterval = 1000
const rejoinAttempts = 20
const rejoinDelay = 250

// The workers and the metrics are read through the management API, which queries every worker, so their values are
// shared by all the applications for a short time
const managementCacheTtl = 500

function cached (fn) {
  let entry = null

  return () => {
    if (entry && Date.now() - entry.at < managementCacheTtl) {
      return entry.value
    }

    const current = { at: Date.now(), value: fn() }

    // Failures are not cached
    current.value.catch(() => {
      current.at = 0
    })

    entry = current
    return current.value
  }
}

// Runs the coordinator members of the Lavoratore applications of the Watt instance, and their alarm schedulers.
// Every application keeps its own Valkey key prefix and strategy, so it has its own member, but the members of all the
// applications are refreshed from this thread, share one Valkey connection per URL, and report the active instances
// of all the workers of their application.
// What an application advertises with its record: the features only when it gives them
export function advertisementOf ({ namespaces = null, deployment = null, features = null }) {
  return { namespaces, deployment, ...(Array.isArray(features) ? { features } : {}) }
}

export class Caposquadra {
  #id
  #management
  #messaging
  #logger
  #applicationLabel
  #commandTimeout
  #connections
  #squads
  #getWorkers
  #getLoads
  #metricsUnavailable
  #closing

  constructor ({ id, management, messaging, logger, applicationLabel = 'applicationId', commandTimeout = 2000 }) {
    this.#id = id
    this.#management = management
    this.#messaging = messaging
    this.#logger = logger
    this.#applicationLabel = applicationLabel
    this.#commandTimeout = commandTimeout
    this.#connections = new Map()
    this.#squads = new Map()
    this.#getWorkers = cached(() => this.#management.getWorkers())
    this.#getLoads = cached(() => this.#readLoads())
    this.#metricsUnavailable = false
    this.#closing = false
  }

  get applications () {
    return Array.from(this.#squads.keys())
  }

  // Lavoratore applications join when their workers start. After a restart of this application, the ones which are
  // already running are asked for their options.
  async start () {
    let applications

    try {
      ;({ applications } = await this.#management.getApplications())
    } catch (err) {
      this.#logger.warn({ err: ensureLoggableError(err) }, 'Cannot list the applications of the Watt instance.')
      return
    }

    for (const { id, type, status } of applications) {
      if (type === 'lavoratore' && status === 'started') {
        this.#rejoin(id)
      }
    }
  }

  // Messaging might not know the workers of the application yet, so failures are retried for a few seconds
  async #rejoin (application) {
    for (let attempt = 1; !this.#closing; attempt++) {
      try {
        const options = await this.#messaging.send(application, kPlacementMessage, {})

        if (options.caposquadra === this.#id) {
          await this.join(options)
        }

        return
      } catch (err) {
        // The application has no Durable Objects placed across Watt instances
        if (String(err.code).endsWith('_HANDLER_NOT_FOUND')) {
          return
        }

        if (attempt === rejoinAttempts) {
          this.#logger.warn({ err: ensureLoggableError(err), application }, 'Cannot get the placement options of an application.')
          return
        }
      }

      await sleep(rejoinDelay)
    }
  }

  // Registers the member of an application, and resolves once its record is written. All the workers of the
  // application join with the same options, and join again when what they advertise (the namespaces they host, their
  // deployment) changes.
  //
  // features are those of the version of Lavoratore the application runs, which is not the one of this package: they
  // are written in its record as it gives them. An application which gives none predates them, see
  // ValkeyRegistry.setMemberNamespaces().
  async join ({ namespaces = null, deployment = null, features = null, ...options }) {
    const { application } = options
    const existing = this.#squads.get(application)
    const advertisement = advertisementOf({ namespaces, deployment, features })

    if (existing) {
      if (!isDeepStrictEqual(existing.options, options)) {
        throw new Error(`The workers of the application "${application}" have different placement options.`)
      }

      if (namespaces && !isDeepStrictEqual(existing.advertisement, advertisement)) {
        existing.advertisement = advertisement
        await existing.ready
        await this.#advertise(existing)
      }

      return existing.ready
    }

    const { redis, keyPrefix, strategy, memberId, address, ttl, rebalance = null, promoted = true } = options
    const registry = new ValkeyRegistry({ redis: this.#connect(redis), keyPrefix, application, strategy })
    // utilization is the event loop utilization of the busiest thread of the application, null when not known
    const squad = { options, advertisement, registry, load: 0, utilization: null, utilizationAt: 0, collecting: false, ready: null, heartbeatTimer: null, utilizationTimer: null, alarmTimer: null, rebalancer: null }

    // Whether the member is promoted is written with its record, see ValkeyRegistry.heartbeat()
    // What was last gathered, unless it is too old: then it is not known
    registry.member({ memberId, address, ttl, getLoad: () => squad.load, promoted, getUtilization: () => (Date.now() - squad.utilizationAt <= utilizationMaxAge ? squad.utilization : null) })
    this.#squads.set(application, squad)

    // The first record is written right away, with no load, so the Watt instance can receive objects as soon as the
    // application has started
    squad.ready = this.#refresh(squad, false)
    await squad.ready

    const interval = Math.max(Math.floor((ttl * 1000) / 3), 500)
    squad.heartbeatTimer = setInterval(() => this.#refresh(squad, true), interval).unref()
    // The utilization is gathered on a timer of its own, as often as the threads sample it, and a heartbeat publishes
    // what was last gathered. It is not gathered by the heartbeats: they must not wait for the threads, which can be
    // blocked, and with a long TTL they are further apart than what was gathered stays fresh.
    squad.utilizationTimer = setInterval(() => this.#collectUtilization(squad), utilizationInterval).unref()
    this.#collectUtilization(squad)
    this.#scheduleAlarms(squad, 0)

    // The objects of the application are rebalanced from here, instead of from its workers: the moves are asked to the
    // application, which asks the member holding the objects
    if (rebalance?.enabled) {
      squad.rebalancer = new Rebalancer({
        registry,
        logger: this.#logger,
        options: rebalance,
        requestMoves: move => this.#messaging.send(application, kMoveObjectsMessage, move),
        requestLoads: member => this.#messaging.send(application, kMemberLoadsMessage, member),
        isLeader: () => this.#squads.get(application) === squad
      })
      squad.rebalancer.start()
    }

    this.#logger.info({ application, memberId }, 'A Lavoratore application joined.')
  }

  async close () {
    this.#closing = true

    for (const squad of this.#squads.values()) {
      clearInterval(squad.heartbeatTimer)
      clearInterval(squad.utilizationTimer)
      clearTimeout(squad.alarmTimer)
      squad.rebalancer?.stop()
    }

    this.#squads.clear()

    // The records are not removed: they expire unless this application restarts in the meantime, so the Watt instance
    // keeps its objects
    for (const redis of this.#connections.values()) {
      try {
        await redis.quit()
      } catch {
        redis.disconnect()
      }
    }

    this.#connections.clear()
  }

  #connect (url) {
    let redis = this.#connections.get(url)

    if (!redis) {
      redis = ValkeyRegistry.connect(url, this.#commandTimeout, this.#logger)
      this.#connections.set(url, redis)
    }

    return redis
  }

  // The record is refreshed while at least one worker of the application is running. When they all stop, it expires
  // after the TTL.
  async #refresh (squad, withLoad) {
    const { application } = squad.options

    try {
      if (withLoad) {
        if (!(await this.#isRunning(application))) {
          return
        }

        squad.load = (await this.#getLoads()).get(application) ?? 0
      }

      await this.#advertise(squad)
      await squad.registry.heartbeat()
    } catch (err) {
      this.#logger.debug({ err: ensureLoggableError(err), application }, 'Cannot refresh the member record of an application.')
    }
  }

  // Gathers the utilization of an application for its next heartbeats, one request at a time
  #collectUtilization (squad) {
    if (squad.collecting) {
      return
    }

    squad.collecting = true

    this.#getUtilization(squad.options.application).then(utilization => {
      squad.utilization = utilization
      squad.utilizationAt = Date.now()
    }).finally(() => {
      squad.collecting = false
    })
  }

  // The event loop utilization of the busiest thread of the application, which one of its threads gathers from the
  // others, see DurableObjectHost.utilizationMember(): null when it is not known, or when the application does not
  // answer in time.
  async #getUtilization (application) {
    let timer
    const late = new Promise(resolve => {
      timer = setTimeout(() => resolve(null), utilizationTimeout)
      timer.unref()
    })

    try {
      const utilization = await Promise.race([this.#messaging.send(application, kMemberUtilizationMessage, {}), late])
      return typeof utilization === 'number' ? utilization : null
    } catch {
      // An application which runs a version of Lavoratore without it
      return null
    } finally {
      clearTimeout(timer)
    }
  }

  // What the application advertises is written before the heartbeat which makes the record live, see
  // ValkeyRegistry.setMemberNamespaces
  async #advertise (squad) {
    const { namespaces, ...advertisement } = squad.advertisement

    if (namespaces) {
      await squad.registry.setMemberNamespaces(squad.options.memberId, namespaces, advertisement)
    }
  }

  async #isRunning (application) {
    const workers = await this.#getWorkers()
    return Object.values(workers).some(worker => worker.application === application && liveStatuses.has(worker.status))
  }

  // Sums the active instances of the workers of each application
  async #readLoads () {
    const loads = new Map()

    if (this.#metricsUnavailable) {
      return loads
    }

    let metrics

    try {
      ;({ metrics } = await this.#management.getMetrics('json'))
    } catch (err) {
      this.#metricsUnavailable = true
      this.#logger.warn(
        { err: ensureLoggableError(err) },
        'Cannot read the metrics of the Watt instance, so the load of its Lavoratore applications is reported as zero. Enable the metrics of the Watt instance.'
      )
      return loads
    }

    for (const metric of metrics ?? []) {
      if (!loadMetrics.has(metric.name)) {
        continue
      }

      for (const { value, labels } of metric.values) {
        const application = labels?.[this.#applicationLabel]
        loads.set(application, (loads.get(application) ?? 0) + value)
      }
    }

    return loads
  }

  #scheduleAlarms (squad, delay) {
    clearTimeout(squad.alarmTimer)
    squad.alarmTimer = setTimeout(() => this.#deliverAlarms(squad), delay).unref()
  }

  // Claims the due alarms of the application and sends each one to the worker owning the object, which delivers it to
  // the Watt instance owning the object. The claim prevents other deliveries while the handler runs: if the owner
  // crashes, the alarm is delivered again once the claim expires.
  async #deliverAlarms (squad) {
    const { application, leaseTtl } = squad.options
    let delay = alarmMaxPollInterval

    try {
      if (await this.#isRunning(application)) {
        const claimTtl = Math.max(leaseTtl * 3, 30000)

        for (const alarm of await squad.registry.claimDueAlarms(application, claimTtl)) {
          this.#messaging.send(application, kAlarmMessage, alarm, { affinity: alarm.id }).catch(err => {
            this.#logger.error({ err: ensureLoggableError(err), objectKey: alarm.objectKey }, 'Cannot deliver the alarm of a Durable Object.')
          })
        }

        const next = await squad.registry.nextAlarmTime()

        if (next !== null) {
          delay = Math.min(Math.max(next - Date.now(), 0), alarmMaxPollInterval)
        }
      }
    } catch (err) {
      this.#logger.error({ err: ensureLoggableError(err), application }, 'Cannot deliver the alarms of the Durable Objects.')
    }

    if (!this.#closing && this.#squads.get(application) === squad) {
      this.#scheduleAlarms(squad, delay)
    }
  }
}
