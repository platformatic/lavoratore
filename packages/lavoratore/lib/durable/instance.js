import { randomUUID } from 'node:crypto'
import { ensureLoggableError } from '@platformatic/foundation'
import { defaultLimits } from './config.js'
import { aborted, kOwnershipLost, overloaded } from './errors.js'
import { instanceStorage, outputGate } from './gate.js'
import { noopMetrics } from './metrics.js'
import { kClose, kOnClosed, setWebSocketHooks } from '../shims/websocket.js'
import { DurableObjectId, kSetName } from './namespace.js'
import { ObjectStorage } from './storage.js'

export { instanceStorage }

// As on Cloudflare, the WebSockets of an object are closed with 1012 (service restart) when it is reset or evicted
const resetCode = 1012
const resetReason = 'Durable Object reset'
const blockConcurrencyTimeout = 30000

// WebSockets accepted by an object belong to it, and the messages it sends wait for its output gate
setWebSocketHooks({
  accepted: ws => instanceStorage.getStore()?.trackWebSocket(ws),
  outputGate
})

const notSupported = feature => () => {
  throw new Error(`${feature} is not supported by Durable Objects in Lavoratore yet.`)
}

const reservedMethods = new Set(['constructor', 'alarm', 'webSocketMessage', 'webSocketClose', 'webSocketError'])

// With replicated storage, the WAL is checkpointed once it is larger than this and everything in it was replicated
const checkpointThreshold = 4 * 1024 * 1024

// Holds new events while storage operations, blockConcurrencyWhile callbacks or explicit transactions are pending
class InputGate {
  #locks = 0
  #waiters = []

  get locked () {
    return this.#locks > 0
  }

  lock () {
    this.#locks++
  }

  unlock () {
    if (--this.#locks === 0) {
      this.wake()
    }
  }

  // A reset also wakes waiters, even if an operation still holds a lock.
  wake () {
    const waiters = this.#waiters
    this.#waiters = []

    for (const resolve of waiters) {
      resolve()
    }
  }

  // Resolves when the gate opens. Callers must check "locked" again and start their work synchronously, since other
  // waiters are resumed at the same time.
  wait () {
    return new Promise(resolve => this.#waiters.push(resolve))
  }
}

function createStorageApi (storage, instance) {
  return {
    get sql () {
      return storage.sql
    },
    get kv () {
      return storage.kv
    },
    get: keys => storage.get(keys),
    put: (key, value) => storage.put(key, value),
    delete: keys => storage.delete(keys),
    deleteAll: () => storage.deleteAll(),
    list: options => storage.list(options),
    getAlarm: () => storage.getAlarm(),
    setAlarm: time => storage.setAlarm(time),
    deleteAlarm: () => storage.deleteAlarm(),
    transaction: closure => storage.transaction(closure),
    transactionSync: fn => storage.transactionSync(fn),
    sync: () => storage.sync().then(() => instance.durable()),
    getCurrentBookmark: notSupported('Point in time recovery'),
    getBookmarkForTime: notSupported('Point in time recovery'),
    onNextSessionRestoreBookmark: notSupported('Point in time recovery')
  }
}

// The ctx argument of Durable Object constructors
class DurableObjectState {
  #instance

  constructor (instance, id, storage, exports) {
    this.#instance = instance
    this.id = id
    this.storage = storage
    this.exports = exports
    this.props = {}
  }

  blockConcurrencyWhile (fn) {
    return this.#instance.blockConcurrencyWhile(fn)
  }

  waitUntil (promise) {
    this.#instance.waitUntil(promise)
  }

  abort (reason) {
    throw this.#instance.abort(reason)
  }

  // The WebSocket Hibernation API: the record is kept by the host, see HibernationRecord
  acceptWebSocket (ws, tags) {
    this.#instance.hibernation(true).accept(ws, tags)
  }

  getWebSockets (tag) {
    return this.#instance.hibernation(false)?.getWebSockets(tag) ?? []
  }

  getTags (ws) {
    const record = this.#instance.hibernation(false)

    if (!record) {
      throw new TypeError('getTags() can only be called on a WebSocket accepted with ctx.acceptWebSocket().')
    }

    return record.getTags(ws)
  }

  setWebSocketAutoResponse (pair) {
    this.#instance.hibernation(true).setAutoResponse(pair)
  }

  getWebSocketAutoResponse () {
    return this.#instance.hibernation(false)?.autoResponse ?? null
  }

  getWebSocketAutoResponseTimestamp (ws) {
    return this.#instance.hibernation(false)?.getAutoResponseTimestamp(ws) ?? null
  }

  setHibernatableWebSocketEventTimeout (timeout) {
    this.#instance.hibernation(true).setEventTimeout(timeout)
  }

  getHibernatableWebSocketEventTimeout () {
    return this.#instance.hibernation(false)?.eventTimeout ?? null
  }
}

// The load of an object is averaged over a minute, from samples of at least a second, see Instance.sampleLoad()
export const kLoadWindow = 60000
export const kLoadMinSample = 1000

// The load after a sample: cpuMicros microseconds of CPU time used over elapsed milliseconds, i.e. a rate in cores,
// weighted by the share of the window the sample covers
// The size of the database of an open storage, null when it is not available
export function databaseSizeOf (storage, closed = false) {
  try {
    return storage && !storage.failure && !closed ? storage.databaseSize : null
  } catch {
    return null
  }
}

export function averageLoad (load, cpuMicros, elapsed) {
  const rate = cpuMicros / 1000 / elapsed
  return load + (rate - load) * (1 - Math.exp(-elapsed / kLoadWindow))
}

export class Instance {
  #record
  #objectKey
  #id
  #Class
  #env
  #exports
  #idleTimeout
  #logger
  #onIdle
  #onReset
  #onAlarmChange
  #renewLease
  #replicate
  #commits
  #replicated
  #replicating
  #indexing
  #gate
  #blocks = new Set()
  #waiting
  #limits
  #metrics
  #storage
  #object
  #inflight
  #idleWaiters
  #waitUntil
  #idleTimer
  // The events the host found this instance for which did not complete, see pin()
  #pins = 0
  // Whether the activation completed, see markStarted()
  #started = false
  #failure
  #closed
  #sockets

  // Set by the host
  ready = null
  token = null
  // The token of the lease before, when the registry told that this host released it and nobody had it since
  resumes = null
  // The ID of the lease of the instance, which the registry gives when it is acquired, and the one of the lease this
  // host kept for the object while it hibernated, if it did: the lease is then the same one, and so is its token
  leaseId = null
  keptLease = null
  // That lease, as { token, leaseId, leaseValidUntil }, for the activation which goes on under it without asking the
  // registry: see DurableObjectsHost
  kept = null
  // The renewal of its lease was refused while the instance was closing: the host does not keep that lease
  leaseRefused = false
  // The name of this activation for the replication application: its syncs and its release carry it, and those of
  // another activation of the object, which can have the same token after the registry lost data, touch nothing
  activation = randomUUID()
  leaseValidUntil = 0
  // When the last event started, for the rebalancer, which moves the least recently used objects first
  lastUsed = Date.now()
  // The CPU time of the events since the load was last sampled, in microseconds, and the load, see sampleLoad()
  #cpuMicros = 0
  #load = 0
  #loadSampledAt = Date.now()
  draining = false
  // Why the instance is draining, i.e. the reason of its eviction
  drainReason = 'rebalance'
  // Replicates the last writes and releases the lease, once the instance is closed
  releasing = null
  // Stops the instance after its object was moved to another member, see DurableObjectHost
  evicting = null
  alarmRunning = false

  // replicate uploads the writes committed so far, or is null with local storage. With { checkpoint: true }, it
  // resolves to a checkpoint token for the storage, or null.
  constructor ({
    record,
    objectKey,
    id,
    Class,
    env,
    exports,
    idleTimeout,
    logger,
    onIdle,
    onReset,
    onAlarmChange,
    renewLease,
    replicate = null,
    hibernation = () => null,
    limits = defaultLimits,
    metrics = noopMetrics
  }) {
    this.#record = record
    this.#objectKey = objectKey
    this.#id = id
    this.#Class = Class
    this.#env = env
    this.#exports = exports
    this.#idleTimeout = idleTimeout
    this.#logger = logger
    this.#onIdle = onIdle
    this.#onReset = onReset
    this.#onAlarmChange = onAlarmChange
    this.#renewLease = renewLease
    this.#replicate = replicate
    this.hibernation = create => hibernation(this, create)
    this.#commits = 0
    this.#replicated = 0
    this.#replicating = null
    this.#indexing = null
    this.#gate = new InputGate()
    this.#waiting = new Set()
    this.#limits = limits
    this.#metrics = metrics
    this.#inflight = 0
    this.#idleWaiters = []
    this.#waitUntil = new Set()
    this.#idleTimer = null
    this.#failure = null
    this.#closed = null
    this.#sockets = new Set()
  }

  get objectKey () {
    return this.#objectKey
  }

  get id () {
    return this.#id
  }

  // A call by name reaching an instance activated without one, by an alarm or by an ID, gives it the name: ctx.id is
  // the same object the instance was constructed with, so the object sees it too
  adoptName (name) {
    if (name === undefined || this.#id.name !== undefined) {
      return
    }

    this.#id[kSetName](name)
    this.#storage?.rememberName(name)
  }

  get record () {
    return this.#record
  }

  get closing () {
    return this.#closed !== null
  }

  get closed () {
    return this.#closed
  }

  // Whether the instance was reset, see fail()
  get failed () {
    return this.#failure !== null
  }

  // Whether the activation completed: the database is open
  get started () {
    return this.#started
  }

  get inflight () {
    return this.#inflight
  }

  // Open WebSockets accepted with ws.accept()
  get webSockets () {
    return this.#sockets.size
  }

  get databaseSize () {
    return this.knownDatabaseSize ?? 0
  }

  // The size of the database, or null when it cannot be told: the database is not open yet, i.e. the object is being
  // activated, is closed, or failed. Whoever needs the size, i.e. to reserve the restore of the object on another
  // member, must not take it for an empty database.
  get knownDatabaseSize () {
    return databaseSizeOf(this.#storage, this.#closed)
  }

  // The same as of the last commit of the object, which costs a query of its database only after a commit, see
  // ObjectStorage.committedDatabaseSize
  get committedDatabaseSize () {
    try {
      return this.#storage && !this.#storage.failure && !this.#closed ? this.#storage.committedDatabaseSize : null
    } catch {
      return null
    }
  }

  // Whether reading it queries the database, and the size last read, which never does: for whoever bounds the queries
  // it makes, see indexUpdatesOf()
  get databaseSizeStale () {
    try {
      return this.#storage && !this.#storage.failure && !this.#closed ? this.#storage.databaseSizeStale : false
    } catch {
      return false
    }
  }

  get lastCommittedDatabaseSize () {
    return this.#storage && !this.#closed ? this.#storage.lastDatabaseSize : null
  }

  // Opens the storage and runs the constructor. The input gate is closed until the constructor and any
  // blockConcurrencyWhile callback it started have completed. uri, when set, is the one to open the database with: that
  // of the paged VFS, for a database restored page by page.
  // fresh: the token is the one of a lease which was just acquired, see ObjectStorage
  async start (path, token, uri = null, synchronous = 'FULL', fresh = false) {
    this.token = token
    this.#storage = new ObjectStorage({
      path,
      uri,
      token,
      fresh,
      objectKey: this.#objectKey,
      sql: this.#record.sql,
      replicated: this.#replicate !== null,
      synchronous,
      limits: this.#limits,
      hooks: {
        lock: () => this.#gate.lock(),
        unlock: () => this.#gate.unlock(),
        checkWritable: () => {
          if (Date.now() > this.leaseValidUntil) {
            this.#renewLease(this)
          }
        },
        onFatal: err => this.fail(err),
        onCommit: () => {
          this.#commits++
        },
        onAlarmChange: time => this.#indexAlarm(time),
        hasAlarmHandler: () => typeof this.#object?.alarm === 'function'
      }
    })

    // As in workerd, the name an object was first addressed with stays with it: an activation without it, by an alarm
    // or by an ID, reads it from the storage, so that ctx.id.name is the same on every activation
    if (this.#id.name === undefined) {
      const name = this.#storage.readName()

      if (name !== null) {
        this.#id = new DurableObjectId(this.#id.toString(), name)
      }
    } else {
      this.#storage.rememberName(this.#id.name)
    }

    const ctx = new DurableObjectState(this, this.#id, createStorageApi(this.#storage, this), this.#exports)

    this.#gate.lock()

    try {
      instanceStorage.run(this, () => {
        this.#object = new this.#Class(ctx, this.#env)
      })
    } finally {
      this.#gate.unlock()
    }

    while (!this.failed && this.#gate.locked) {
      await this.#gate.wait()
    }

    this.#checkFailure()
    this.#storage.flush()
    await this.#waitReplicated()
  }

  get replicated () {
    return this.#replicate !== null
  }

  // Resolves when the writes committed so far are durable: committed locally, replicated with replicated storage, and
  // with the alarm they changed indexed
  async durable () {
    this.flush()
    await this.#waitDurable()
  }

  // Runs an event (an RPC call, a fetch or an alarm) through the input and output gates. measure is false for internal
  // events, whose CPU time is not reported.
  async dispatch (fn, measure = true) {
    this.#inflight++
    this.lastUsed = Date.now()
    this.#stopIdleTimer()

    try {
      const waiting = this.#enqueue()

      try {
        await this.ready

        while (!this.failed && this.#gate.locked) {
          await this.#gate.wait()
        }
      } finally {
        this.#waiting.delete(waiting)
      }

      this.#checkFailure()

      let result
      let error = null

      // The event starts in the same tick in which the gate was found open
      try {
        result = await this.#run(fn, measure)
      } catch (err) {
        error = err
      }

      // Output gate: results are released only after the writes of the event are durable, and while the lease is
      // still held, so an owner which lost its lease while the event ran never acknowledges it. A storage failure takes
      // precedence over the result, since the writes the result depends on are lost.
      try {
        this.#checkFailure()
        this.#storage.flush()
        await this.#waitDurable()

        if (Date.now() > this.leaseValidUntil) {
          this.#renewLease(this)
        }
      } catch (err) {
        error = err
      }

      if (error) {
        throw error
      }

      return result
    } finally {
      this.#inflight--
      this.#checkIdle()
    }
  }

  // CPU time per event cannot be limited, since a worker thread cannot be preempted, so it is only reported.
  //
  // Only the synchronous part of the handler is measured: from its invocation to its first await (or to its return).
  // The input gate does not serialize events: it holds them only while storage operations or blockConcurrencyWhile
  // callbacks are pending, so between two awaits of an event other events of the same instance, of other instances
  // and of the rest of the application run on the thread. Measuring the thread CPU time from the start to the end of an
  // event would charge all of them to it, and attributing every later turn to its event would need async hooks on all
  // promises of the thread, which is too expensive. SQL queries and the operations of the key-value API run
  // synchronously, so the first turn contains them up to the first await; work done after an await (for example after
  // awaiting storage.get() or fetch()) is not counted, so the histogram is a lower bound. Long synchronous runs, the
  // outliers which block the thread and that Cloudflare would stop, are measured in full.
  //
  // process.threadCpuUsage() reads the CPU time of the calling thread (getrusage(RUSAGE_THREAD) or the equivalent),
  // which in a worker thread is the worker's own, while process.cpuUsage() would include all the threads of the
  // process. It costs a system call per reading, two per event.
  #run (fn, measure) {
    if (!measure) {
      return instanceStorage.run(this, fn)
    }

    const start = process.threadCpuUsage()

    try {
      return instanceStorage.run(this, fn)
    } finally {
      const { user, system } = process.threadCpuUsage(start)
      this.#cpuMicros += user + system
      this.#metrics.eventCpu(this.#record.className, (user + system) / 1e6)
    }
  }

  // The load of the object: the CPU time of its events per unit of time, in cores, i.e. 1 is a thread kept busy by this
  // object alone. It is what the rebalancer evens out with the "load" policy, and it has the limits of the CPU time
  // measured for each event, see #run(): the work done after the first await of an event is not counted, so the load is
  // a lower bound, which ranks the objects of an application against each other well enough.
  //
  // The load is an exponential moving average over kLoadWindow, so that a burst does not make an object look busy for
  // long, nor a pause make a busy one look idle. It is sampled when it is read, by the heartbeat of the member and by
  // the rebalancer: the weight of a sample grows with the time it covers, so the readings need not be regular, and
  // readings closer than kLoadMinSample apart return the last value, since they would be mostly noise.
  sampleLoad (now = Date.now()) {
    const elapsed = now - this.#loadSampledAt

    if (elapsed < kLoadMinSample) {
      return this.#load
    }

    this.#load = averageLoad(this.#load, this.#cpuMicros, elapsed)
    this.#cpuMicros = 0
    this.#loadSampledAt = now

    return this.#load
  }

  // Starts the average of the load from the one the object had on the member it moved from. An object which moves
  // would otherwise start from nothing: its new member would look idle for a minute, and be sent more load, round
  // after round, for objects it already has.
  seedLoad (load) {
    if (typeof load === 'number' && load > this.#load) {
      this.#load = load
    }
  }

  // Events wait for the activation and for the input gate. New events are rejected once too many are waiting, or once
  // the oldest one has waited too long.
  #enqueue () {
    const { maxQueuedEvents, maxQueueTime } = this.#limits

    if (maxQueuedEvents !== null && this.#waiting.size >= maxQueuedEvents) {
      this.#metrics.overloaded(this.#record.className, 'queued_events')
      throw overloaded('Too many requests queued.')
    }

    // Sets keep the insertion order, so the first entry is the oldest
    const oldest = this.#waiting.values().next().value

    if (maxQueueTime !== null && oldest && Date.now() - oldest.since > maxQueueTime) {
      this.#metrics.overloaded(this.#record.className, 'queue_time')
      throw overloaded('Requests queued for too long.')
    }

    const waiting = { since: Date.now() }
    this.#waiting.add(waiting)
    return waiting
  }

  call (method, args) {
    return this.dispatch(() => {
      const object = this.#object

      if (method === 'fetch') {
        if (typeof object.fetch !== 'function') {
          throw new Error('The Durable Object does not implement the "fetch" handler.')
        }

        return object.fetch(...args)
      }

      if (typeof method !== 'string' || reservedMethods.has(method) || method in Object.prototype || typeof object[method] !== 'function') {
        throw new TypeError(`The Durable Object does not have a method named "${String(method)}".`)
      }

      return object[method](...args)
    })
  }

  // Delivers an event of a WebSocket accepted with ctx.acceptWebSocket() to webSocketMessage, webSocketClose or
  // webSocketError
  webSocketEvent (type, ws, args) {
    return this.dispatch(() => {
      const method = type === 'message' ? 'webSocketMessage' : type === 'close' ? 'webSocketClose' : 'webSocketError'
      const handler = this.#object[method]

      if (typeof handler !== 'function') {
        // Closes and errors are optional, as on Cloudflare
        if (type === 'message') {
          throw new Error('The Durable Object does not implement the "webSocketMessage" handler.')
        }

        return
      }

      return handler.call(this.#object, ws, ...args)
    })
  }

  async runAlarm (retryCount) {
    this.alarmRunning = true

    try {
      await this.dispatch(() => {
        if (typeof this.#object.alarm !== 'function') {
          throw new Error('The Durable Object does not implement the "alarm" handler.')
        }

        return this.#object.alarm({ retryCount, isRetry: retryCount > 0 })
      })
    } finally {
      this.alarmRunning = false
      this.#checkIdle()
    }
  }

  // Used by the host to clear an alarm which has been delivered
  clearAlarm (scheduledTime) {
    return this.dispatch(() => {
      if (this.#storage.peekAlarm() === scheduledTime) {
        return this.#storage.deleteAlarm()
      }
    }, false)
  }

  peekAlarm () {
    return this.#storage.peekAlarm()
  }

  blockConcurrencyWhile (fn) {
    const block = this.#runBlock(fn)

    // Constructors commonly discard the promise. The reset still fails activation and queued events.
    block.catch(() => {})
    return block
  }

  async #runBlock (fn) {
    this.#checkFailure()
    const { promise: interrupted, reject } = Promise.withResolvers()
    this.#blocks.add(reject)
    this.#stopIdleTimer()
    this.#gate.lock()

    const timer = setTimeout(() => {
      reject(new Error('A call to blockConcurrencyWhile() in a Durable Object waited for too long.'))
    }, blockConcurrencyTimeout)

    try {
      const result = await Promise.race([instanceStorage.run(this, async () => fn()), interrupted])
      this.#checkFailure()
      return result
    } catch (err) {
      // A callback can reject with any value, but resetting the instance requires an Error.
      throw this.fail(err instanceof Error ? err : new Error('A callback passed to blockConcurrencyWhile() failed.', { cause: err }))
    } finally {
      clearTimeout(timer)
      this.#blocks.delete(reject)
      this.#gate.unlock()
      this.#checkIdle()
    }
  }

  waitUntil (promise) {
    const tracked = Promise.resolve(promise)
      .catch(err => {
        this.#logger.error({ err: ensureLoggableError(err) }, 'A promise passed to waitUntil in a Durable Object failed.')
      })
      .finally(() => {
        this.#waitUntil.delete(tracked)
        this.#checkIdle()
      })

    this.#waitUntil.add(tracked)
    this.#stopIdleTimer()
  }

  abort (reason) {
    return this.fail(aborted(reason), 'abort')
  }

  // Resets the instance: pending writes are discarded and all events, current and future, fail with the error
  fail (err, reason) {
    if (!this.#failure) {
      this.#failure = err
      this.#storage?.abort(err)

      for (const reject of this.#blocks) {
        reject(err)
      }

      this.#gate.wake()
      this.#onReset(this, reason ?? (err.code === kOwnershipLost ? 'lease_lost' : 'error'), err)
    }

    return this.#failure
  }

  flush () {
    this.#checkFailure()
    this.#storage?.flush()
  }

  // Used by the calls and the WebSocket messages which leave the object: commits the pending writes, and returns a
  // promise when they must also wait for replication, or for the alarm index
  outputGate () {
    this.flush()

    if ((this.#replicate !== null && this.#replicated < this.#commits) || this.#indexing !== null) {
      return this.#waitDurable()
    }

    return null
  }

  // An open WebSocket keeps the instance active, as an event in progress does
  trackWebSocket (ws) {
    if (this.#closed) {
      ws[kClose](resetCode, resetReason, true)
      return
    }

    this.#sockets.add(ws)
    this.#stopIdleTimer()

    ws[kOnClosed](() => {
      this.#sockets.delete(ws)
      this.#checkIdle()
    })
  }

  // Resolves when no events or blockConcurrencyWhile callbacks are in progress
  idle () {
    if (this.#inflight === 0 && this.#blocks.size === 0) {
      return Promise.resolve()
    }

    return new Promise(resolve => this.#idleWaiters.push(resolve))
  }

  // Closes the storage. onClosed releases the lease, and is invoked only once. The storage is closed once `turn`
  // resolves, when given: the instance is closing from now, and serves nothing, all the same.
  close (onClosed, turn = null) {
    if (this.#closed) {
      return this.#closed
    }

    // The size of the database when the object leaves memory, for the index of the objects: it cannot be told once
    // the storage is closed
    this.closedDatabaseSize = this.knownDatabaseSize

    this.#stopIdleTimer()

    for (const ws of this.#sockets) {
      ws[kClose](resetCode, resetReason, true)
    }

    this.#sockets.clear()

    this.#closed = (async () => {
      try {
        // Wait for the activation to settle, so that the storage is not opened after being closed
        await this.ready?.catch(() => {})
        await turn?.()
        this.#storage?.close()
      } catch (err) {
        this.#logger.error({ err: ensureLoggableError(err), objectKey: this.#objectKey }, 'Cannot close the Durable Object storage.')
      } finally {
        onClosed()
      }
    })()

    return this.#closed
  }

  #checkFailure () {
    if (this.#failure) {
      throw this.#failure
    }
  }

  // Waits until the commits made so far are replicated. At most one replication is in progress: commits made meanwhile
  // wait for the next one, which covers all of them.
  async #waitReplicated () {
    if (this.#replicate === null) {
      return
    }

    const target = this.#commits

    while (this.#replicated < target) {
      this.#checkFailure()

      if (this.#replicating === null) {
        const upTo = this.#commits

        // The WAL is checkpointed after a replication which covered it all, so the replication asks for a token when
        // the WAL is large enough
        const checkpoint = this.#storage.walSize > checkpointThreshold

        this.#replicating = this.#replicate(this, { checkpoint })
          .then(
            token => {
              this.#replicated = Math.max(this.#replicated, upTo)

              // Commits made meanwhile are in the WAL but not in the replica: the checkpoint waits for a later
              // replication. The checkpoint runs synchronously, so no other replication can start before it.
              if (token && this.#replicated === this.#commits) {
                this.#checkpoint(token)
              }
            },
            err => {
              // The writes might not be in the replica: the instance is reset, and nothing it did is acknowledged
              throw this.fail(err)
            }
          )
          .finally(() => {
            this.#replicating = null
          })
      }

      await this.#replicating
    }
  }

  async #waitDurable () {
    await this.#waitReplicated()
    await this.#waitIndexed()
  }

  // Updates the alarm index after a commit which changed the alarm. The event which changed it waits for the update
  // like for replication: an alarm stored but not indexed never fires. Updates are chained, so the index ends with the
  // last change. If the update fails, after the retries of the host, the instance is reset: nothing it did is
  // acknowledged, and the next activation indexes the alarm.
  #indexAlarm (time) {
    const indexing = (this.#indexing ?? Promise.resolve())
      .catch(() => {})
      .then(() => this.#onAlarmChange(this, time))
      .then(
        () => {
          if (this.#indexing === indexing) {
            this.#indexing = null
          }
        },
        err => {
          throw this.fail(err)
        }
      )

    // The waiters observe the failure
    indexing.catch(() => {})
    this.#indexing = indexing
  }

  async #waitIndexed () {
    while (this.#indexing !== null) {
      await this.#indexing
    }
  }

  #checkpoint (token) {
    try {
      if (!this.#storage.checkpoint(token)) {
        this.#logger.debug({ objectKey: this.#objectKey }, 'The checkpoint of a Durable Object database was not recorded, the next replication may upload a snapshot.')
      }
    } catch (err) {
      this.#logger.debug({ err: ensureLoggableError(err), objectKey: this.#objectKey }, 'Cannot checkpoint a Durable Object database.')
    }
  }

  #stopIdleTimer () {
    clearTimeout(this.#idleTimer)
    this.#idleTimer = null
  }

  // Whether the instance is idle, i.e. is waiting for its idle timeout: it is activated, no event runs or waits, the
  // host is not about to give it one, no blockConcurrencyWhile callback or promise given to ctx.waitUntil() is pending,
  // no alarm runs, and no WebSocket accepted without hibernation is open. It can be evicted early to make room.
  get evictable () {
    return this.#idleTimer !== null && this.#pins === 0 && this.#started && !this.#closed && !this.draining
  }

  // The host found this instance for an event, which it is about to give it: from the lookup to the end of the event
  // the instance is not idle, whatever it awaits in between, i.e. its activation. Every pin() has its unpin().
  pin () {
    this.#pins++
    this.#stopIdleTimer()
  }

  // The event is over, or there was none to run, i.e. an alarm which was moved since: the instance can be idle again
  unpin () {
    this.#pins--

    if (this.#pins === 0) {
      this.#checkIdle()
    }
  }

  // The activation completed, with the constructor of the class and what it blocked the events on: before that the
  // instance is never idle, even when a promise its constructor gave to ctx.waitUntil() settles
  markStarted () {
    this.#started = true
  }

  // Starts the idle timeout of an instance which was activated with no event to run, i.e. prepared by a move: the
  // timeout otherwise starts when an event completes, and an instance which receives none would never be evicted
  startIdleTimeout () {
    this.#checkIdle()
  }

  #checkIdle () {
    if (this.#inflight > 0 || this.#blocks.size > 0) {
      return
    }

    const waiters = this.#idleWaiters
    this.#idleWaiters = []

    for (const resolve of waiters) {
      resolve()
    }

    if (this.#waitUntil.size > 0 || this.alarmRunning || this.#closed || this.#pins > 0 || !this.#started) {
      return
    }

    // Drained instances are evicted even with open WebSockets, which are closed
    if (this.draining) {
      this.#onIdle(this)
      return
    }

    if (this.#sockets.size > 0) {
      return
    }

    this.#stopIdleTimer()
    this.#idleTimer = setTimeout(() => this.#onIdle(this), this.#idleTimeout).unref()
  }
}
