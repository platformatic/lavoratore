import { ensureLoggableError } from '@platformatic/foundation'
import { getMessaging } from '@platformatic/globals'
import { newMessagePortRpcSession } from 'capnweb'
import { setTimeout as sleep } from 'node:timers/promises'
import { MessageChannel, threadId } from 'node:worker_threads'
import { PortAdapter } from '../port.js'
import { isRetryable, kMisrouted } from './errors.js'
import { relayResult } from './websocket.js'

export const kDurableObjectMessage = 'plt:lavoratore:do'

// The ID of an object key, "<application>/<namespace key>/<id>"
function idOf (objectKey) {
  return objectKey.slice(objectKey.lastIndexOf('/') + 1)
}

// The cause is not attached: errors are serialized across Cap'n Web sessions, and its properties might not be
// serializable
function connectionError (application, cause) {
  const error = new Error(`Cannot connect to the Durable Objects of the application "${application}": ${cause?.message}`)

  // The application does not host Durable Objects, retrying will not help
  error.notStarted = !String(cause?.code).endsWith('_HANDLER_NOT_FOUND')
  return error
}

// Routes calls to the thread owning each object. It keeps one Cap'n Web session per owner thread, whose main object is
// the gateway of the host in that thread, so all the objects of a thread share the session.
export class DurableObjectRouter {
  #application
  #logger
  #metrics
  #retryTimeout
  #host
  #sessions
  #ports

  constructor ({ application, logger, metrics, retryTimeout }) {
    this.#application = application
    this.#logger = logger
    this.#metrics = metrics
    this.#retryTimeout = retryTimeout
    this.#host = null
    this.#sessions = new Map()
    this.#ports = new Set()
  }

  setHost (host) {
    this.#host = host
  }

  // Forwarded calls come from another member, see ClusterNode
  // keyId, when given, is the namespace of the object, which takes precedence over the class name
  invoke (application, className, id, name, method, args, forwarded = false, keyId = null) {
    return this.#call(application, id, forwarded, gateway => {
      if (keyId) {
        return forwarded
          ? gateway.forwardedInvokeNamespace(keyId, className, id, name, method, ...args)
          : gateway.invokeNamespace(keyId, className, id, name, method, ...args)
      }

      return forwarded ? gateway.forwardedInvoke(className, id, name, method, ...args) : gateway.invoke(className, id, name, method, ...args)
    })
  }

  alarm (application, className, id, scheduledTime, retryCount, forwarded = false, keyId = null) {
    return this.#call(application, id, forwarded, gateway => {
      if (keyId) {
        return forwarded
          ? gateway.forwardedAlarmNamespace(keyId, className, id, scheduledTime, retryCount)
          : gateway.alarmNamespace(keyId, className, id, scheduledTime, retryCount)
      }

      return forwarded ? gateway.forwardedAlarm(className, id, scheduledTime, retryCount) : gateway.alarm(className, id, scheduledTime, retryCount)
    })
  }

  // The steps of a move, delivered to the thread owning the object in this member (see DurableObjectHost.moveObject())
  evict (application, objectKey, token, lease = null) {
    return this.#call(application, idOf(objectKey), false, gateway => gateway.evict(objectKey, token, lease))
  }

  prepare (application, objectKey, reservation = null, load = null) {
    return this.#call(application, idOf(objectKey), false, gateway => gateway.prepare(objectKey, reservation, load))
  }

  // The restores this member is asked for, counted by its replication application, which any thread reaches
  reserveRestore (application, objectKey, bytes, wait, waiter, attempt) {
    return this.#call(application, 'reserve-restore', false, gateway => gateway.reserveRestore(objectKey, bytes, wait, waiter, attempt))
  }

  renewReservation (application, id) {
    return this.#call(application, 'reserve-restore', false, gateway => gateway.renewReservation(id))
  }

  cancelReservation (application, id) {
    return this.#call(application, 'reserve-restore', false, gateway => gateway.cancelReservation(id))
  }

  // A call to this member as a follower: any thread serves it, since the store of a follower is the one of the Watt
  // instance, in its replication application
  follower (application, method, request) {
    return this.#call(application, 'follower', false, gateway => gateway.follower(method, request))
  }

  // The work in flight in the threads of this member, counted by any of them (see DurableObjectHost.pendingMember())
  pending (application) {
    return this.#call(application, 'pending', false, gateway => gateway.pending())
  }

  // Moves objects of a namespace away from this member, chosen by any of its threads (see DurableObjectHost.moveObjects())
  moveObjects (application, keyId, count, to, owner, evacuation, load, maxLoad, inactive, relief, active) {
    return this.#call(application, 'move-objects', false, gateway => gateway.moveObjects(keyId, count, to, owner, evacuation, load, maxLoad, inactive, relief, active))
  }

  // The load of the objects of this member by namespace, summed by any of its threads (see DurableObjectHost.loadsMember())
  loads (application) {
    return this.#call(application, 'loads', false, gateway => gateway.loads())
  }

  // What this member reaches, checked by any of its threads (see DurableObjectHost.diagnoseMember())
  diagnose (application) {
    return this.#call(application, 'diagnose', false, gateway => gateway.diagnose())
  }

  close () {
    for (const port of this.#ports) {
      port.close()
    }

    this.#ports.clear()
    this.#sessions.clear()
  }

  // Calls which provably never reached the object (the thread is not the owner anymore, the owner is changing or the
  // session could not be established) are retried, with backoff, until the retry timeout. Forwarded calls which reached
  // the wrong member are returned immediately to the member which forwarded them, so that it updates its placement.
  async #call (application, id, forwarded, fn) {
    const deadline = Date.now() + this.#retryTimeout
    let delay = 10

    while (true) {
      try {
        const gateway = await this.#connect(application, id)
        const result = await fn(gateway)
        this.#metrics.routed('local')
        return relayResult(result)
      } catch (err) {
        if (!isRetryable(err) || (forwarded && err.code === kMisrouted) || Date.now() >= deadline) {
          this.#metrics.routed('unavailable')
          throw err
        }

        this.#metrics.routed('not_owner_retry')
      }

      await sleep(delay * (0.5 + Math.random()))
      delay = Math.min(delay * 2, 250)
    }
  }

  #connect (application, id) {
    const worker = getMessaging().getWorkerForAffinity(application, id)

    // Messaging might not have received the list of workers yet
    if (!worker) {
      if (application === this.#application && this.#host) {
        return this.#loopback()
      }

      throw connectionError(application, new Error(`No workers available for the application "${application}".`))
    }

    if (worker.thread === threadId) {
      return this.#loopback()
    }

    const existing = this.#sessions.get(worker.thread)

    if (existing && !existing.broken) {
      return existing.ready
    }

    const { port1, port2 } = new MessageChannel()
    const session = { broken: false, ready: null }
    const gateway = this.#createSession(port1, session, worker.thread)

    // The affinity key selects the same worker as getWorkerForAffinity above
    session.ready = getMessaging()
      .send(application, kDurableObjectMessage, { port: port2 }, { affinity: id, transferList: [port2] })
      .then(
        () => gateway,
        err => {
          this.#logger.debug({ err: ensureLoggableError(err) }, `Cannot connect to the Durable Objects of "${application}".`)
          session.broken = true
          this.#sessions.delete(worker.thread)
          port1.close()
          throw connectionError(application, err)
        }
      )

    this.#sessions.set(worker.thread, session)
    return session.ready
  }

  // Objects owned by this thread are reached through an in-memory channel, so that arguments and results are
  // serialized exactly as for other threads
  #loopback () {
    const existing = this.#sessions.get(threadId)

    if (existing && !existing.broken) {
      return existing.ready
    }

    const { port1, port2 } = new MessageChannel()
    const session = { broken: false, ready: null }
    const gateway = this.#createSession(port1, session, threadId)

    this.#host.accept(port2)
    session.ready = Promise.resolve(gateway)
    this.#sessions.set(threadId, session)
    return session.ready
  }

  #createSession (port, session, thread) {
    port.unref()
    this.#ports.add(port)
    port.once('close', () => this.#ports.delete(port))

    const gateway = newMessagePortRpcSession(new PortAdapter(port))

    gateway.onRpcBroken(() => {
      session.broken = true

      if (this.#sessions.get(thread) === session) {
        this.#sessions.delete(thread)
      }
    })

    return gateway
  }
}
