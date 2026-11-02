import { ensureLoggableError } from '@platformatic/foundation'
import { getMessaging } from '@platformatic/globals'
import { newMessagePortRpcSession } from 'capnweb'
import { setTimeout as sleep } from 'node:timers/promises'
import { MessageChannel, threadId } from 'node:worker_threads'
import { PortAdapter } from '../port.js'
import { isRetryable } from './errors.js'

export const kDurableObjectMessage = 'plt:lavoratore:do'

function connectionError (application, cause) {
  const error = new Error(`Cannot connect to the Durable Objects of the application "${application}".`, { cause })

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

  invoke (application, className, id, name, method, args) {
    return this.#call(application, id, gateway => gateway.invoke(className, id, name, method, ...args))
  }

  alarm (application, className, id, scheduledTime, retryCount) {
    return this.#call(application, id, gateway => gateway.alarm(className, id, scheduledTime, retryCount))
  }

  close () {
    for (const port of this.#ports) {
      port.close()
    }

    this.#ports.clear()
    this.#sessions.clear()
  }

  // Calls which provably never reached the object (the thread is not the owner anymore, the owner is changing or the
  // session could not be established) are retried, with backoff, until the retry timeout
  async #call (application, id, fn) {
    const deadline = Date.now() + this.#retryTimeout
    let delay = 10

    while (true) {
      try {
        const gateway = await this.#connect(application, id)
        const result = await fn(gateway)
        this.#metrics.routed('local')
        return result
      } catch (err) {
        if (!isRetryable(err) || Date.now() >= deadline) {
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
