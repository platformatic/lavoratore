import { ensureLoggableError } from '@platformatic/foundation'
import { TTLCache } from '@platformatic/coordinator'
import { newWebSocketRpcSession, RpcTarget } from 'capnweb'
import { createHmac, timingSafeEqual } from 'node:crypto'
import { createServer } from 'node:http'
import { once } from 'node:events'
import { WebSocket, WebSocketServer } from 'ws'
import { kMisrouted, kUnavailable, notOwner, unavailable } from './errors.js'
import { relayResult } from './websocket.js'

const kMemberHeader = 'x-lavoratore-member'

// Tokens are valid for one minute, which bounds replays and tolerates some clock skew between members
const tokenValidity = 60000
const keepAliveInterval = 5000

// Errors are serialized across Cap'n Web sessions, so they only carry the message of their cause, whose properties
// might not be serializable
function connectionError (member, cause) {
  const error = new Error(`Cannot connect to the member "${member.memberId}" at ${member.address}: ${cause?.message}`)
  error.notStarted = true
  return error
}

// The main object of the sessions accepted from other members. Calls are forwarded to the owner thread of the object in
// this member, marked as forwarded, so that a member which disagrees about the placement rejects them rather than
// forwarding them again.
class MemberGateway extends RpcTarget {
  #node
  #session

  constructor (node, session) {
    super()
    this.#node = node
    this.#session = session
  }

  invoke (className, id, name, method, ...args) {
    return this.#node.handle(this.#session, router => router.invoke(this.#node.application, className, id, name, method, args, true))
  }

  alarm (className, id, scheduledTime, retryCount) {
    return this.#node.handle(this.#session, router => router.alarm(this.#node.application, className, id, scheduledTime, retryCount, true))
  }

  // The same, with the namespace key of the object: members of different deployments can know a class by different
  // names, or have different classes with the same name, i.e. after a class was deleted and created again
  invokeNamespace (keyId, className, id, name, method, ...args) {
    return this.#node.handle(this.#session, router => router.invoke(this.#node.application, className, id, name, method, args, true, keyId))
  }

  alarmNamespace (keyId, className, id, scheduledTime, retryCount) {
    return this.#node.handle(this.#session, router => router.alarm(this.#node.application, className, id, scheduledTime, retryCount, true, keyId))
  }

  // The steps of a move run by another member, see DurableObjectHost.moveObject(): this member stops the object it
  // owned, or activates the object it now owns
  evict (objectKey, token, lease = null) {
    return this.#node.handle(this.#session, router => router.evict(this.#node.application, objectKey, token, lease))
  }

  prepare (objectKey, reservation, load) {
    return this.#node.handle(this.#session, router => router.prepare(this.#node.application, objectKey, reservation, load))
  }

  // The restores this member is asked for by the moves of objects to it, see DurableObjectHost.reserveRestore()
  reserveRestore (objectKey, bytes, wait, waiter, attempt) {
    return this.#node.handle(this.#session, router => router.reserveRestore(this.#node.application, objectKey, bytes, wait, waiter, attempt))
  }

  renewReservation (id) {
    return this.#node.handle(this.#session, router => router.renewReservation(this.#node.application, id))
  }

  cancelReservation (id) {
    return this.#node.handle(this.#session, router => router.cancelReservation(this.#node.application, id))
  }

  // A call of an owner to this member as its follower, or of a member which takes over an object it followed: see
  // FollowerStore, in @platformatic/lavoratore-replication
  follower (method, request) {
    return this.#node.handle(this.#session, router => router.follower(this.#node.application, method, request))
  }

  // The leases held and the evictions, uploads and moves in flight in the threads of this member, for its drain
  pending () {
    return this.#node.handle(this.#session, router => router.pending(this.#node.application))
  }

  // Asks this member to move objects of a namespace to another member, for the rebalancer, which holds the claim as owner
  moveObjects (keyId, count, to, owner, evacuation, load, maxLoad, inactive, relief, active) {
    return this.#node.handle(this.#session, router => router.moveObjects(this.#node.application, keyId, count, to, owner, evacuation, load, maxLoad, inactive, relief, active))
  }

  // The load of the objects of this member by namespace, for the rebalancer with the "load" policy
  loads () {
    return this.#node.handle(this.#session, router => router.loads(this.#node.application))
  }

  // Answered by the thread which accepted the session: whoever asks reached this member
  ping () {
    return this.#node.memberId
  }

  // What this member reaches: Valkey, the replica and the other members, see DurableObjectHost.diagnoseMember()
  diagnose () {
    return this.#node.handle(this.#session, router => router.diagnose(this.#node.application))
  }
}

// The namespace key of an object key, "<application>/<namespace key>/<id>"
function keyIdOf (objectKey) {
  const parts = objectKey.split('/')
  return parts[parts.length - 2]
}

// How long a member has to answer a diagnostic call, once it is connected: a member which accepts connections and
// answers nothing must not hold whoever diagnoses the cluster
export const kPingTimeout = 5000
export const kDiagnoseTimeout = 20000

// Rejects when the promise does not settle in time
export function withDeadline (promise, timeout, message) {
  let timer

  const late = new Promise((resolve, reject) => {
    timer = setTimeout(() => reject(new Error(message)), timeout)
    timer.unref()
  })

  return Promise.race([promise, late]).finally(() => clearTimeout(timer))
}

// Members running a version of Lavoratore without the methods above
function isMissingMethod (err, method) {
  return err instanceof TypeError && err.message.includes(`'${method}' is not a function`)
}

// Places objects across the members (Watt instances) of the application, using a ValkeyRegistry, and connects the
// members with Cap'n Web sessions over WebSocket. Every thread of the application runs one, and listens on the same
// port with SO_REUSEPORT. The record of the member is refreshed by lavoratore-caposquadra when join is given, and by
// every thread otherwise.
export class ClusterNode {
  #application
  #placement
  #registry
  #router
  #logger
  #metrics
  #key
  #getLoad
  #getUtilization
  #getAdvertisement
  #join
  #cache
  #server
  #wss
  #member
  #heartbeatTimer
  #sessions
  #accepted
  #inflight
  #idleWaiters
  #closing

  // getAdvertisement() returns what the member advertises with its record, { namespaces, deployment }, see
  // ValkeyRegistry.setMemberNamespaces()
  constructor ({ application, placement, registry, router, logger, metrics, key, getLoad, getUtilization = null, getAdvertisement = null, join }) {
    this.#application = application
    this.#placement = placement
    this.#registry = registry
    this.#router = router
    this.#logger = logger
    this.#metrics = metrics
    this.#key = key
    this.#getLoad = getLoad
    this.#getUtilization = getUtilization
    this.#getAdvertisement = getAdvertisement
    this.#join = join
    this.#cache = new TTLCache({ ttl: 5000 })
    this.#sessions = new Map()
    this.#accepted = new Set()
    this.#inflight = 0
    this.#idleWaiters = []
    this.#closing = false
  }

  get application () {
    return this.#application
  }

  get memberId () {
    return this.#placement.memberId
  }

  async start () {
    const { host, port } = this.#placement.listen

    this.#wss = new WebSocketServer({ noServer: true })
    this.#server = createServer((_, res) => {
      res.writeHead(426, { connection: 'close' })
      res.end()
    })

    this.#server.on('upgrade', (req, socket, head) => {
      if (this.#closing || !this.#verify(req)) {
        socket.end('HTTP/1.1 401 Unauthorized\r\nConnection: close\r\n\r\n')
        return
      }

      this.#wss.handleUpgrade(req, socket, head, ws => this.#accept(ws))
    })

    // All the threads of the application listen on the same port, and the kernel balances the connections
    this.#server.listen({ host, port, reusePort: true })
    await once(this.#server, 'listening')

    if (this.#join) {
      try {
        await this.#join()
      } catch (err) {
        this.#server.close()
        throw new Error(`Cannot register this Watt instance with the application "${this.#placement.caposquadra}": ${err.message}`, { cause: err })
      }

      return
    }

    const { memberId, address, ttl, promoted } = this.#placement
    this.#member = this.#registry.member({ memberId, address, ttl, getLoad: this.#getLoad, promoted, getUtilization: this.#getUtilization })

    await this.#heartbeat()
    const interval = Math.max(Math.floor((this.#placement.ttl * 1000) / 3), 500)
    this.#heartbeatTimer = setInterval(() => this.#heartbeat(), interval).unref()
  }

  // Returns the member owning the object, as { memberId, address }, or null when it is not available
  async resolve (objectKey, fresh = false) {
    if (!fresh) {
      const cached = this.#cache.get(objectKey)

      if (cached) {
        return cached
      }
    }

    let owner

    try {
      owner = await this.#registry.resolve(objectKey, this.#placement.orphanPolicy !== 'wait')
    } catch (err) {
      throw unavailable(`Cannot resolve the owner of the Durable Object "${objectKey}": ${err.message}`, true)
    }

    if (!owner) {
      this.#cache.delete(objectKey)
      return null
    }

    if (owner.reassigned && this.#placement.orphanPolicy === 'restore') {
      this.#logger.info(
        { objectKey, previous: owner.previous, member: owner.memberId },
        'A Durable Object was reassigned because its member is not alive. Its new member restores it from the replica.'
      )
    } else if (owner.reassigned) {
      this.#logger.warn(
        { objectKey, previous: owner.previous, member: owner.memberId },
        'A Durable Object was reassigned because its member is not alive. Its data stored on the previous member is not available.'
      )
    }

    this.#cache.set(objectKey, owner)
    return owner
  }

  isSelf (owner) {
    return owner?.memberId === this.#placement.memberId
  }

  invalidate (objectKey) {
    this.#cache.delete(objectKey)
  }

  // Removes this member from the placement of an object, so that the next resolution places it again
  async release (objectKey) {
    this.#cache.delete(objectKey)
    await this.#registry.releaseDestination(objectKey, this.memberId)
  }

  // Asks a member to stop an object it owned (the activation holding the lease with the token), after the object was
  // moved away from it, or to activate an object which was moved to it. Members running a version of Lavoratore without
  // moves cannot do either.
  evict (member, objectKey, token, lease = null) {
    return this.#send(member, 'evict', gateway => gateway.evict(objectKey, token, lease))
  }

  prepare (member, objectKey, reservation = null, load = null) {
    return this.#send(member, 'prepare', gateway => gateway.prepare(objectKey, reservation, load))
  }

  // Reserves, on a member, the restore of an object which is about to move to it, and keeps or gives up what the
  // reservation left there
  //
  // A member which runs a version of Lavoratore without the reservations has nothing to reserve: it answers as one
  // without a limit, with unsupported. Any other failure is thrown: whether the member has room is not known.
  async reserveRestore (member, objectKey, bytes, wait, waiter, attempt) {
    const gateway = await this.#connect(member)
    this.#inflight++

    try {
      return await gateway.reserveRestore(objectKey, bytes, wait, waiter, attempt)
    } catch (err) {
      if (isMissingMethod(err, 'reserveRestore')) {
        return { reservation: null, unsupported: true }
      }

      throw err
    } finally {
      this.#done()
    }
  }

  renewReservation (member, id) {
    return this.#send(member, 'renewReservation', gateway => gateway.renewReservation(id))
  }

  cancelReservation (member, id) {
    return this.#send(member, 'cancelReservation', gateway => gateway.cancelReservation(id))
  }

  pending (member) {
    return this.#send(member, 'pending', gateway => gateway.pending())
  }

  // Asks a member which follows the objects of this one, see MemberGateway.follower()
  follower (member, method, request) {
    return this.#send(member, 'follower', gateway => gateway.follower(method, request))
  }

  // Asks a member to move objects of a namespace to another member, for the rebalancer, which holds the claim as owner
  moveObjects (member, keyId, count, to, owner, evacuation, load, maxLoad, inactive, relief, active) {
    return this.#send(member, 'moveObjects', gateway => gateway.moveObjects(keyId, count, to, owner, evacuation, load, maxLoad, inactive, relief, active))
  }

  // Asks a member for the load of its objects by namespace
  loads (member) {
    return this.#send(member, 'loads', gateway => gateway.loads())
  }

  // Reaches a member, and throws when it cannot. A member of a version of Lavoratore without the method was reached
  // too: it answered that it does not have it.
  async ping (member, timeout = kPingTimeout) {
    const gateway = await this.#connect(member)

    try {
      await withDeadline(gateway.ping(), timeout, `The member "${member.memberId}" did not answer in ${timeout} milliseconds`)
    } catch (err) {
      if (!isMissingMethod(err, 'ping')) {
        throw err
      }
    }
  }

  // Asks a member what it reaches, see DurableObjectHost.diagnoseMember(): null when it runs a version of Lavoratore
  // which cannot tell
  async diagnose (member, timeout = kDiagnoseTimeout) {
    const gateway = await this.#connect(member)

    try {
      return await withDeadline(gateway.diagnose(), timeout, `The member "${member.memberId}" did not answer in ${timeout} milliseconds`)
    } catch (err) {
      if (isMissingMethod(err, 'diagnose')) {
        return null
      }

      throw err
    }
  }

  async #send (member, method, fn) {
    const gateway = await this.#connect(member)
    this.#inflight++

    try {
      return await fn(gateway)
    } catch (err) {
      if (isMissingMethod(err, method)) {
        throw unavailable(`The member "${member.memberId}" runs a version of Lavoratore without moves of Durable Objects: upgrade it.`, true)
      }

      throw err
    } finally {
      this.#done()
    }
  }

  invoke (owner, objectKey, className, id, name, method, args) {
    return this.#forward(owner, objectKey, gateway =>
      this.#withNamespace(owner, objectKey, 'invokeNamespace', () => gateway.invokeNamespace(keyIdOf(objectKey), className, id, name, method, ...args))
    )
  }

  alarm (owner, objectKey, className, id, scheduledTime, retryCount) {
    return this.#forward(owner, objectKey, gateway =>
      this.#withNamespace(owner, objectKey, 'alarmNamespace', () => gateway.alarmNamespace(keyIdOf(objectKey), className, id, scheduledTime, retryCount))
    )
  }

  // A member running a Lavoratore without namespace forwarding resolves the class by name, and no name proves which
  // namespace it reaches there: renames can move a name to another namespace, and classes can be created again. Its
  // calls are refused until it is upgraded, rather than run on the wrong data.
  async #withNamespace (owner, objectKey, method, call) {
    try {
      return await call()
    } catch (err) {
      if (!isMissingMethod(err, method)) {
        throw err
      }

      throw unavailable(
        `The member "${owner.memberId}" runs a version of Lavoratore without namespace forwarding, which cannot receive the calls to the Durable Object "${objectKey}": upgrade it.`,
        true
      )
    }
  }

  // Runs a call received from another member
  async handle (session, fn) {
    if (this.#closing || session.closing) {
      throw notOwner(`${this.#application} (member ${this.memberId})`)
    }

    session.inflight++
    this.#inflight++

    try {
      return await fn(this.#router)
    } finally {
      session.inflight--
      this.#done()

      if (session.closing && session.inflight === 0) {
        session.ws.close(1012, 'Restarting')
      }
    }
  }

  // Resolves when no calls are being forwarded to or received from other members
  idle () {
    if (this.#inflight === 0) {
      return Promise.resolve()
    }

    return new Promise(resolve => this.#idleWaiters.push(resolve))
  }

  // Stops accepting calls from other members. Calls in flight complete, see close().
  stop () {
    this.#closing = true
    clearInterval(this.#heartbeatTimer)

    // Other threads keep listening on the same port
    this.#server?.close()

    // Sessions accepted from other members are closed once their calls complete, so that the other members reconnect
    // to another thread
    for (const session of this.#accepted) {
      session.closing = true

      if (session.inflight === 0) {
        session.ws.close(1012, 'Restarting')
      }
    }

    // The member record is not removed: it expires unless another thread refreshes it, so a restarted member keeps
    // its objects
  }

  close () {
    for (const session of this.#sessions.values()) {
      session.close()
    }

    this.#sessions.clear()
  }

  // Refreshes the record of the member now, i.e. when the namespaces it hosts change
  refresh () {
    return this.#member ? this.#heartbeat() : Promise.resolve()
  }

  async #heartbeat () {
    try {
      // The namespaces come first, so that the record is never live without them (see ValkeyRegistry)
      if (this.#getAdvertisement) {
        const { namespaces, ...advertisement } = this.#getAdvertisement()
        await this.#registry.setMemberNamespaces(this.memberId, namespaces, advertisement)
      }

      await this.#registry.heartbeat()
    } catch (err) {
      this.#logger.debug({ err: ensureLoggableError(err) }, 'Cannot refresh the member record.')
    }
  }

  async #forward (owner, objectKey, fn) {
    let gateway

    try {
      gateway = await this.#connect(owner)
    } catch (err) {
      this.invalidate(objectKey)
      throw err
    }

    this.#metrics.routed('remote')
    this.#inflight++

    try {
      return relayResult(await fn(gateway))
    } catch (err) {
      if (err?.code === kMisrouted || err?.code === kUnavailable || err?.notStarted === true) {
        this.invalidate(objectKey)
      }

      throw err
    } finally {
      this.#done()
    }
  }

  #done () {
    if (--this.#inflight > 0) {
      return
    }

    const waiters = this.#idleWaiters
    this.#idleWaiters = []

    for (const resolve of waiters) {
      resolve()
    }
  }

  #connect (owner) {
    const existing = this.#sessions.get(owner.memberId)

    if (existing && !existing.broken && existing.address === owner.address) {
      return existing.ready
    }

    existing?.close()

    // The handshake timeout covers the TCP connection too: without it, connecting to the address of a member which
    // died hangs until the operating system gives up, which takes tens of seconds when the host is unreachable
    const ws = new WebSocket(owner.address, {
      handshakeTimeout: this.#placement.connectTimeout,
      headers: { authorization: `Bearer ${this.#sign(Date.now())}`, [kMemberHeader]: this.memberId }
    })

    const session = { address: owner.address, broken: false, ready: null, close: null }
    let alive = true
    let keepAlive = null

    const markBroken = () => {
      session.broken = true
      clearInterval(keepAlive)

      if (this.#sessions.get(owner.memberId) === session) {
        this.#sessions.delete(owner.memberId)
      }
    }

    session.close = () => {
      markBroken()
      ws.close(1001, 'Closing')
    }

    const gateway = newWebSocketRpcSession(ws)
    gateway.onRpcBroken(markBroken)

    session.ready = new Promise((resolve, reject) => {
      const onFailure = err => {
        markBroken()
        reject(connectionError(owner, err))
      }

      ws.once('error', onFailure)
      ws.once('unexpected-response', (_, res) => onFailure(new Error(`Unexpected response with status ${res.statusCode}.`)))

      ws.once('open', () => {
        ws.off('error', onFailure)

        // Detect members which disappeared without closing the connection
        ws.on('pong', () => {
          alive = true
        })

        keepAlive = setInterval(() => {
          if (!alive) {
            ws.terminate()
            return
          }

          alive = false
          ws.ping()
        }, keepAliveInterval).unref()

        resolve(gateway)
      })
    })

    // The first caller handles the error
    session.ready.catch(() => {})

    this.#sessions.set(owner.memberId, session)
    return session.ready
  }

  #accept (ws) {
    const session = { ws, inflight: 0, closing: false }
    this.#accepted.add(session)

    ws.on('close', () => this.#accepted.delete(session))
    newWebSocketRpcSession(ws, new MemberGateway(this, session))
  }

  #sign (timestamp, memberId = this.memberId) {
    return `${timestamp}.${createHmac('sha256', this.#key).update(`${memberId}:${timestamp}`).digest('hex')}`
  }

  #verify (req) {
    const memberId = req.headers[kMemberHeader]
    const [scheme, token] = (req.headers.authorization ?? '').split(' ')

    if (typeof memberId !== 'string' || scheme !== 'Bearer' || !token) {
      return false
    }

    const timestamp = Number(token.split('.')[0])

    if (!Number.isFinite(timestamp) || Math.abs(Date.now() - timestamp) > tokenValidity) {
      return false
    }

    const expected = Buffer.from(this.#sign(timestamp, memberId))
    const actual = Buffer.from(token)
    return expected.length === actual.length && timingSafeEqual(expected, actual)
  }
}
