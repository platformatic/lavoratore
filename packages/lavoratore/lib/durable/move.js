import { ensureLoggableError } from '@platformatic/foundation'
import { randomUUID } from 'node:crypto'
import { hostname } from 'node:os'
import { setTimeout as sleep } from 'node:timers/promises'
import { ClusterNode } from './cluster.js'
import { namespacesInterval, ValkeyRegistry } from './valkey.js'

// The steps of a move of a Durable Object to another member, shared by DurableObjectHost.moveObject(), which runs them
// from an application of a Watt instance, and by the Mover below, which runs them from outside. The placement is
// rebound first, atomically with the checks of the target, then the object is stopped on its previous member and, with
// prepare, activated on the new one, so that it serves its next event without restoring first. Each step is
// idempotent: a move interrupted after the rebinding completes on its own, since the previous member cannot renew the
// lease anymore (see ValkeyRegistry), and the next event activates the object on the new member.
//
// evict(from, token) stops the activation of the object which holds the lease with the token on its previous member,
// and returns { evicted }. activate(target) activates the object on its new member, and returns { prepared, reason }.
// rebound() is called once the placement is rebound. The reason is the one of the move, for the logs. With the ID of
// the member the object is expected on (from), the move is refused if the object is on another member: the mover
// found it there before, and it moved meanwhile. A moved object is marked as such for cooldown milliseconds, so that the
// rebalancer leaves it alone, whoever moved it.
//
//
// With prepare the target restores the object at once, so the move reserves the restore first, before it changes
// anything, see docs/design/restore-limit.md: reserve(target, { bytes, wait, waiter, attempt }) asks the target, with
// the size of the database when the source knows it and an ID of this move, and answers { reservation }, the ID
// activate(target, reservation) then carries, or { refused: true, waiter }. A refused move leaves the object where it
// is. With wait, a move which needs the target to restore nothing else leaves a waiter there, whose ID is returned, and
// given back as waiter by the next attempt. cancel(target, id) gives up a reservation the move did not use. isCutoff()
// tells that the mover gave up reserving meanwhile, i.e. its member is about to stop: a move which finds it so after
// its reservation stops there. A target without a limit, or which runs a version without the reservations, answers
// with no reservation, and the move is made as before. A target which does not answer is another matter: whether it
// has room is not known, so nothing changes, and the move is refused as "unreachable".
//
// Returns { outcome, ... }, where outcome is "moved", "unchanged" (the object was on the target already) or "refused"
// with a reason: "unplaced" (the object was never placed, or its member is dead), "moved" (it moved meanwhile),
// "dead", "draining", "unpromoted" or "unhosted" (the target is not live, is draining, is not promoted, or does not host
// the namespace), "restoring" (the target restores too much already, with the waiter left there, if any), "unreachable"
// or "cutoff".
export async function performMove ({ registry, objectKey, to, from: expected = null, prepare = true, reason, cooldown = 0, logger, evict, activate, rebound = null, bytes = null, wait = false, waiter = null, reserve = null, cancel = null, isCutoff = null }) {
  const refused = (why, extra = {}) => {
    logger.info({ objectKey, to, reason, refused: why }, 'A Durable Object was not moved.')
    return { outcome: 'refused', objectKey, to, reason: why, ...extra }
  }

  let target = null

  const release = async reservation => {
    if (reservation !== null && cancel) {
      try {
        await cancel(target, reservation)
      } catch (err) {
        logger.debug({ err: ensureLoggableError(err), objectKey, member: to }, 'Cannot cancel the reservation of a restore: it expires.')
      }
    }
  }

  const from = await registry.getDestination(objectKey)

  if (!from) {
    return refused('unplaced')
  }

  if (expected !== null && from.memberId !== expected) {
    return refused('moved')
  }

  if (from.memberId === to) {
    return { outcome: 'unchanged', objectKey, member: to }
  }

  target = await registry.getMember(to)

  if (!target) {
    return refused('dead')
  }

  let reservation = null

  if (prepare && reserve) {
    let answer = null

    try {
      answer = await reserve(target, { bytes, wait, waiter, attempt: randomUUID() })
    } catch (err) {
      logger.warn({ err: ensureLoggableError(err), objectKey, member: to }, 'Cannot reserve the restore of a Durable Object on its new member: it is not moved.')
      return refused('unreachable')
    }

    if (answer?.refused) {
      return refused('restoring', { waiter: answer.waiter ?? null })
    }

    reservation = answer?.reservation ?? null

    if (isCutoff?.()) {
      await release(reservation)
      return refused('cutoff')
    }
  }

  const { outcome, token, lease = null } = await registry.rebindDestination(objectKey, from.memberId, to)

  if (outcome !== 'rebound') {
    await release(reservation)
    return refused(outcome)
  }

  rebound?.()

  if (cooldown > 0) {
    try {
      await registry.markMoved(objectKey, cooldown)
    } catch (err) {
      logger.warn({ err: ensureLoggableError(err), objectKey }, 'Cannot mark a moved Durable Object: the rebalancer can move it again before the cooldown.')
    }
  }

  // The eviction names the activation to stop, with the token of its lease and its ID: delivered late, after the
  // object moved back to the previous member and was activated there again, it changes nothing, also when a registry
  // which lost data gave the token again. Without a lease, there is nothing to stop, since the previous member
  // cannot activate the object anymore.
  let evicted = false

  if (token !== null) {
    try {
      ;({ evicted } = await evict(from, token, lease))
    } catch (err) {
      logger.warn({ err: ensureLoggableError(err), objectKey, member: from.memberId }, 'Cannot stop a moved Durable Object on its previous member: it stops when its lease renewal is refused.')
    }
  }

  let prepared = false

  if (prepare) {
    try {
      const preparation = await activate(target, reservation)
      prepared = preparation.prepared

      if (!prepared) {
        logger.info({ objectKey, member: to, reason: preparation.reason }, 'A moved Durable Object was not activated on its new member: its next event activates it.')
      }
    } catch (err) {
      logger.warn({ err: ensureLoggableError(err), objectKey, member: to }, 'Cannot activate a moved Durable Object on its new member: its next event activates it.')
    }
  }

  logger.info({ objectKey, from: from.memberId, to, reason, evicted, prepared }, 'Moved a Durable Object.')
  return { outcome: 'moved', objectKey, from: from.memberId, to, evicted, prepared }
}

// The namespace key of an object key, "<application>/<namespace key>/<id>"
function keyIdOf (objectKey) {
  return objectKey.split('/')[1]
}

// Moves the objects placed on a member away from it, to drain the member: when it stops, on request (see
// DurableObjectHost.drainMember()) or by the command. scan() lists the keys of the objects placed on the member,
// pick(objectKey, exclude, { restrictedOnly }) chooses the member to move one to, leaving out the given ones, or null
// when none can receive it, and move(objectKey, to, { forced, isCutoff }) moves it, see performMove(). pick() returns
// the ID of the member, or { to, restricted } to tell whether the member is restricted, i.e. busy or of unknown
// utilization: it gives those which are not first, and with restrictedOnly only a restricted one. Each pass scans and moves the
// objects, concurrently up to the limit; the next pass catches the objects placed on the member meanwhile, and retries
// the moves which failed; settle() is awaited before it, i.e. until every member sees that the member is draining and
// places nothing on it. held() counts the leases the member still holds, which its other threads release once the
// evictions of the objects moved away complete: the drain waits for them, up to holdTimeout. Past the deadline, the
// drain returns at once: the moves in flight complete on their own. A scan or a count which fails makes the drain
// partial, whatever it found.
//
// A member which restores too much already refuses an object which it would have to restore at once, see
// performMove(): the other members are tried, and the object stays when they all refuse, which the member can afford
// while it runs. A member which stops cannot: cutoff is a promise which resolves when it gives up, some time before the
// deadline. From then on the moves are forced, i.e. they rebind the objects without restoring them on their new
// member, and a last pass starts on its own, over what the scan finds on the member at that time: it does not wait for
// the moves in progress, which can all be waiting for a restore until the deadline. With force the moves are forced
// from the start.
//
// Returns the counts and the status: "drained" when no object is left on the member and no lease is held, "blocked"
// when some objects have no member to go to, or only members which restore too much (restoring counts those), "partial"
// when moves failed, leases are still held, or the deadline passed with objects left. The blocked objects are reported
// by namespace key.
export async function drainObjects ({ scan, pick, move, logger, settle = null, held = null, holdTimeout = 10000, concurrency = 8, passes = 2, deadline = Infinity, signal = null, cutoff = null, force = false }) {
  const result = { status: 'drained', moved: 0, rebound: 0, failed: 0, blocked: 0, restoring: 0, remaining: 0, held: 0, namespaces: [] }
  let expired = false
  let broken = false
  let cut = force
  let last = null
  let done = false
  // An aborted drain stops as an expired one: no new move starts, and the result is partial
  const isExpired = () => expired || signal?.aborted === true
  const isCut = () => cut

  const timeout = deadline === Infinity ? new Promise(() => {}) : sleep(Math.max(deadline - Date.now(), 0), null, { ref: false }).then(() => { expired = true })
  const bounded = promise => Promise.race([promise, timeout])
  const lastPass = () => {
    last ??= forcedPass({ scan, pick, move, logger, concurrency, result, isExpired })
    return last
  }

  cutoff?.then(() => {
    cut = true

    if (!done && !isExpired()) {
      // Reported by the drain, which awaits it below
      lastPass().catch(() => {})
    }
  })

  try {
    await bounded(drainPasses({ scan, pick, move, logger, settle, concurrency, passes, result, isExpired, isCut }))

    // A member which stops waits for its cutoff when objects are left only because their members restore too much,
    // then rebinds them. The last pass, once started, is awaited whoever started it.
    if (!isExpired() && cutoff && !cut && deadline !== Infinity && result.restoring > 0) {
      await bounded(cutoff)
    }

    if (!isExpired() && cutoff && cut && !force) {
      await bounded(lastPass())
    }

    if (!isExpired()) {
      result.remaining = (await bounded(scan()))?.length ?? result.remaining
    }

    // The other threads of the member release the leases of the objects moved away once their evictions complete
    if (!isExpired() && held && result.remaining === 0) {
      const until = Math.min(deadline, Date.now() + holdTimeout)

      while (!isExpired()) {
        result.held = (await bounded(held())) ?? result.held

        if (result.held === 0 || Date.now() >= until) {
          break
        }

        await bounded(sleep(100, null, { ref: false }))
      }
    }
  } catch (err) {
    // A scan or a count which failed proves nothing: the drain is reported as incomplete
    logger.warn({ err: ensureLoggableError(err) }, 'Cannot complete the drain of this member.')
    result.failed++
    broken = true
  } finally {
    done = true
  }

  if (isExpired() || broken) {
    result.status = 'partial'
  } else if (result.remaining === 0 && result.held === 0) {
    result.status = 'drained'
  } else if (result.failed === 0 && result.held === 0 && result.blocked === result.remaining) {
    result.status = 'blocked'
  } else {
    result.status = 'partial'
  }

  return result
}

// What pick() chose, see drainObjects(): the ID of a member, given as such or as { to, restricted }, or null
function targetOf (picked) {
  return typeof picked === 'object' && picked !== null ? (picked.to ?? null) : (picked ?? null)
}

// The members tried for an object when the first one restores too much already
const kAlternateTargets = 3

async function drainPasses ({ scan, pick, move, logger, settle, concurrency, passes, result, isExpired, isCut }) {
  let settled = false

  for (let pass = 0; pass < passes && !isExpired(); pass++) {
    if (pass > 0) {
      await settle?.()
      settled = true
    }

    const objectKeys = await scan()
    result.remaining = objectKeys.length

    // The next pass, once the flag settled, checks again
    if (objectKeys.length === 0) {
      continue
    }

    const blocked = new Set()
    const restoring = new Set()
    let failed = 0
    let next = 0

    const worker = async () => {
      while (next < objectKeys.length && !isExpired()) {
        const objectKey = objectKeys[next++]

        try {
          const tried = []
          let outcome = null
          let stopped = false
          // The members tried which are not restricted, i.e. neither busy nor of unknown utilization
          let free = 0
          const refusedForRestores = () => outcome.outcome === 'refused' && outcome.reason === 'restoring' && !isCut() && !isExpired()

          const attempt = async options => {
            const picked = await pick(objectKey, tried, options)
            const to = targetOf(picked)

            if (!to) {
              return false
            }

            // The drain expired, or was aborted, while the member was chosen: the move does not start
            if (isExpired()) {
              stopped = true
              return false
            }

            tried.push(to)
            free += picked?.restricted === true ? 0 : 1
            // Only the first member tried is left a waiter: the others are asked whether they have room now
            outcome = await move(objectKey, to, { forced: isCut(), isCutoff: isCut, alternate: tried.length > 1 })
            return true
          }

          // The other members are tried when one restores too much already, until the member gives up reserving: those
          // which are not restricted first, then the restricted ones, see pick()
          while (tried.length < kAlternateTargets && (await attempt({})) && refusedForRestores()) {
            // Another one
          }

          // One more, in a single case: every attempt went to a member which is not restricted, and they all refused.
          // The object is then offered to a restricted one, which may have room: see docs/design/busy-members.md.
          if (!stopped && outcome !== null && tried.length === kAlternateTargets && free === kAlternateTargets && refusedForRestores()) {
            await attempt({ restrictedOnly: true })
          }

          if (stopped) {
            break
          }

          if (outcome === null) {
            blocked.add(objectKey)
          } else if (outcome.outcome === 'moved') {
            result[outcome.evicted ? 'moved' : 'rebound']++
          } else if (outcome.outcome === 'refused' && outcome.reason === 'restoring') {
            restoring.add(objectKey)
          } else if (outcome.outcome === 'refused' && outcome.reason !== 'moved' && outcome.reason !== 'unplaced' && outcome.reason !== 'cutoff') {
            // The target became ineligible: another one is picked by the next pass. Objects moved or released by
            // someone else meanwhile are not on the member anymore, and those whose move stopped at the cutoff are
            // left to the last pass.
            failed++
          }
        } catch (err) {
          logger.warn({ err: ensureLoggableError(err), objectKey }, 'Cannot move a Durable Object away from this member.')
          failed++
        }
      }
    }

    await Promise.all(Array.from({ length: Math.min(concurrency, objectKeys.length) }, worker))

    result.failed = failed
    result.restoring = restoring.size
    result.blocked = blocked.size + restoring.size
    result.namespaces = Array.from(new Set(Array.from([...blocked, ...restoring], keyIdOf))).sort()

    // Only blocked objects are left: another pass would block on them again
    if (failed === 0 && objectKeys.length === blocked.size + restoring.size) {
      break
    }
  }

  // The status is reported once the flag settled: before, objects could still be placed on the member
  if (!settled && !isExpired()) {
    await settle?.()
  }
}

// The last pass of the drain of a member which gives up reserving, see drainObjects(): what is still placed on the
// member is rebound, with workers of its own
async function forcedPass ({ scan, pick, move, logger, concurrency, result, isExpired }) {
  const objectKeys = await scan()
  let next = 0

  const worker = async () => {
    while (next < objectKeys.length && !isExpired()) {
      const objectKey = objectKeys[next++]

      try {
        const to = targetOf(await pick(objectKey, []))

        // No member to go to, or the drain expired while one was chosen
        if (!to || isExpired()) {
          continue
        }

        const outcome = await move(objectKey, to, { forced: true, isCutoff: null })

        if (outcome.outcome === 'moved') {
          result[outcome.evicted ? 'moved' : 'rebound']++
        }
      } catch (err) {
        logger.warn({ err: ensureLoggableError(err), objectKey }, 'Cannot move a Durable Object away from this member.')
      }
    }
  }

  await Promise.all(Array.from({ length: Math.min(concurrency, objectKeys.length) }, worker))
}

// Moves Durable Objects from outside the Watt instances of the application, for
// wattpm <application>:durable-objects:move. It connects to Valkey and to the members with the configuration of the
// application, as its threads do, and advertises no membership of its own.
export class Mover {
  #logger
  #registry
  #cluster
  #leaseTtl
  #cooldown

  constructor (config, { logger }) {
    const { application, placement } = config
    this.#leaseTtl = config.leaseTtl
    this.#cooldown = placement.rebalance?.cooldown ?? 0

    if (placement.type !== 'coordinator') {
      throw new Error('Durable Objects can only be moved between Watt instances with the "coordinator" placement.')
    }

    // The command reports the outcome of each move itself: only the warnings of the steps are forwarded, as text
    this.#logger = {
      debug () {},
      info () {},
      warn: (context, message = context) => logger.warn(context?.err ? `${message} ${context.err.message}` : message)
    }

    // With the threshold of the application, so that the command avoids the members a drain of the application avoids
    this.#registry = new ValkeyRegistry({ url: placement.redis, keyPrefix: placement.keyPrefix, application, strategy: placement.strategy, commandTimeout: 10000, logger, busyUtilization: placement.rebalance?.busyUtilization })
    this.#cluster = new ClusterNode({
      application,
      placement: { memberId: `wattpm-${hostname()}-${process.pid}`, connectTimeout: placement.connectTimeout },
      registry: this.#registry,
      router: null,
      logger,
      metrics: { routed () {} },
      key: config.getClusterKey()
    })
  }

  // The live members, as { memberId, address, load, draining, namespaces, objects }, where objects counts the objects
  // placed on each member and namespaces is null when the member advertises none (every namespace)
  async members () {
    const members = new Map()

    for (const { memberId, address, load, draining } of await this.#registry.listLiveMembers()) {
      const record = await this.#registry.getMember(memberId)
      members.set(memberId, { memberId, address, load, draining, namespaces: record?.namespaces ?? null, objects: 0 })
    }

    // From the owned sets once the index is built, by scanning the placements otherwise
    if (await this.#registry.indexReady()) {
      for (const member of members.values()) {
        member.objects = await this.#registry.countOwned(member.memberId)
      }
    } else {
      for await (const { memberIds } of this.#registry.destinations()) {
        for (const memberId of memberIds) {
          const member = members.get(memberId)

          if (member) {
            member.objects++
          }
        }
      }
    }

    return Array.from(members.values())
  }

  // Whether the index of the objects of each member is built, see ValkeyRegistry.indexReady()
  indexReady () {
    return this.#registry.indexReady()
  }

  // A page of the objects of a namespace, from the index in Valkey, see ValkeyRegistry.listIndex(), with whether every
  // live member writes the index
  async listObjects (query) {
    return { ...(await this.#registry.listIndex(query)), complete: await this.#registry.objectsIndexComplete() }
  }

  // The live members with what is placed on each, see ValkeyRegistry.membersStatus()
  membersStatus () {
    return this.#registry.membersStatus()
  }

  // The time Valkey takes to answer from here, in milliseconds
  pingValkey () {
    return this.#registry.ping()
  }

  // Asks a member what it reaches, see DurableObjectHost.diagnoseMember(): null when it cannot tell
  diagnoseMember (member) {
    return this.#cluster.diagnose(member)
  }

  // The keys of the objects placed on a member, up to the limit
  placedOn (memberId, limit = Infinity) {
    return this.#registry.placedOn(memberId, limit)
  }

  // Picks the target of a move with the strategy of the placement, among the live members which host the namespace of
  // the object and are not draining, other than the member the object is on. Returns the member, or null.
  pickTarget (objectKey, from) {
    return this.#registry.pickMember(objectKey, [from])
  }

  // Drains a member, see drainObjects(): the member is marked as draining first, so that it receives no new objects,
  // and stays so. The objects go to the given member, or to members chosen by the strategy. Active objects are
  // activated on their new member; the others are rebound only, and their next event restores them there. An active
  // object stays when the members it can go to restore too much already, see drainObjects(), unless the drain is
  // forced, or made without prepare.
  async drain (memberId, { to = null, prepare = true, force = false } = {}) {
    await this.#registry.setMemberDraining(memberId, true)

    return drainObjects({
      logger: this.#logger,
      settle: () => sleep(namespacesInterval + 100),
      held: () => this.#held(memberId),
      holdTimeout: this.#leaseTtl,
      scan: () => this.placedOn(memberId),
      force,
      // A member given to the command is the only one tried
      pick: async (objectKey, exclude = [], { restrictedOnly = false } = {}) => {
        if (to !== null) {
          return exclude.includes(to) || restrictedOnly ? null : to
        }

        const member = await this.#registry.pickMember(objectKey, [memberId], { refused: exclude, restrictedOnly })
        return member === null ? null : { to: member.memberId, restricted: member.restricted }
      },
      move: async (objectKey, target, { forced = false } = {}) => this.moveObject(objectKey, target, { prepare: prepare && !forced && (await this.#registry.getLease(objectKey)) !== null, from: memberId })
    })
  }

  // The leases held by the member, and the evictions, uploads and moves in flight in its threads, which it reports
  // itself: a lease can expire while the upload of the last writes of its object is still running
  async #held (memberId) {
    const leases = await this.#registry.countLeases(memberId)
    const member = await this.#registry.getMember(memberId)

    if (!member) {
      return leases
    }

    return leases + (await this.#cluster.pending(member))
  }

  // from is the member the object was found on, see performMove(). With prepare the restore is reserved on the target
  // first, with a size which is not known from here: the move is refused, with the reason "restoring", when the target
  // restores anything else.
  moveObject (objectKey, to, { prepare = true, from = null } = {}) {
    return performMove({
      registry: this.#registry,
      objectKey,
      to,
      from,
      prepare,
      reason: 'command',
      cooldown: this.#cooldown,
      logger: this.#logger,
      evict: (from, token, lease) => this.#cluster.evict(from, objectKey, token, lease),
      activate: (target, reservation) => this.#cluster.prepare(target, objectKey, reservation),
      reserve: (target, { bytes, wait, waiter, attempt }) => this.#cluster.reserveRestore(target, objectKey, bytes, wait, waiter, attempt),
      cancel: (target, id) => this.#cluster.cancelReservation(target, id)
    })
  }

  async close () {
    this.#cluster.close()
    await this.#registry.close()
  }
}
