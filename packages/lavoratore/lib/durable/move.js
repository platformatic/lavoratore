import { ensureLoggableError } from '@platformatic/foundation'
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
// Returns { outcome, ... }, where outcome is "moved", "unchanged" (the object was on the target already) or "refused"
// with a reason: "unplaced" (the object was never placed, or its member is dead), "moved" (it moved meanwhile),
// "dead", "draining", "unpromoted" or "unhosted" (the target is not live, is draining, is not promoted, or does not host
// the namespace).
export async function performMove ({ registry, objectKey, to, from: expected = null, prepare = true, reason, cooldown = 0, logger, evict, activate, rebound = null }) {
  const refused = why => {
    logger.info({ objectKey, to, reason, refused: why }, 'A Durable Object was not moved.')
    return { outcome: 'refused', objectKey, to, reason: why }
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

  const target = await registry.getMember(to)

  if (!target) {
    return refused('dead')
  }

  const { outcome, token } = await registry.rebindDestination(objectKey, from.memberId, to)

  if (outcome !== 'rebound') {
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

  // The eviction names the activation to stop, with the token of its lease: delivered late, after the object moved
  // back to the previous member and was activated there again, it changes nothing. Without a lease, there is nothing
  // to stop, since the previous member cannot activate the object anymore.
  let evicted = false

  if (token !== null) {
    try {
      ;({ evicted } = await evict(from, token))
    } catch (err) {
      logger.warn({ err: ensureLoggableError(err), objectKey, member: from.memberId }, 'Cannot stop a moved Durable Object on its previous member: it stops when its lease renewal is refused.')
    }
  }

  let prepared = false

  if (prepare) {
    try {
      const preparation = await activate(target)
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
// pick(objectKey) chooses the member to move one to, or null when none can receive it, and move(objectKey, to) moves
// it, see performMove(). Each pass scans and moves the objects, concurrently up to the limit; the next pass catches the
// objects placed on the member meanwhile, and retries the moves which failed; settle() is awaited before it, i.e. until
// every member sees that the member is draining and places nothing on it. held() counts the leases the member still
// holds, which its other threads release once the evictions of the objects moved away complete: the drain waits for
// them, up to holdTimeout. Past the deadline, the drain returns at once: the moves in flight complete on their own. A
// scan or a count which fails makes the drain partial, whatever it found.
//
// Returns the counts and the status: "drained" when no object is left on the member and no lease is held, "blocked"
// when some objects have no member to go to, "partial" when moves failed, leases are still held, or the deadline passed
// with objects left. The blocked objects are reported by namespace key.
export async function drainObjects ({ scan, pick, move, logger, settle = null, held = null, holdTimeout = 10000, concurrency = 8, passes = 2, deadline = Infinity, signal = null }) {
  const result = { status: 'drained', moved: 0, rebound: 0, failed: 0, blocked: 0, remaining: 0, held: 0, namespaces: [] }
  let expired = false
  let broken = false
  // An aborted drain stops as an expired one: no new move starts, and the result is partial
  const isExpired = () => expired || signal?.aborted === true

  const timeout = deadline === Infinity ? new Promise(() => {}) : sleep(Math.max(deadline - Date.now(), 0), null, { ref: false }).then(() => { expired = true })
  const bounded = promise => Promise.race([promise, timeout])

  try {
    await bounded(drainPasses({ scan, pick, move, logger, settle, concurrency, passes, result, isExpired }))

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

async function drainPasses ({ scan, pick, move, logger, settle, concurrency, passes, result, isExpired }) {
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
    let failed = 0
    let next = 0

    const worker = async () => {
      while (next < objectKeys.length && !isExpired()) {
        const objectKey = objectKeys[next++]

        try {
          const to = await pick(objectKey)

          if (!to) {
            blocked.add(objectKey)
            continue
          }

          const outcome = await move(objectKey, to)

          if (outcome.outcome === 'moved') {
            result[outcome.evicted ? 'moved' : 'rebound']++
          } else if (outcome.outcome === 'refused' && outcome.reason !== 'moved' && outcome.reason !== 'unplaced') {
            // The target became ineligible: another one is picked by the next pass. Objects moved or released by
            // someone else meanwhile are not on the member anymore.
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
    result.blocked = blocked.size
    result.namespaces = Array.from(new Set(Array.from(blocked, keyIdOf))).sort()

    // Only blocked objects are left: another pass would block on them again
    if (failed === 0 && objectKeys.length === blocked.size) {
      break
    }
  }

  // The status is reported once the flag settled: before, objects could still be placed on the member
  if (!settled && !isExpired()) {
    await settle?.()
  }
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

    this.#registry = new ValkeyRegistry({ url: placement.redis, keyPrefix: placement.keyPrefix, application, strategy: placement.strategy, commandTimeout: 10000, logger })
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
  // activated on their new member; the others are rebound only, and their next event restores them there.
  async drain (memberId, { to = null, prepare = true } = {}) {
    await this.#registry.setMemberDraining(memberId, true)

    return drainObjects({
      logger: this.#logger,
      settle: () => sleep(namespacesInterval + 100),
      held: () => this.#held(memberId),
      holdTimeout: this.#leaseTtl,
      scan: () => this.placedOn(memberId),
      pick: async objectKey => to ?? (await this.pickTarget(objectKey, memberId))?.memberId ?? null,
      move: async (objectKey, target) => this.moveObject(objectKey, target, { prepare: prepare && (await this.#registry.getLease(objectKey)) !== null, from: memberId })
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

  // from is the member the object was found on, see performMove()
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
      evict: (from, token) => this.#cluster.evict(from, objectKey, token),
      activate: target => this.#cluster.prepare(target, objectKey)
    })
  }

  async close () {
    this.#cluster.close()
    await this.#registry.close()
  }
}
