import { ensureLoggableError } from '@platformatic/foundation'
import { hostname } from 'node:os'
import { ClusterNode } from './cluster.js'
import { ValkeyRegistry } from './valkey.js'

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
// found it there before, and it moved meanwhile.
//
// Returns { outcome, ... }, where outcome is "moved", "unchanged" (the object was on the target already) or "refused"
// with a reason: "unplaced" (the object was never placed, or its member is dead), "moved" (it moved meanwhile),
// "dead", "draining" or "unhosted" (the target is not live, is draining, or does not host the namespace).
export async function performMove ({ registry, objectKey, to, from: expected = null, prepare = true, reason, logger, evict, activate, rebound = null }) {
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

// Moves Durable Objects from outside the Watt instances of the application, for
// wattpm <application>:durable-objects:move. It connects to Valkey and to the members with the configuration of the
// application, as its threads do, and advertises no membership of its own.
export class Mover {
  #logger
  #registry
  #cluster

  constructor (config, { logger }) {
    const { application, placement } = config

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

    for (const { memberId, address, load } of await this.#registry.listLiveMembers()) {
      const record = await this.#registry.getMember(memberId)
      members.set(memberId, { memberId, address, load, draining: record?.draining ?? false, namespaces: record?.namespaces ?? null, objects: 0 })
    }

    for await (const { memberIds } of this.#registry.destinations()) {
      for (const memberId of memberIds) {
        const member = members.get(memberId)

        if (member) {
          member.objects++
        }
      }
    }

    return Array.from(members.values())
  }

  // The keys of the objects placed on a member, up to the limit
  async placedOn (memberId, limit = Infinity) {
    const objectKeys = []

    for await (const { objectKey, memberIds } of this.#registry.destinations()) {
      if (memberIds.includes(memberId)) {
        objectKeys.push(objectKey)

        if (objectKeys.length >= limit) {
          break
        }
      }
    }

    return objectKeys
  }

  // Picks the target of a move with the strategy of the placement, among the live members which host the namespace of
  // the object and are not draining, other than the member the object is on. Returns the member, or null.
  pickTarget (objectKey, from) {
    return this.#registry.pickMember(objectKey, [from])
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
