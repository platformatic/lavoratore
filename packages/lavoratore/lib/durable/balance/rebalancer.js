import { ensureLoggableError } from '@platformatic/foundation'
import { plan as even } from './even.js'

const policies = { even }

// The members of the application as the policies see them, see even.js: the live members with their records and the
// objects placed on each, counted by namespace from its owned set
export async function describeMembers (registry) {
  const members = []

  for (const { memberId, address, load } of await registry.listLiveMembers()) {
    const record = await registry.getMember(memberId)

    // Expired meanwhile
    if (!record) {
      continue
    }

    members.push({
      memberId,
      address,
      load,
      draining: record.draining,
      promoted: record.promoted,
      namespaces: record.namespaces,
      deployment: record.deployment,
      objects: Object.fromEntries(await registry.ownedCounts(memberId))
    })
  }

  return members
}

// Moves the Durable Objects of an application between its members, so that they are spread evenly and leave the members
// which are draining or run an older deployment, see docs/design/move-and-rebalance.md. It runs where the alarms are
// scheduled, in the first worker of the application or in lavoratore-caposquadra, and one member per application
// rebalances at a time, under a claim in Valkey which lasts an interval. Each round reads the members and the objects
// placed on each, from the index of the objects of each member (see ValkeyRegistry.indexReady(): nothing moves until
// it is built), asks the policy for the moves to make, and asks each source member for them, through requestMoves
// ({ from, keyId, count, to, owner }), which returns { moved, refused, failed, lost }: the source picks the objects,
// idle ones first, and makes no move once the owner lost the claim, see DurableObjectHost.moveObjects().
export class Rebalancer {
  #registry
  #logger
  #options
  // The rounds planned by this thread, which rotate the namespace the policy starts from
  #rounds = 0
  #requestMoves
  #isLeader
  #plan
  #owner
  #timer
  #running
  #closed

  constructor ({ registry, logger, options, requestMoves, isLeader = () => true }) {
    const policy = policies[options.policy]

    if (!policy) {
      throw new TypeError(`Unknown rebalance policy "${options.policy}": the policies are ${Object.keys(policies).join(', ')}.`)
    }

    this.#registry = registry
    this.#logger = logger
    this.#options = options
    this.#requestMoves = requestMoves
    this.#isLeader = isLeader
    this.#plan = policy
    this.#owner = `${process.pid}-${Math.random().toString(36).slice(2)}`
    this.#timer = null
    this.#running = null
    this.#closed = false
  }

  // The first round runs after an interval, so that a member which just started sees the others
  start () {
    this.#schedule(this.#options.interval)
  }

  stop () {
    this.#closed = true
    clearTimeout(this.#timer)
    return this.#running ?? Promise.resolve()
  }

  #schedule (delay) {
    clearTimeout(this.#timer)
    this.#timer = setTimeout(() => this.#tick(), delay).unref()
  }

  async #tick () {
    this.#running = this.round().catch(err => {
      this.#logger.warn({ err: ensureLoggableError(err) }, 'Cannot rebalance the Durable Objects.')
    })

    await this.#running
    this.#running = null

    if (!this.#closed) {
      this.#schedule(this.#options.interval)
    }
  }

  // One round. Returns { status, ... }: "follower" when this thread does not schedule, "unindexed" when the index of the
  // objects of each member is not built, "few" when there are fewer members than minMembers, "claimed" when another
  // member rebalances this interval, "balanced" when the policy planned no move, and "moved" with the counts otherwise.
  // The claim is renewed before each request and while it runs, since a source can take longer than the claim to move
  // its objects (a slow restore): a round which loses its claim anyway stops asking for moves once another member took
  // it, since that member plans from the current distribution, and the source stops too, since it checks the claim
  // before each move. Such a round reports "lost".
  async round () {
    const { interval, minMembers, tolerance, maxMovesPerRound } = this.#options

    if (!this.#isLeader()) {
      return { status: 'follower' }
    }

    if (!(await this.#registry.indexReady())) {
      return { status: 'unindexed' }
    }

    const members = await describeMembers(this.#registry)

    if (members.length < minMembers) {
      return { status: 'few', members: members.length }
    }

    // The claim lasts a bit less than the interval, so that the next round of the same member finds it expired
    const claimTtl = Math.max(Math.floor(interval * 0.9), 1)

    if (!(await this.#registry.claimRebalance(this.#owner, claimTtl))) {
      return { status: 'claimed' }
    }

    const moves = this.#plan(members, { tolerance, maxMovesPerRound, round: this.#rounds++ })

    if (moves.length === 0) {
      return { status: 'balanced', members: members.length }
    }

    const result = { status: 'moved', members: members.length, planned: 0, moved: 0, refused: 0, failed: 0, kept: 0 }

    for (const move of moves) {
      result.planned += move.count

      if (!(await this.#registry.renewRebalance(this.#owner, claimTtl))) {
        result.status = 'lost'
        this.#logger.warn({ ...result }, 'The claim of the rebalancing was lost during a round: the moves left are not made.')
        break
      }

      let lost = false

      try {
        const outcome = await this.#whileRenewing(claimTtl, () => this.#requestMoves({ ...move, owner: this.#owner }), () => { lost = true })
        result.moved += outcome.moved
        result.refused += outcome.refused
        result.failed += outcome.failed
        // The active objects a source left in place, see placement.rebalance.activeObjects; a source which predates it
        // reports none
        result.kept += outcome.kept ?? 0
        lost ||= outcome.lost > 0
      } catch (err) {
        this.#logger.warn({ err: ensureLoggableError(err), ...move }, 'Cannot move Durable Objects between members.')
        result.failed += move.count
      }

      if (lost) {
        result.status = 'lost'
        this.#logger.warn({ ...result }, 'The claim of the rebalancing was lost while a member moved its objects: the moves left are not made.')
        break
      }
    }

    if (result.status === 'moved') {
      this.#logger.info({ ...result, moves }, 'Rebalanced the Durable Objects between the members.')
    }

    return result
  }

  // Runs fn while renewing the claim every third of its TTL, and calls onLost when a renewal finds the claim lost
  async #whileRenewing (claimTtl, fn, onLost) {
    let renewal = null

    const timer = setInterval(() => {
      renewal = this.#registry.renewRebalance(this.#owner, claimTtl).then(renewed => {
        if (!renewed) {
          onLost()
        }
      }, () => {})
    }, Math.max(Math.floor(claimTtl / 3), 1))

    try {
      return await fn()
    } finally {
      clearInterval(timer)
      await renewal
    }
  }
}
