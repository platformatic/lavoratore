import { ensureLoggableError } from '@platformatic/foundation'
import { plan as even } from './even.js'
import { plan as load, usesLoads } from './load.js'

const policies = { even, load }
// The policies which plan from the load of the members, which the rebalancer asks them for
const loadPolicies = new Set(usesLoads ? ['load'] : [])
// The longest wait for the load of a member
const kLoadsTimeout = 5000
const kTimedOut = Symbol('timedOut')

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
      // What the "load" policy needs to tell the busy members, see docs/design/busy-members.md: the event loop
      // utilization of the busiest thread of the member, null when not known, and the features of its version
      utilization: record.utilization ?? null,
      features: record.features ?? [],
      // What the member tells about the room of its objects, see memberPressure(): null when it does not
      pressure: (await registry.getPressure?.(memberId)) ?? null,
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
  // The requests of the load of the members which did not answer yet, by member
  #pendingLoads = new Map()
  #requestMoves
  #requestLoads
  #usesLoads
  #isLeader
  #plan
  #owner
  #timer
  #running
  #closed

  constructor ({ registry, logger, options, requestMoves, requestLoads = null, isLeader = () => true }) {
    const policy = policies[options.policy]

    if (!policy) {
      throw new TypeError(`Unknown rebalance policy "${options.policy}": the policies are ${Object.keys(policies).join(', ')}.`)
    }

    this.#registry = registry
    this.#logger = logger
    this.#options = options
    this.#requestMoves = requestMoves
    this.#requestLoads = requestLoads
    this.#usesLoads = loadPolicies.has(options.policy)

    if (this.#usesLoads && !requestLoads) {
      throw new TypeError(`The rebalance policy "${options.policy}" needs the load of the members.`)
    }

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
    const { interval, minMembers, tolerance, maxMovesPerRound, maxReliefMovesPerRound, maxInactiveMovesPerRound, minLoad, busyUtilization } = this.#options
    // What a round may move in all, with the objects which are not in memory: maxMovesPerRound bounds the others
    const maxPlannedMoves = Math.max(maxInactiveMovesPerRound ?? maxMovesPerRound, maxMovesPerRound)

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

    // A member which cannot report its load, i.e. one which runs a version of Lavoratore without it or which went away
    // meanwhile, has none: the policy leaves it out of the moves by load
    // The claim is renewed meanwhile, and a member which does not answer in time has no load either: the evacuations
    // need none of this, and must not wait for a member which is slow or gone.
    if (this.#usesLoads) {
      let lost = false
      await this.#whileRenewing(claimTtl, () => Promise.all(members.map(member => this.#readLoads(member, interval))), () => { lost = true })

      if (lost) {
        this.#logger.warn({ members: members.length }, 'The claim of the rebalancing was lost while reading the load of the members: no move is made.')
        return { status: 'lost', members: members.length, planned: 0, moved: 0, refused: 0, failed: 0, kept: 0, deferred: 0 }
      }
    }

    // What the policy did not plan because of the members which are busy, see docs/design/busy-members.md
    const report = { load: 0, count: 0 }
    const moves = this.#plan(members, { tolerance, maxMovesPerRound, maxPlannedMoves, ...(maxReliefMovesPerRound === undefined ? {} : { maxReliefMovesPerRound }), round: this.#rounds++, report, ...(minLoad === undefined ? {} : { minLoad }), ...(busyUtilization === undefined ? {} : { busyUtilization }) })

    if (moves.length === 0) {
      // Nothing to move, or nothing which could be: with every member busy and nothing adding others, the policy plans
      // no move by load, and says so here
      if (report.load + report.count > 0) {
        // With the utilization of each member, null when not known: it tells a member which is saturated from one whose
        // threads did not report
        const utilization = Object.fromEntries(members.map(member => [member.memberId, member.utilization ?? null]))
        this.#logger.info({ members: members.length, unplanned: report, utilization }, 'The Durable Objects were not rebalanced: the members which should receive them are busy, or their utilization is not known.')
        return { status: 'balanced', members: members.length, unplanned: { ...report }, utilization }
      }

      return { status: 'balanced', members: members.length }
    }

    // relieved counts, among the objects moved, the ones a saturated member gave to make room, and unavailable the
    // ones asked to a source which had none to give: the others moved lately, see placement.rebalance.cooldown, or are
    // being moved
    const result = { status: 'moved', members: members.length, planned: 0, moved: 0, refused: 0, failed: 0, kept: 0, deferred: 0, relieved: 0, unavailable: 0 }

    if (this.#usesLoads) {
      // The load asked to the sources, and the load of the objects they moved for it
      result.plannedLoad = 0
      result.movedLoad = 0
      // What the busy members changed, see docs/design/busy-members.md: the moves the policy did not plan, by load to
      // a member which is restricted and by count from a source which cannot give only the objects which are not in
      // memory; the objects the sources did not give to a restricted member for being in memory; and the event loop
      // utilization of each member, null when not known
      result.unplanned = { ...report }
      result.inMemory = 0
      result.utilization = Object.fromEntries(members.map(member => [member.memberId, member.utilization ?? null]))
    }

    // The moves of the round are counted as they are made: a source asked for some of its load moves fewer objects than
    // it could, and none when they are in use, and the moves it did not make are left for the ones planned after it
    // remaining counts all the objects, and remainingActive the ones in memory, which are restored on their new member:
    // a source moves no more of those than it is told, when its version does, see memberFeatures, and is asked for no
    // more objects than that otherwise.
    // The moves which make room on a saturated member have their own limit, which the policy applied.
    let remaining = maxPlannedMoves
    let remainingActive = maxMovesPerRound
    const limitsActive = new Set(members.filter(member => member.features?.includes('active-limit')).map(member => member.memberId))
    // The objects the moves by load took off a member, and brought to another, by namespace: the moves by count were
    // planned from the same objects, so what already moved is not asked again
    const left = new Map()
    const arrived = new Map()
    // The members which received the objects of an evacuation in place of the one planned, which would not restore
    // them: the policy left the planned ones out of the moves by load, see load.js, and so are these
    const evacuated = new Set()

    for (const planned of moves) {
      if (remaining <= 0 && !planned.relief) {
        continue
      }

      let count = planned.count
      const source = `${planned.from}\n${planned.keyId}`
      const target = `${planned.to}\n${planned.keyId}`
      const byLoad = planned.load > 0

      // What a move by load already moved is taken off first, then what is left is cut to the moves left in the round:
      // the other way round, the same objects would be counted twice against the round
      if (!planned.evacuation && !byLoad && !planned.relief) {
        const settled = Math.min(count, Math.max(left.get(source) ?? 0, arrived.get(target) ?? 0))
        left.set(source, Math.max((left.get(source) ?? 0) - settled, 0))
        arrived.set(target, Math.max((arrived.get(target) ?? 0) - settled, 0))
        count -= settled
      }

      if (!planned.relief) {
        count = Math.min(count, remaining)

        // The objects which carry load are in memory
        if (byLoad || !limitsActive.has(planned.from)) {
          count = Math.min(count, remainingActive)
        }
      }

      if (count === 0 || (byLoad && evacuated.has(planned.to))) {
        continue
      }

      const move = count === planned.count ? planned : { ...planned, count }
      result.planned += move.count

      if (byLoad) {
        result.plannedLoad += move.load
      }

      if (!(await this.#registry.renewRebalance(this.#owner, claimTtl))) {
        result.status = 'lost'
        this.#logger.warn({ ...result }, 'The claim of the rebalancing was lost during a round: the moves left are not made.')
        break
      }

      let lost = false

      try {
        const request = planned.relief ? { ...move, owner: this.#owner } : { ...move, owner: this.#owner, active: Math.max(remainingActive, 0) }
        const outcome = await this.#whileRenewing(claimTtl, () => this.#requestMoves(request), () => { lost = true })
        result.moved += outcome.moved

        if (planned.relief) {
          result.relieved += outcome.moved
        } else {
          remaining -= outcome.moved
          // A source which does not tell moved objects in memory, as far as the round knows
          remainingActive -= outcome.active ?? outcome.moved
        }

        // A move by load asks for a load, with the most objects it may take
        result.unavailable += byLoad ? 0 : Math.max(move.count - outcome.moved - outcome.refused - outcome.failed - (outcome.kept ?? 0) - (outcome.deferred ?? 0) - (outcome.lost ?? 0) - (outcome.inMemory ?? 0), 0)
        result.refused += outcome.refused
        result.failed += outcome.failed
        // The active objects a source left in place, see placement.rebalance.activeObjects; a source which predates it
        // reports none
        result.kept += outcome.kept ?? 0
        // The objects which stay because their new member restores too much already: the next round tries again
        result.deferred += outcome.deferred ?? 0

        if (this.#usesLoads) {
          result.inMemory += outcome.inMemory ?? 0
        }

        for (const memberId of outcome.others ?? []) {
          evacuated.add(memberId)
        }

        if (byLoad) {
          result.movedLoad += outcome.load ?? 0
          left.set(source, (left.get(source) ?? 0) + outcome.moved)
          arrived.set(target, (arrived.get(target) ?? 0) + outcome.moved)
        }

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
  // Reads the load of a member into it, null when the member cannot tell or does not answer within a third of the
  // interval, 5 seconds at most
  async #readLoads (member, interval) {
    let timer
    const timeout = new Promise(resolve => {
      timer = setTimeout(() => resolve(null), Math.min(kLoadsTimeout, Math.max(Math.floor(interval / 3), 100)))
      timer.unref()
    })

    // A request which did not answer in time is not made again, nor awaited again: until it settles, the member has no
    // load, at once. A member which never answers thus holds one request, with one handler, and the rounds which follow
    // do not wait for it.
    let pending = this.#pendingLoads.get(member.memberId)

    if (pending?.timedOut) {
      clearTimeout(timer)
      member.loads = null
      return
    }

    if (!pending) {
      pending = { request: this.#requestLoads({ from: member.memberId }), timedOut: false }
      this.#pendingLoads.set(member.memberId, pending)

      const settle = () => {
        if (this.#pendingLoads.get(member.memberId) === pending) {
          this.#pendingLoads.delete(member.memberId)
        }
      }

      pending.request.then(settle, settle)
    }

    try {
      const loads = await Promise.race([pending.request, timeout.then(() => kTimedOut)])

      if (loads === kTimedOut) {
        pending.timedOut = true
        member.loads = null
        this.#logger.debug({ memberId: member.memberId }, 'A member did not report its load in time.')
      } else {
        member.loads = loads
      }
    } catch (err) {
      member.loads = null
      this.#logger.debug({ err: ensureLoggableError(err), memberId: member.memberId }, 'Cannot read the load of a member.')
    } finally {
      clearTimeout(timer)
    }
  }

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
