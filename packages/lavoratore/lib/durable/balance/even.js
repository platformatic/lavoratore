import { isRestricted } from '../utilization.js'

// The "even" policy of the rebalancer, see docs/design/move-and-rebalance.md: it plans the moves which spread the objects
// of each namespace evenly over the members which can receive them, preferring the newest deployment.
//
// members: [{ memberId, draining, promoted, namespaces, deployment, objects }], where namespaces lists the namespace keys
// the member hosts (null for every namespace), promoted is false for a member which cannot receive objects yet (a staged
// deployment), deployment is { id, admission } (null when unknown, see DurableObjectHost) and objects counts the objects
// placed on the member by namespace key, { [keyId]: count }, from its owned set.
//
// Returns the moves to make now, [{ from, to, keyId, count, evacuation }], at most maxMovesPerRound objects in all, in
// two passes, evacuation telling the moves of the first from those of the second:
//
// 1. Evacuation: the objects of the members which are not targets (draining, not promoted, or of an older deployment than
//    the newest one hosting the namespace) go to the targets, the least loaded first, so that the members of a new
//    deployment, which start empty, fill up evenly.
// 2. Balance: among the targets, the members above mean * (1 + tolerance) give objects to those below
//    mean * (1 - tolerance), the most loaded to the least loaded, as long as the two differ by more than one object, so
//    that two rounds never move an object back and forth.
//
// The first pass runs for every namespace before the second runs for any, and both visit the namespaces from one which
// changes with round, the number of the round: see plan().
//
// A namespace whose only eligible host is the member holding its objects is left alone. The policy chooses counts, not
// objects: the source picks the objects to move, see Rebalancer.
export const defaults = { tolerance: 0.2, maxMovesPerRound: 20, maxReliefMovesPerRound: 100, busyUtilization: 0.8, round: 0 }

// The objects of one move of the pass which makes room, see planRelief()
const kReliefTurn = 10

function hosts (member, keyId) {
  return member.namespaces === null || member.namespaces === undefined || member.namespaces.includes(keyId)
}

function admissionOf (member) {
  return member.deployment?.admission ?? 0
}

// The members which can receive the objects of a namespace: live, hosting it, promoted and not draining, among those of
// the newest deployment
function targetsOf (members, keyId) {
  const eligible = members.filter(member => !member.draining && member.promoted !== false && hosts(member, keyId))

  if (eligible.length === 0) {
    return []
  }

  const newest = Math.max(...eligible.map(admissionOf))
  return eligible.filter(member => admissionOf(member) === newest)
}

function byLoad (loads, ascending) {
  return (a, b) => {
    const difference = loads.get(a.memberId) - loads.get(b.memberId)
    return (ascending ? difference : -difference) || a.memberId.localeCompare(b.memberId)
  }
}

// The state of a plan: the namespaces in the order they are visited, each with the members which can receive its
// objects and the objects placed on each member, the moves planned so far and the moves left for the round
export function createPlan (members, { maxMovesPerRound, round }) {
  const keyIds = new Set()

  for (const member of members) {
    for (const [keyId, count] of Object.entries(member.objects ?? {})) {
      if (count > 0) {
        keyIds.add(keyId)
      }
    }
  }

  // The namespaces are visited from one which changes with the round. The moves planned are requests: a source can
  // refuse them, or leave its active objects in place, and the policy only sees the same distribution again at the next
  // round. Always starting from the same namespace would let one which makes no progress take the moves of every round.
  const sorted = Array.from(keyIds).sort()
  const start = sorted.length === 0 ? 0 : ((round % sorted.length) + sorted.length) % sorted.length
  const order = sorted.slice(start).concat(sorted.slice(0, start))

  const namespaces = order.map(keyId => {
    const targets = targetsOf(members, keyId)
    return {
      keyId,
      targets,
      targetIds: new Set(targets.map(member => member.memberId)),
      loads: new Map(members.map(member => [member.memberId, member.objects?.[keyId] ?? 0]))
    }
  })

  const moves = new Map()

  return {
    members,
    namespaces,
    budget: maxMovesPerRound,
    // The moves of a kind between two members for a namespace are one move, with their count. A move which is not
    // charged does not take from the moves of the round: see the pass by load of the "load" policy.
    move (from, to, keyId, kind, count = 1, charged = true) {
      const key = `${from}\n${to}\n${keyId}\n${kind}`
      const entry = moves.get(key) ?? { from, to, keyId, count: 0, evacuation: kind === 'evacuation' }
      entry.count += count
      moves.set(key, entry)

      if (charged) {
        this.budget -= count
      }

      return entry
    },
    moves: () => Array.from(moves.values())
  }
}

// Pass 1, for every namespace before any balance: the members which are not targets give everything away, the most
// loaded first. A member which has to be emptied does not wait for the balance of another namespace.
//
// avoid, for the "load" policy, is the set of the members which are restricted, i.e. busy or of unknown utilization,
// see docs/design/busy-members.md: the objects go to the other targets, and to all of them when every one is
// restricted, since they have to go somewhere.
export function planEvacuation (state, { avoid = null } = {}) {
  for (const { keyId, targets, targetIds, loads } of state.namespaces) {
    if (state.budget === 0) {
      break
    }

    const sources = state.members.filter(member => !targetIds.has(member.memberId) && loads.get(member.memberId) > 0).sort(byLoad(loads, false))

    for (const source of sources) {
      const open = avoid === null ? targets : targets.filter(target => !avoid.has(target.memberId))
      const receivers = open.length > 0 ? open : targets

      // Without a target, the objects stay where they are: the drain of the member reports them as blocked
      while (state.budget > 0 && loads.get(source.memberId) > 0 && receivers.length > 0) {
        const target = receivers.slice().sort(byLoad(loads, true))[0]
        loads.set(source.memberId, loads.get(source.memberId) - 1)
        loads.set(target.memberId, loads.get(target.memberId) + 1)
        state.move(source.memberId, target.memberId, keyId, 'evacuation')
      }
    }
  }
}

// The pass which makes room on the saturated members, after the evacuation and before any balance, see
// docs/design/saturation-relief.md. Each member tells its pressure, { give, room }, see memberPressure(): give counts,
// by namespace, the objects a saturated member wants elsewhere, i.e. the ones it left out for lack of room and the
// ones it holds above the level it should come down to, and room how many objects a member can receive.
//
// A member which gives sends them to the targets of the namespace which have room, the one with the most first. A
// target which is busy, or whose utilization is not known, receives none: these objects are in use. A member whose
// pressure is not known, i.e. of a version before it, neither gives nor receives.
//
// The moves have their own limit for the round, maxReliefMovesPerRound: most of them move a placement and nothing
// else, and they are what ends the evictions of the members which give.
export function planRelief (state, { maxReliefMovesPerRound, busyUtilization }) {
  let budget = maxReliefMovesPerRound
  const room = new Map()

  for (const member of state.members) {
    if (member.pressure && !isRestricted(member.utilization, busyUtilization)) {
      room.set(member.memberId, member.pressure.room ?? Infinity)
    }
  }

  for (const { keyId, targets, targetIds, loads } of state.namespaces) {
    // The members which are emptied give everything away already
    const sources = state.members
      .filter(member => targetIds.has(member.memberId) && member.pressure?.give?.[keyId] > 0)
      .sort((a, b) => b.pressure.give[keyId] - a.pressure.give[keyId] || a.memberId.localeCompare(b.memberId))

    for (const source of sources) {
      let left = Math.min(source.pressure.give[keyId], loads.get(source.memberId))

      while (budget > 0 && left > 0) {
        const target = targets
          .filter(member => member.memberId !== source.memberId && room.get(member.memberId) > 0)
          .sort((a, b) => room.get(b.memberId) - room.get(a.memberId) || a.memberId.localeCompare(b.memberId))[0]

        if (!target) {
          break
        }

        // In turns of a few objects, so that the members with room fill up together
        const count = Math.min(left, budget, room.get(target.memberId), kReliefTurn)
        loads.set(source.memberId, loads.get(source.memberId) - count)
        loads.set(target.memberId, loads.get(target.memberId) + count)
        room.set(target.memberId, room.get(target.memberId) - count)
        state.move(source.memberId, target.memberId, keyId, 'relief', count, false).relief = true
        left -= count
        budget -= count
      }
    }
  }
}

// Pass 2: the targets even out their objects, counting what the first pass gives them. With cold, for the "load"
// policy, the moves carry a load of zero: their sources give only the objects without load.
//
// restricted, for the "load" policy too, is the set of the members which are restricted: an object without load can
// still be work, so a move to one of them is inactive, i.e. its source gives only the objects which are not in memory,
// whose move changes their placement and nothing else. A source which cannot do that, see canGiveInactive(member), is
// not asked: the namespace is left for a round in which its member is not restricted, and report.count counts it.
//
// The members which are saturated, see planRelief(), receive nothing here: they are giving objects away to make room.
export function planBalance (state, tolerance, { cold = false, restricted = null, canGiveInactive = () => true, report = null } = {}) {
  const saturated = new Set(state.members.filter(member => Object.keys(member.pressure?.give ?? {}).length > 0).map(member => member.memberId))

  for (const { keyId, targets, loads } of state.namespaces) {
    if (state.budget === 0) {
      break
    }

    if (targets.length < 2) {
      continue
    }

    const total = targets.reduce((sum, member) => sum + loads.get(member.memberId), 0)
    const mean = total / targets.length
    const high = mean * (1 + tolerance)
    const low = mean * (1 - tolerance)

    while (state.budget > 0) {
      const ranked = targets.slice().sort(byLoad(loads, false))
      const open = ranked.filter(member => !saturated.has(member.memberId))
      const most = ranked[0]
      const least = open[open.length - 1]

      if (!least) {
        break
      }

      const difference = loads.get(most.memberId) - loads.get(least.memberId)

      if (!(loads.get(most.memberId) > high && loads.get(least.memberId) < low && difference > 1)) {
        break
      }

      const inactive = restricted !== null && restricted.has(least.memberId)

      if (inactive && !canGiveInactive(most)) {
        if (report) {
          report.count++
        }

        break
      }

      loads.set(most.memberId, loads.get(most.memberId) - 1)
      loads.set(least.memberId, loads.get(least.memberId) + 1)
      const move = state.move(most.memberId, least.memberId, keyId, 'balance')

      if (cold) {
        move.load = 0
      }

      if (inactive) {
        move.inactive = true
      }
    }
  }
}

export function validate ({ tolerance, maxMovesPerRound, round }, policy) {
  if (!(tolerance >= 0) || !(Number.isInteger(maxMovesPerRound) && maxMovesPerRound > 0) || !Number.isInteger(round)) {
    throw new TypeError(`The tolerance of the "${policy}" policy must be a non-negative number, maxMovesPerRound a positive integer and round an integer.`)
  }
}

export function plan (members, options = {}) {
  const { tolerance, maxMovesPerRound, maxPlannedMoves = maxMovesPerRound, maxReliefMovesPerRound, busyUtilization, round } = { ...defaults, ...options }
  validate({ tolerance, maxMovesPerRound, round }, 'even')

  // maxPlannedMoves, when the rebalancer gives it, is what the round may move with the objects which are not in memory,
  // see Rebalancer: the moves are planned up to it, and the rebalancer counts the objects in memory as they move
  const state = createPlan(members, { maxMovesPerRound: Math.max(maxPlannedMoves, maxMovesPerRound), round })
  planEvacuation(state)
  planRelief(state, { maxReliefMovesPerRound, busyUtilization })
  planBalance(state, tolerance)

  return state.moves()
}
