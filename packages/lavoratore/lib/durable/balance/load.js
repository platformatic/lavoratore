// The "load" policy of the rebalancer, see docs/design/rebalance-by-load.md: as "even", plus a pass which evens out the
// load of the members, i.e. the CPU time of the events of their objects, in cores (see Instance.sampleLoad()).
//
// members are those of "even", each with loads, the load of its objects by namespace key, { [keyId]: cores }, or null
// when the member could not report it, i.e. it runs a version of Lavoratore without the load or did not answer in
// time: such a member is left out of the pass by load, as a source and as a target, since it would look idle.
//
// Returns the moves to make now, as "even". The moves of the pass by load have a load, the load the source should give
// away, a maxLoad, the most it may give when its objects are heavier than that, and a count, the most objects it can
// move for it: the source picks the objects, see selectByLoad(). There are
// three passes, the first and the last being those of "even":
//
// 1. Evacuation: the objects of the members which are not targets go to the targets.
// 2. Load: for each namespace, the members above mean * (1 + tolerance) of the load give to those below
//    mean * (1 - tolerance), the most loaded to the least loaded, what brings the nearer of the two to the mean, and no
//    more than what leaves the target with as much load as the source over all the namespaces, whether the moves
//    planned before it are made or not. The members which receive the objects of an evacuation in this round are
//    not targets: those objects bring a load which is not in the figures yet. A namespace whose most
//    and least loaded members differ by less than minLoad is left alone: below that the differences are noise, and a
//    move costs a restore.
// 3. Balance: the targets even out the number of their objects, which is what spreads the objects nobody uses. These
//    moves have a load of zero: the source gives only the objects without load, i.e. those which are not in memory or
//    which nobody calls. An object in use would take its load with it, to a member the pass by load may have left
//    alone for being busy with other objects.
//
// The moves of the first and of the last pass are at most maxMovesPerRound in all, and so are those of the pass by
// load on their own. The latter are an upper bound: a source moves only the objects which carry the load, and none
// when they are in use. So the passes by load and by count are planned from the same objects, and the rebalancer,
// which makes the moves in this order, settles them as it goes: the objects a move by load really moved are taken off
// the moves by count of the same members which follow, and it stops once maxMovesPerRound objects moved. A source
// which keeps its busy objects thus leaves the moves of the round to the objects nobody uses, and one which gives them
// is not asked for the same objects twice.
import { isRestricted } from '../utilization.js'
import { createPlan, defaults as evenDefaults, planBalance, planEvacuation, validate, planRelief } from './even.js'

export const defaults = { ...evenDefaults, minLoad: 0.05, maxObjectsPerLoadMove: 4, busyUtilization: 0.8 }

// The policy needs the load of each member, which the rebalancer asks them for
export const usesLoads = true

// The members whose load is known, with their total load over the namespaces: what a move may not make worse
function totalLoads (members) {
  const totals = new Map()

  for (const member of members) {
    if (member.loads !== null && member.loads !== undefined) {
      totals.set(member.memberId, Object.values(member.loads).reduce((sum, load) => sum + load, 0))
    }
  }

  return totals
}

function planLoad (state, { tolerance, minLoad, maxObjectsPerLoadMove, maxMovesPerRound, evacuated, restricted, busy, report }) {
  const totals = totalLoads(state.members)
  // A move planned is not a move made: a source can keep its objects, i.e. those holding WebSockets, and then neither
  // its load went down nor the one of its target went up. So a member is judged as a target by the most its load can
  // be, with what it is planned to receive and nothing taken off, and as a source by the least, with what it is planned
  // to give and nothing added. Whatever the moves before it did, a move then leaves its target no busier than its
  // source.
  const received = new Map(totals)
  const given = new Map(totals)
  // The moves of this pass are an upper bound, since a source moves only the objects which carry the load, and none if
  // they are in use. They are not taken from the moves of the round, which would leave none for the pass by count when
  // a source keeps its objects: the rebalancer stops asking once the moves of the round were really made.
  let allowance = maxMovesPerRound

  for (const { keyId, targets, loads: counts } of state.namespaces) {
    if (allowance === 0) {
      break
    }

    const known = targets.filter(member => totals.has(member.memberId))

    if (known.length < 2) {
      continue
    }

    const loads = new Map(known.map(member => [member.memberId, member.loads[keyId] ?? 0]))
    const total = known.reduce((sum, member) => sum + loads.get(member.memberId), 0)
    const mean = total / known.length
    const high = mean * (1 + tolerance)
    const low = mean * (1 - tolerance)
    // Among the members which give, the busy ones are served first, see docs/design/busy-members.md: the moves of a
    // round go to them when there are not enough for all
    const descending = (a, b) => Number(busy.has(b.memberId)) - Number(busy.has(a.memberId)) || loads.get(b.memberId) - loads.get(a.memberId) || a.memberId.localeCompare(b.memberId)
    const ascending = (a, b) => loads.get(a.memberId) - loads.get(b.memberId) || received.get(a.memberId) - received.get(b.memberId) || a.memberId.localeCompare(b.memberId)

    // Each member exchanges once per round and namespace: the load a source gives is an estimate until it moved the
    // objects
    const paired = new Set()

    for (const source of known.filter(member => loads.get(member.memberId) > high).sort(descending)) {
      if (allowance === 0) {
        break
      }

      const from = loads.get(source.memberId)
      const available = counts.get(source.memberId) ?? 0

      if (paired.has(source.memberId) || available <= 0) {
        continue
      }

      // The least loaded members for this namespace come first. A member which is restricted, i.e. busy by its event
      // loop or of unknown utilization, receives no object for its load, whatever the loads of its objects say: they
      // do not see all the work of its threads.
      const qualifying = known.filter(member => member !== source && !paired.has(member.memberId) && !evacuated.has(member.memberId) && loads.get(member.memberId) < low)
      const receivers = qualifying.filter(member => !restricted.has(member.memberId)).sort(ascending)

      if (qualifying.length > 0 && receivers.length === 0) {
        report.load++
      }

      for (const target of receivers) {
        const to = loads.get(target.memberId)

        if (from - to < minLoad) {
          break
        }

        // A member idle for this namespace can be the busiest one with the objects of the others: the move may not
        // leave its target with more load, in all, than its source
        const room = (given.get(source.memberId) - received.get(target.memberId)) / 2
        const amount = Math.min(from - mean, mean - to, room)

        // A move which gives no load is not one: with a load of zero it would be taken for a move by count. What is
        // too small to be worth a move is what the source may give, not its share: with many idle members the share
        // is small, and one object within room still lowers the load of the busiest member.
        if (!(amount > 0 && room >= minLoad / 2)) {
          continue
        }

        const count = Math.min(allowance, maxObjectsPerLoadMove, available)
        // The source gives objects, not load: what it is asked for is amount, and it may give up to room when its
        // objects are heavier, which still leaves the target no busier than itself. So room is what is reserved.
        const move = state.move(source.memberId, target.memberId, keyId, 'load', count, false)
        move.load = amount
        move.maxLoad = room
        allowance -= count

        loads.set(source.memberId, from - amount)
        loads.set(target.memberId, to + amount)
        given.set(source.memberId, given.get(source.memberId) - room)
        received.set(target.memberId, received.get(target.memberId) + room)
        paired.add(source.memberId)
        paired.add(target.memberId)
        break
      }
    }
  }
}

// report, when given, is filled with what was not planned: { load, count }, the moves by load whose only targets were
// restricted, and the moves by count to a restricted member from a source which cannot give only the objects which are
// not in memory.
export function plan (members, options = {}) {
  const { tolerance, maxMovesPerRound, maxPlannedMoves = maxMovesPerRound, maxReliefMovesPerRound, round, minLoad, maxObjectsPerLoadMove, busyUtilization, report = { load: 0, count: 0 } } = { ...defaults, ...options }
  validate({ tolerance, maxMovesPerRound, round }, 'load')

  if (!(minLoad >= 0) || !(Number.isInteger(maxObjectsPerLoadMove) && maxObjectsPerLoadMove > 0)) {
    throw new TypeError('The minLoad of the "load" policy must be a non-negative number, and maxObjectsPerLoadMove a positive integer.')
  }

  if (!(busyUtilization >= 0 && busyUtilization <= 1)) {
    throw new TypeError('The busyUtilization of the "load" policy must be a number between 0 and 1.')
  }

  report.load = 0
  report.count = 0

  // The members which are busy, by the event loop utilization of their busiest thread, and those which are restricted:
  // the busy ones and those whose utilization is not known
  const busy = new Set(members.filter(member => typeof member.utilization === 'number' && member.utilization > busyUtilization).map(member => member.memberId))
  const restricted = new Set(members.filter(member => isRestricted(member.utilization, busyUtilization)).map(member => member.memberId))

  const state = createPlan(members, { maxMovesPerRound: Math.max(maxPlannedMoves, maxMovesPerRound), round })
  planEvacuation(state, { avoid: restricted })
  planRelief(state, { maxReliefMovesPerRound, busyUtilization })
  // The members which receive the objects of an evacuation receive their load too, which nobody knows yet: they are
  // given no more load in this round. So are the ones which receive the objects a saturated member makes room with.
  const evacuated = new Set(state.moves().filter(move => move.evacuation || move.relief).map(move => move.to))
  planLoad(state, { tolerance, minLoad, maxObjectsPerLoadMove, maxMovesPerRound, evacuated, restricted, busy, report })
  planBalance(state, tolerance, { cold: true, restricted, canGiveInactive: member => member.features?.includes('inactive-moves') === true, report })

  return state.moves()
}
