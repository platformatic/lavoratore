import { deepStrictEqual, throws } from 'node:assert'
import { test } from 'node:test'
import { createPlan, plan, planRelief } from '../lib/durable/balance/even.js'

function member (memberId, objects, { draining = false, promoted = true, namespaces = null, admission = 1 } = {}) {
  return { memberId, draining, promoted, namespaces, deployment: { id: `d${admission}`, admission }, objects }
}

test('balanced members, and members within the tolerance, need no move', () => {
  deepStrictEqual(plan([member('a', { ns: 10 }), member('b', { ns: 10 })]), [])
  deepStrictEqual(plan([member('a', { ns: 11 }), member('b', { ns: 9 })]), [])
  deepStrictEqual(plan([member('a', { ns: 1 }), member('b', {})]), [])
  deepStrictEqual(plan([]), [])
})

test('a member which joined receives objects until the members are within the tolerance', () => {
  // Loads 20 and 0: the mean is 10, and the moves stop once the members are within 20% of it, at 12 and 8
  deepStrictEqual(plan([member('a', { ns: 20 }), member('b', {})]), [{ from: 'a', to: 'b', keyId: 'ns', count: 8, evacuation: false }])
  // Loads 100 and 0: the mean is 50, and 20 moves are allowed per round
  deepStrictEqual(plan([member('a', { ns: 100 }), member('b', {})]), [{ from: 'a', to: 'b', keyId: 'ns', count: 20, evacuation: false }])
  deepStrictEqual(plan([member('a', { ns: 100 }), member('b', {})], { maxMovesPerRound: 5 }), [{ from: 'a', to: 'b', keyId: 'ns', count: 5, evacuation: false }])
  // With a tolerance of 0.5 around a mean of 10, members between 5 and 15 are left alone
  deepStrictEqual(plan([member('a', { ns: 14 }), member('b', { ns: 6 })], { tolerance: 0.5 }), [])
  deepStrictEqual(plan([member('a', { ns: 16 }), member('b', { ns: 4 })], { tolerance: 0.5 }), [{ from: 'a', to: 'b', keyId: 'ns', count: 1, evacuation: false }])
})

test('the most loaded members give to the least loaded ones, one object at a time', () => {
  // The mean is 4: c receives until it is the most loaded of the two others, then b receives once, which leaves 4, 4, 4
  deepStrictEqual(plan([member('a', { ns: 9 }), member('b', { ns: 3 }), member('c', { ns: 0 })]), [
    { from: 'a', to: 'c', keyId: 'ns', count: 4, evacuation: false },
    { from: 'a', to: 'b', keyId: 'ns', count: 1, evacuation: false }
  ])
})

test('draining and unpromoted members are evacuated into the others, evenly', () => {
  deepStrictEqual(plan([member('a', { ns: 6 }, { draining: true }), member('b', { ns: 2 }), member('c', {})]), [
    { from: 'a', to: 'c', keyId: 'ns', count: 4, evacuation: true },
    { from: 'a', to: 'b', keyId: 'ns', count: 2, evacuation: true }
  ])
  deepStrictEqual(plan([member('a', { ns: 2 }, { promoted: false }), member('b', {})]), [{ from: 'a', to: 'b', keyId: 'ns', count: 2, evacuation: true }])
  // Nothing goes to a draining member
  deepStrictEqual(plan([member('a', { ns: 10 }), member('b', {}, { draining: true })]), [])
})

test('the objects of an older deployment move to the members of the newest one', () => {
  deepStrictEqual(plan([member('a', { ns: 4 }, { admission: 1 }), member('b', { ns: 4 }, { admission: 1 }), member('c', {}, { admission: 2 }), member('d', {}, { admission: 2 })]), [
    { from: 'a', to: 'c', keyId: 'ns', count: 2, evacuation: true },
    { from: 'a', to: 'd', keyId: 'ns', count: 2, evacuation: true },
    { from: 'b', to: 'c', keyId: 'ns', count: 2, evacuation: true },
    { from: 'b', to: 'd', keyId: 'ns', count: 2, evacuation: true }
  ])
  // Members which advertise no deployment count as the oldest one
  deepStrictEqual(plan([{ memberId: 'a', draining: false, namespaces: null, deployment: null, objects: { ns: 2 } }, member('b', {}, { admission: 1 })]), [{ from: 'a', to: 'b', keyId: 'ns', count: 2, evacuation: true }])
})

test('a namespace with no other host stays where it is', () => {
  deepStrictEqual(plan([member('a', { ns: 10 }, { namespaces: ['ns'] }), member('b', {}, { namespaces: ['other'] })]), [])
  deepStrictEqual(plan([member('a', { ns: 10 }, { draining: true, namespaces: ['ns'] }), member('b', {}, { namespaces: ['other'] })]), [])
  // The newest deployment hosts another namespace only: the objects stay with the members hosting theirs
  deepStrictEqual(plan([member('a', { ns: 10 }, { namespaces: ['ns'], admission: 1 }), member('b', { ns: 10 }, { namespaces: ['ns'], admission: 1 }), member('c', {}, { namespaces: ['other'], admission: 2 })]), [])
})

test('the moves of a round are shared by the namespaces', () => {
  // n1 reaches the tolerance (18 and 12) after 12 moves, which leaves 8 for n2
  deepStrictEqual(plan([member('a', { n1: 30, n2: 30 }), member('b', {})], { maxMovesPerRound: 20 }), [
    { from: 'a', to: 'b', keyId: 'n1', count: 12, evacuation: false },
    { from: 'a', to: 'b', keyId: 'n2', count: 8, evacuation: false }
  ])
})

test('evacuations are planned for every namespace before any balance', () => {
  // n1 only needs balancing, n2 has to leave a draining member: with one move, it goes to n2
  const members = [member('a', { n1: 10 }), member('b', {}), member('c', { n2: 3 }, { draining: true })]
  deepStrictEqual(plan(members, { maxMovesPerRound: 1 }), [{ from: 'c', to: 'a', keyId: 'n2', count: 1, evacuation: true }])

  // With moves to spare, the evacuation is complete before the balance of n1 takes what is left
  deepStrictEqual(plan(members, { maxMovesPerRound: 5 }), [
    { from: 'c', to: 'a', keyId: 'n2', count: 2, evacuation: true },
    { from: 'c', to: 'b', keyId: 'n2', count: 1, evacuation: true },
    { from: 'a', to: 'b', keyId: 'n1', count: 2, evacuation: false }
  ])
})

test('the namespace the plan starts from changes with the round', () => {
  // Both namespaces need balancing and a round has one move: a source which moves nothing, i.e. one keeping its
  // active objects in place, leaves the distribution as it is, and must not take the move of every round
  const members = [member('a', { n1: 10, n2: 10 }), member('b', {})]
  const first = keyId => [{ from: 'a', to: 'b', keyId, count: 1, evacuation: false }]

  deepStrictEqual(plan(members, { maxMovesPerRound: 1 }), first('n1'))
  deepStrictEqual(plan(members, { maxMovesPerRound: 1, round: 0 }), first('n1'))
  deepStrictEqual(plan(members, { maxMovesPerRound: 1, round: 1 }), first('n2'))
  deepStrictEqual(plan(members, { maxMovesPerRound: 1, round: 2 }), first('n1'))
  deepStrictEqual(plan(members, { maxMovesPerRound: 1, round: 7 }), first('n2'))

  // The same for evacuations, which a source can refuse too
  const draining = [member('a', { n1: 2, n2: 2 }, { draining: true }), member('b', {})]
  deepStrictEqual(plan(draining, { maxMovesPerRound: 1, round: 0 }), [{ from: 'a', to: 'b', keyId: 'n1', count: 1, evacuation: true }])
  deepStrictEqual(plan(draining, { maxMovesPerRound: 1, round: 1 }), [{ from: 'a', to: 'b', keyId: 'n2', count: 1, evacuation: true }])
})

test('the options are validated', () => {
  throws(() => plan([], { tolerance: -1 }), TypeError)
  throws(() => plan([], { maxMovesPerRound: 0 }), TypeError)
})

test('a saturated member gives the objects it has no room for to the members with room', () => {
  const pressed = (memberId, objects, pressure, extra = {}) => ({ ...member(memberId, objects, extra), pressure, utilization: extra.utilization ?? 0.1 })
  const relief = (members, options = {}) => {
    const state = createPlan(members, { maxMovesPerRound: 20, round: 0 })
    planRelief(state, { maxReliefMovesPerRound: 100, busyUtilization: 0.8, ...options })
    return state.moves().map(({ from, to, keyId, count, relief }) => ({ from, to, keyId, count, relief }))
  }

  // The members with room fill up together, a few objects at a time, the one with the most room first
  deepStrictEqual(relief([
    pressed('a', { ns: 100 }, { give: { ns: 30 }, room: 0 }),
    pressed('b', { ns: 100 }, { give: {}, room: 25 }),
    pressed('c', { ns: 100 }, { give: {}, room: 20 })
  ]), [
    { from: 'a', to: 'b', keyId: 'ns', count: 20, relief: true },
    { from: 'a', to: 'c', keyId: 'ns', count: 10, relief: true }
  ])

  // No more than the room there is, nor than the limit of the round
  deepStrictEqual(relief([pressed('a', { ns: 100 }, { give: { ns: 30 }, room: 0 }), pressed('b', {}, { give: {}, room: 4 })]), [{ from: 'a', to: 'b', keyId: 'ns', count: 4, relief: true }])
  deepStrictEqual(relief([pressed('a', { ns: 100 }, { give: { ns: 30 }, room: 0 }), pressed('b', {}, { give: {}, room: Infinity })], { maxReliefMovesPerRound: 12 }), [{ from: 'a', to: 'b', keyId: 'ns', count: 12, relief: true }])

  // Not to a member which is busy, whose utilization is not known, which is saturated too, or which does not tell
  deepStrictEqual(relief([
    pressed('a', { ns: 100 }, { give: { ns: 30 }, room: 0 }),
    pressed('busy', {}, { give: {}, room: 50 }, { utilization: 0.9 }),
    { ...pressed('started', {}, { give: {}, room: 50 }), utilization: null },
    pressed('full', { ns: 100 }, { give: { ns: 5 }, room: 0 }),
    member('old', {})
  ]), [])

  // A member which is emptied is evacuated, and a member of an older deployment receives nothing
  deepStrictEqual(relief([
    pressed('a', { ns: 100 }, { give: { ns: 30 }, room: 0 }, { draining: true }),
    pressed('b', {}, { give: {}, room: 50 })
  ]), [])
  deepStrictEqual(relief([
    pressed('a', { ns: 100 }, { give: { ns: 30 }, room: 0 }, { admission: 2 }),
    pressed('b', {}, { give: {}, room: 50 }, { admission: 1 })
  ]), [])

  // The policy plans it after the evacuation and before the balance, which counts what it moves
  deepStrictEqual(plan([
    pressed('a', { ns: 10 }, { give: { ns: 4 }, room: 0 }),
    pressed('b', { ns: 10 }, { give: {}, room: 50 })
  ]), [{ from: 'a', to: 'b', keyId: 'ns', count: 4, evacuation: false, relief: true }])
})
