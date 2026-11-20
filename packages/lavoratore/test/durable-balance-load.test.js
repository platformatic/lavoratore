import { deepStrictEqual, ok, strictEqual, throws } from 'node:assert'
import { test } from 'node:test'
import { plan, usesLoads } from '../lib/durable/balance/load.js'
import { isCold, selectByLoad, selectObjects } from '../lib/durable/balance/select.js'

// A member which is not busy, unless told: utilization is the event loop utilization of its busiest thread
function member (memberId, objects, loads, { draining = false, promoted = true, admission = 1, utilization = 0.1, features = ['owned-index', 'inactive-moves'] } = {}) {
  return { memberId, draining, promoted, namespaces: null, deployment: { id: `d${admission}`, admission }, objects, loads, utilization, features }
}

const near = (actual, expected) => Math.abs(actual - expected) < 1e-9

test('the policy asks for the load of the members', () => {
  strictEqual(usesLoads, true)
})

test('a loaded member gives load to an idle one, whatever their numbers of objects', () => {
  // The same objects, all the load on a: by count nothing would move
  const moves = plan([member('a', { ns: 10 }, { ns: 0.8 }), member('b', { ns: 10 }, { ns: 0 })])

  strictEqual(moves.length, 1)
  deepStrictEqual({ ...moves[0], load: undefined, maxLoad: undefined }, { from: 'a', to: 'b', keyId: 'ns', count: 4, evacuation: false, load: undefined, maxLoad: undefined })
  ok(near(moves[0].load, 0.4), `${moves[0].load}`)
})

test('members within the tolerance, or whose loads differ by less than minLoad, are left alone', () => {
  deepStrictEqual(plan([member('a', { ns: 10 }, { ns: 0.55 }), member('b', { ns: 10 }, { ns: 0.45 })]), [])
  // An idle application: the differences are noise
  deepStrictEqual(plan([member('a', { ns: 10 }, { ns: 0.03 }), member('b', { ns: 10 }, { ns: 0 })]), [])
  ok(plan([member('a', { ns: 10 }, { ns: 0.03 }), member('b', { ns: 10 }, { ns: 0 })], { minLoad: 0.01 }).length === 1)
})

test('the most loaded member gives to the least loaded, and each member exchanges once per round', () => {
  const moves = plan([member('a', { ns: 5 }, { ns: 0.9 }), member('b', { ns: 5 }, { ns: 0.6 }), member('c', { ns: 5 }, { ns: 0.2 }), member('d', { ns: 5 }, { ns: 0.1 })])

  // The mean is 0.45: a gives 0.35 to d, which brings d to the mean, then b gives 0.15 to c
  deepStrictEqual(moves.map(move => [move.from, move.to, move.count]), [['a', 'd', 4], ['b', 'c', 4]])
  ok(near(moves[0].load, 0.35) && near(moves[1].load, 0.15), JSON.stringify(moves))
})

test('a member which cannot report its load takes no part in the pass by load', () => {
  // b looks idle only because its load is unknown
  deepStrictEqual(plan([member('a', { ns: 10 }, { ns: 0.8 }), member('b', { ns: 10 }, null)]), [])

  const moves = plan([member('a', { ns: 10 }, { ns: 0.8 }), member('b', { ns: 10 }, null), member('c', { ns: 10 }, { ns: 0 })])
  deepStrictEqual(moves.map(move => [move.from, move.to]), [['a', 'c']])
})

test('evacuations come first, the load next, and the objects are balanced by count with the moves left', () => {
  const members = [
    member('a', { n1: 10 }, { n1: 0.8 }),
    member('b', { n1: 10, n2: 30 }, { n1: 0 }),
    member('c', { n3: 1 }, {}, { draining: true })
  ]
  const moves = plan(members, { maxMovesPerRound: 20 })

  deepStrictEqual(moves.map(move => [move.from, move.to, move.keyId, move.count, move.evacuation, !(move.load > 0)]), [
    // c is draining: its object leaves first
    ['c', 'a', 'n3', 1, true, true],
    // The load of n1
    ['a', 'b', 'n1', 4, false, false],
    // n2 is uneven by count, and takes the moves left
    ['b', 'a', 'n2', 12, false, true]
  ])

  // With two objects to leave, a and b both receive one, and no load moves until the next round
  const both = plan([members[0], members[1], member('c', { n3: 2 }, {}, { draining: true })])
  deepStrictEqual(both.filter(move => move.load > 0), [])

  // A draining member is not a target of the load either
  deepStrictEqual(plan([member('a', { ns: 5 }, { ns: 0.8 }), member('b', {}, { ns: 0 }, { draining: true })]), [])
})

test('a member which is busy with other objects is not given more load, and no more than leaves it level with its source', () => {
  const ofN1 = moves => moves.filter(move => move.load > 0 && move.keyId === 'n1').map(move => [move.from, move.to])

  // b has none of the load of n1, and is the busiest member with the objects of n2: the load of n1 does not go there
  const busy = [member('a', { n1: 5 }, { n1: 0.4 }), member('b', { n1: 5, n2: 5 }, { n1: 0, n2: 0.9 })]
  deepStrictEqual(ofN1(plan(busy)), [])

  // With an idle member, it goes there
  deepStrictEqual(ofN1(plan([...busy, member('c', { n1: 5 }, { n1: 0 })])), [['a', 'c']])

  // b has some load of its own: a gives what brings the two level in all, 0.15, not half of the load of n1
  const [move] = plan([member('a', { n1: 5 }, { n1: 0.8 }), member('b', { n1: 5, n2: 5 }, { n1: 0, n2: 0.5 })]).filter(move => move.load > 0 && move.keyId === 'n1')
  deepStrictEqual([move.from, move.to], ['a', 'b'])
  ok(near(move.load, 0.15), `${move.load}`)
})

test('a member planned to give its load away is not given more, since it may keep it', () => {
  // a has a core of n1, which it is asked to share with b, and c has the load of n2. If the objects of a hold
  // WebSockets its load stays, so nothing of n2 goes there: it goes to b, or nowhere
  const members = [member('a', { n1: 4, n2: 4 }, { n1: 1, n2: 0 }), member('b', { n1: 4, n2: 4 }, { n1: 0, n2: 0 }), member('c', { n1: 4, n2: 4 }, { n1: 0, n2: 0.6 })]
  const moves = plan(members).filter(move => move.load > 0)

  deepStrictEqual(moves.filter(move => move.to === 'a'), [])
  deepStrictEqual(moves.filter(move => move.keyId === 'n1').map(move => [move.from, move.to]), [['a', 'b']])

  // Nor is a member planned to receive some load taken for a source which has it: c gives by what it has now
  for (const move of moves.filter(move => move.from === 'c')) {
    ok(move.load <= 0.3 + 1e-9, `${move.load}`)
  }
})

test('the moves by load and by count of the same objects are both planned, for the rebalancer to settle', () => {
  // A member just joined: a has all the objects, all busy. Both passes want four of them on b, and the rebalancer takes
  // what the first one moved off the second
  const moves = plan([member('a', { ns: 8 }, { ns: 0.8 }), member('b', {}, { ns: 0 })])
  deepStrictEqual(moves.map(move => [move.from, move.to, move.count, move.load > 0]), [['a', 'b', 4, true], ['a', 'b', 4, false]])

  // The moves by load do not take from the moves of the round: with one move, a source which keeps its busy object
  // leaves it to the objects nobody uses
  const one = plan([member('a', { ns: 8 }, { ns: 0.8 }), member('b', {}, { ns: 0 })], { maxMovesPerRound: 1 })
  deepStrictEqual(one.map(move => [move.count, move.load > 0]), [[1, true], [1, false]])

  // A source has no more objects to give than it holds
  const [few] = plan([member('a', { ns: 2 }, { ns: 0.8 }), member('b', { ns: 2 }, { ns: 0 })])
  strictEqual(few.count, 2)
})

test('the moves by count give only the objects without load, and a move by load always gives some', () => {
  // With this policy the objects in use move for their load only: by count, a source gives the ones nobody calls
  const moves = plan([member('a', { ns: 10 }, { ns: 0 }), member('b', {}, { ns: 0 })])
  deepStrictEqual(moves, [{ from: 'a', to: 'b', keyId: 'ns', count: 4, evacuation: false, load: 0 }])

  // The evacuations are not limited
  const [evacuation] = plan([member('a', { ns: 2 }, { ns: 0.5 }, { draining: true }), member('b', {}, { ns: 0 })])
  deepStrictEqual([evacuation.evacuation, evacuation.load], [true, undefined])

  // Two members level in all, each with the load of one namespace: nothing can be given without making one busier, and
  // no move with a load of zero is planned for it, even when every difference counts
  const level = [member('a', { n1: 5, n2: 5 }, { n1: 0.4, n2: 0 }), member('b', { n1: 5, n2: 5 }, { n1: 0, n2: 0.4 })]
  deepStrictEqual(plan(level, { minLoad: 0 }), [])
})

const objectsOf = loads => new Map(loads.map((load, i) => [`o${i}`, { inflight: 0, webSockets: 0, lastUsed: i, load, moving: false }]))

test('two sources asked to give to the same member leave it no busier than themselves, whatever their objects', () => {
  // a and c each have 0.8 cores of their own namespace, b is idle
  const moves = plan([member('a', { n1: 4 }, { n1: 0.8 }), member('b', {}, {}), member('c', { n2: 4 }, { n2: 0.8 })]).filter(move => move.load > 0)
  deepStrictEqual(moves.map(move => move.to), ['b', 'b'])

  // The objects of a source in several sizes around what it is asked for: it gives at most maxLoad, and b, with what
  // both gave, is never busier than either is left
  for (const scale of [0.3, 0.7, 0.99, 1, 1.2, 1.45, 1.9]) {
    const left = []
    let received = 0

    for (const move of moves) {
      const heavy = Math.min(move.load * scale, 0.7)
      const objects = objectsOf([heavy, heavy / 3, 0.8 - heavy - heavy / 3])
      const result = selectByLoad({ owned: [...objects.keys()], activity: objects, recent: new Set(), count: move.count, load: move.load, maxLoad: move.maxLoad })

      ok(result.load <= move.maxLoad + 1e-9, `${result.load} given for at most ${move.maxLoad}`)
      received += result.load
      left.push(0.8 - result.load)
    }

    ok(received > 0, `Nothing moved at ${scale}`)
    ok(received <= Math.min(...left) + 1e-9, `b has ${received}, the sources ${left} at ${scale}`)
  }
})

test('a member whose objects are all heavier than its share still gives one to the members which join', () => {
  // a has three objects of 0.3 cores, and three idle members join: its share to give is the mean, 0.225, less than
  // any object. One object within what is safe, 0.45, is better than none
  const moves = plan([member('a', { ns: 3 }, { ns: 0.9 }), member('b', {}, { ns: 0 }), member('c', {}, { ns: 0 }), member('d', {}, { ns: 0 })]).filter(move => move.load > 0)
  strictEqual(moves.length, 1)
  ok(near(moves[0].load, 0.225) && near(moves[0].maxLoad, 0.45), `${moves[0].load} ${moves[0].maxLoad}`)

  const objects = objectsOf([0.3, 0.3, 0.3])
  const pick = options => selectByLoad({ owned: [...objects.keys()], activity: objects, recent: new Set(), count: 4, load: moves[0].load, maxLoad: moves[0].maxLoad, ...options })
  strictEqual(pick({}).selected.length, 1)
  ok(near(pick({}).load, 0.3))

  // With six idle members what is asked is less than half an object, 0.129: one still goes
  const [seven] = plan([member('a', { ns: 3 }, { ns: 0.9 }), ...['b', 'c', 'd', 'e', 'f', 'g'].map(id => member(id, {}, { ns: 0 }))]).filter(move => move.load > 0)
  ok(near(seven.load, 0.9 / 7) && near(seven.maxLoad, 0.45), `${seven.load} ${seven.maxLoad}`)
  const one = pick({ load: seven.load, maxLoad: seven.maxLoad })
  strictEqual(one.selected.length, 1)
  ok(near(one.load, 0.3))

  // And so with a light object which fits beside the heavy ones: it does not stand for the load asked
  const light = objectsOf([0.3, 0.3, 0.3, 0.01])
  deepStrictEqual(selectByLoad({ owned: [...light.keys()], activity: light, recent: new Set(), count: 4, load: seven.load, maxLoad: seven.maxLoad }).selected.length, 2)

  // The same with objects of 0.05 cores: the share of each member, 0.021, is below what is worth a move, and what the
  // source may give, 0.075, is not, so the move is planned and one object goes
  const [small] = plan([member('a', { ns: 3 }, { ns: 0.15 }), ...['b', 'c', 'd', 'e', 'f', 'g'].map(id => member(id, {}, { ns: 0 }))]).filter(move => move.load > 0)
  ok(near(small.load, 0.15 / 7) && near(small.maxLoad, 0.075), `${small.load} ${small.maxLoad}`)
  const tiny = objectsOf([0.05, 0.05, 0.05])
  strictEqual(selectByLoad({ owned: [...tiny.keys()], activity: tiny, recent: new Set(), count: 4, load: small.load, maxLoad: small.maxLoad }).selected.length, 1)

  // Never past what is safe
  deepStrictEqual(pick({ maxLoad: 0.29 }).selected, [])
  // Once most of what was asked is given, an object which would pass it by more is kept
  const most = objectsOf([0.25, 0.19])
  deepStrictEqual(selectByLoad({ owned: [...most.keys()], activity: most, recent: new Set(), count: 4, load: 0.2, maxLoad: 0.45 }).selected, ['o1'])
  // The lightest of the heavier objects is the one taken, after the ones which fit
  const mixed = objectsOf([0.4, 0.3, 0.05])
  deepStrictEqual(selectByLoad({ owned: [...mixed.keys()], activity: mixed, recent: new Set(), count: 4, load: 0.225, maxLoad: 0.45 }).selected, ['o2', 'o1'])
})

test('a member which receives the objects of an evacuation is given no load in the same round', () => {
  // old is being emptied, and its objects go to b, the member with the fewest; a has the load of n2
  const members = [
    member('old', { n1: 2 }, { n1: 0.7 }, { draining: true }),
    member('a', { n1: 6, n2: 4 }, { n1: 0, n2: 0.8 }),
    member('b', { n1: 1, n2: 4 }, { n1: 0, n2: 0 }),
    member('c', { n1: 6, n2: 4 }, { n1: 0, n2: 0 })
  ]
  const moves = plan(members)

  deepStrictEqual(moves.filter(move => move.evacuation).map(move => [move.from, move.to]), [['old', 'b']])
  // By its figures b is as idle as c, and comes first: the load of n2 goes to c
  deepStrictEqual(moves.filter(move => move.load > 0).map(move => [move.from, move.to, move.keyId]), [['a', 'c', 'n2']])
})

const byLoad = moves => moves.filter(move => move.load > 0).map(move => [move.from, move.to])

test('a member which is busy by its event loop, or whose utilization is not known, receives no load', () => {
  // By the loads of its objects b is idle, and its busiest thread is saturated by work they do not see
  const loaded = member('a', { ns: 5 }, { ns: 0.8 })
  const report = { load: 0, count: 0 }
  deepStrictEqual(byLoad(plan([loaded, member('b', { ns: 5 }, { ns: 0 }, { utilization: 0.95 })], { report })), [])
  deepStrictEqual(report, { load: 1, count: 0 })

  // A thread of b just started, or b runs a version which does not publish it: it could be saturated
  deepStrictEqual(byLoad(plan([loaded, member('b', { ns: 5 }, { ns: 0 }, { utilization: null })])), [])
  deepStrictEqual(byLoad(plan([loaded, { ...member('b', { ns: 5 }, { ns: 0 }), utilization: undefined }])), [])

  // At the threshold it is not busy, and with another member to go to the load goes there
  deepStrictEqual(byLoad(plan([loaded, member('b', { ns: 5 }, { ns: 0 }, { utilization: 0.8 })])), [['a', 'b']])
  deepStrictEqual(byLoad(plan([loaded, member('b', { ns: 5 }, { ns: 0 }, { utilization: 0.95 }), member('c', { ns: 5 }, { ns: 0 })], { report })), [['a', 'c']])
  deepStrictEqual(report, { load: 0, count: 0 })

  // The threshold is a setting
  deepStrictEqual(byLoad(plan([loaded, member('b', { ns: 5 }, { ns: 0 }, { utilization: 0.6 })], { busyUtilization: 0.5 })), [])
  throws(() => plan([], { busyUtilization: 1.5 }), TypeError)
})

test('a busy member still gives, and is served first among those which give', () => {
  // A busy member, and one whose utilization is not known, can give
  deepStrictEqual(byLoad(plan([member('a', { ns: 5 }, { ns: 0.8 }, { utilization: 0.95 }), member('b', { ns: 5 }, { ns: 0 })])), [['a', 'b']])
  deepStrictEqual(byLoad(plan([member('a', { ns: 5 }, { ns: 0.8 }, { utilization: null }), member('b', { ns: 5 }, { ns: 0 })])), [['a', 'b']])

  // Two members give, and the round has moves for one: the busy one, though the other has more load of the class
  const members = [
    member('a', { ns: 5 }, { ns: 0.9 }),
    member('b', { ns: 5 }, { ns: 0.7 }, { utilization: 0.9 }),
    member('c', { ns: 5 }, { ns: 0 }),
    member('d', { ns: 5 }, { ns: 0 })
  ]
  deepStrictEqual(byLoad(plan(members, { maxMovesPerRound: 4 })).map(([from]) => from), ['b'])
  deepStrictEqual(byLoad(plan(members)).map(([from]) => from), ['b', 'a'])

  // The tolerance is the same for a busy member: within it, nothing moves
  deepStrictEqual(byLoad(plan([member('a', { ns: 5 }, { ns: 0.55 }, { utilization: 0.95 }), member('b', { ns: 5 }, { ns: 0.45 })])), [])
})

test('a restricted member receives by count only the objects which are not in memory', () => {
  // b has far fewer objects: by count it should receive some, and it is busy
  const moves = plan([member('a', { ns: 20 }, { ns: 0 }), member('b', { ns: 2 }, { ns: 0 }, { utilization: 0.9 })])
  deepStrictEqual(moves.map(move => [move.from, move.to, move.load, move.inactive === true]), [['a', 'b', 0, true]])

  // To a member which is not restricted, the objects without load, in memory or not
  const free = plan([member('a', { ns: 20 }, { ns: 0 }), member('b', { ns: 2 }, { ns: 0 })])
  strictEqual(free[0].inactive, undefined)

  // A source which cannot give only the objects which are not in memory is not asked, and the round says so
  const report = { load: 0, count: 0 }
  const old = plan([member('a', { ns: 20 }, { ns: 0 }, { features: ['owned-index'] }), member('b', { ns: 2 }, { ns: 0 }, { utilization: 0.9 })], { report })
  deepStrictEqual(old, [])
  deepStrictEqual(report, { load: 0, count: 1 })

  // It still gives to a member which is not restricted
  strictEqual(plan([member('a', { ns: 20 }, { ns: 0 }, { features: ['owned-index'] }), member('b', { ns: 2 }, { ns: 0 })]).length, 1)
})

test('a member which is emptied avoids the restricted members when it can', () => {
  const old = member('old', { ns: 4 }, { ns: 0 }, { draining: true })
  const evacuations = moves => moves.filter(move => move.evacuation).map(move => [move.to, move.count])

  // b has the fewest objects, and is busy: the objects go to c
  deepStrictEqual(evacuations(plan([old, member('b', { ns: 1 }, { ns: 0 }, { utilization: 0.9 }), member('c', { ns: 6 }, { ns: 0 })])), [['c', 4]])
  // So with a member whose utilization is not known
  deepStrictEqual(evacuations(plan([old, member('b', { ns: 1 }, { ns: 0 }, { utilization: null }), member('c', { ns: 6 }, { ns: 0 })])), [['c', 4]])
  // Among those which are not restricted, as evenly as before
  deepStrictEqual(evacuations(plan([old, member('b', { ns: 1 }, { ns: 0 }, { utilization: 0.9 }), member('c', { ns: 2 }, { ns: 0 }), member('d', { ns: 2 }, { ns: 0 })])), [['c', 2], ['d', 2]])
  // Every member is restricted: the objects have to go somewhere
  deepStrictEqual(evacuations(plan([old, member('b', { ns: 1 }, { ns: 0 }, { utilization: 0.9 }), member('c', { ns: 6 }, { ns: 0 }, { utilization: null })])), [['b', 4]])
})

test('objects which are not in memory are the only ones given with inactive', () => {
  const owned = ['evicted-1', 'evicted-2', 'idle', 'busy']
  const activity = new Map([
    ['idle', { inflight: 0, webSockets: 0, lastUsed: 1, load: 0, moving: false }],
    ['busy', { inflight: 0, webSockets: 0, lastUsed: 2, load: 0.4, moving: false }]
  ])
  const select = options => selectObjects({ owned, activity, recent: new Set(), evacuation: false, activeObjects: 'idle', cold: true, inactive: true, ...options })

  // Asked for four: two are not in memory, one is in memory without load, and stays for it
  deepStrictEqual(select({ count: 4 }), { selected: ['evicted-1', 'evicted-2'], skipped: 1, kept: 0, inMemory: 1 })
  deepStrictEqual(select({ count: 1 }), { selected: ['evicted-1'], skipped: 1, kept: 0, inMemory: 0 })
  // An object moved a moment ago is not a candidate
  deepStrictEqual(select({ count: 4, recent: new Set(['evicted-1']) }).selected, ['evicted-2'])
  // Without it, the object in memory which nobody calls goes too
  deepStrictEqual(selectObjects({ owned, activity, recent: new Set(), count: 4, evacuation: false, activeObjects: 'idle', cold: true }).selected, ['evicted-1', 'evicted-2', 'idle'])
})

test('the options are validated', () => {
  throws(() => plan([], { minLoad: -1 }), TypeError)
  throws(() => plan([], { maxObjectsPerLoadMove: 0 }), TypeError)
  throws(() => plan([], { tolerance: -1 }), TypeError)
})

// Objects of a member with their load: one not in memory, one busy and heavy, three idle between two events
const owned = ['evicted', 'heavy', 'hot', 'warm', 'cool']
const activity = new Map([
  ['heavy', { inflight: 0, webSockets: 0, lastUsed: 1, load: 0.6, moving: false }],
  ['hot', { inflight: 0, webSockets: 0, lastUsed: 2, load: 0.3, moving: false }],
  ['warm', { inflight: 0, webSockets: 0, lastUsed: 3, load: 0.1, moving: false }],
  ['cool', { inflight: 0, webSockets: 0, lastUsed: 4, load: 0.02, moving: false }]
])

function select (options) {
  return selectByLoad({ owned, activity, recent: new Set(), count: 4, ...options })
}

test('the most loaded objects go first, and never more load than what was asked', () => {
  // 0.45 to give: heavy is more than that and is passed over, the others give 0.42
  const under = select({ load: 0.45 })
  deepStrictEqual(under.selected, ['hot', 'warm', 'cool'])
  ok(near(under.load, 0.42))

  // 0.6 to give: heavy covers it alone
  deepStrictEqual(select({ load: 0.6 }).selected, ['heavy'])

  // 0.3 to give: hot covers it
  const result = select({ load: 0.3 })
  deepStrictEqual(result.selected, ['hot'])
  ok(near(result.load, 0.3))

  // 0.5 to give, without heavy: hot, warm and cool, until the load or the count is reached
  const lighter = new Map([...activity].filter(([key]) => key !== 'heavy'))
  deepStrictEqual(selectByLoad({ owned, activity: lighter, recent: new Set(), count: 4, load: 0.5 }).selected, ['hot', 'warm', 'cool'])
  deepStrictEqual(selectByLoad({ owned, activity: lighter, recent: new Set(), count: 2, load: 0.5 }).selected, ['hot', 'warm'])

  // The objects which are not in memory have no load to give
  deepStrictEqual(selectByLoad({ owned: ['evicted'], activity, recent: new Set(), count: 4, load: 0.5 }), { selected: [], skipped: 0, kept: 0, load: 0 })
})

test('the objects nobody calls do not move for the load, nor to fill what a heavier one left to give', () => {
  // Two busy objects, and two which were called once: 0.1 is asked, the lighter busy one gives most of it, and the
  // others stay, as what is left is not worth a move
  const objects = objectsOf([0.11, 0.09, 0.0004, 0.00001])
  const result = selectByLoad({ owned: [...objects.keys()], activity: objects, recent: new Set(), count: 4, load: 0.1, maxLoad: 0.1 })
  deepStrictEqual(result.selected, ['o1'])

  // Alone, they are no candidates at all
  deepStrictEqual(selectByLoad({ owned: ['o2', 'o3'], activity: objects, recent: new Set(), count: 4, load: 0.1, maxLoad: 0.1 }).selected, [])
})

test('the objects in use are left in place as activeObjects says, and those moved recently are not candidates', () => {
  const busy = new Map([...activity, ['hot', { ...activity.get('hot'), inflight: 1 }], ['warm', { ...activity.get('warm'), webSockets: 1 }]])
  const pick = options => selectByLoad({ owned, activity: busy, recent: new Set(), count: 4, load: 0.35, ...options })

  // heavy is too much for what is asked. By default the objects caught during an event, or holding a WebSocket,
  // stay: cool is all that is left to give
  deepStrictEqual({ ...pick({}), load: undefined }, { selected: ['cool'], skipped: 0, kept: 2, load: undefined })
  // Once hot moved, warm is more than what is left to give
  deepStrictEqual(pick({ activeObjects: 'move' }).selected, ['hot', 'cool'])
  // "keep" moves no object in memory, so no load
  deepStrictEqual({ ...pick({ activeObjects: 'keep' }), load: undefined }, { selected: [], skipped: 0, kept: 3, load: undefined })

  const recent = selectByLoad({ owned, activity, recent: new Set(['hot']), count: 4, load: 0.3 })
  deepStrictEqual([recent.selected, recent.skipped], [['warm', 'cool'], 1])
})

test('with cold only the objects without load are chosen, in memory or not', () => {
  const idle = new Map([...activity, ['cool', { ...activity.get('cool'), load: 0 }]])

  // cool is in memory and nobody calls it; the others carry load and stay
  deepStrictEqual(selectObjects({ owned, activity: idle, recent: new Set(), count: 5, evacuation: false, activeObjects: 'idle', cold: true }), { selected: ['evicted', 'cool'], skipped: 3, kept: 0 })
  // "keep" leaves it in place too, as any object in memory
  deepStrictEqual(selectObjects({ owned, activity: idle, recent: new Set(), count: 5, evacuation: false, activeObjects: 'keep', cold: true }).selected, ['evicted'])

  strictEqual(isCold(undefined), true)
  strictEqual(isCold({ load: 0 }), true)
  strictEqual(isCold({ load: 0.2 }), false)
})
