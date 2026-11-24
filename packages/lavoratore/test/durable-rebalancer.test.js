import { deepStrictEqual, ok, strictEqual, throws } from 'node:assert'
import { test } from 'node:test'
import { setTimeout as sleep } from 'node:timers/promises'
import { describeMembers, Rebalancer } from '../lib/durable/balance/rebalancer.js'

const logger = { info () {}, warn () {}, debug () {} }
const options = { policy: 'even', interval: 1000, tolerance: 0.2, maxMovesPerRound: 20, minMembers: 2, cooldown: 0 }

// A registry with the given members, { memberId: { objects: { keyId: count }, ...record } }
function fakeRegistry (members, { indexed = true, claimed = false, renewable = Infinity } = {}) {
  const owned = {}

  for (const [memberId, { objects = {} }] of Object.entries(members)) {
    owned[memberId] = Object.entries(objects).flatMap(([keyId, count]) => Array.from({ length: count }, (_, i) => `app/${keyId}/${memberId}-${i}`))
  }

  return {
    claims: 0,
    async indexReady () {
      return indexed
    },
    async listLiveMembers () {
      return Object.keys(members).map(memberId => ({ memberId, address: `ws://${memberId}`, load: 0, draining: false }))
    },
    async getPressure (memberId) {
      return members[memberId].pressure ?? null
    },
    async getMember (memberId) {
      const { objects, pressure, ...record } = members[memberId]
      // A member which is not busy, unless told: utilization is the event loop utilization of its busiest thread
      return { memberId, address: `ws://${memberId}`, namespaces: null, draining: false, promoted: true, deployment: null, features: ['owned-index', 'inactive-moves'], utilization: 0.1, ...record }
    },
    async listOwned (memberId) {
      return owned[memberId]
    },
    async ownedCounts (memberId) {
      const counts = new Map()

      for (const objectKey of owned[memberId]) {
        const keyId = objectKey.split('/')[1]
        counts.set(keyId, (counts.get(keyId) ?? 0) + 1)
      }

      return counts
    },
    async claimRebalance () {
      this.claims++
      return !claimed
    },
    renewals: 0,
    async renewRebalance () {
      this.renewals++
      return this.renewals <= renewable
    }
  }
}

test('describeMembers reads the records and the objects of the live members', async () => {
  const registry = fakeRegistry({ a: { objects: { ns: 2, other: 1 }, draining: true }, b: { objects: {} } })

  deepStrictEqual(await describeMembers(registry), [
    { memberId: 'a', address: 'ws://a', load: 0, draining: true, promoted: true, namespaces: null, deployment: null, utilization: 0.1, features: ['owned-index', 'inactive-moves'], pressure: null, objects: { ns: 2, other: 1 } },
    { memberId: 'b', address: 'ws://b', load: 0, draining: false, promoted: true, namespaces: null, deployment: null, utilization: 0.1, features: ['owned-index', 'inactive-moves'], pressure: null, objects: {} }
  ])
})

test('a round asks the sources for the moves the policy plans', async () => {
  const registry = fakeRegistry({ a: { objects: { ns: 10 } }, b: { objects: {} } })
  const requests = []
  const rebalancer = new Rebalancer({
    registry,
    logger,
    options,
    requestMoves: async move => {
      requests.push(move)
      return { moved: move.count - 1, refused: 1, failed: 0 }
    }
  })

  deepStrictEqual(await rebalancer.round(), { status: 'moved', members: 2, planned: 4, moved: 3, refused: 1, failed: 0, kept: 0, deferred: 0, relieved: 0, unavailable: 0 })
  // The moves say whether they evacuate a member or balance two, for placement.rebalance.activeObjects
  deepStrictEqual(requests, [{ from: 'a', to: 'b', keyId: 'ns', count: 4, evacuation: false, active: 20, owner: requests[0].owner }])
  strictEqual(typeof requests[0].owner, 'string')
  strictEqual(registry.claims, 1)

  // The active objects a source left in place are counted, and a source which predates the count reports none
  const keeping = new Rebalancer({ registry, logger, options, requestMoves: async move => ({ moved: 1, refused: 0, failed: 0, kept: move.count - 1, lost: 0 }) })
  deepStrictEqual(await keeping.round(), { status: 'moved', members: 2, planned: 4, moved: 1, refused: 0, failed: 0, kept: 3, deferred: 0, relieved: 0, unavailable: 0 })

  // A source which cannot be asked counts its moves as failed
  const failing = new Rebalancer({ registry, logger, options, requestMoves: async () => { throw new Error('boom') } })
  deepStrictEqual(await failing.round(), { status: 'moved', members: 2, planned: 4, moved: 0, refused: 0, failed: 4, kept: 0, deferred: 0, relieved: 0, unavailable: 0 })
})

test('a namespace with protected objects does not consume every round', async () => {
  const requested = []
  const rebalancer = new Rebalancer({
    registry: fakeRegistry({ a: { objects: { first: 4, second: 4 } }, b: {} }),
    logger,
    options: { ...options, maxMovesPerRound: 1 },
    requestMoves: async ({ keyId, count }) => {
      requested.push(keyId)
      return { moved: 0, refused: 0, failed: 0, kept: count }
    }
  })

  await rebalancer.round()
  await rebalancer.round()
  deepStrictEqual(requested, ['first', 'second'])
})

test('a round which loses its claim stops asking for moves', async () => {
  // Two namespaces, two moves: the claim is renewed before each, and the second renewal fails
  const registry = fakeRegistry({ a: { objects: { n1: 10, n2: 10 } }, b: { objects: {} } }, { renewable: 1 })
  const requests = []
  const rebalancer = new Rebalancer({ registry, logger, options, requestMoves: async move => { requests.push(move); return { moved: move.count, refused: 0, failed: 0, lost: 0 } } })

  deepStrictEqual(await rebalancer.round(), { status: 'lost', members: 2, planned: 8, moved: 4, refused: 0, failed: 0, kept: 0, deferred: 0, relieved: 0, unavailable: 0 })
  strictEqual(requests.length, 1)
  strictEqual(typeof requests[0].owner, 'string')
})

test('the claim is renewed while a source moves its objects, and a round stops when it is lost meanwhile', async () => {
  // The claim lasts 270 ms and is renewed every 90 ms: a request which takes 500 ms sees several renewals
  const members = { a: { objects: { n1: 10, n2: 10 } }, b: { objects: {} } }
  const slow = fakeRegistry(members)
  const requests = []
  const kept = new Rebalancer({ registry: slow, logger, options: { ...options, interval: 300 }, requestMoves: async move => { requests.push(move); await sleep(500); return { moved: move.count, refused: 0, failed: 0, lost: 0 } } })

  deepStrictEqual(await kept.round(), { status: 'moved', members: 2, planned: 8, moved: 8, refused: 0, failed: 0, kept: 0, deferred: 0, relieved: 0, unavailable: 0 })
  strictEqual(requests.length, 2)
  ok(slow.renewals >= 6, `The claim was renewed ${slow.renewals} times only`)

  // The third renewal fails during the first request: the round stops after it, whatever the source reports
  const lost = fakeRegistry(members, { renewable: 2 })
  requests.length = 0
  const stopped = new Rebalancer({ registry: lost, logger, options: { ...options, interval: 300 }, requestMoves: async move => { requests.push(move); await sleep(500); return { moved: move.count, refused: 0, failed: 0, lost: 0 } } })

  deepStrictEqual(await stopped.round(), { status: 'lost', members: 2, planned: 4, moved: 4, refused: 0, failed: 0, kept: 0, deferred: 0, relieved: 0, unavailable: 0 })
  strictEqual(requests.length, 1)

  // A source which found the claim lost reports the moves it did not make: the round stops too
  const reported = new Rebalancer({ registry: fakeRegistry(members), logger, options, requestMoves: async move => ({ moved: 1, refused: 0, failed: 0, lost: move.count - 1 }) })
  deepStrictEqual(await reported.round(), { status: 'lost', members: 2, planned: 4, moved: 1, refused: 0, failed: 0, kept: 0, deferred: 0, relieved: 0, unavailable: 0 })
})

test('a round is skipped by followers, without the index, with few members, when another member rebalances, and when nothing is to move', async () => {
  const members = { a: { objects: { ns: 10 } }, b: { objects: {} } }
  const requestMoves = async () => { throw new Error('No move is expected') }

  deepStrictEqual(await new Rebalancer({ registry: fakeRegistry(members), logger, options, requestMoves, isLeader: () => false }).round(), { status: 'follower' })
  deepStrictEqual(await new Rebalancer({ registry: fakeRegistry(members, { indexed: false }), logger, options, requestMoves }).round(), { status: 'unindexed' })
  deepStrictEqual(await new Rebalancer({ registry: fakeRegistry({ a: { objects: { ns: 10 } } }), logger, options, requestMoves }).round(), { status: 'few', members: 1 })
  deepStrictEqual(await new Rebalancer({ registry: fakeRegistry(members, { claimed: true }), logger, options, requestMoves }).round(), { status: 'claimed' })
  deepStrictEqual(await new Rebalancer({ registry: fakeRegistry({ a: { objects: { ns: 5 } }, b: { objects: { ns: 5 } } }), logger, options, requestMoves }).round(), { status: 'balanced', members: 2 })
})

test('rounds run on the interval until stopped, and unknown policies are rejected', async () => {
  let rounds = 0
  const registry = fakeRegistry({ a: { objects: { ns: 10 } }, b: { objects: {} } })
  const rebalancer = new Rebalancer({ registry, logger, options: { ...options, interval: 50 }, requestMoves: async move => { rounds++; return { moved: move.count, refused: 0, failed: 0 } } })
  rebalancer.start()
  await new Promise(resolve => setTimeout(resolve, 180))
  await rebalancer.stop()
  const seen = rounds
  strictEqual(seen >= 2, true, `${seen} rounds ran`)
  await new Promise(resolve => setTimeout(resolve, 120))
  strictEqual(rounds, seen)

  throws(() => new Rebalancer({ registry, logger, options: { ...options, policy: 'nope' }, requestMoves: async () => {} }), TypeError)
})

test('with the "load" policy a round asks the members for their load, and leaves out those which cannot tell', async () => {
  const registry = fakeRegistry({ a: { objects: { ns: 10 } }, b: { objects: { ns: 10 } }, c: { objects: { ns: 10 } } })
  const loads = { a: { ns: 0.8 }, b: { ns: 0 } }
  const asked = []
  const requests = []
  const rebalancer = new Rebalancer({
    registry,
    logger,
    options: { ...options, policy: 'load', minLoad: 0.05 },
    requestMoves: async move => {
      requests.push(move)
      return { moved: 1, refused: 0, failed: 0, kept: 1, lost: 0, load: 0.3 }
    },
    requestLoads: async ({ from }) => {
      asked.push(from)

      // c runs a version of Lavoratore without the load
      if (from === 'c') {
        throw new Error('The member "c" runs a version of Lavoratore without moves of Durable Objects: upgrade it.')
      }

      return loads[from]
    }
  })

  const result = await rebalancer.round()
  deepStrictEqual(asked.sort(), ['a', 'b', 'c'])

  // a gives half of its load to b, the mean of the two which reported theirs; nothing goes to c, which only looks idle
  strictEqual(requests.length, 1)
  deepStrictEqual({ ...requests[0], load: undefined, maxLoad: undefined, owner: undefined }, { from: 'a', to: 'b', keyId: 'ns', count: 4, evacuation: false, load: undefined, maxLoad: undefined, owner: undefined, active: 20 })
  ok(requests[0].maxLoad >= requests[0].load)
  ok(Math.abs(requests[0].load - 0.4) < 1e-9, `${requests[0].load}`)
  deepStrictEqual({ ...result, plannedLoad: undefined }, { status: 'moved', members: 3, planned: 4, moved: 1, refused: 0, failed: 0, kept: 1, deferred: 0, relieved: 0, unavailable: 0, plannedLoad: undefined, movedLoad: 0.3, unplanned: { load: 0, count: 0 }, inMemory: 0, utilization: { a: 0.1, b: 0.1, c: 0.1 } })

  // The policy cannot run without a way to ask
  throws(() => new Rebalancer({ registry, logger, options: { ...options, policy: 'load' }, requestMoves: async () => {} }), TypeError)
})

test('the objects a move by load moved are taken off the move by count which follows, and the moves of a round are counted as made', async () => {
  // a has eight busy objects and b none: by load and by count, four should go to b
  const members = { a: { objects: { ns: 8 } }, b: { objects: {} } }
  const loads = { a: { ns: 0.8 }, b: { ns: 0 } }
  const run = async (byLoad, maxMovesPerRound = 20) => {
    const requests = []
    const rebalancer = new Rebalancer({
      registry: fakeRegistry(members),
      logger,
      options: { ...options, policy: 'load', minLoad: 0.05, maxMovesPerRound },
      requestLoads: async ({ from }) => loads[from],
      requestMoves: async move => {
        requests.push([move.count, move.load > 0])
        const moved = move.load > 0 ? Math.min(byLoad, move.count) : move.count
        return { moved, refused: 0, failed: 0, kept: move.count - moved, lost: 0, load: 0 }
      }
    })

    return { result: await rebalancer.round(), requests }
  }

  // The source gave four objects for the load: nothing is left to ask by count, and four objects moved, not eight
  let { result, requests } = await run(4)
  deepStrictEqual(requests, [[4, true]])
  strictEqual(result.moved, 4)

  // It gave one: three more go by count
  ;({ result, requests } = await run(1))
  deepStrictEqual(requests, [[4, true], [3, false]])
  strictEqual(result.moved, 4)

  // It kept them all, i.e. they hold WebSockets: the objects nobody uses still move
  ;({ result, requests } = await run(0))
  deepStrictEqual(requests, [[4, true], [4, false]])
  deepStrictEqual([result.moved, result.kept], [4, 4])

  // With one move per round, the object kept does not take it
  ;({ result, requests } = await run(0, 1))
  deepStrictEqual(requests, [[1, true], [1, false]])
  strictEqual(result.moved, 1)

  // And once the move of the round is made, nothing more is asked
  ;({ result, requests } = await run(1, 1))
  deepStrictEqual(requests, [[1, true]])
  strictEqual(result.moved, 1)

  // Four moves per round, two made for the load: the two left go by count, the ones made being counted once
  ;({ result, requests } = await run(2, 4))
  deepStrictEqual(requests, [[4, true], [2, false]])
  strictEqual(result.moved, 4)
})

test('a member which did not answer is not asked for its load again while its answer is awaited', async () => {
  const registry = fakeRegistry({ a: { objects: { ns: 10 } }, b: { objects: { ns: 10 } } })
  const asked = []
  let answer
  const rebalancer = new Rebalancer({
    registry,
    logger,
    options: { ...options, policy: 'load', minLoad: 0.05, interval: 300 },
    requestLoads: ({ from }) => {
      asked.push(from)
      // b answers its first request late, and the next ones at once
      return from === 'b' && !answer ? new Promise(resolve => { answer = resolve }) : Promise.resolve({ ns: from === 'a' ? 0.8 : 0 })
    },
    requestMoves: async move => ({ moved: move.count, refused: 0, failed: 0, kept: 0, lost: 0, load: move.load })
  })

  // Three rounds while b does not answer: a is asked each time, b once. Only the first round waits for it.
  await rebalancer.round()
  const started = Date.now()
  await rebalancer.round()
  await rebalancer.round()
  ok(Date.now() - started < 80, `Two rounds took ${Date.now() - started} milliseconds`)
  deepStrictEqual(asked.filter(member => member === 'b').length, 1)
  deepStrictEqual(asked.filter(member => member === 'a').length, 3)

  // Once it answered, the next round asks it again
  answer({ ns: 0 })
  await sleep(10)
  strictEqual((await rebalancer.round()).status, 'moved')
  deepStrictEqual(asked.filter(member => member === 'b').length, 2)
})

test('a member which does not report its load in time has none, and the claim is renewed meanwhile', async () => {
  // c is draining and has to be emptied; b never answers
  const registry = fakeRegistry({ a: { objects: { ns: 10 } }, b: { objects: { ns: 10 } }, c: { objects: { ns: 2 }, draining: true } })
  const requests = []
  const rebalancer = new Rebalancer({
    registry,
    logger,
    options: { ...options, policy: 'load', minLoad: 0.05, interval: 900 },
    requestLoads: ({ from }) => (from === 'b' ? new Promise(() => {}) : Promise.resolve({ ns: from === 'a' ? 0.8 : 0 })),
    requestMoves: async move => {
      requests.push([move.from, move.to, move.evacuation])
      return { moved: move.count, refused: 0, failed: 0, kept: 0, lost: 0 }
    }
  })

  const started = Date.now()
  const result = await rebalancer.round()
  const elapsed = Date.now() - started

  // The wait is a third of the interval, and the claim, which lasts less than the interval, was renewed during it
  ok(elapsed >= 280 && elapsed < 800, `The round took ${elapsed} milliseconds`)
  ok(registry.renewals >= 2, `The claim was renewed ${registry.renewals} times`)

  // The evacuation of c did not need the loads, and no load goes to b, which only looks idle
  strictEqual(result.status, 'moved')
  deepStrictEqual(requests.filter(([, , evacuation]) => evacuation).map(([from]) => from), ['c', 'c'])
  strictEqual(requests.some(([from, to, evacuation]) => !evacuation && (from === 'b' || to === 'b')), false)

  // A claim lost while the loads are read ends the round before any move
  const losing = fakeRegistry({ a: { objects: { ns: 10 } }, b: { objects: { ns: 10 } } }, { renewable: 0 })
  const lost = new Rebalancer({
    registry: losing,
    logger,
    options: { ...options, policy: 'load', interval: 900 },
    requestLoads: () => new Promise(() => {}),
    requestMoves: async () => { throw new Error('No move is expected') }
  })
  strictEqual((await lost.round()).status, 'lost')
})

test('a member which received the objects of an evacuation in place of the planned one is given no load in the round', async () => {
  // d is draining with one object, which the policy sends to b, the member with the fewest; a has all the load
  const members = { a: { objects: { ns: 6 } }, b: { objects: { ns: 1 } }, c: { objects: { ns: 6 } }, d: { objects: { ns: 1 }, draining: true } }
  const loads = { a: { ns: 0.8 }, b: { ns: 0 }, c: { ns: 0 }, d: { ns: 0 } }
  const run = async others => {
    const requests = []
    const rebalancer = new Rebalancer({
      registry: fakeRegistry(members),
      logger,
      options: { ...options, policy: 'load', minLoad: 0.05 },
      requestLoads: async ({ from }) => loads[from],
      requestMoves: async move => {
        requests.push([move.from, move.to, move.evacuation, move.load > 0])
        return { moved: move.count, refused: 0, failed: 0, kept: 0, lost: 0, load: move.load, ...(move.evacuation && others ? { others } : {}) }
      }
    })

    await rebalancer.round()
    return requests
  }

  // The evacuation goes to b as planned, and the load of a to c, the idle member which received nothing
  const planned = await run(null)
  deepStrictEqual(planned.slice(0, 2), [['d', 'b', true, false], ['a', 'c', false, true]])

  // b would not restore the object, which went to c instead: c is not sent the load of a on top of it
  const alternate = await run(['c'])
  deepStrictEqual(alternate[0], ['d', 'b', true, false])
  strictEqual(alternate.some(([, to, , byLoad]) => byLoad && to === 'c'), false)
})

test('a round reports what the busy members changed', async () => {
  // a has all the load, b is busy by its event loop, and holds far fewer objects
  const members = { a: { objects: { ns: 20 } }, b: { objects: { ns: 2 }, utilization: 0.9 } }
  const requests = []
  const rebalancer = new Rebalancer({
    registry: fakeRegistry(members),
    logger,
    options: { ...options, policy: 'load', minLoad: 0.05, busyUtilization: 0.8 },
    requestLoads: async ({ from }) => ({ ns: from === 'a' ? 0.8 : 0 }),
    requestMoves: async move => {
      requests.push({ load: move.load, inactive: move.inactive === true, count: move.count })
      // Asked for the objects which are not in memory, a has one
      return { moved: 1, refused: 0, failed: 0, kept: 0, lost: 0, inMemory: move.count - 1 }
    }
  })

  const result = await rebalancer.round()

  // No load goes to b, and by count it is sent only the objects which are not in memory
  deepStrictEqual(requests, [{ load: 0, inactive: true, count: 7 }])
  deepStrictEqual(result.unplanned, { load: 1, count: 0 })
  strictEqual(result.inMemory, 6)
  deepStrictEqual(result.utilization, { a: 0.1, b: 0.9 })

  // Nothing to move by count either: the round is balanced, and still says that a member was too busy to receive
  const even = new Rebalancer({
    registry: fakeRegistry({ a: { objects: { ns: 5 } }, b: { objects: { ns: 5 }, utilization: 0.9 } }),
    logger,
    options: { ...options, policy: 'load', minLoad: 0.05 },
    requestLoads: async ({ from }) => ({ ns: from === 'a' ? 0.8 : 0 }),
    requestMoves: async () => { throw new Error('No move is expected') }
  })
  // With the utilization of each member, which tells a saturated member from one whose threads did not report
  deepStrictEqual(await even.round(), { status: 'balanced', members: 2, unplanned: { load: 1, count: 0 }, utilization: { a: 0.1, b: 0.9 } })
})

test('a round moves the objects a saturated member gives to the members with room, on top of the moves of the round', async () => {
  const requests = []
  const registry = fakeRegistry({
    // a holds as many objects as it may and left 30 out; b and c have room, d is busy and e does not tell
    a: { objects: { ns: 100 }, pressure: { give: { ns: 30 }, room: 0 } },
    b: { objects: { ns: 100 }, pressure: { give: {}, room: 12 } },
    c: { objects: { ns: 100 }, pressure: { give: {}, room: 40 } },
    d: { objects: { ns: 100 }, pressure: { give: {}, room: 40 }, utilization: 0.95 },
    e: { objects: { ns: 100 } }
  })

  const rebalancer = new Rebalancer({
    registry,
    logger,
    options: { ...options, maxMovesPerRound: 2 },
    requestMoves: async move => {
      requests.push(move)
      return { moved: move.count, refused: 0, failed: 0, lost: 0 }
    }
  })

  const result = await rebalancer.round()
  deepStrictEqual(requests.map(({ from, to, count, relief, evacuation }) => ({ from, to, count, relief, evacuation })), [
    { from: 'a', to: 'c', count: 30, relief: true, evacuation: false }
  ])
  // 30 objects, with 2 moves per round: these have their own limit
  deepStrictEqual(result, { status: 'moved', members: 5, planned: 30, moved: 30, refused: 0, failed: 0, kept: 0, deferred: 0, relieved: 30, unavailable: 0 })

  // At most maxReliefMovesPerRound of them
  requests.length = 0
  const limited = new Rebalancer({ registry, logger, options: { ...options, maxReliefMovesPerRound: 7 }, requestMoves: async move => { requests.push(move); return { moved: move.count, refused: 0, failed: 0, lost: 0 } } })
  strictEqual((await limited.round()).relieved, 7)
})

test('a round moves many more objects which are not in memory than objects in memory', async () => {
  const requests = []
  // b just joined: by number it should receive 500 objects of a, within the tolerance 400
  const members = { a: { objects: { ns: 1000 }, features: ['owned-index', 'inactive-moves', 'active-limit'] }, b: { objects: {} } }
  // The source has 150 objects which are not in memory, and gives no more of the others than it is allowed
  const source = idle => async move => {
    requests.push(move)
    const inactive = Math.min(move.count, idle)
    const active = Math.min(move.count - inactive, move.active ?? Infinity)
    return { moved: inactive + active, active, refused: 0, failed: 0, lost: 0 }
  }

  const round = (extra, requestMoves, registry = fakeRegistry(members)) => new Rebalancer({ registry, logger, options: { ...options, ...extra }, requestMoves }).round()

  // 200 objects in all, of which 20 in memory at most
  let result = await round({ maxInactiveMovesPerRound: 200 }, source(150))
  deepStrictEqual(requests.map(({ count, active }) => ({ count, active })), [{ count: 200, active: 20 }])
  deepStrictEqual({ moved: result.moved, planned: result.planned, unavailable: result.unavailable }, { moved: 170, planned: 200, unavailable: 30 })

  // Without the setting a round moves maxMovesPerRound objects in all, as it did
  requests.length = 0
  result = await round({}, source(150))
  deepStrictEqual(requests.map(({ count, active }) => ({ count, active })), [{ count: 20, active: 20 }])
  strictEqual(result.moved, 20)

  // A source of a version before the limit is asked for no more objects than may be in memory
  requests.length = 0
  result = await round({ maxInactiveMovesPerRound: 200 }, source(150), fakeRegistry({ a: { objects: { ns: 1000 } }, b: { objects: {} } }))
  deepStrictEqual(requests.map(({ count }) => count), [20])
  strictEqual(result.moved, 20)
})
