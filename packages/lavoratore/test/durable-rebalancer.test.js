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
    async getMember (memberId) {
      const { objects, ...record } = members[memberId]
      return { memberId, address: `ws://${memberId}`, namespaces: null, draining: false, promoted: true, deployment: null, features: ['owned-index'], ...record }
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
    { memberId: 'a', address: 'ws://a', load: 0, draining: true, promoted: true, namespaces: null, deployment: null, objects: { ns: 2, other: 1 } },
    { memberId: 'b', address: 'ws://b', load: 0, draining: false, promoted: true, namespaces: null, deployment: null, objects: {} }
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

  deepStrictEqual(await rebalancer.round(), { status: 'moved', members: 2, planned: 4, moved: 3, refused: 1, failed: 0, kept: 0 })
  // The moves say whether they evacuate a member or balance two, for placement.rebalance.activeObjects
  deepStrictEqual(requests, [{ from: 'a', to: 'b', keyId: 'ns', count: 4, evacuation: false, owner: requests[0].owner }])
  strictEqual(typeof requests[0].owner, 'string')
  strictEqual(registry.claims, 1)

  // The active objects a source left in place are counted, and a source which predates the count reports none
  const keeping = new Rebalancer({ registry, logger, options, requestMoves: async move => ({ moved: 1, refused: 0, failed: 0, kept: move.count - 1, lost: 0 }) })
  deepStrictEqual(await keeping.round(), { status: 'moved', members: 2, planned: 4, moved: 1, refused: 0, failed: 0, kept: 3 })

  // A source which cannot be asked counts its moves as failed
  const failing = new Rebalancer({ registry, logger, options, requestMoves: async () => { throw new Error('boom') } })
  deepStrictEqual(await failing.round(), { status: 'moved', members: 2, planned: 4, moved: 0, refused: 0, failed: 4, kept: 0 })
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

  deepStrictEqual(await rebalancer.round(), { status: 'lost', members: 2, planned: 8, moved: 4, refused: 0, failed: 0, kept: 0 })
  strictEqual(requests.length, 1)
  strictEqual(typeof requests[0].owner, 'string')
})

test('the claim is renewed while a source moves its objects, and a round stops when it is lost meanwhile', async () => {
  // The claim lasts 270 ms and is renewed every 90 ms: a request which takes 500 ms sees several renewals
  const members = { a: { objects: { n1: 10, n2: 10 } }, b: { objects: {} } }
  const slow = fakeRegistry(members)
  const requests = []
  const kept = new Rebalancer({ registry: slow, logger, options: { ...options, interval: 300 }, requestMoves: async move => { requests.push(move); await sleep(500); return { moved: move.count, refused: 0, failed: 0, lost: 0 } } })

  deepStrictEqual(await kept.round(), { status: 'moved', members: 2, planned: 8, moved: 8, refused: 0, failed: 0, kept: 0 })
  strictEqual(requests.length, 2)
  ok(slow.renewals >= 6, `The claim was renewed ${slow.renewals} times only`)

  // The third renewal fails during the first request: the round stops after it, whatever the source reports
  const lost = fakeRegistry(members, { renewable: 2 })
  requests.length = 0
  const stopped = new Rebalancer({ registry: lost, logger, options: { ...options, interval: 300 }, requestMoves: async move => { requests.push(move); await sleep(500); return { moved: move.count, refused: 0, failed: 0, lost: 0 } } })

  deepStrictEqual(await stopped.round(), { status: 'lost', members: 2, planned: 4, moved: 4, refused: 0, failed: 0, kept: 0 })
  strictEqual(requests.length, 1)

  // A source which found the claim lost reports the moves it did not make: the round stops too
  const reported = new Rebalancer({ registry: fakeRegistry(members), logger, options, requestMoves: async move => ({ moved: 1, refused: 0, failed: 0, lost: move.count - 1 }) })
  deepStrictEqual(await reported.round(), { status: 'lost', members: 2, planned: 4, moved: 1, refused: 0, failed: 0, kept: 0 })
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
