import { deepStrictEqual, ok, strictEqual } from 'node:assert'
import { test } from 'node:test'
import { setTimeout as sleep } from 'node:timers/promises'
import { drainObjects } from '../lib/durable/move.js'

const logger = { warn () {}, info () {}, debug () {} }

// A member with objects placed on it, each moved by a fake move which removes it
function member (objectKeys) {
  const placed = new Set(objectKeys)
  const moves = []

  return {
    moves,
    scan: async () => Array.from(placed),
    pick: async () => 'other',
    move: async (objectKey, to) => {
      moves.push({ objectKey, to })
      placed.delete(objectKey)
      return { outcome: 'moved', objectKey, to, evicted: objectKey.endsWith('active'), prepared: true }
    }
  }
}

test('a drain moves the objects of the member and reports drained', async () => {
  const { scan, pick, move, moves } = member(['app/ns/1-active', 'app/ns/2-idle'])
  const result = await drainObjects({ scan, pick, move, logger })
  deepStrictEqual(result, { status: 'drained', moved: 1, rebound: 1, failed: 0, blocked: 0, restoring: 0, remaining: 0, held: 0, namespaces: [] })
  strictEqual(moves.length, 2)
})

test('a drain is blocked by the objects which no member can receive', async () => {
  const { scan, move } = member(['app/ns/1-active', 'app/other/2-idle'])
  const result = await drainObjects({ scan, pick: async objectKey => (objectKey.startsWith('app/ns/') ? 'other' : null), move, logger })
  deepStrictEqual(result, { status: 'blocked', moved: 1, rebound: 0, failed: 0, blocked: 1, restoring: 0, remaining: 1, held: 0, namespaces: ['other'] })
})

test('a drain whose scan fails is partial, whatever it found', async () => {
  const { pick, move } = member([])
  let calls = 0
  const scan = async () => {
    if (calls++ === 0) {
      throw new Error('Valkey is unreachable')
    }

    return []
  }

  const result = await drainObjects({ scan, pick, move, logger })
  strictEqual(result.status, 'partial')
  strictEqual(result.failed, 1)

  // The final scan failing too
  const failing = await drainObjects({ scan: async () => { throw new Error('Valkey is unreachable') }, pick, move, logger })
  strictEqual(failing.status, 'partial')
})

test('a drain whose count of the pending work fails is partial', async () => {
  const { scan, pick, move } = member(['app/ns/1-active'])
  const result = await drainObjects({ scan, pick, move, held: async () => { throw new Error('A thread does not answer') }, logger })
  deepStrictEqual({ status: result.status, moved: result.moved, remaining: result.remaining }, { status: 'partial', moved: 1, remaining: 0 })
})

test('a drain waits for the pending work of the member, up to the hold timeout', async () => {
  const { scan, pick, move } = member(['app/ns/1-active'])
  let held = 3
  const result = await drainObjects({ scan, pick, move, held: async () => held-- > 0 ? held + 1 : 0, holdTimeout: 5000, logger })
  deepStrictEqual({ status: result.status, held: result.held }, { status: 'drained', held: 0 })

  const stuck = await drainObjects({ scan, pick, move, held: async () => 2, holdTimeout: 300, logger })
  deepStrictEqual({ status: stuck.status, held: stuck.held }, { status: 'partial', held: 2 })
})

test('a drain returns at its deadline, leaving the moves in flight to complete', async () => {
  const { scan, pick, move } = member(['app/ns/1-active', 'app/ns/2-active', 'app/ns/3-active'])
  const slow = async (objectKey, to) => {
    await sleep(400)
    return move(objectKey, to)
  }

  const started = Date.now()
  const result = await drainObjects({ scan, pick, move: slow, concurrency: 1, deadline: Date.now() + 500, logger })
  strictEqual(result.status, 'partial')
  strictEqual(Date.now() - started < 900, true)
})

test('the drain does not swallow a rejected pick', async () => {
  const { scan, move } = member(['app/ns/1-active'])
  const result = await drainObjects({ scan, pick: async () => { throw new Error('no strategy') }, move, logger })
  deepStrictEqual({ status: result.status, failed: result.failed, remaining: result.remaining }, { status: 'partial', failed: 1, remaining: 1 })
})

// A member whose objects go to targets which can refuse the ones they would have to restore at once
function restoringMember (objectKeys, { targets = ['b', 'c'], full = new Set() } = {}) {
  const placed = new Set(objectKeys)
  const moves = []

  return {
    placed,
    moves,
    full,
    scan: async () => Array.from(placed),
    pick: async (objectKey, exclude = []) => targets.find(target => !exclude.includes(target)) ?? null,
    move: async (objectKey, to, { forced = false } = {}) => {
      moves.push({ objectKey, to, forced })

      if (!forced && full.has(to)) {
        return { outcome: 'refused', objectKey, to, reason: 'restoring', waiter: null }
      }

      placed.delete(objectKey)
      return { outcome: 'moved', objectKey, to, evicted: !forced, prepared: !forced }
    }
  }
}

test('an object refused by a member which restores too much goes to another one, and stays when they all refuse', async () => {
  const one = restoringMember(['app/ns/1'], { full: new Set(['b']) })
  strictEqual((await drainObjects({ scan: one.scan, pick: one.pick, move: one.move, logger })).status, 'drained')
  deepStrictEqual(one.moves.map(move => move.to), ['b', 'c'])

  // Every member refuses: the object is still served by its member, and the drain says why it is not over
  const all = restoringMember(['app/ns/1', 'app/ns/2'], { full: new Set(['b', 'c']) })
  const result = await drainObjects({ scan: all.scan, pick: all.pick, move: all.move, logger })
  deepStrictEqual(result, { status: 'blocked', moved: 0, rebound: 0, failed: 0, blocked: 2, restoring: 2, remaining: 2, held: 0, namespaces: ['ns'] })
  strictEqual(all.placed.size, 2)

  // A forced drain rebinds them, without asking
  const forced = restoringMember(['app/ns/1', 'app/ns/2'], { full: new Set(['b', 'c']) })
  const done = await drainObjects({ scan: forced.scan, pick: forced.pick, move: forced.move, logger, force: true })
  deepStrictEqual([done.status, done.rebound], ['drained', 2])
  ok(forced.moves.every(move => move.forced))
})

test('a member which stops rebinds what its targets refused from its cutoff, before its deadline', async () => {
  const { scan, pick, move, moves, placed } = restoringMember(['app/ns/1', 'app/ns/2'], { full: new Set(['b', 'c']) })
  const cutoff = Promise.withResolvers()
  const started = Date.now()
  setTimeout(() => cutoff.resolve(), 200)

  const result = await drainObjects({ scan, pick, move, logger, deadline: started + 2000, cutoff: cutoff.promise })
  const elapsed = Date.now() - started

  deepStrictEqual([result.status, result.rebound, placed.size], ['drained', 2, 0])
  ok(elapsed >= 190 && elapsed < 1500, `The drain took ${elapsed} milliseconds`)
  // Until the cutoff the objects stayed, since their member still served them
  deepStrictEqual(moves.filter(move => move.forced).map(move => move.objectKey).sort(), ['app/ns/1', 'app/ns/2'])

  // A drain without a deadline does not wait for a cutoff which may never come
  const running = restoringMember(['app/ns/1'], { full: new Set(['b', 'c']) })
  strictEqual((await drainObjects({ scan: running.scan, pick: running.pick, move: running.move, logger, cutoff: new Promise(() => {}) })).status, 'blocked')
})

test('the last pass does not wait for the moves in progress, nor for the ones which did not rebind yet', async () => {
  // The eight workers are all taken: seven by moves which wait for their restore past the deadline, one by a move
  // which still waits to reserve. A ninth object has no worker to move it.
  const waiting = Array.from({ length: 7 }, (_, i) => `app/ns/prepare-${i}`)
  const placed = new Set([...waiting, 'app/ns/reserving', 'app/ns/ninth'])
  const forced = []
  const cutoff = Promise.withResolvers()
  let stopped = null

  const move = async (objectKey, to, { forced: isForced = false, isCutoff = null } = {}) => {
    // As performMove(): an object which is not on the member anymore is not moved again
    if (!placed.has(objectKey)) {
      return { outcome: 'refused', objectKey, to, reason: 'moved' }
    }

    if (isForced) {
      forced.push(objectKey)
      placed.delete(objectKey)
      return { outcome: 'moved', objectKey, to, evicted: false, prepared: false }
    }

    if (objectKey === 'app/ns/reserving') {
      // The answer to its reservation comes after the cutoff: the move stops there, and did not rebind
      await sleep(300)
      stopped = isCutoff()
      return { outcome: 'refused', objectKey, to, reason: 'cutoff' }
    }

    // Rebound, then waiting for its new member until after the deadline
    placed.delete(objectKey)
    await sleep(5000, null, { ref: false })
    return { outcome: 'moved', objectKey, to, evicted: true, prepared: true }
  }

  const scan = async () => Array.from(placed)
  setTimeout(() => cutoff.resolve(), 100)
  const started = Date.now()
  const result = await drainObjects({ scan, pick: async () => 'b', move, logger, concurrency: 8, deadline: started + 1000, cutoff: cutoff.promise })

  // Both were rebound before the deadline, by the last pass
  deepStrictEqual(forced.sort(), ['app/ns/ninth', 'app/ns/reserving'])
  strictEqual(stopped, true)
  strictEqual(placed.size, 0)
  ok(Date.now() - started <= 1100)
  strictEqual(result.status, 'partial')
})

test('a drain which is aborted starts no more moves', async () => {
  // A member which stops aborts the drain it joined when its deadline comes: the drain had none of its own
  const placed = new Set(Array.from({ length: 6 }, (_, i) => `app/ns/${i}`))
  const controller = new AbortController()
  const started = []

  const move = async (objectKey, to) => {
    started.push(objectKey)
    await sleep(100)
    placed.delete(objectKey)
    return { outcome: 'moved', objectKey, to, evicted: true, prepared: true }
  }

  setTimeout(() => controller.abort(), 50)
  const result = await drainObjects({ scan: async () => Array.from(placed), pick: async () => 'b', move, logger, concurrency: 2, signal: controller.signal })

  // The two moves in progress complete, and the four others never start
  strictEqual(result.status, 'partial')
  strictEqual(started.length, 2)
  await sleep(200)
  strictEqual(started.length, 2)
})

test('a drain which is aborted while it chooses a member does not start the move', async () => {
  for (const force of [false, true]) {
    const controller = new AbortController()
    const choosing = Promise.withResolvers()
    const chosen = Promise.withResolvers()
    const moves = []

    const drain = drainObjects({
      scan: async () => ['app/ns/1'],
      pick: async () => {
        choosing.resolve()
        await chosen.promise
        return 'b'
      },
      move: async (objectKey, to) => {
        moves.push(objectKey)
        return { outcome: 'moved', objectKey, to, evicted: true, prepared: true }
      },
      logger,
      signal: controller.signal,
      force
    })

    // The member is being chosen when the drain is aborted, and is found afterwards
    await choosing.promise
    controller.abort()
    chosen.resolve()

    strictEqual((await drain).status, 'partial')
    deepStrictEqual(moves, [], `force: ${force}`)
  }

  // The last pass of a member which stops, too
  const controller = new AbortController()
  const cutoff = Promise.withResolvers()
  const chosen = Promise.withResolvers()
  const moves = []
  let picks = 0

  const drain = drainObjects({
    scan: async () => ['app/ns/1'],
    pick: async () => {
      // The first pass finds its member, which refuses; the last pass is held while it chooses
      if (++picks > 1) {
        await chosen.promise
      }

      return 'b'
    },
    move: async (objectKey, to, { forced = false } = {}) => {
      if (!forced) {
        return { outcome: 'refused', objectKey, to, reason: 'restoring', waiter: null }
      }

      moves.push(objectKey)
      return { outcome: 'moved', objectKey, to, evicted: false, prepared: false }
    },
    logger,
    deadline: Date.now() + 5000,
    signal: controller.signal,
    cutoff: cutoff.promise
  })

  await sleep(50)
  cutoff.resolve()
  await sleep(50)
  controller.abort()
  chosen.resolve()

  strictEqual((await drain).status, 'partial')
  deepStrictEqual(moves, [])
})

// A member whose objects can go to the given members, in this order, some restricted and some refusing the restore
function pickingMember ({ members, restricted = [], full = [] }) {
  const moves = []

  return {
    moves,
    scan: async () => (moves.some(move => move.moved) ? [] : ['app/ns/1']),
    // Those which are not restricted first, as ValkeyRegistry.pickMember()
    pick: async (objectKey, exclude = [], { restrictedOnly = false } = {}) => {
      const open = members.filter(member => !exclude.includes(member))
      const free = restrictedOnly ? [] : open.filter(member => !restricted.includes(member))
      const to = free[0] ?? open.find(member => restricted.includes(member)) ?? null
      return to === null ? null : { to, restricted: restricted.includes(to) }
    },
    move: async (objectKey, to) => {
      const moved = !full.includes(to)
      moves.push({ to, moved })
      return moved ? { outcome: 'moved', objectKey, to, evicted: true, prepared: true } : { outcome: 'refused', objectKey, to, reason: 'restoring', waiter: null }
    }
  }
}

test('an object is offered to three members, those which are not restricted first, and to a fourth in one case', async () => {
  const tried = async options => {
    const { scan, pick, move, moves } = pickingMember(options)
    await drainObjects({ scan, pick, move, logger, passes: 1 })
    return moves.map(move => move.to)
  }

  // Three members which are not restricted refuse, and a busy one has room: it is the fourth
  deepStrictEqual(await tried({ members: ['a', 'b', 'c', 'd'], restricted: ['d'], full: ['a', 'b', 'c'] }), ['a', 'b', 'c', 'd'])
  // No busy member to offer it to: three attempts, as before
  deepStrictEqual(await tried({ members: ['a', 'b', 'c', 'e'], full: ['a', 'b', 'c', 'e'] }), ['a', 'b', 'c'])

  // Only restricted members: the second is tried when the first refuses, within the three attempts
  deepStrictEqual(await tried({ members: ['a', 'b'], restricted: ['a', 'b'], full: ['a'] }), ['a', 'b'])
  deepStrictEqual(await tried({ members: ['a', 'b', 'c', 'd'], restricted: ['a', 'b', 'c', 'd'], full: ['a', 'b', 'c', 'd'] }), ['a', 'b', 'c'])

  // Two which are not restricted refuse, then a restricted one is the third: no fourth
  deepStrictEqual(await tried({ members: ['a', 'b', 'c', 'd'], restricted: ['c', 'd'], full: ['a', 'b', 'c', 'd'] }), ['a', 'b', 'c'])

  // The first one has room: nothing else is asked
  deepStrictEqual(await tried({ members: ['a', 'b'], restricted: ['b'] }), ['a'])
})

test('the last pass of a member which stops moves to the member its picker names, restricted or not', async () => {
  // The picker of a host tells whether the member is restricted: the pass which rebinds what is left takes its ID
  const placed = new Set(['app/ns/1', 'app/ns/2'])
  const moves = []
  const cutoff = Promise.withResolvers()

  const result = await new Promise(resolve => {
    drainObjects({
      scan: async () => Array.from(placed),
      pick: async () => ({ to: 'b', restricted: true }),
      move: async (objectKey, to, { forced = false } = {}) => {
        moves.push({ to, forced })

        if (!forced) {
          return { outcome: 'refused', objectKey, to, reason: 'restoring', waiter: null }
        }

        placed.delete(objectKey)
        return { outcome: 'moved', objectKey, to, evicted: false, prepared: false }
      },
      logger,
      deadline: Date.now() + 3000,
      cutoff: cutoff.promise
    }).then(resolve)

    setTimeout(() => cutoff.resolve(), 100)
  })

  deepStrictEqual([result.status, result.rebound, placed.size], ['drained', 2, 0])
  // Every move, forced or not, was given the ID of the member
  ok(moves.length >= 4 && moves.every(move => move.to === 'b'), JSON.stringify(moves))
})
