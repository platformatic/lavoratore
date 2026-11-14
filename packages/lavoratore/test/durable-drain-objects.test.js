import { deepStrictEqual, strictEqual } from 'node:assert'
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
  deepStrictEqual(result, { status: 'drained', moved: 1, rebound: 1, failed: 0, blocked: 0, remaining: 0, held: 0, namespaces: [] })
  strictEqual(moves.length, 2)
})

test('a drain is blocked by the objects which no member can receive', async () => {
  const { scan, move } = member(['app/ns/1-active', 'app/other/2-idle'])
  const result = await drainObjects({ scan, pick: async objectKey => (objectKey.startsWith('app/ns/') ? 'other' : null), move, logger })
  deepStrictEqual(result, { status: 'blocked', moved: 1, rebound: 0, failed: 0, blocked: 1, remaining: 1, held: 0, namespaces: ['other'] })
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
