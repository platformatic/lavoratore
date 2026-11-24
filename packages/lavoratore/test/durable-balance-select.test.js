import { deepStrictEqual, strictEqual } from 'node:assert'
import { test } from 'node:test'
import { isMovable, selectObjects, selectRelief } from '../lib/durable/balance/select.js'

// Six objects of a member: two not in memory, two idle, one with an event in flight and one with an open WebSocket
const owned = ['busy', 'evicted-b', 'idle-new', 'socket', 'evicted-a', 'idle-old']
const activity = new Map([
  ['idle-old', { inflight: 0, webSockets: 0, lastUsed: 10, moving: false }],
  ['idle-new', { inflight: 0, webSockets: 0, lastUsed: 20, moving: false }],
  ['busy', { inflight: 1, webSockets: 0, lastUsed: 30, moving: false }],
  ['socket', { inflight: 0, webSockets: 2, lastUsed: 5, moving: false }]
])
const none = new Set()

function select (options) {
  return selectObjects({ owned, activity, recent: none, ...options })
}

test('the objects not in memory go first, then the idle ones by least recent use, then the busy ones', () => {
  deepStrictEqual(select({ count: 6 }), { selected: ['evicted-a', 'evicted-b', 'idle-old', 'idle-new', 'socket', 'busy'], skipped: 0, kept: 0 })
  deepStrictEqual(select({ count: 3 }).selected, ['evicted-a', 'evicted-b', 'idle-old'])
  deepStrictEqual(select({ count: 6, evacuation: false }), { selected: ['evicted-a', 'evicted-b', 'idle-old', 'idle-new'], skipped: 0, kept: 2 })
  deepStrictEqual(select({ count: 6, evacuation: false, activeObjects: 'move' }).selected, ['evicted-a', 'evicted-b', 'idle-old', 'idle-new', 'socket', 'busy'])
})

test('the objects being moved and those moved within the cooldown are never chosen', () => {
  const moving = new Map([...activity, ['idle-old', { inflight: 0, webSockets: 0, lastUsed: 10, moving: true }]])
  deepStrictEqual(selectObjects({ owned, activity: moving, recent: new Set(['evicted-a']), count: 6 }), {
    selected: ['evicted-b', 'idle-new', 'socket', 'busy'],
    skipped: 2,
    kept: 0
  })
})

test('balancing leaves the busy objects in place with "idle", and every object in memory with "keep"', () => {
  deepStrictEqual(select({ count: 6, evacuation: false, activeObjects: 'idle' }), { selected: ['evicted-a', 'evicted-b', 'idle-old', 'idle-new'], skipped: 0, kept: 2 })
  deepStrictEqual(select({ count: 6, evacuation: false, activeObjects: 'keep' }), { selected: ['evicted-a', 'evicted-b'], skipped: 0, kept: 4 })

  // Only the objects the count asked for are counted as kept: the others were not asked to move
  deepStrictEqual(select({ count: 3, evacuation: false, activeObjects: 'keep' }), { selected: ['evicted-a', 'evicted-b'], skipped: 0, kept: 1 })
  deepStrictEqual(select({ count: 2, evacuation: false, activeObjects: 'keep' }), { selected: ['evicted-a', 'evicted-b'], skipped: 0, kept: 0 })
})

test('an evacuation moves every object whatever the setting', () => {
  for (const activeObjects of ['move', 'idle', 'keep']) {
    deepStrictEqual(select({ count: 6, evacuation: true, activeObjects }), { selected: ['evicted-a', 'evicted-b', 'idle-old', 'idle-new', 'socket', 'busy'], skipped: 0, kept: 0 })
  }
})

test('an object is checked again as its move begins', () => {
  const idle = { inflight: 0, webSockets: 0, lastUsed: 10, moving: false }
  const balance = activeObjects => ({ evacuation: false, activeObjects })

  // Not in memory anymore, or still: movable in every mode
  for (const activeObjects of ['move', 'idle', 'keep']) {
    strictEqual(isMovable(undefined, balance(activeObjects)), true)
  }

  // Activated since it was chosen
  strictEqual(isMovable(idle, balance('keep')), false)
  strictEqual(isMovable(idle, balance('idle')), true)

  // A WebSocket accepted, or an event started, since it was chosen
  strictEqual(isMovable({ ...idle, webSockets: 1 }, balance('idle')), false)
  strictEqual(isMovable({ ...idle, inflight: 1 }, balance('idle')), false)
  strictEqual(isMovable({ ...idle, inflight: 1 }, balance('move')), true)

  // An evacuation moves it whatever happened, and nothing moves an object being moved
  strictEqual(isMovable({ ...idle, inflight: 1, webSockets: 1 }, { evacuation: true, activeObjects: 'keep' }), true)
  strictEqual(isMovable({ ...idle, moving: true }, { evacuation: true, activeObjects: 'move' }), false)
})

test('to make room a member gives the objects it left out first, then the ones in memory nobody uses', () => {
  const leftOut = new Set(['evicted-b'])
  const relief = options => selectRelief({ owned, activity, recent: none, leftOut, ...options })

  // evicted-a is not in memory and was not left out: moving it makes no room
  deepStrictEqual(relief({ count: 10 }), { selected: ['evicted-b', 'idle-old', 'idle-new'], skipped: 1, kept: 2 })
  deepStrictEqual(relief({ count: 2 }).selected, ['evicted-b', 'idle-old'])
  deepStrictEqual(relief({ count: 10, activeObjects: 'keep' }).selected, ['evicted-b'])
  deepStrictEqual(relief({ count: 10, activeObjects: 'move' }).selected.length, 5)
  deepStrictEqual(selectRelief({ owned, activity, recent: new Set(['evicted-b']), leftOut, count: 1 }).selected, ['idle-old'])
})
