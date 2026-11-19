import { deepStrictEqual } from 'node:assert'
import { test } from 'node:test'
import { selectObjects } from '../lib/durable/balance/select.js'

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
  // By default a move which balances the members moves them all, as an evacuation does
  deepStrictEqual(select({ count: 6, evacuation: false }).selected.length, 6)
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
