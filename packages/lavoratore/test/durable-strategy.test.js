import { deepStrictEqual, strictEqual } from 'node:assert'
import { test } from 'node:test'
import { NamespaceStrategy } from '../lib/durable/valkey.js'

// The first candidate, so that the choice of the candidates is what is tested
const first = { pick: candidates => candidates[0] ?? null }

function setup (utilizations = {}) {
  const members = new Map([
    ['old-1', { promoted: true, hosted: null, admission: 1 }],
    ['old-2', { promoted: true, hosted: null, admission: 1 }],
    ['new-1', { promoted: true, hosted: null, admission: 2 }],
    ['new-2', { promoted: true, hosted: null, admission: 2 }]
  ])

  for (const [memberId, utilization] of Object.entries(utilizations)) {
    members.get(memberId).utilization = utilization
  }

  const strategy = new NamespaceStrategy(first, members)
  const pick = (candidates, options = {}) => strategy.pick(candidates.map(memberId => ({ memberId })), { destinationId: 'app/ns/1', ...options })?.memberId ?? null
  return { pick }
}

test('an object refused by the members of the newest deployment does not go to an older one', () => {
  const { pick } = setup()

  // An old member is emptied: its objects go to the new deployment
  strictEqual(pick(['old-2', 'new-1', 'new-2']), 'new-1')
  strictEqual(pick(['old-2', 'new-1', 'new-2'], { refused: ['new-1'] }), 'new-2')

  // Both new members restore too much already: the other old member is not a target
  strictEqual(pick(['old-2', 'new-1', 'new-2'], { refused: ['new-1', 'new-2'] }), null)
  strictEqual(pick(['old-2', 'new-1'], { refused: ['new-1'] }), null)
})

test('the member an object waits on is chosen when it is eligible, and only then', () => {
  const { pick } = setup()

  deepStrictEqual(pick(['old-2', 'new-1', 'new-2'], { prefer: 'new-2' }), 'new-2')
  // Not a member of the deployment the object goes to, nor one which just refused it
  deepStrictEqual(pick(['old-2', 'new-1', 'new-2'], { prefer: 'old-2' }), 'new-1')
  deepStrictEqual(pick(['old-2', 'new-1', 'new-2'], { prefer: 'new-2', refused: ['new-2'] }), 'new-1')
  // Nor one which is gone
  deepStrictEqual(pick(['old-2', 'new-1'], { prefer: 'new-2' }), 'new-1')
})

test('an object which moves goes to a member which is not restricted, and to a restricted one only when there is no other', () => {
  const candidates = ['old-2', 'new-1', 'new-2']
  const { pick } = setup({ 'old-1': 0.1, 'old-2': 0.1, 'new-1': 0.9, 'new-2': 0.2 })
  const moving = options => pick(candidates, { avoidRestricted: true, ...options })

  // new-1 comes first for the strategy, and is busy
  strictEqual(moving(), 'new-2')
  // The placement of a new object does not look at it
  strictEqual(pick(candidates), 'new-1')

  // new-2 refused: the busy member is all that is left, in the same deployment, and the old one is not a target
  strictEqual(moving({ refused: ['new-2'] }), 'new-1')
  strictEqual(moving({ refused: ['new-2', 'new-1'] }), null)

  // Only a restricted one, when asked so
  strictEqual(moving({ restrictedOnly: true }), 'new-1')
  strictEqual(setup({ 'new-1': 0.1, 'new-2': 0.2 }).pick(candidates, { avoidRestricted: true, restrictedOnly: true }), null)
})

test('among the restricted members the least busy comes first, and those whose utilization is not known last', () => {
  const candidates = ['new-1', 'new-2']

  // Both busy: the one at 0.81 before the one at 0.85, then the other when the first refuses
  const busy = setup({ 'new-1': 0.85, 'new-2': 0.81 })
  strictEqual(busy.pick(candidates, { avoidRestricted: true }), 'new-2')
  strictEqual(busy.pick(candidates, { avoidRestricted: true, refused: ['new-2'] }), 'new-1')

  // A member which publishes no utilization, i.e. of the version before, or with a thread which just started
  const unknown = setup({ 'new-2': 0.95 })
  strictEqual(unknown.pick(candidates, { avoidRestricted: true }), 'new-2')
  strictEqual(unknown.pick(candidates, { avoidRestricted: true, refused: ['new-2'] }), 'new-1')

  // The member an object waits on is preferred within its kind only
  const waiting = setup({ 'new-1': 0.9, 'new-2': 0.2 })
  strictEqual(waiting.pick(candidates, { avoidRestricted: true, prefer: 'new-1' }), 'new-2')
  strictEqual(waiting.pick(candidates, { avoidRestricted: true, prefer: 'new-1', refused: ['new-2'] }), 'new-1')
})
