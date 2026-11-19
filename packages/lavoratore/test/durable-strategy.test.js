import { deepStrictEqual, strictEqual } from 'node:assert'
import { test } from 'node:test'
import { NamespaceStrategy } from '../lib/durable/valkey.js'

// The first candidate, so that the choice of the candidates is what is tested
const first = { pick: candidates => candidates[0] ?? null }

function setup () {
  const members = new Map([
    ['old-1', { promoted: true, hosted: null, admission: 1 }],
    ['old-2', { promoted: true, hosted: null, admission: 1 }],
    ['new-1', { promoted: true, hosted: null, admission: 2 }],
    ['new-2', { promoted: true, hosted: null, admission: 2 }]
  ])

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
