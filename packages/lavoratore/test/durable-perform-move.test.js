import { deepStrictEqual, strictEqual } from 'node:assert'
import { test } from 'node:test'
import { performMove } from '../lib/durable/move.js'

const logger = { warn () {}, info () {}, debug () {} }

// A registry with an object placed on "a", and the steps of a move recorded in order
function setup ({ rebind = 'rebound' } = {}) {
  const steps = []
  const registry = {
    getDestination: async () => ({ memberId: 'a' }),
    getMember: async memberId => ({ memberId }),
    rebindDestination: async () => {
      steps.push('rebind')
      return { outcome: rebind, token: 7 }
    },
    markMoved: async () => {}
  }

  const move = options => performMove({
    registry,
    objectKey: 'app/ns/1',
    to: 'b',
    from: 'a',
    reason: 'test',
    logger,
    evict: async () => {
      steps.push('evict')
      return { evicted: true }
    },
    activate: async (target, reservation) => {
      steps.push(`activate:${reservation}`)
      return { prepared: true }
    },
    cancel: async (target, id) => {
      steps.push(`cancel:${id}`)
    },
    ...options
  })

  return { steps, move }
}

test('a move with prepare reserves the restore before it rebinds, and its activation carries the reservation', async () => {
  const { steps, move } = setup()
  const asked = []
  const result = await move({
    bytes: 1024,
    wait: true,
    waiter: 'w1',
    reserve: async (target, options) => {
      steps.push('reserve')
      asked.push([target.memberId, options])
      return { reservation: 'r1' }
    }
  })

  deepStrictEqual(steps, ['reserve', 'rebind', 'evict', 'activate:r1'])
  strictEqual(typeof asked[0][1].attempt, 'string')
  deepStrictEqual(asked, [['b', { bytes: 1024, wait: true, waiter: 'w1', attempt: asked[0][1].attempt }]])
  deepStrictEqual([result.outcome, result.prepared], ['moved', true])
})

test('a move refused by a target which restores too much changes nothing, and reports the waiter left there', async () => {
  const { steps, move } = setup()
  const result = await move({ reserve: async () => ({ refused: true, waiter: 'w1' }) })

  deepStrictEqual(steps, [])
  deepStrictEqual(result, { outcome: 'refused', objectKey: 'app/ns/1', to: 'b', reason: 'restoring', waiter: 'w1' })
})

test('a move without prepare reserves nothing', async () => {
  const { steps, move } = setup()
  const result = await move({ prepare: false, reserve: async () => { throw new Error('Not expected') } })

  deepStrictEqual(steps, ['rebind', 'evict'])
  strictEqual(result.prepared, false)
})

test('a reservation which is not used is cancelled', async () => {
  // The object moved meanwhile
  const moved = setup({ rebind: 'moved' })
  strictEqual((await moved.move({ reserve: async () => ({ reservation: 'r1' }) })).reason, 'moved')
  deepStrictEqual(moved.steps, ['rebind', 'cancel:r1'])

  // The member gave up reserving while the answer was on its way: the object is left to its last pass
  const late = setup()
  let cut = false
  const result = await late.move({
    isCutoff: () => cut,
    reserve: async () => {
      cut = true
      return { reservation: 'r2' }
    }
  })
  deepStrictEqual(late.steps, ['cancel:r2'])
  deepStrictEqual([result.outcome, result.reason], ['refused', 'cutoff'])
})

test('a target without a limit, or without the reservations, is moved to as before', async () => {
  const unlimited = setup()
  strictEqual((await unlimited.move({ reserve: async () => ({ reservation: null }) })).outcome, 'moved')
  deepStrictEqual(unlimited.steps, ['rebind', 'evict', 'activate:null'])

  const unsupported = setup()
  strictEqual((await unsupported.move({ reserve: async () => ({ reservation: null, unsupported: true }) })).outcome, 'moved')
  deepStrictEqual(unsupported.steps, ['rebind', 'evict', 'activate:null'])
})

test('a target which does not answer its reservation is not moved to: whether it has room is not known', async () => {
  // The target is full, and the answer which says so is lost
  const { steps, move } = setup()
  const result = await move({ reserve: async () => { throw new Error('The session closed') } })

  deepStrictEqual(steps, [])
  deepStrictEqual([result.outcome, result.reason], ['refused', 'unreachable'])
})
