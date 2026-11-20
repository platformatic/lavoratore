import { deepStrictEqual, ok, strictEqual, throws } from 'node:assert'
import { test } from 'node:test'
import { kReservationExpired, RestoreBudget } from '../lib/budget.js'

const MiB = 1024 * 1024

function createBudget (options = {}) {
  const clock = { now: 0 }
  const budget = new RestoreBudget({ limit: 100 * MiB, reservationTimeout: 30000, waiterTimeout: 15000, now: () => clock.now, ...options })
  return { budget, clock }
}

test('reservations are admitted up to the limit, and count until their restore ends', () => {
  const { budget } = createBudget()

  const first = budget.reserve({ objectKey: 'a', bytes: 60 * MiB })
  ok(first.reservation)
  deepStrictEqual(budget.reserve({ objectKey: 'b', bytes: 50 * MiB }), { refused: true, waiter: null })
  const second = budget.reserve({ objectKey: 'c', bytes: 40 * MiB })
  ok(second.reservation)
  deepStrictEqual(budget.stats(), { reserved: 100 * MiB, move: 0, demand: 0, unknown: 0, waiting: false })

  // Claimed by the activation of its object, the reservation lasts as long as the restore
  const restore = budget.begin({ objectKey: 'a', reservation: first.reservation })
  deepStrictEqual(budget.stats(), { reserved: 40 * MiB, move: 60 * MiB, demand: 0, unknown: 0, waiting: false })
  strictEqual(budget.reserve({ objectKey: 'b', bytes: 50 * MiB }).refused, true)

  restore.end()
  ok(budget.reserve({ objectKey: 'b', bytes: 50 * MiB }).reservation)
})

test('a move asking again has its reservation, as admitted, and another move of the same object gets its own', () => {
  const { budget } = createBudget()

  // The answer to the first request was lost
  const first = budget.reserve({ objectKey: 'a', bytes: 40 * MiB, attempt: 'drain' })
  strictEqual(budget.reserve({ objectKey: 'a', bytes: 90 * MiB, attempt: 'drain' }).reservation, first.reservation)
  strictEqual(budget.stats().reserved, 40 * MiB)

  // The rebalancer moves the same object at the same time: it has room too, and a reservation of its own
  const second = budget.reserve({ objectKey: 'a', bytes: 40 * MiB, attempt: 'rebalance' })
  ok(second.reservation && second.reservation !== first.reservation)
  // A third one has none
  strictEqual(budget.reserve({ objectKey: 'a', bytes: 40 * MiB, attempt: 'command' }).refused, true)

  // The drain rebinds the object, the rebalancer finds it moved and cancels: the restore of the drain is untouched
  deepStrictEqual(budget.cancel(second.reservation), { cancelled: true })
  const restore = budget.begin({ objectKey: 'a', reservation: first.reservation })
  strictEqual(restore.id, first.reservation)
  strictEqual(budget.stats().move, 40 * MiB)
})

test('without a limit nothing is reserved, and the restores are counted from their start, with no deadline', () => {
  const clock = { now: 0 }
  const budget = new RestoreBudget({ now: () => clock.now })

  deepStrictEqual(budget.reserve({ objectKey: 'a', bytes: 10 ** 12, attempt: 'm1' }), { reservation: null })
  deepStrictEqual(budget.reserve({ objectKey: 'b', wait: true }), { reservation: null })
  deepStrictEqual(budget.stats(), { reserved: 0, move: 0, demand: 0, unknown: 0, waiting: false })

  // The source took an hour to stop the object: its activation is not refused
  clock.now = 3600000
  const restore = budget.begin({ objectKey: 'a' })
  restore.setSize(10 ** 12)
  deepStrictEqual(budget.stats(), { reserved: 0, move: 0, demand: 10 ** 12, unknown: 0, waiting: false })
  restore.end()
})

test('a reservation which was not claimed expires, and its late activation is refused', () => {
  const { budget, clock } = createBudget()

  // a reserves all of the member, then stalls
  const stale = budget.reserve({ objectKey: 'a', bytes: 80 * MiB })
  strictEqual(budget.reserve({ objectKey: 'b', bytes: 80 * MiB }).refused, true)

  clock.now = 30000
  const other = budget.reserve({ objectKey: 'b', bytes: 80 * MiB })
  ok(other.reservation)
  budget.begin({ objectKey: 'b', reservation: other.reservation })

  // Its activation arrives after another restore took its place: nothing is restored for it
  throws(() => budget.begin({ objectKey: 'a', reservation: stale.reservation }), { code: kReservationExpired })
  deepStrictEqual(budget.stats(), { reserved: 0, move: 80 * MiB, demand: 0, unknown: 0, waiting: false })

  // A reservation is for its object only, and is claimed once
  const next = budget.reserve({ objectKey: 'c', bytes: 10 * MiB })
  throws(() => budget.begin({ objectKey: 'd', reservation: next.reservation }), { code: kReservationExpired })
  budget.begin({ objectKey: 'c', reservation: next.reservation })
  throws(() => budget.begin({ objectKey: 'c', reservation: next.reservation }), { code: kReservationExpired })
})

test('a restore in progress does not expire, and a claimed reservation cannot be cancelled', () => {
  const { budget, clock } = createBudget()

  const { reservation } = budget.reserve({ objectKey: 'a', bytes: 80 * MiB })
  const restore = budget.begin({ objectKey: 'a', reservation })

  clock.now = 3600000
  strictEqual(budget.reserve({ objectKey: 'b', bytes: 80 * MiB }).refused, true)
  deepStrictEqual(budget.cancel(reservation), { cancelled: false })
  strictEqual(budget.stats().move, 80 * MiB)

  restore.end()
  restore.end()
  const unclaimed = budget.reserve({ objectKey: 'b', bytes: 80 * MiB })
  deepStrictEqual(budget.cancel(unclaimed.reservation), { cancelled: true })
  deepStrictEqual(budget.stats(), { reserved: 0, move: 0, demand: 0, unknown: 0, waiting: false })
})

test('an event which activates the object before its move claims the reservation: the restore is counted once', () => {
  const { budget } = createBudget()

  const { reservation } = budget.reserve({ objectKey: 'a', bytes: 60 * MiB })
  const restore = budget.begin({ objectKey: 'a' })

  strictEqual(restore.id, reservation)
  deepStrictEqual(budget.stats(), { reserved: 0, move: 60 * MiB, demand: 0, unknown: 0, waiting: false })
  restore.end()
  deepStrictEqual(budget.stats(), { reserved: 0, move: 0, demand: 0, unknown: 0, waiting: false })
})

test('a restore on demand is never refused, counts as unknown until its size is known, and holds the moves back', () => {
  const { budget } = createBudget()

  budget.reserve({ objectKey: 'a', bytes: 90 * MiB })

  // Over the limit, and let through all the same
  const demand = budget.begin({ objectKey: 'b' })
  deepStrictEqual(budget.stats(), { reserved: 90 * MiB, move: 0, demand: 0, unknown: 1, waiting: false })

  // While its size lookup is pending no reservation is admitted, however small
  strictEqual(budget.reserve({ objectKey: 'c', bytes: 1 }).refused, true)

  demand.setSize(5 * MiB)
  deepStrictEqual(budget.stats(), { reserved: 90 * MiB, move: 0, demand: 5 * MiB, unknown: 0, waiting: false })
  ok(budget.reserve({ objectKey: 'c', bytes: 5 * MiB }).reservation)
  strictEqual(budget.reserve({ objectKey: 'd', bytes: 1 }).refused, true)

  // Nothing had to be restored: the entry is removed at once
  const current = budget.begin({ objectKey: 'e' })
  current.end()
  strictEqual(budget.stats().unknown, 0)
})

test('an object larger than the limit, or of unknown size, is admitted only on an empty member, and then runs alone', () => {
  const { budget } = createBudget()

  // Alone, it can move
  const large = budget.reserve({ objectKey: 'large', bytes: 500 * MiB })
  ok(large.reservation)
  strictEqual(budget.reserve({ objectKey: 'small', bytes: 1 }).refused, true)
  budget.cancel(large.reservation)

  const unknown = budget.reserve({ objectKey: 'hibernated' })
  ok(unknown.reservation)
  strictEqual(budget.reserve({ objectKey: 'small', bytes: 1 }).refused, true)
  const restore = budget.begin({ objectKey: 'hibernated', reservation: unknown.reservation })
  strictEqual(budget.reserve({ objectKey: 'small', bytes: 1 }).refused, true)
  restore.end()

  // With anything counted, it is refused
  budget.reserve({ objectKey: 'small', bytes: 1 })
  strictEqual(budget.reserve({ objectKey: 'large', bytes: 500 * MiB }).refused, true)
  strictEqual(budget.reserve({ objectKey: 'hibernated' }).refused, true)
})

test('a waiter holds the other reservations back until the member is empty, while its source renews it', () => {
  const { budget, clock } = createBudget()

  // Small restores keep overlapping: the member is never empty
  const first = budget.begin({ objectKey: 's1', reservation: budget.reserve({ objectKey: 's1', bytes: 10 * MiB }).reservation })
  const second = budget.begin({ objectKey: 's2', reservation: budget.reserve({ objectKey: 's2', bytes: 10 * MiB }).reservation })

  // Without wait, a refusal leaves nothing behind
  deepStrictEqual(budget.reserve({ objectKey: 'large', bytes: 500 * MiB }), { refused: true, waiter: null })
  ok(budget.reserve({ objectKey: 's3', bytes: 10 * MiB }).reservation)
  budget.begin({ objectKey: 's3' }).end()

  const refused = budget.reserve({ objectKey: 'large', bytes: 500 * MiB, wait: true })
  strictEqual(refused.refused, true)
  ok(refused.waiter)
  strictEqual(budget.stats().waiting, true)

  // No other reservation is admitted, not even one which would fit, nor a second waiter
  deepStrictEqual(budget.reserve({ objectKey: 's4', bytes: 10 * MiB }), { refused: true, waiter: null })
  deepStrictEqual(budget.reserve({ objectKey: 'other', bytes: 900 * MiB, wait: true }), { refused: true, waiter: null })

  // The restores on demand are let through
  const demand = budget.begin({ objectKey: 'd1' })
  demand.setSize(MiB)
  demand.end()

  // The round of the source lasts longer than the lifetime of a waiter: it renews it on its own
  for (clock.now = 5000; clock.now <= 45000; clock.now += 5000) {
    deepStrictEqual(budget.renew(refused.waiter), { renewed: true })
  }

  first.end()
  // Asking again with the waiter keeps it while the member is not empty
  deepStrictEqual(budget.reserve({ objectKey: 'large', bytes: 500 * MiB, waiter: refused.waiter }), { refused: true, waiter: refused.waiter })
  second.end()

  const admitted = budget.reserve({ objectKey: 'large', bytes: 500 * MiB, waiter: refused.waiter })
  ok(admitted.reservation)
  strictEqual(budget.stats().waiting, false)
})

test('a waiter which is not renewed expires, and one which is cancelled is gone', () => {
  const { budget, clock } = createBudget()

  budget.begin({ objectKey: 's1', reservation: budget.reserve({ objectKey: 's1', bytes: 10 * MiB }).reservation })
  const { waiter } = budget.reserve({ objectKey: 'large', wait: true })
  ok(waiter)
  strictEqual(budget.reserve({ objectKey: 's2', bytes: 10 * MiB }).refused, true)

  // Its source died
  clock.now = 15000
  ok(budget.reserve({ objectKey: 's2', bytes: 10 * MiB }).reservation)
  deepStrictEqual(budget.renew(waiter), { renewed: false })

  const again = budget.reserve({ objectKey: 'large', wait: true })
  deepStrictEqual(budget.cancel(again.waiter), { cancelled: true })
  ok(budget.reserve({ objectKey: 's3', bytes: 10 * MiB }).reservation)
  deepStrictEqual(budget.cancel('unknown'), { cancelled: false })

  // What fits as soon as something ends leaves no waiter
  deepStrictEqual(budget.reserve({ objectKey: 's4', bytes: 95 * MiB, wait: true }), { refused: true, waiter: null })
})

test('the reservation of an activation which is made again is kept for it', () => {
  const { budget } = createBudget()

  // The generation of the replica was ahead: the activation fails, and its owner makes it again with a higher token
  const { reservation } = budget.reserve({ objectKey: 'a', bytes: 80 * MiB })
  const failed = budget.begin({ objectKey: 'a', reservation })
  failed.unclaim()

  // Meanwhile nobody took its room
  deepStrictEqual(budget.stats(), { reserved: 80 * MiB, move: 0, demand: 0, unknown: 0, waiting: false })
  strictEqual(budget.reserve({ objectKey: 'b', bytes: 80 * MiB }).refused, true)

  const retried = budget.begin({ objectKey: 'a', reservation })
  strictEqual(retried.id, reservation)
  retried.end()

  // A restore on demand has no room to keep
  const demand = budget.begin({ objectKey: 'c' })
  demand.unclaim()
  deepStrictEqual(budget.stats(), { reserved: 0, move: 0, demand: 0, unknown: 0, waiting: false })
})
