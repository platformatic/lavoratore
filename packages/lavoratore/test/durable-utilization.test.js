import { ok, strictEqual } from 'node:assert'
import { test } from 'node:test'
import { isRestricted, memberUtilization, UtilizationSampler } from '../lib/durable/utilization.js'

// A thread whose event loop was active for the given shares of each interval of 5 seconds
function thread (shares) {
  const clock = { now: 0, active: 0, idle: 0 }
  const sampler = new UtilizationSampler({ read: () => ({ active: clock.active, idle: clock.idle }), now: () => clock.now })

  sampler.sample()

  for (const share of shares) {
    clock.active += share * 5000
    clock.idle += (1 - share) * 5000
    clock.now += 5000
    sampler.sample()
  }

  return { sampler, clock }
}

test('the average is seeded with the first sample: a thread saturated since it started is busy at once', () => {
  const { sampler } = thread([1, 1, 1])
  const report = sampler.report()

  // Starting from zero, it would say 0.22 after 15 seconds and pass 0.8 after a minute and a half
  strictEqual(report.utilization, 1)
  strictEqual(report.samples, 3)
  strictEqual(report.sampledAt, 15000)

  strictEqual(new UtilizationSampler().report().utilization, null)
})

test('the average follows the utilization over a minute, and a minute of saturation is not hidden by idle time', () => {
  // Idle for nine minutes, saturated for the last one
  const { sampler } = thread([...Array(108).fill(0), ...Array(12).fill(1)])
  const { utilization } = sampler.report()

  // A single delta over the ten minutes would say 0.1
  ok(utilization > 0.6 && utilization < 0.66, `${utilization}`)

  // And it comes down when the thread is idle again
  const idle = thread([...Array(12).fill(1), ...Array(24).fill(0)])
  ok(idle.sampler.report().utilization < 0.15, `${idle.sampler.report().utilization}`)
})

test('the utilization of a member is the one of its busiest thread', () => {
  const now = 100000
  const report = (utilization, extra = {}) => ({ utilization, samples: 12, sampledAt: now - 2000, ...extra })

  // Threads at 0.95 and 0.05: the member is busy, whatever their sum or their mean
  strictEqual(memberUtilization([report(0.95), report(0.05)], now), 0.95)
  strictEqual(memberUtilization([report(0.55), report(0.55)], now), 0.55)
  strictEqual(memberUtilization([report(0)], now), 0)
})

test('the utilization of a member is not known when a thread has no history, does not answer, or stopped sampling', () => {
  const now = 100000
  const report = (utilization, extra = {}) => ({ utilization, samples: 12, sampledAt: now - 2000, ...extra })

  // A thread which just started, i.e. one Watt added: two samples are not a history
  strictEqual(memberUtilization([report(0.2), report(1, { samples: 2 })], now), null)
  strictEqual(memberUtilization([report(0.2), { utilization: null, samples: 0, sampledAt: null }], now), null)
  // A thread which did not answer
  strictEqual(memberUtilization([report(0.2), null], now), null)
  // A thread which reported 0.2 and then blocked: its last sample is more than three intervals old
  strictEqual(memberUtilization([report(0.2), report(0.2, { sampledAt: now - 15001 })], now), null)
  strictEqual(memberUtilization([report(0.2), report(0.2, { sampledAt: now - 15000 })], now), 0.2)
  // No thread at all
  strictEqual(memberUtilization([], now), null)
})

test('a member is restricted when it is busy, or when its utilization is not known', () => {
  strictEqual(isRestricted(0.81, 0.8), true)
  strictEqual(isRestricted(0.8, 0.8), false)
  strictEqual(isRestricted(0, 0.8), false)
  strictEqual(isRestricted(null, 0.8), true)
  strictEqual(isRestricted(undefined, 0.8), true)
  strictEqual(isRestricted(NaN, 0.8), true)
})
