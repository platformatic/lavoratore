import { performance } from 'node:perf_hooks'

// The event loop utilization of the threads of a member, which tells the busy members, see docs/design/busy-members.md.
// The load of the objects, the CPU time of their events, does not see the work an event does after its first await,
// nor the work which is not done by Durable Objects: the event loop utilization of a thread sees all of it.

// A sample every 5 seconds, into an average over a minute
export const kUtilizationInterval = 5000
export const kUtilizationWindow = 60000
// A thread has a history once it has this many samples, and its last one must not be older than this many intervals:
// a thread which blocks stops sampling, and what it said before would keep saying that it is fine
export const kUtilizationMinSamples = 3
export const kUtilizationStaleIntervals = 3

// The average of the event loop utilization of a thread, sampled on a timer and not when it is read: between two reads
// a thread can be idle for minutes and saturated for the last one. The average covers the history observed and no
// more: it is seeded with the first sample, since the time before it is not idle time, it is unknown. A thread
// saturated since it started is busy from its first report.
export class UtilizationSampler {
  #interval
  #window
  #read
  #now
  #timer
  #last
  #average
  #samples
  #sampledAt

  constructor ({ interval = kUtilizationInterval, window = kUtilizationWindow, read = () => performance.eventLoopUtilization(), now = Date.now } = {}) {
    this.#interval = interval
    this.#window = window
    this.#read = read
    this.#now = now
    this.#timer = null
    this.#last = null
    this.#average = null
    this.#samples = 0
    this.#sampledAt = null
  }

  start () {
    if (this.#timer) {
      return
    }

    this.#last = this.#read()
    this.#timer = setInterval(() => this.sample(), this.#interval)
    this.#timer.unref()
  }

  stop () {
    clearInterval(this.#timer)
    this.#timer = null
  }

  // Takes a sample: the utilization since the one before
  sample () {
    const current = this.#read()

    if (this.#last === null) {
      this.#last = current
      return
    }

    const active = current.active - this.#last.active
    const elapsed = active + (current.idle - this.#last.idle)
    this.#last = current

    if (!(elapsed > 0)) {
      return
    }

    const utilization = Math.min(Math.max(active / elapsed, 0), 1)

    if (this.#average === null) {
      this.#average = utilization
    } else {
      const weight = 1 - Math.exp(-elapsed / this.#window)
      this.#average += (utilization - this.#average) * weight
    }

    this.#samples++
    this.#sampledAt = this.#now()
  }

  // { utilization, samples, sampledAt }: the average, null before the first sample, the number of samples and the time
  // of the last one
  report () {
    return { utilization: this.#average, samples: this.#samples, sampledAt: this.#sampledAt }
  }
}

// The utilization of a member from the reports of its threads: the one of its busiest thread, since an object sent to
// a member can land on any of them, or null when it cannot be told. That is when a thread did not report, i.e. it does
// not answer, has no history yet, i.e. it just started, or stopped sampling, i.e. it is blocked: any of them can be
// saturated.
export function memberUtilization (reports, now = Date.now(), { interval = kUtilizationInterval } = {}) {
  if (reports.length === 0) {
    return null
  }

  let highest = 0

  for (const report of reports) {
    if (!report || typeof report.utilization !== 'number' || report.samples < kUtilizationMinSamples || now - report.sampledAt > interval * kUtilizationStaleIntervals) {
      return null
    }

    highest = Math.max(highest, report.utilization)
  }

  return highest
}

// Whether a member is restricted, i.e. is sent no work it would have to do at once: its utilization is above the
// threshold, or is not known
export function isRestricted (utilization, busyUtilization) {
  return typeof utilization !== 'number' || utilization > busyUtilization
}
