// How many reset objects of a thread are closed, and replicate their last writes, at the same time
export const kResetConcurrency = 16

// How many resets are logged one by one in each kResetLogWindow: the others are counted in one warning
export const kResetLogged = 10
export const kResetLogWindow = 1000

// The objects which were reset and wait to be closed.
//
// An object which is reset stops at once: its events fail, and it acknowledges nothing more. Closing its database and
// replicating its last writes is what costs, memory above all, and a thread can lose all its objects in the same
// instant: when the registry cannot be reached their leases expire together. So at most `limit` of them are closed at
// a time, and the others wait, still counted among the objects in memory, which they are.
//
// An object somebody waits for, i.e. one with a call which will activate it again, goes first: see hurry().
export class ResetQueue {
  #limit
  #running
  // The objects which wait, by key, in the order they came
  #waiting
  // Those of them somebody waits for
  #hurried
  #lifted

  constructor (limit = kResetConcurrency) {
    this.#limit = limit
    this.#running = 0
    this.#waiting = new Map()
    this.#hurried = new Set()
    this.#lifted = false
  }

  get waiting () {
    return this.#waiting.size
  }

  get running () {
    return this.#running
  }

  // Resolves once the object may be closed: release() must follow
  acquire (key) {
    if (this.#lifted || this.#running < this.#limit) {
      this.#running++
      return Promise.resolve()
    }

    return new Promise(resolve => this.#waiting.set(key, resolve))
  }

  release () {
    this.#running--
    this.#next()
  }

  // The object goes before the ones nobody waits for
  hurry (key) {
    if (this.#waiting.has(key)) {
      this.#hurried.add(key)
    }
  }

  // No object waits from now on: the thread stops, and closes them all within its timeout
  lift () {
    this.#lifted = true
    this.#next()
  }

  #next () {
    while (this.#waiting.size > 0 && (this.#lifted || this.#running < this.#limit)) {
      let key = this.#hurried.values().next().value

      if (key === undefined) {
        key = this.#waiting.keys().next().value
      }

      const resolve = this.#waiting.get(key)
      this.#waiting.delete(key)
      this.#hurried.delete(key)
      this.#running++
      resolve()
    }
  }
}

// Logs the resets: the first ones of each window one by one, with their error, and the others in one warning, by
// reason. A thread which loses all its leases would write a warning with a stack for each of its objects otherwise.
export class ResetLog {
  #logger
  #logged
  #skipped
  #timer

  constructor (logger) {
    this.#logger = logger
    this.#logged = 0
    this.#skipped = new Map()
    this.#timer = null
  }

  add (objectKey, reason, err) {
    this.#timer ??= setTimeout(() => this.flush(), kResetLogWindow).unref()

    if (this.#logged < kResetLogged) {
      this.#logged++
      this.#logger.warn({ err, objectKey, reason }, 'Resetting a Durable Object.')
      return
    }

    this.#skipped.set(reason, (this.#skipped.get(reason) ?? 0) + 1)
  }

  flush () {
    clearTimeout(this.#timer)
    this.#timer = null
    this.#logged = 0

    if (this.#skipped.size === 0) {
      return
    }

    let objects = 0

    for (const count of this.#skipped.values()) {
      objects += count
    }

    this.#logger.warn({ objects, reasons: Object.fromEntries(this.#skipped) }, `Reset ${objects} more Durable Objects.`)
    this.#skipped.clear()
  }
}

// Logs a message which can come in bursts: the first ones of each window one by one, with their context, and the
// others as a count. When the registry cannot be reached, every object which leaves the memory fails the same way.
export class BurstLog {
  #logger
  #level
  #message
  #summary
  #logged
  #skipped
  #timer

  // summary(count) is the message which stands for the entries which were not logged
  constructor (logger, level, message, summary) {
    this.#logger = logger
    this.#level = level
    this.#message = message
    this.#summary = summary
    this.#logged = 0
    this.#skipped = 0
    this.#timer = null
  }

  add (context) {
    this.#timer ??= setTimeout(() => this.flush(), kResetLogWindow).unref()

    if (this.#logged < kResetLogged) {
      this.#logged++
      this.#logger[this.#level](context, this.#message)
      return
    }

    this.#skipped++
  }

  flush () {
    clearTimeout(this.#timer)
    this.#timer = null
    this.#logged = 0

    if (this.#skipped > 0) {
      this.#logger[this.#level]({ objects: this.#skipped }, this.#summary(this.#skipped))
      this.#skipped = 0
    }
  }
}
