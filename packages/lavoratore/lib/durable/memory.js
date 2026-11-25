// How many Durable Objects a thread keeps in memory, see docs/design/memory-limits.md.
//
// An object in memory costs a few hundred kilobytes, mostly outside the heap of JavaScript. Two things bound them: a
// number of objects per thread, and the memory of the Watt instance compared with its limit.

import { ensureLoggableError } from '@platformatic/foundation'
import { readFileSync } from 'node:fs'
import { totalmem } from 'node:os'
import { join } from 'node:path'

// The defaults of the settings of `durableObjects.memory`, see docs/durable-objects.md
export const kMemoryInterval = 1000
// `step`: under pressure the cap is lowered by this fraction of the objects held, and raised by the same fraction later
export const kPressureStep = 0.1
// `margin`: the memory must grow by this fraction of the limit before the cap is lowered again
export const kPressureMargin = 0.02
// `minObjects`: the cap is never lowered under this many objects. With none a thread would refuse every event
export const kPressureFloor = 1
// `calmChecks`: checks in a row without a new high before the cap is raised by one step
export const kPressureCalm = 30
// `peakChecks`: the cap is raised or removed on the highest memory of the last checks, between this many and twice as
// many, and not on the last reading: the memory swings by a few percent of the limit with the same objects
export const kPressurePeakChecks = kPressureCalm * 5

// The defaults of `durableObjects.memory.saturation`
// `threshold`: sent with the saturation signal, above it ICC adds Watt instances
export const kSaturationThreshold = 0.9
// `window`: an object left out counts for this long, in milliseconds
export const kSaturationWindow = 60000
// `maxObjects`: at most this many objects left out are remembered, past them the saturation stops growing
export const kSaturationObjects = 10000

// The saturation of a thread: (objects in memory + objects left out) / cap.
//
// An object is left out when it was evicted to make room, or its activation was refused, within the window, a minute
// by default, and it is not back in memory. 1 is a thread at its cap, 3 a thread asked for three times the objects it may hold, 0 a
// thread without a cap. Each object counts once, however many of its events were refused.
export class Saturation {
  #missing
  #window
  #maxObjects

  constructor ({ window = kSaturationWindow, maxObjects = kSaturationObjects } = {}) {
    this.#window = window
    this.#maxObjects = maxObjects
    // The objects which could not be kept, with the time they were last missed: in the order of that time
    this.#missing = new Map()
  }

  // An object was evicted to make room, or its activation was refused
  missed (key, now = Date.now()) {
    if (this.#missing.delete(key) || this.#missing.size < this.#maxObjects) {
      this.#missing.set(key, now)
    }
  }

  // An object is in memory
  kept (key) {
    this.#missing.delete(key)
  }

  value (held, cap, now = Date.now()) {
    for (const [key, at] of this.#missing) {
      if (at > now - this.#window) {
        break
      }

      this.#missing.delete(key)
    }

    return cap === null ? 0 : (held + this.#missing.size) / Math.max(cap, 1)
  }

  // The keys of the objects left out, as of the last value()
  missing () {
    return Array.from(this.#missing.keys())
  }
}

// A saturated thread gives objects away until it holds this much less than the saturation threshold, as a share of
// its cap, and a thread has room up to the same level: between the two a thread neither gives nor receives
export const kReliefMargin = 0.1
// Each thread publishes its pressure this often, and one which is older than kPressureMaxAge is not counted
export const kPressureInterval = 5000
export const kPressureMaxAge = 20000

// What a thread tells the rebalancer about the room of its objects, see docs/design/saturation-relief.md:
// { give, room }.
//
// - `give` counts, by namespace key, the objects a saturated thread wants on another member: the ones it left out, and
//   the ones it holds above the level it should come down to.
// - `room` is how many objects it can receive: 0 when it is saturated, null when nothing bounds its objects.
//
// held are the objects in memory by namespace key, and leftOut the keys of the objects left out.
export function threadPressure ({ cap, saturation, threshold, held, leftOut }) {
  if (cap === null) {
    return { give: {}, room: null }
  }

  const total = Object.values(held).reduce((sum, count) => sum + count, 0)
  const level = Math.floor(cap * Math.max(threshold - kReliefMargin, 0))

  if (saturation < threshold) {
    return { give: {}, room: Math.max(level - total, 0) }
  }

  const give = {}

  for (const objectKey of leftOut) {
    const keyId = objectKey.split('/')[1]
    give[keyId] = (give[keyId] ?? 0) + 1
  }

  // What it holds above the level, shared between the namespaces by the objects of each in memory
  const excess = Math.max(total - level, 0)

  for (const [keyId, count] of Object.entries(held)) {
    const share = Math.round(excess * count / total)

    if (share > 0) {
      give[keyId] = (give[keyId] ?? 0) + share
    }
  }

  return { give, room: 0 }
}

// The pressure of a member from the ones of its threads, [{ give, room, at }]: what they give summed, and the room of
// the thread with the least times the threads, since an object sent to a member lands on any of them. null when no
// thread told, or the last one told too long ago: the member then neither gives nor receives for its room.
export function memberPressure (threads, now = Date.now()) {
  const recent = threads.filter(thread => thread && now - thread.at <= kPressureMaxAge)

  if (recent.length === 0) {
    return null
  }

  const give = {}
  let room = Infinity

  for (const thread of recent) {
    for (const [keyId, count] of Object.entries(thread.give ?? {})) {
      give[keyId] = (give[keyId] ?? 0) + count
    }

    room = Math.min(room, thread.room ?? Infinity)
  }

  return { give, room: Object.keys(give).length > 0 ? 0 : room * recent.length }
}

// The folder of the control group of this process, in the unified hierarchy (cgroup v2). In a container it is the
// control group the memory limit is set on. Throws when the process has none, as outside Linux.
export function cgroupFolder (membership = '/proc/self/cgroup', root = '/sys/fs/cgroup') {
  for (const line of readFileSync(membership, 'utf8').split('\n')) {
    if (line.startsWith('0::')) {
      return join(root, line.slice(3))
    }
  }

  throw new Error(`No control group of the unified hierarchy (cgroup v2) in ${membership}.`)
}

// The memory of a control group, in bytes, as { used, charged }. Throws when it cannot be read.
//
// - `charged` is what counts against the limit and cannot be dropped at once: memory.current without the clean cache
//   of the files.
// - `used` is `charged` without the entries of the files the kernel keeps (slab_reclaimable): evicting objects does
//   not free them.
export function readCgroupMemory (folder) {
  const text = readFileSync(join(folder, 'memory.current'), 'utf8').trim()
  const current = Number(text)
  const stat = { file: 0, shmem: 0, file_dirty: 0, file_writeback: 0, slab_reclaimable: 0 }

  for (const line of readFileSync(join(folder, 'memory.stat'), 'utf8').split('\n')) {
    const space = line.indexOf(' ')
    const name = line.slice(0, space)

    if (Object.hasOwn(stat, name)) {
      stat[name] = Number(line.slice(space + 1))
    }
  }

  const charged = current - Math.max(stat.file - stat.shmem - stat.file_dirty - stat.file_writeback, 0)
  const used = charged - stat.slab_reclaimable

  if (text === '' || !Number.isSafeInteger(used) || used < 0) {
    throw new Error(`Unexpected memory of the control group ${folder}: "${text}" charged, ${JSON.stringify(stat)}.`)
  }

  return { used, charged }
}

// Returns the function which reads the memory of the Watt instance, as { used, charged, limit }.
//
// - In a container with a memory limit (Linux, cgroup v2), the memory is the one of its control group, see
//   readCgroupMemory(). `limit` is the limit of the container, or `memory.limit` when that is lower.
// - Without a container limit, as on macOS or in local development, the memory is the resident set of the process and
//   `limit` is `memory.limit`, or the total memory of the machine when it is not set. That is logged once: where a
//   container has a limit which cannot be read, the total memory is the one of its host, and `memory.limit` is needed.
// - With a container limit and a control group which cannot be read, the resident set is used. That is logged once,
//   as information: it is the normal case where there is no control group.
// - Once a read succeeded, one which fails returns a null `used`, and the caller keeps its cap. The resident set is a
//   lower measure, and would remove a cap set from the control group.
export function createMemoryReader ({ constrained = () => process.constrainedMemory(), total = totalmem, folder, limit: configured = null, logger } = {}) {
  let wasRead = false
  let lastLimit = null
  let fallbackLogged = false
  let missLogged = false
  let limitLogged = false
  let totalLogged = false
  const bound = limit => configured === null ? limit : Math.min(limit, configured)

  return function readMemory () {
    const constraint = constrained()
    const contained = constraint > 0 && Number.isSafeInteger(constraint) ? constraint : null

    if (contained === null) {
      // A number too large to be a size is how a container without a limit is reported: the limit was removed. Any
      // other value, such as 0, tells that the limit could not be read.
      if (constraint > Number.MAX_SAFE_INTEGER) {
        lastLimit = null
      }

      if (lastLimit === null) {
        if (configured !== null) {
          return { used: process.memoryUsage.rss(), limit: configured }
        }

        const machine = total()
        const limit = machine > 0 && Number.isSafeInteger(machine) ? machine : null

        if (limit !== null && !totalLogged) {
          totalLogged = true
          logger?.info({ limit }, 'The Watt instance has no memory limit: the memory pressure follows the resident set of its process, against the total memory of the machine. Set "memory.limit" to choose another one.')
        }

        return { used: process.memoryUsage.rss(), limit }
      }

      if (!limitLogged) {
        limitLogged = true
        logger?.warn({ limit: constraint }, 'Cannot read the memory limit of the Watt instance, which it had: the cap on the Durable Objects in memory stays as it is until it is read again.')
      }

      return { used: null, limit: bound(lastLimit) }
    }

    lastLimit = contained
    const limit = bound(contained)

    try {
      // Not looked for again when the process has none
      if (folder === undefined) {
        folder = null
        folder = cgroupFolder()
      }

      if (folder !== null) {
        const { used, charged } = readCgroupMemory(folder)
        wasRead = true
        return { used, charged, limit }
      }
    } catch (err) {
      if (wasRead) {
        if (!missLogged) {
          missLogged = true
          logger?.warn({ err: ensureLoggableError(err) }, 'Cannot read the memory of the control group of the Watt instance: the cap on the Durable Objects in memory stays as it is until it is read again.')
        }

        return { used: null, limit }
      }

      // Not a warning: nothing is wrong where there is no control group to read, as in development
      if (!fallbackLogged) {
        fallbackLogged = true
        logger?.info({ err: ensureLoggableError(err) }, 'Cannot read the memory of the control group of the Watt instance: the memory pressure follows the resident set of its process, which misses the memory the kernel uses for it.')
      }
    }

    return { used: process.memoryUsage.rss(), limit }
  }
}

// Decides how many objects a thread may hold: the lower of `maxObjects` and a cap set under memory pressure.
//
// - Above `pressure` of the limit, the cap is set one step under the objects held: the idle ones are evicted.
// - Each time the memory reaches a new high after that, the cap is lowered by one more step.
// - After some checks without a new high, and with room left, the cap is raised by one step.
// - The cap is removed once the memory stayed under the threshold for a few minutes.
//
// The reasons and the measurements behind each rule are in docs/design/memory-limits.md.
export class MemoryGovernor {
  #maxObjects
  #pressure
  #step
  #margin
  #minObjects
  #calmChecks
  #peakWindow
  #read
  // The limit the cap was set against
  #limit
  #dynamic
  #usedAtCut
  #calm
  #ratio
  // The highest memory of the checks of the current window and of the previous one, see `peakChecks`
  #peaks
  #peakChecks

  constructor ({
    maxObjects = null,
    pressure = 0.8,
    limit = null,
    step = kPressureStep,
    margin = kPressureMargin,
    minObjects = kPressureFloor,
    calmChecks = kPressureCalm,
    peakChecks = kPressurePeakChecks,
    logger,
    read = createMemoryReader({ limit, logger })
  } = {}) {
    this.#maxObjects = maxObjects ?? null
    this.#pressure = pressure ?? null
    this.#step = step
    this.#margin = margin
    this.#minObjects = minObjects
    this.#calmChecks = calmChecks
    this.#peakWindow = peakChecks
    this.#read = read
    this.#limit = null
    this.#dynamic = null
    this.#usedAtCut = 0
    this.#calm = 0
    this.#ratio = null
    this.#peaks = [0, 0]
    this.#peakChecks = 0
  }

  // The objects the thread may hold, or null when nothing bounds them
  get cap () {
    if (this.#dynamic === null) {
      return this.#maxObjects
    }

    return this.#maxObjects === null ? this.#dynamic : Math.min(this.#maxObjects, this.#dynamic)
  }

  // The memory of the Watt instance as a fraction of its limit, as last read: null without a limit
  get ratio () {
    return this.#ratio
  }

  get underPressure () {
    return this.#dynamic !== null
  }

  // Reads the memory, with the objects the thread holds now, and returns the cap
  check (objects) {
    if (this.#pressure === null) {
      return this.cap
    }

    const { used, charged = used, limit } = this.#read()

    if (limit === null) {
      this.#ratio = null
      this.#limit = null
      this.#dynamic = null
      return this.cap
    }

    // A sample missed changes nothing: the cap is relaxed only by a reading
    if (used === null) {
      return this.cap
    }

    // Another limit, e.g. the one of the container was removed and the one of the machine is left: the cap set
    // against the one before says nothing, and is decided again from this reading
    if (limit !== this.#limit) {
      this.#limit = limit
      this.#dynamic = null
    }

    this.#ratio = used / limit

    // Whether all that is charged to the container leaves room for more objects: what the kernel keeps for it does
    // not lower the cap, since evicting objects does not free it, but more objects are not taken while it fills the
    // room they would need.
    const room = charged / limit < (1 + this.#pressure) / 2

    if (this.#dynamic === null) {
      if (this.#ratio >= this.#pressure) {
        this.#lower(objects, used)
      } else if (!room) {
        // Nothing is evicted: the thread keeps the objects it holds, and takes no more
        this.#hold(Math.max(objects, this.#minObjects), used)
      }

      return this.cap
    }

    this.#track(used)

    // Lifted when the memory stayed under the threshold for a while: at a low of its swings, a thread without a cap
    // takes as many objects as it is sent, and the memory comes back higher than it was
    if (room && Math.max(...this.#peaks) / limit < this.#pressure - Math.min(this.#margin, this.#pressure / 2)) {
      this.#dynamic = null
      return this.cap
    }

    if (used > this.#usedAtCut + limit * this.#margin) {
      // A new high since the cap was last lowered. Under the threshold, i.e. within the margin kept to leave it, the
      // cap stays as it is.
      this.#calm = 0

      if (this.#ratio >= this.#pressure) {
        this.#lower(objects, used)
      }
    } else if (++this.#calm >= this.#calmChecks) {
      this.#calm = 0

      // Only a cap the thread is at: one it is far from would be raised for ever. And only when the memory left room
      // for a while, not at a low of its swings.
      const ceiling = this.#pressure + (1 - this.#pressure) / 4

      if (Math.max(...this.#peaks) / limit < ceiling && objects * (1 + this.#step) >= this.#dynamic) {
        this.#dynamic += Math.max(Math.ceil(this.#dynamic * this.#step), 1)
      }
    }

    return this.cap
  }

  // Keeps the highest memory of the last checks, in two windows: the one being filled and the one before it
  #track (used) {
    if (++this.#peakChecks > this.#peakWindow) {
      this.#peaks = [this.#peaks[1], used]
      this.#peakChecks = 1
    } else {
      this.#peaks[1] = Math.max(this.#peaks[1], used)
    }
  }

  #lower (objects, used) {
    const held = Math.min(objects, this.#dynamic ?? Infinity)
    this.#hold(Math.max(Math.floor(held * (1 - this.#step)), this.#minObjects), used)
  }

  #hold (cap, used) {
    // A cap which is set, and not lowered, starts the windows of the highest memory
    if (this.#dynamic === null) {
      this.#peaks = [0, used]
      this.#peakChecks = 1
    }

    this.#dynamic = cap
    this.#usedAtCut = used
    this.#calm = 0
  }
}
