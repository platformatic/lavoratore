// How many Durable Objects a thread keeps in memory, see docs/design/memory-limits.md.
//
// Each object in memory costs a few hundred kilobytes, most of them of its SQLite connection, outside the heap of
// JavaScript: a Watt instance which keeps activating objects runs out of memory, and is killed with all of them. Two
// things bound them: a number of objects per thread, and the memory of the Watt instance, read from its process and
// compared with the limit of its container.

export const kMemoryInterval = 1000
// Under pressure the thread keeps this fraction fewer objects than it holds, and again while its memory keeps growing
export const kPressureStep = 0.1
// The memory must grow by this fraction of the limit for the cap to be lowered again, and come down by it under the
// threshold for the cap to be lifted: by half the threshold when that is less, so that a low threshold can be left
export const kPressureMargin = 0.02

// The memory the process uses, and the limit of its container, null when it has none. The resident set of the process
// is what is counted, as the kernel does against the limit, without the cache of the files it gives back under
// pressure: all the threads of a Watt instance are in the same process.
export function readMemory () {
  const limit = process.constrainedMemory()
  return { used: process.memoryUsage.rss(), limit: limit > 0 && Number.isSafeInteger(limit) ? limit : null }
}

// Decides the cap on the objects in memory of a thread: the lower of the number configured and the one set under
// memory pressure.
//
// Under pressure, i.e. with the memory of the process above `pressure` of its limit, the cap is set to a step under
// the objects the thread holds: the least recently used idle ones are then evicted. Memory given back by an object is
// not returned to the system, it is used again by the next one: so the memory does not come down, and the cap is
// what keeps it from growing. While it still grows, i.e. the objects left are larger or busier, the cap is lowered by
// one more step. It is lifted when the memory comes down under the threshold.
export class MemoryGovernor {
  #maxObjects
  #pressure
  #read
  #dynamic
  #usedAtCut
  #ratio

  constructor ({ maxObjects = null, pressure = 0.8, read = readMemory } = {}) {
    this.#maxObjects = maxObjects ?? null
    this.#pressure = pressure ?? null
    this.#read = read
    this.#dynamic = null
    this.#usedAtCut = 0
    this.#ratio = null
  }

  // The objects the thread may hold, or null when nothing bounds them
  get cap () {
    if (this.#dynamic === null) {
      return this.#maxObjects
    }

    return this.#maxObjects === null ? this.#dynamic : Math.min(this.#maxObjects, this.#dynamic)
  }

  // The memory of the process as a fraction of its limit, as last read: null without a limit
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

    const { used, limit } = this.#read()

    if (limit === null) {
      this.#ratio = null
      this.#dynamic = null
      return this.cap
    }

    this.#ratio = used / limit

    if (this.#ratio >= this.#pressure) {
      // The first time, or again when the memory kept growing since the cap was last lowered
      if (this.#dynamic === null || used > this.#usedAtCut + limit * kPressureMargin) {
        const held = Math.min(objects, this.#dynamic ?? Infinity)
        this.#dynamic = Math.max(Math.floor(held * (1 - kPressureStep)), 0)
        this.#usedAtCut = used
      }
    } else if (this.#ratio < this.#pressure - Math.min(kPressureMargin, this.#pressure / 2)) {
      this.#dynamic = null
    }

    return this.cap
  }
}
