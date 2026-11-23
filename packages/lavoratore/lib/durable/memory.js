// How many Durable Objects a thread keeps in memory, see docs/design/memory-limits.md.
//
// Each object in memory costs a few hundred kilobytes, most of them of its SQLite connection, outside the heap of
// JavaScript: a Watt instance which keeps activating objects runs out of memory, and is killed with all of them. Two
// things bound them: a number of objects per thread, and the memory of the Watt instance, read from its container
// and compared with its limit.

import { ensureLoggableError } from '@platformatic/foundation'
import { readFileSync } from 'node:fs'
import { join } from 'node:path'

export const kMemoryInterval = 1000
// Under pressure the thread keeps this fraction fewer objects than it holds, and again while its memory keeps growing
export const kPressureStep = 0.1
// The memory must grow by this fraction of the limit for the cap to be lowered again, and come down by it under the
// threshold for the cap to be lifted: by half the threshold when that is less, so that a low threshold can be left
export const kPressureMargin = 0.02
// A thread under pressure keeps at least this many objects: with none it would refuse every event
export const kPressureFloor = 1
// After this many checks in a row without the memory growing, the cap is raised by one step
export const kPressureCalm = 30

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

// An estimate of the memory charged to a control group which the kernel cannot give back at once, in bytes: everything
// charged, i.e. the memory of the processes and the one the kernel uses for them, such as the entries of their open
// files and their page tables, without the cache of the files which can be dropped. The pages of the cache waiting to
// be written, or being written, cannot be dropped before the storage takes them, and stay counted: so do the pages of
// shared memory, which are counted with the files. Throws when it cannot be read.
export function readCgroupMemory (folder) {
  const charged = readFileSync(join(folder, 'memory.current'), 'utf8').trim()
  const current = Number(charged)
  const stat = { file: 0, shmem: 0, file_dirty: 0, file_writeback: 0 }

  for (const line of readFileSync(join(folder, 'memory.stat'), 'utf8').split('\n')) {
    const space = line.indexOf(' ')
    const name = line.slice(0, space)

    if (Object.hasOwn(stat, name)) {
      stat[name] = Number(line.slice(space + 1))
    }
  }

  const reclaimable = Math.max(stat.file - stat.shmem - stat.file_dirty - stat.file_writeback, 0)
  const used = current - reclaimable

  if (charged === '' || !Number.isSafeInteger(used) || used < 0) {
    throw new Error(`Unexpected memory of the control group ${folder}: "${charged}" charged, ${JSON.stringify(stat)}.`)
  }

  return used
}

// Returns the function a thread reads the memory of the Watt instance with: it returns { used, limit }, with a null
// limit when the container has none, and a null used when the memory could not be read this time.
//
// What is counted is what the kernel counts against the limit, see readCgroupMemory(): the resident set of the process
// misses the memory the kernel uses for it, a tenth of the limit of a small container with thousands of open
// databases. The resident set is used where the control group was never read, as outside Linux: all the threads of a
// Watt instance are in the same process. Once the control group was read, a read which fails is a sample missed, and
// not a sample of the resident set: the two are not the same measure, and a lower one would lift a cap set from the
// other. So is a limit which cannot be read, once the container had one: with none, the cap would be lifted, as it is
// when the limit is reported as removed. All of these are logged, once each: the memory is read every second.
export function createMemoryReader ({ constrained = () => process.constrainedMemory(), folder, logger } = {}) {
  let wasRead = false
  let lastLimit = null
  let fallbackLogged = false
  let missLogged = false
  let limitLogged = false

  return function readMemory () {
    const constraint = constrained()
    const limit = constraint > 0 && Number.isSafeInteger(constraint) ? constraint : null

    if (limit === null) {
      // A number too large to be a size is how a container without a limit is reported: the limit was removed. Any
      // other value, such as 0, tells that the limit could not be read.
      if (constraint > Number.MAX_SAFE_INTEGER) {
        lastLimit = null
      }

      if (lastLimit === null) {
        return { used: process.memoryUsage.rss(), limit }
      }

      if (!limitLogged) {
        limitLogged = true
        logger?.warn({ limit: constraint }, 'Cannot read the memory limit of the Watt instance, which it had: the cap on the Durable Objects in memory stays as it is until it is read again.')
      }

      return { used: null, limit: lastLimit }
    }

    lastLimit = limit

    try {
      // Not looked for again when the process has none
      if (folder === undefined) {
        folder = null
        folder = cgroupFolder()
      }

      if (folder !== null) {
        const used = readCgroupMemory(folder)
        wasRead = true
        return { used, limit }
      }
    } catch (err) {
      if (wasRead) {
        if (!missLogged) {
          missLogged = true
          logger?.warn({ err: ensureLoggableError(err) }, 'Cannot read the memory of the control group of the Watt instance: the cap on the Durable Objects in memory stays as it is until it is read again.')
        }

        return { used: null, limit }
      }

      if (!fallbackLogged) {
        fallbackLogged = true
        logger?.warn({ err: ensureLoggableError(err) }, 'Cannot read the memory of the control group of the Watt instance: the memory pressure follows the resident set of its process, which misses the memory the kernel uses for it.')
      }
    }

    return { used: process.memoryUsage.rss(), limit }
  }
}

// Decides the cap on the objects in memory of a thread: the lower of the number configured and the one set under
// memory pressure.
//
// Under pressure, i.e. with the memory of the Watt instance above `pressure` of its limit, the cap is set to a step under
// the objects the thread holds: the least recently used idle ones are then evicted. Memory given back by an object is
// not returned to the system, it is used again by the next one: so the memory does not come down, and the cap is
// what keeps it from growing. While it still grows, i.e. the objects left are larger or busier, the cap is lowered by
// one more step. It is lifted when the memory comes down under the threshold.
//
// The memory of the process is not only the one of the objects of this thread, and it may never come down: so the
// cap is never lowered under a floor, and it is raised again, one step at a time, while the memory stays where it
// was when the cap was last lowered. The objects added then use the memory given back by the ones evicted; if the
// memory grows instead, the cap is lowered again. Each such round may leave the memory one margin higher, so the cap
// is not raised past half way between the threshold and the limit. The checks are counted, not the time: 30 seconds
// with the default interval.
export class MemoryGovernor {
  #maxObjects
  #pressure
  #read
  #dynamic
  #usedAtCut
  #calm
  #ratio

  constructor ({ maxObjects = null, pressure = 0.8, logger, read = createMemoryReader({ logger }) } = {}) {
    this.#maxObjects = maxObjects ?? null
    this.#pressure = pressure ?? null
    this.#read = read
    this.#dynamic = null
    this.#usedAtCut = 0
    this.#calm = 0
    this.#ratio = null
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

    const { used, limit } = this.#read()

    if (limit === null) {
      this.#ratio = null
      this.#dynamic = null
      return this.cap
    }

    // A sample missed changes nothing: the cap is relaxed only by a reading
    if (used === null) {
      return this.cap
    }

    this.#ratio = used / limit

    if (this.#dynamic === null) {
      if (this.#ratio >= this.#pressure) {
        this.#lower(objects, used)
      }

      return this.cap
    }

    if (this.#ratio < this.#pressure - Math.min(kPressureMargin, this.#pressure / 2)) {
      this.#dynamic = null
      return this.cap
    }

    // The memory of the process may come down without leaving the pressure: what it grows from is then that level
    this.#usedAtCut = Math.min(this.#usedAtCut, used)

    if (used > this.#usedAtCut + limit * kPressureMargin) {
      // The memory kept growing since the cap was last lowered. Under the threshold, i.e. within the margin kept to
      // leave it, the cap stays as it is.
      this.#calm = 0

      if (this.#ratio >= this.#pressure) {
        this.#lower(objects, used)
      }
    } else if (++this.#calm >= kPressureCalm) {
      this.#calm = 0

      // Only a cap the thread is at: one it is far from would be raised for ever
      if (this.#ratio < (1 + this.#pressure) / 2 && objects * (1 + kPressureStep) >= this.#dynamic) {
        this.#dynamic += Math.max(Math.ceil(this.#dynamic * kPressureStep), 1)
      }
    }

    return this.cap
  }

  #lower (objects, used) {
    const held = Math.min(objects, this.#dynamic ?? Infinity)
    this.#dynamic = Math.max(Math.floor(held * (1 - kPressureStep)), kPressureFloor)
    this.#usedAtCut = used
    this.#calm = 0
  }
}
