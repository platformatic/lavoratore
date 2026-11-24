import { deepStrictEqual, notStrictEqual, ok, strictEqual, throws } from 'node:assert'
import { mkdir, mkdtemp, rm, writeFile } from 'node:fs/promises'
import { createRequire } from 'node:module'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { test } from 'node:test'
import { setTimeout as sleep } from 'node:timers/promises'
import { request } from 'undici'
import { resolveDurableObjectsConfig, resolveLimits } from '../lib/durable/config.js'
import { Instance } from '../lib/durable/instance.js'
import { cgroupFolder, createMemoryReader, kPressureCalm, kPressurePeakChecks, kSaturationObjects, kSaturationThreshold, kSaturationWindow, MemoryGovernor, readCgroupMemory, Saturation, kPressureMaxAge, memberPressure, threadPressure } from '../lib/durable/memory.js'
import { createMetrics } from '../lib/durable/metrics.js'
import { createRuntime } from './helper.js'

// The Prometheus client of Watt, which Lavoratore gets from the runtime and does not depend on itself
const client = createRequire(createRequire(import.meta.url).resolve('@platformatic/runtime'))('@platformatic/prom-client')

// The cap after the memory stayed as it is for as long as the governor looks back, see kPressurePeakChecks
function stays (governor, objects) {
  let cap

  for (let i = 0; i < kPressurePeakChecks * 2; i++) {
    cap = governor.check(objects)
  }

  return cap
}

test('the cap on the objects is the lower of the number configured and the one set under memory pressure', () => {
  const memory = { used: 0, limit: 1000 }
  const governor = new MemoryGovernor({ pressure: 0.8, read: () => memory })

  // Nothing bounds the objects under the threshold
  memory.used = 700
  strictEqual(governor.check(100), null)
  strictEqual(governor.ratio, 0.7)
  strictEqual(governor.underPressure, false)

  // Above it the thread keeps a tenth fewer objects than it holds
  memory.used = 850
  strictEqual(governor.check(100), 90)
  strictEqual(governor.underPressure, true)

  // The memory given back by the objects evicted is not returned to the system: while it does not grow, the cap stays
  strictEqual(governor.check(90), 90)
  memory.used = 860
  strictEqual(governor.check(90), 90)

  // It grows all the same, i.e. the objects left got larger: a tenth fewer again, of the objects the cap allows
  memory.used = 880
  strictEqual(governor.check(95), 81)

  const full = new MemoryGovernor({ pressure: 0.8, read: () => ({ used: 990, limit: 1000 }) })
  strictEqual(full.check(3), 2)
  strictEqual(full.check(0), 2)

  // The cap is lifted when the memory stays under the threshold, with a margin: not when it only passes there
  memory.used = 790
  strictEqual(stays(governor, 10), 81)
  memory.used = 700
  strictEqual(governor.check(81), 81)
  memory.used = 880
  strictEqual(governor.check(81), 81)
  memory.used = 700
  strictEqual(governor.check(81), 81)
  strictEqual(stays(governor, 81), null)
  strictEqual(governor.underPressure, false)

  // A low threshold can be left too: the margin is at most half of it
  const low = new MemoryGovernor({ pressure: 0.01, read: () => memory })
  memory.used = 20
  strictEqual(low.check(10), 9)
  memory.used = 6
  strictEqual(low.check(9), 9)
  memory.used = 4
  strictEqual(stays(low, 9), null)

  // With a number configured the lower one applies
  const capped = new MemoryGovernor({ maxObjects: 50, pressure: 0.8, read: () => memory })
  strictEqual(capped.check(40), 50)
  memory.used = 900
  strictEqual(capped.check(40), 36)
  strictEqual(capped.check(100), 36)
  memory.used = 100
  strictEqual(stays(capped, 100), 50)
})

test('the cap set under memory pressure has a floor, and is raised again when the memory left room for a while', () => {
  const memory = { used: 850, limit: 1000 }
  const governor = new MemoryGovernor({ pressure: 0.8, read: () => memory })

  function calm (objects, checks = kPressureCalm) {
    let cap

    for (let i = 0; i < checks; i++) {
      cap = governor.check(objects)
    }

    return cap
  }

  // A thread always keeps one object, however much the memory grows
  strictEqual(governor.check(1), 1)
  memory.used = 880
  strictEqual(governor.check(1), 1)
  memory.used = 990
  strictEqual(governor.check(0), 1)

  // Nothing is raised this close to the limit
  strictEqual(calm(1), 1)

  // The memory of the process came down, not under the threshold: nothing is raised while the high it came from is
  // among the last checks, since it could be a low of its swings
  memory.used = 840
  strictEqual(calm(1), 1)
  strictEqual(calm(1, kPressurePeakChecks), 1)

  // It stayed there: the cap is raised a step at a time
  strictEqual(calm(1, kPressurePeakChecks), 2)
  strictEqual(calm(2), 3)
  strictEqual(calm(3), 4)

  // Not while the thread holds far fewer objects than it may
  strictEqual(calm(1), 4)

  strictEqual(calm(4), 5)
  strictEqual(calm(5), 6)

  // Not a quarter of the way from the threshold to the limit, where one more step could leave the kernel too little
  memory.used = 860
  strictEqual(calm(6, kPressurePeakChecks * 2), 6)
  memory.used = 840
  strictEqual(calm(6, kPressurePeakChecks * 2), 7)

  // The memory swings under the high the cap was last lowered at, 990: nothing is lowered, however often
  for (let i = 0; i < 20; i++) {
    memory.used = i % 2 === 0 ? 1000 : 830
    strictEqual(governor.check(7), 7)
  }

  // The cap is lowered once for each new high, a margin above the last: ten times at most up to the limit
  const growing = new MemoryGovernor({ pressure: 0.8, read: () => memory })
  const caps = new Set()
  memory.used = 800

  for (let i = 0; i < 400; i++) {
    memory.used = Math.min(800 + i, 1000) - (i % 7) * 15
    caps.add(growing.check(1000))
  }

  ok(caps.size <= 11, `${[...caps]}`)
  ok(growing.cap >= 340, `${growing.cap}`)

  memory.used = 700
  strictEqual(stays(governor, 7), null)
})

test('the step, the margin, the floor and the checks of the memory pressure are the ones configured', () => {
  const memory = { used: 850, limit: 1000 }
  const governor = new MemoryGovernor({ pressure: 0.8, step: 0.5, margin: 0.1, minObjects: 20, calmChecks: 2, peakChecks: 3, read: () => memory })

  // Half the objects, and not under the floor
  strictEqual(governor.check(100), 50)
  strictEqual(governor.cap, 50)

  // 5% more is under the margin: nothing is lowered. 10% more is a new high
  memory.used = 900
  strictEqual(governor.check(50), 50)
  memory.used = 960
  strictEqual(governor.check(50), 25)
  memory.used = 1000
  strictEqual(governor.check(25), 25)
  strictEqual(new MemoryGovernor({ pressure: 0.8, step: 0.9, minObjects: 20, read: () => memory }).check(100), 20)

  // With room, the cap is raised by a half every two checks, once the high is out of the last three to six
  memory.used = 820
  const caps = []

  for (let i = 0; i < 10; i++) {
    caps.push(governor.check(governor.cap))
  }

  deepStrictEqual(caps, [25, 25, 25, 25, 25, 25, 38, 38, 57, 57])

  // And removed once the highest of the last checks is a margin under the threshold
  memory.used = 690
  deepStrictEqual([1, 2, 3, 4, 5, 6].map(() => governor.check(10)).at(-1), null)
})

test('the memory is not looked at without a limit, or when the pressure is disabled', () => {
  let reads = 0
  const unlimited = new MemoryGovernor({ maxObjects: 10, read: () => { reads++; return { used: 10 ** 12, limit: null } } })
  strictEqual(unlimited.check(1000), 10)
  strictEqual(unlimited.ratio, null)
  strictEqual(reads, 1)

  const disabled = new MemoryGovernor({ pressure: null, read: () => { throw new Error('read') } })
  strictEqual(disabled.check(1000), null)
  strictEqual(disabled.cap, null)
})

test('the memory is the one charged to the container, with the one of the kernel and without the cache of the files', async t => {
  const root = await mkdtemp(join(tmpdir(), 'lavoratore-cgroup-'))
  t.after(() => rm(root, { recursive: true, force: true }))

  // The control group of the process is the one of the unified hierarchy
  const membership = join(root, 'cgroup')
  await writeFile(membership, '1:name=systemd:/ignored\n0::/kubepods/pod1/container\n')
  const folder = cgroupFolder(membership, root)
  strictEqual(folder, join(root, 'kubepods/pod1/container'))
  await writeFile(membership, '0::/\n')
  strictEqual(cgroupFolder(membership, root), join(root, '/'))
  await writeFile(membership, '2:memory:/legacy\n')
  throws(() => cgroupFolder(membership, root), /No control group of the unified hierarchy/)
  throws(() => cgroupFolder(join(root, 'missing'), root), { code: 'ENOENT' })

  // 1840 MB of the process and 207 MB of the kernel are counted, 300 MB of cache are not, 10 MB of shared memory are
  const MB = 1024 * 1024
  const limit = 2048 * MB
  const write = async (current, stat) => {
    await mkdir(folder, { recursive: true })
    await writeFile(join(folder, 'memory.current'), `${current}\n`)
    await writeFile(join(folder, 'memory.stat'), Object.entries(stat).map(([name, value]) => `${name} ${value * MB}\n`).join(''))
  }

  const clean = { anon: 1840, file: 310, kernel: 207, shmem: 10, file_mapped: 5, file_dirty: 0, file_writeback: 0, slab_reclaimable: 0 }
  await write(2357 * MB, clean)
  deepStrictEqual(readCgroupMemory(folder), { used: 2057 * MB, charged: 2057 * MB })

  // The entries of the files the kernel keeps are charged, and are not counted as used
  await write(2357 * MB, { ...clean, slab_reclaimable: 175 })
  deepStrictEqual(readCgroupMemory(folder), { used: 1882 * MB, charged: 2057 * MB })
  await write(2357 * MB, clean)

  // The same cache counts when it waits to be written, or is being written: it cannot be dropped yet
  await write(2357 * MB, { ...clean, file_dirty: 120, file_writeback: 30 })
  deepStrictEqual(readCgroupMemory(folder), { used: 2207 * MB, charged: 2207 * MB })
  await write(2357 * MB, { ...clean, file_dirty: 400 })
  deepStrictEqual(readCgroupMemory(folder), { used: 2357 * MB, charged: 2357 * MB })
  await write(2357 * MB, clean)

  const warnings = []
  const notes = []
  const logger = {
    warn: (context, message) => warnings.push({ code: context.err.code, message }),
    info: (context, message) => notes.push({ code: context.err.code, message })
  }
  const constrained = () => limit
  const read = createMemoryReader({ constrained, folder, logger })
  deepStrictEqual(read(), { used: 2057 * MB, charged: 2057 * MB, limit })
  deepStrictEqual(warnings, [])

  // Once the control group was read, a read which fails is a sample missed, logged once
  await writeFile(join(folder, 'memory.current'), 'max\n')
  throws(() => readCgroupMemory(folder), /Unexpected memory of the control group/)
  deepStrictEqual(read(), { used: null, limit })
  deepStrictEqual(read(), { used: null, limit })
  strictEqual(warnings.length, 1)
  ok(warnings[0].message.endsWith('stays as it is until it is read again.'), warnings[0].message)
  await write(2357 * MB, clean)
  deepStrictEqual(read(), { used: 2057 * MB, charged: 2057 * MB, limit })

  // Where it was never read the resident set of the process is used, and that is logged once
  throws(() => readCgroupMemory(join(root, 'missing')), { code: 'ENOENT' })
  const missing = createMemoryReader({ constrained, folder: join(root, 'missing'), logger })

  for (let i = 0; i < 2; i++) {
    const { used, limit: read } = missing()
    strictEqual(read, limit)
    ok(used > 0 && used <= process.memoryUsage.rss() * 2, `${used}`)
  }

  // Not as a warning: there is nothing wrong where there is no control group
  strictEqual(warnings.length, 1)
  strictEqual(notes.length, 1)
  strictEqual(notes[0].code, 'ENOENT')
  ok(notes[0].message.includes('follows the resident set of its process'), notes[0].message)

  // Without a container limit the control group is not read: the limit is the memory of the machine, logged once
  const machine = createMemoryReader({ constrained: () => 0, total: () => 4096 * MB, folder: join(root, 'missing'), logger: { info: (context, message) => notes.push({ ...context, message }) } })
  strictEqual(machine().limit, 4096 * MB)
  ok(machine().used > 0)
  strictEqual(notes.length, 2)
  strictEqual(notes[1].limit, 4096 * MB)
  ok(notes[1].message.includes('total memory of the machine'), notes[1].message)
  strictEqual(warnings.length, 1)

  // And nothing is compared when that is not known either
  strictEqual(createMemoryReader({ constrained: () => 0, total: () => 0 })().limit, null)
  ok(createMemoryReader()().used > 0)
})

test('a limit which is configured gives the memory pressure where the container has none, on the resident set of the process', () => {
  const rss = process.memoryUsage.rss()

  // No container limit, as on macOS: the memory of the machine, unless a limit is configured
  strictEqual(createMemoryReader({ constrained: () => 0, total: () => rss * 8 })().limit, rss * 8)
  const read = createMemoryReader({ constrained: () => 0, limit: rss * 4 })()
  strictEqual(read.limit, rss * 4)
  ok(read.used > 0 && read.used <= rss * 2, `${read.used}`)

  // In a container the lower of the two applies
  strictEqual(createMemoryReader({ constrained: () => 1000, folder: '/missing', limit: 400 })().limit, 400)
  strictEqual(createMemoryReader({ constrained: () => 1000, folder: '/missing', limit: 4000 })().limit, 1000)

  // The governor reads it by itself: under the limit there is no cap, above it there is one
  const calm = new MemoryGovernor({ limit: rss * 100 })
  strictEqual(calm.check(1000), null)
  ok(calm.ratio > 0 && calm.ratio < 0.8, `${calm.ratio}`)

  const pressed = new MemoryGovernor({ limit: Math.ceil(rss / 2) })
  strictEqual(pressed.check(1000), 900)
  strictEqual(pressed.underPressure, true)

  const resolve = memory => resolveDurableObjectsConfig({ application: 'app', applications: [], root: tmpdir(), wrangler: {}, options: { memory } }).memory
  deepStrictEqual(resolve({ limit: 1024 }), { maxObjects: null, pressure: 0.8, limit: 1024, step: 0.1, margin: 0.02, minObjects: 1, calmChecks: 30, peakChecks: 150, checkInterval: 1000, saturation: { threshold: 0.9, window: 60000, maxObjects: 10000 } })
  strictEqual(resolve(undefined).limit, null)
})

test('a cap set under memory pressure stays through a reading of the memory which is missed', async t => {
  const root = await mkdtemp(join(tmpdir(), 'lavoratore-cgroup-'))
  t.after(() => rm(root, { recursive: true, force: true }))

  const MB = 1024 * 1024
  const charge = current => writeFile(join(root, 'memory.current'), `${current * MB}\n`)
  await writeFile(join(root, 'memory.stat'), 'file 0\n')

  // The resident set of this process is far under the limit: read in place of the control group, it would lift the cap
  const limit = 64 * 1024 * MB
  const governor = new MemoryGovernor({ pressure: 0.8, read: createMemoryReader({ constrained: () => limit, folder: root }) })

  await charge(60 * 1024)
  strictEqual(governor.check(100), 90)
  const ratio = governor.ratio

  await rm(join(root, 'memory.current'))
  strictEqual(governor.check(90), 90)
  strictEqual(governor.underPressure, true)
  strictEqual(governor.ratio, ratio)

  await charge(60 * 1024)
  strictEqual(governor.check(90), 90)
  strictEqual(governor.underPressure, true)

  // Neither does a limit which cannot be read, once the container had one
  const warnings = []
  let reported = 2048 * MB
  const limited = new MemoryGovernor({
    pressure: 0.8,
    read: createMemoryReader({ constrained: () => reported, total: () => 2 ** 50, folder: root, logger: { warn: (_, message) => warnings.push(message), info: () => {} } })
  })

  await charge(2000)
  strictEqual(limited.check(100), 90)
  const high = limited.ratio

  reported = 0
  strictEqual(limited.check(90), 90)
  strictEqual(limited.check(90), 90)
  strictEqual(limited.underPressure, true)
  strictEqual(limited.ratio, high)
  strictEqual(warnings.length, 1)
  ok(warnings[0].startsWith('Cannot read the memory limit of the Watt instance'), warnings[0])

  reported = 2048 * MB
  strictEqual(limited.check(90), 90)
  strictEqual(limited.underPressure, true)

  // A limit which was removed is not one which cannot be read: the memory of the machine is what is left, and the cap
  // set against the limit of the container goes
  reported = 2 ** 64
  strictEqual(limited.check(90), null)
  strictEqual(limited.underPressure, false)
  ok(limited.ratio < 0.01, `${limited.ratio}`)
  reported = 0
  strictEqual(limited.check(90), null)
  strictEqual(warnings.length, 1)

  reported = 2048 * MB
  strictEqual(limited.check(100), 90)

  // Only a reading relaxes it
  await charge(1024)
  strictEqual(stays(governor, 90), null)
  strictEqual(stays(limited, 90), null)
})

test('what the kernel keeps for the container does not lower the cap, and keeps it from being lifted', () => {
  // 2000 of limit, the pressure at 1600, no room with 1800 or more charged
  const memory = { used: 1720, charged: 1800, limit: 2000 }
  const governor = new MemoryGovernor({ pressure: 0.8, read: () => memory })
  strictEqual(governor.check(1000), 900)
  strictEqual(governor.ratio, 0.86)

  // The cache of the kernel fills the container: the objects are not evicted for it, however long it grows
  for (let charged = 1800; charged <= 2000; charged += 10) {
    memory.charged = charged

    for (let i = 0; i < kPressureCalm; i++) {
      strictEqual(governor.check(900), 900)
    }
  }

  strictEqual(governor.ratio, 0.86)

  // The memory which is not given back still lowers it
  memory.used = 1770
  memory.charged = 1990
  strictEqual(governor.check(900), 810)

  // The cap is not lifted without room: evictions brought down what is used, not what is charged
  memory.used = 1540
  memory.charged = 1960

  for (let i = 0; i < kPressureCalm * 2; i++) {
    strictEqual(governor.check(810), 810)
  }

  strictEqual(governor.underPressure, true)
  memory.charged = 1790
  strictEqual(stays(governor, 810), null)

  // A thread without a cap, with no room in what is charged, keeps the objects it holds and takes no more at once:
  // nothing is evicted, and its cap is raised a step at a time, as what it uses allows
  const fresh = new MemoryGovernor({ pressure: 0.8, read: () => memory })
  memory.used = 1540
  memory.charged = 1960
  strictEqual(fresh.check(120), 120)
  strictEqual(fresh.underPressure, true)

  for (let i = 0; i < kPressureCalm - 1; i++) {
    strictEqual(fresh.check(120), 120)
  }

  strictEqual(fresh.check(120), 132)

  // One which holds none can still take its first
  const empty = new MemoryGovernor({ pressure: 0.8, read: () => memory })
  strictEqual(empty.check(0), 1)

  memory.charged = 1790
  strictEqual(stays(fresh, 132), null)
  strictEqual(stays(empty, 1), null)
})

test('the saturation is the objects in memory plus those left out, divided by the cap', () => {
  const saturation = new Saturation()
  const now = 1_000_000
  const miss = (prefix, count, at) => {
    for (let i = 0; i < count; i++) {
      saturation.missed(`${prefix}-${i}`, at)
    }
  }

  // Nothing bounds the objects: the thread needs no room, whatever it holds
  strictEqual(saturation.value(500, null, now), 0)

  // Under a cap it is how full the thread is
  strictEqual(saturation.value(50, 100, now), 0.5)
  strictEqual(saturation.value(100, 100, now), 1)

  // The objects it could not keep count too: it would hold three times as many
  miss('first', 150, now)
  miss('second', 50, now + 500)
  strictEqual(saturation.value(100, 100, now + 1000), 3)

  // For a minute
  miss('third', 100, now + 30000)
  strictEqual(saturation.value(100, 100, now + kSaturationWindow - 1), 4)
  strictEqual(saturation.value(100, 100, now + kSaturationWindow + 1000), 2)
  strictEqual(saturation.value(100, 100, now + 30000 + kSaturationWindow + 1000), 1)

  // They are forgotten with the cap
  miss('fourth', 100, now + 200000)
  strictEqual(saturation.value(100, null, now + 200000), 0)
  strictEqual(saturation.value(0, 1, now + 200000), 100)
})

test('the saturation counts the objects which are missing, not the events', () => {
  const now = 1_000_000

  // A thread with all its 100 objects busy: a thousand retries for one more object miss one object
  const retried = new Saturation()

  for (let i = 0; i < 1000; i++) {
    retried.missed('one', now + i)
  }

  strictEqual(retried.value(100, 100, now + 1000), 1.01)

  // A thousand different objects miss a thousand
  const different = new Saturation()

  for (let i = 0; i < 1000; i++) {
    different.missed(`object-${i}`, now + i)
  }

  strictEqual(different.value(100, 100, now + 1000), 11)

  // An object missed again counts from its last time
  strictEqual(retried.value(100, 100, now + kSaturationWindow + 500), 1.01)
  strictEqual(retried.value(100, 100, now + kSaturationWindow + 1000), 1)

  // The same two objects evicted and activated in turn, forty times: the one in memory is not missing
  const turns = new Saturation()

  for (let i = 0; i < 40; i++) {
    turns.kept('a')
    turns.missed('b', now + i)
    turns.kept('b')
    turns.missed('a', now + i)
  }

  strictEqual(turns.value(1, 1, now + 100), 2)
  turns.kept('a')
  strictEqual(turns.value(1, 1, now + 100), 1)

  // The objects remembered are bounded, and the latest ones are
  const many = new Saturation()

  for (let i = 0; i < kSaturationObjects + 500; i++) {
    many.missed(`object-${i}`, now)
  }

  strictEqual(many.value(0, 1, now + 1), kSaturationObjects)
  many.missed('object-0', now + 2)
  strictEqual(many.value(0, 1, now + 3), kSaturationObjects)

  // The window and the objects remembered are the ones configured
  const short = new Saturation({ window: 1000, maxObjects: 2 })

  for (const key of ['a', 'b', 'c']) {
    short.missed(key, now)
  }

  strictEqual(short.value(2, 2, now + 999), 2)
  strictEqual(short.value(2, 2, now + 1000), 1)

  const resolve = memory => resolveDurableObjectsConfig({ application: 'app', applications: [], root: tmpdir(), wrangler: {}, options: { memory } }).memory.saturation
  deepStrictEqual(resolve(undefined), { threshold: 0.9, window: 60000, maxObjects: 10000 })
  deepStrictEqual(resolve({ saturation: { threshold: 0.7 } }), { threshold: 0.7, window: 60000, maxObjects: 10000 })
})

test('a thread tells what it gives when it is saturated, and its room otherwise', () => {
  const held = { ns: 90, other: 30 }

  // Nothing bounds its objects
  deepStrictEqual(threadPressure({ cap: null, saturation: 0, threshold: 0.9, held, leftOut: [] }), { give: {}, room: null })

  // Under the threshold: room up to a tenth under it, i.e. 0.8 of the cap
  deepStrictEqual(threadPressure({ cap: 200, saturation: 0.6, threshold: 0.9, held, leftOut: [] }), { give: {}, room: 40 })
  deepStrictEqual(threadPressure({ cap: 140, saturation: 0.86, threshold: 0.9, held, leftOut: [] }), { give: {}, room: 0 })

  // Saturated: the objects left out, and what it holds above 0.8 of the cap, by the objects of each namespace
  deepStrictEqual(threadPressure({ cap: 120, saturation: 1.02, threshold: 0.9, held, leftOut: ['app/ns/a', 'app/ns/b', 'app/other/c'] }), { give: { ns: 20, other: 7 }, room: 0 })
  deepStrictEqual(threadPressure({ cap: 130, saturation: 0.92, threshold: 0.9, held, leftOut: [] }), { give: { ns: 12, other: 4 }, room: 0 })

  // A member: what its threads give, or the room of the one with the least for each of them
  const now = 100000
  deepStrictEqual(memberPressure([{ give: {}, room: 40, at: now }, { give: {}, room: 10, at: now - 1000 }], now), { give: {}, room: 20 })
  deepStrictEqual(memberPressure([{ give: { ns: 3 }, room: 0, at: now }, { give: { ns: 2, other: 1 }, room: 0, at: now }, { give: {}, room: 50, at: now }], now), { give: { ns: 5, other: 1 }, room: 0 })
  deepStrictEqual(memberPressure([{ give: {}, room: null, at: now }, { give: {}, room: null, at: now }], now), { give: {}, room: Infinity })
  // Not known when no thread told lately
  strictEqual(memberPressure([], now), null)
  strictEqual(memberPressure([null, { give: {}, room: 5, at: now - kPressureMaxAge - 1 }], now), null)
})

test('the gauges of the memory have no sample when there is nothing to report', async () => {
  const registry = new client.Registry()
  const metrics = createMetrics({ client, registry })
  const sample = async name => (await registry.getSingleMetric(name).get()).values

  // No limit and no cap: no sample, which is not a cap of none, nor a memory which is empty
  deepStrictEqual(await sample('lavoratore_do_objects_cap'), [])
  deepStrictEqual(await sample('lavoratore_do_memory_utilization'), [])

  metrics.setMemoryProvider(() => ({ ratio: 0.5, cap: 0 }))
  deepStrictEqual((await sample('lavoratore_do_objects_cap')).map(({ value }) => value), [0])
  deepStrictEqual((await sample('lavoratore_do_memory_utilization')).map(({ value }) => value), [0.5])

  metrics.setMemoryProvider(() => ({ ratio: null, cap: null }))
  deepStrictEqual(await sample('lavoratore_do_objects_cap'), [])
  deepStrictEqual(await sample('lavoratore_do_memory_utilization'), [])
})

test('an object can be evicted to make room only when its idle timeout would evict it', async t => {
  const dir = await mkdtemp(join(tmpdir(), 'lavoratore-memory-'))
  let release
  const background = new Promise(resolve => { release = resolve })

  class Busy {
    constructor (ctx) {
      this.ctx = ctx
    }

    touch () {
      return 'ok'
    }

    later () {
      this.ctx.waitUntil(background)
      return 'ok'
    }

    hold (promise) {
      return promise
    }
  }

  const instance = new Instance({
    record: { className: 'Busy', sql: true },
    objectKey: 'app/ns/id',
    id: { toString: () => 'id' },
    Class: Busy,
    env: {},
    exports: {},
    idleTimeout: 60000,
    logger: { warn () {}, error () {}, debug () {} },
    onIdle () {},
    onReset () {},
    onAlarmChange () {},
    renewLease () {},
    limits: resolveLimits(),
    metrics: createMetrics(null)
  })

  t.after(async () => {
    await instance.close(() => {})
    await rm(dir, { recursive: true, force: true, maxRetries: 10 })
  })

  instance.leaseValidUntil = Infinity
  // As the host does: the instance is pinned when it is found for an event, until the event is over
  instance.pin()
  instance.ready = instance.start(join(dir, 'object.sqlite'), 1)

  // Being activated: not to evict, even when a promise the constructor gave to ctx.waitUntil() settles meanwhile
  strictEqual(instance.evictable, false)
  instance.startIdleTimeout()
  strictEqual(instance.evictable, false)
  await instance.ready
  instance.markStarted()

  // Activated, with its first event still to come
  strictEqual(instance.evictable, false)
  instance.startIdleTimeout()
  strictEqual(instance.evictable, false)

  // Idle once the event is over
  await instance.call('touch', [])
  strictEqual(instance.evictable, false)
  instance.unpin()
  strictEqual(instance.evictable, true)

  // Found again for an event: not idle from the lookup on, before the event starts
  instance.pin()
  strictEqual(instance.evictable, false)
  // No event ran after all, i.e. an alarm which was moved since: idle again, and not held in memory for ever
  instance.unpin()
  strictEqual(instance.evictable, true)

  // Not while an event runs, nor while a promise given to ctx.waitUntil() is pending
  let finish
  const running = instance.call('hold', [new Promise(resolve => { finish = resolve })])
  await sleep(10)
  strictEqual(instance.evictable, false)
  finish()
  await running
  strictEqual(instance.evictable, true)

  await instance.call('later', [])
  strictEqual(instance.evictable, false)
  release()
  await sleep(10)
  strictEqual(instance.evictable, true)

  // One which is drained is on its way out already
  instance.draining = true
  strictEqual(instance.evictable, false)
})

async function createMemoryRuntime (t, maxObjects, configure) {
  const storage = await mkdtemp(join(tmpdir(), 'lavoratore-memory-'))
  process.env.PLT_TESTS_DO_STORAGE = storage
  process.env.PLT_TESTS_MAX_OBJECTS = String(maxObjects)

  const result = await createRuntime(t, 'durable-memory', configure)
  t.after(() => rm(storage, { recursive: true, force: true, maxRetries: 10 }))
  return result
}

async function call (url, path) {
  const { statusCode, body } = await request(url + path)
  return { statusCode, ...(await body.json()) }
}

test('the idle objects used least recently are evicted when a thread holds as many as it may', async t => {
  const { url } = await createMemoryRuntime(t, 5)
  const first = {}

  for (const name of ['a', 'b', 'c', 'd', 'e']) {
    first[name] = (await call(url, `/${name}/touch`)).activation
    await sleep(5)
  }

  // All five are in memory: the same activations answer
  strictEqual((await call(url, '/a/touch')).activation, first.a)
  await sleep(5)

  // A sixth one: b is now the one used least recently, and leaves memory for it
  strictEqual((await call(url, '/f/touch')).statusCode, 200)
  strictEqual((await call(url, '/a/touch')).activation, first.a)

  // Its state is on disk: it is activated again by its next event, with its value, and another one leaves
  const again = await call(url, '/b/touch')
  notStrictEqual(again.activation, first.b)
  strictEqual(again.value, 2)
  notStrictEqual((await call(url, '/c/touch')).activation, first.c)
})

test('the activation of one more object fails as overloaded when every object in memory is busy', async t => {
  const { url } = await createMemoryRuntime(t, 2)

  const busy = [call(url, '/a/hold?ms=1500'), call(url, '/b/hold?ms=1500')]
  await sleep(300)

  // Neither can be evicted: a third one would take the thread past its cap
  const refused = await call(url, '/c/touch')
  strictEqual(refused.statusCode, 503)
  strictEqual(refused.overloaded, true)
  ok(refused.error.includes('holds as many Durable Objects as it can'), refused.error)

  // The objects in memory keep answering
  strictEqual((await call(url, '/a/touch')).statusCode, 200)
  deepStrictEqual((await Promise.all(busy)).map(answer => answer.statusCode), [200, 200])

  // Once they are idle there is room again
  strictEqual((await call(url, '/c/touch')).statusCode, 200)
})

test('an object evicted to make room can be used again at once, over and over', async t => {
  const { url } = await createMemoryRuntime(t, 1)

  // With room for one object, each call evicts the other one, whose lease is still being released when it is called
  // again
  for (let i = 1; i <= 40; i++) {
    const [a, b] = [await call(url, '/a/touch'), await call(url, '/b/touch')]
    strictEqual(a.statusCode, 200, JSON.stringify(a))
    strictEqual(b.statusCode, 200, JSON.stringify(b))
    deepStrictEqual([a.value, b.value], [i, i])
  }
})

test('calls sent together to an object in memory and to new ones all answer, with no write lost', async t => {
  // Room for two objects. Each round calls a, and a new object, together: whichever reaches the host first, both are
  // admitted, since the objects of the round before are idle and can leave. So every call answers, whether a was kept
  // in memory or evicted and activated again, and a never loses a write: one found in memory for its call is not
  // evicted for the other call before its handler runs, and one evicted is read back from disk.
  const { url } = await createMemoryRuntime(t, 2)
  let value = (await call(url, '/a/touch')).value

  for (let i = 0; i < 40; i++) {
    const [a, other] = await Promise.all([call(url, '/a/touch'), call(url, `/new-${i}/touch`)])

    strictEqual(a.statusCode, 200, JSON.stringify(a))
    strictEqual(a.value, ++value)
    strictEqual(other.statusCode, 200, JSON.stringify(other))
    strictEqual(other.value, 1)
  }
})

test('a thread at its cap tells Watt its saturation, as a health signal', async t => {
  const signals = []

  // Watt collects the health of its workers, and their signals with it, when it restarts the ones which fail
  const { runtime, url } = await createMemoryRuntime(t, 2, config => {
    config.restartOnError = 1000
  })

  runtime.on('application:worker:health:metrics', ({ healthSignals = [] }) => {
    for (const signal of healthSignals) {
      if (signal.type === 'lavoratore_saturation') {
        signals.push(signal)
      }
    }
  })

  // Six objects in a thread which may hold two: four are evicted to make room
  for (const name of ['a', 'b', 'c', 'd', 'e', 'f']) {
    strictEqual((await call(url, `/${name}/touch`)).statusCode, 200)
    await sleep(5)
  }

  await waitFor(() => signals.some(signal => signal.value === 3))
  const signal = signals.find(signal => signal.value === 3)
  ok(signal, JSON.stringify(signals.map(signal => signal.value)))
  strictEqual(signal.threshold, kSaturationThreshold)
  ok(typeof signal.timestamp === 'number')
})

async function waitFor (condition, timeout = 10000) {
  const until = Date.now() + timeout

  while (Date.now() < until) {
    if (condition()) {
      return true
    }

    await sleep(100)
  }

  return false
}
