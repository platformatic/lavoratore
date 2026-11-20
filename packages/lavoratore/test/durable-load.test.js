import { ok, strictEqual } from 'node:assert'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { test } from 'node:test'
import { averageLoad, databaseSizeOf, kLoadMinSample, kLoadWindow } from '../lib/durable/instance.js'
import { createRuntime } from './helper.js'

// Samples of rate cores, each over elapsed milliseconds
function samples (load, rate, intervals) {
  return intervals.reduce((value, elapsed) => averageLoad(value, rate * elapsed * 1000, elapsed), load)
}

test('the load of an object converges to the CPU time its events use, and decays when they stop', () => {
  // Half a core, sampled every 10 seconds: about 63% of it after a window, almost all after five
  let load = samples(0, 0.5, Array(6).fill(10000))
  ok(load > 0.3 && load < 0.33, `${load}`)
  load = samples(load, 0.5, Array(24).fill(10000))
  ok(load > 0.49 && load <= 0.5, `${load}`)

  // The object stops: about 37% of its load is left after a window
  load = samples(load, 0, Array(6).fill(10000))
  ok(load > 0.17 && load < 0.2, `${load}`)

  // Irregular samples give the same result as regular ones over the same time
  ok(Math.abs(samples(0, 0.5, [10000, 10000, 10000]) - samples(0, 0.5, [2000, 25000, 3000])) < 1e-9)
  strictEqual(kLoadMinSample < kLoadWindow, true)
})

test('the size of a database which is not open is not known, and is not taken for an empty one', () => {
  // An object being activated is known to its thread before its database opens: a move which reserved its restore
  // with a size of zero would be admitted by a member which has no room for it
  strictEqual(databaseSizeOf(null), null)
  strictEqual(databaseSizeOf(undefined), null)
  strictEqual(databaseSizeOf({ failure: new Error('Cannot open'), databaseSize: 4096 }), null)
  strictEqual(databaseSizeOf({ failure: null, databaseSize: 4096 }, true), null)
  strictEqual(databaseSizeOf({ failure: null, get databaseSize () { throw new Error('Closed') } }), null)

  strictEqual(databaseSizeOf({ failure: null, databaseSize: 4096 }), 4096)
  strictEqual(databaseSizeOf({ failure: null, databaseSize: 0 }), 0)
})

test('the objects of a Watt instance are listed with their load, and the load is reported as a metric', async t => {
  const storage = await mkdtemp(join(tmpdir(), 'lavoratore-do-'))
  process.env.PLT_TESTS_DO_STORAGE = storage

  const { runtime, url } = await createRuntime(t, 'durable')
  t.after(() => rm(storage, { recursive: true, force: true, maxRetries: 10 }))

  const list = async () => {
    const { objects } = await runtime.sendCommandToApplication('objects', 'plt:lavoratore:objects')
    return Object.fromEntries(objects.map(object => [object.name, object.load]))
  }

  strictEqual((await fetch(`${url}/objects/counter/idle/increment`)).status, 200)

  // One object is called for longer than the least time a sample covers, the other is left alone. Each call uses the
  // CPU for tens of milliseconds: the CPU time of a thread is read in steps of about 16 milliseconds on Windows, where
  // events of a few microseconds, such as an increment, can all read as none.
  const until = Date.now() + kLoadMinSample + 500

  while (Date.now() < until) {
    strictEqual((await fetch(`${url}/objects/counter/busy/burn?ms=40`)).status, 200)
  }

  const loads = await list()
  ok(loads.busy > 0, `The object called has no load: ${JSON.stringify(loads)}`)
  ok(loads.busy < 1, `The load is not a share of a core: ${loads.busy}`)
  // The other one has no load, whether it is still in memory or was evicted meanwhile
  ok(loads.busy > (loads.idle ?? 0) * 5, `The object left alone is as loaded as the one called: ${JSON.stringify(loads)}`)

  const { metrics } = await runtime.getMetrics('text')
  const reported = (metrics.match(/lavoratore_do_cpu_load\{[^}]*namespace="Counter"[^}]*\} ([0-9.e+-]+)/g) ?? []).reduce((sum, line) => sum + Number(line.split(' ').at(-1)), 0)
  ok(reported > 0, 'The load of the class is not reported')
})
