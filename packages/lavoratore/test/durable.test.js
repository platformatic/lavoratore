import { deepStrictEqual, notStrictEqual, ok, strictEqual } from 'node:assert'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { test } from 'node:test'
import { setTimeout as sleep } from 'node:timers/promises'
import { request } from 'undici'
import { createRuntime } from './helper.js'

async function getJSON (url, path) {
  const { statusCode, body } = await request(url + path)
  const payload = await body.json()
  strictEqual(statusCode, 200, JSON.stringify(payload))
  return payload
}

async function createDurableRuntime (t) {
  const storage = await mkdtemp(join(tmpdir(), 'lavoratore-do-'))
  process.env.PLT_TESTS_DO_STORAGE = storage

  const result = await createRuntime(t, 'durable')

  // After hooks run in order, so the folder is removed after the runtime is closed and the databases released
  t.after(() => rm(storage, { recursive: true, force: true, maxRetries: 10 }))
  return result
}

async function waitFor (fn, timeout = 20000) {
  const deadline = Date.now() + timeout

  while (true) {
    const result = await fn()

    if (result || Date.now() > deadline) {
      return result
    }

    await sleep(100)
  }
}

test('Durable Objects are unique across threads and survive restarts', async t => {
  const { runtime, url } = await createDurableRuntime(t)

  // Requests are distributed across the 4 workers of the application, but all reach the same instance
  const results = await Promise.all(Array.from({ length: 100 }, () => getJSON(url, '/objects/counter/unique/increment')))

  deepStrictEqual(
    results.map(result => result.value).sort((a, b) => a - b),
    Array.from({ length: 100 }, (_, i) => i + 1)
  )
  strictEqual(new Set(results.map(result => result.thread)).size, 1)
  strictEqual(new Set(results.map(result => result.activation)).size, 1)
  strictEqual(results[0].name, 'unique')

  // Cross application bindings reach the same object
  strictEqual((await getJSON(url, '/counter/unique')).value, 101)

  // Storage survives restarts of all the workers
  await runtime.restartApplication('objects')
  strictEqual((await getJSON(url, '/objects/counter/unique/read')).value, 101)
  strictEqual((await getJSON(url, '/counter/unique')).value, 102)

  // Idle objects are evicted and activated again on the next call
  const { activation } = await getJSON(url, '/objects/counter/unique/read')
  await sleep(1000)
  const reactivated = await getJSON(url, '/objects/counter/unique/read')
  strictEqual(reactivated.value, 102)
  ok(reactivated.activation !== activation)
})

test('Durable Object stubs support fetch and RPC', async t => {
  const { runtime, url } = await createDurableRuntime(t)

  {
    const { statusCode, body } = await request(url + '/objects/counter/rpc/fetch')
    strictEqual(statusCode, 200)
    strictEqual(await body.text(), 'POST /hello for rpc')
  }

  deepStrictEqual(await getJSON(url, '/objects/counter/rpc/pipeline'), { text: 'p:x' })
  deepStrictEqual(await getJSON(url, '/objects/counter/rpc/callback'), { values: [10, 20, 30] })
  deepStrictEqual(await getJSON(url, '/objects/counter/rpc/error'), { name: 'TypeError', message: 'counter failure' })
  deepStrictEqual(await getJSON(url, '/objects/counter/rpc/missing'), {
    message: 'The Durable Object does not have a method named "notAMethod".'
  })

  const ids = await getJSON(url, '/objects/ids')
  strictEqual(ids.id.length, 64)
  deepStrictEqual(
    { ...ids, id: undefined },
    { id: undefined, name: 'a', equals: true, fromString: true, unique: true, invalid: 'TypeError' }
  )

  const { metrics } = await runtime.getMetrics('text')
  ok(/lavoratore_do_activations_total\{[^}]*namespace="Counter"[^}]*\} 1\b/.test(metrics), 'Missing activations metric')
  ok(/lavoratore_do_calls_total\{[^}]*namespace="Counter",result="error"[^}]*\} 2\b/.test(metrics), 'Missing calls metric')
  ok(/lavoratore_do_event_cpu_seconds_count\{[^}]*namespace="Counter"[^}]*\} [1-9]/.test(metrics), 'Missing event CPU metric')
  ok(/# TYPE lavoratore_do_overloaded_total counter/.test(metrics), 'Missing overloaded metric')
})

test('Durable Objects support SQL storage, transactions and renamed classes', async t => {
  const { url } = await createDurableRuntime(t)

  // The constructor uses blockConcurrencyWhile to create the table before any call is delivered
  const counts = await Promise.all([1, 2, 3].map(i => getJSON(url, `/objects/room/lobby/post?text=m${i}`)))
  deepStrictEqual(counts.map(({ count }) => count).sort(), [1, 2, 3])

  const { messages } = await getJSON(url, '/objects/room/lobby/list')
  strictEqual(messages.length, 3)

  // transactionSync and transaction roll back
  deepStrictEqual(await getJSON(url, '/objects/room/lobby/fail'), { messages })
  deepStrictEqual(await getJSON(url, '/objects/room/lobby/rollback'), { messages })

  // The front application binds the class with the name it had before being renamed
  deepStrictEqual(await getJSON(url, '/room/lobby'), { messages })
})

test('Durable Objects input gates prevent interleaving of storage operations', async t => {
  const { url } = await createDurableRuntime(t)

  const { values } = await getJSON(url, '/objects/gate/numbers')
  deepStrictEqual(
    values.sort((a, b) => a - b),
    Array.from({ length: 20 }, (_, i) => i)
  )
})

test('ctx.id.name is the first name an object is addressed with, on every activation', async t => {
  const { url } = await createDurableRuntime(t)

  // Addressed by ID first: no name yet
  const anonymous = await getJSON(url, '/objects/counter/adopted/increment-by-id')
  strictEqual(anonymous.name, undefined)

  // A call by name reaching the active instance gives it the name
  strictEqual((await getJSON(url, '/objects/counter/adopted/increment')).name, 'adopted')
  const again = await getJSON(url, '/objects/counter/adopted/increment-by-id')
  strictEqual(again.name, 'adopted')
  strictEqual(again.activation, anonymous.activation)

  // After the idle eviction, an activation by ID reads the name from the storage
  await sleep(800)
  const activated = await getJSON(url, '/objects/counter/adopted/increment-by-id')
  strictEqual(activated.name, 'adopted')
  notStrictEqual(activated.activation, anonymous.activation)
})

test('Durable Objects alarms are delivered and retried', async t => {
  const { url } = await createDurableRuntime(t)

  // The alarm of "once" fires after the idle eviction (500 ms): the activation it runs in, with no name from a caller,
  // exposes the name the object was first addressed with, as in workerd
  deepStrictEqual(await getJSON(url, '/objects/alarm/once/schedule?delay=1000'), { scheduled: true })
  deepStrictEqual(await getJSON(url, '/objects/alarm/retried/schedule?failures=1'), { scheduled: true })

  const once = await waitFor(async () => {
    const status = await getJSON(url, '/objects/alarm/once/status')
    return status.alarm === null && status.runs.length === 1 ? status : null
  })

  ok(once, 'The alarm did not run')
  deepStrictEqual({ ...once.runs[0], thread: undefined }, { retryCount: 0, isRetry: false, thread: undefined, name: 'once' })

  // The first execution fails, the retry happens after 2 seconds
  const retried = await waitFor(async () => {
    const status = await getJSON(url, '/objects/alarm/retried/status')
    return status.alarm === null && status.runs.length === 2 ? status : null
  })

  ok(retried, 'The alarm was not retried')
  deepStrictEqual(
    retried.runs.map(({ retryCount, isRetry }) => ({ retryCount, isRetry })),
    [
      { retryCount: 0, isRetry: false },
      { retryCount: 1, isRetry: true }
    ]
  )
})

test('Durable Objects move to their new owner when workers are added or removed', async t => {
  const { runtime, url } = await createDurableRuntime(t)
  const names = Array.from({ length: 8 }, (_, i) => `scaled-${i}`)

  const before = await Promise.all(names.map(name => getJSON(url, `/objects/counter/${name}/increment`)))

  // As on Cloudflare, calls in flight while an object moves can fail, so only the data is checked
  const traffic = Promise.allSettled(names.map(name => getJSON(url, `/objects/counter/${name}/increment`)))
  await runtime.updateApplicationsResources([{ application: 'objects', workers: 2 }])
  await traffic

  await runtime.updateApplicationsResources([{ application: 'objects', workers: 3 }])
  const after = await Promise.all(names.map(name => getJSON(url, `/objects/counter/${name}/increment`)))

  // Each object kept its data, wherever it landed
  for (const { value } of after) {
    ok(value >= 2 && value <= 3, `Unexpected value ${value}`)
  }

  // With fewer workers, some objects must have moved to a different thread
  ok(after.some((result, i) => result.thread !== before[i].thread))
})
