import { deepStrictEqual, ok, strictEqual } from 'node:assert'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { test } from 'node:test'
import { setTimeout as sleep } from 'node:timers/promises'
import { request } from 'undici'
import { createRuntime } from './helper.js'

function createStorage () {
  return mkdtemp(join(tmpdir(), 'lavoratore-queues-'))
}

// After hooks run in the order they are registered, and Windows cannot remove the databases of a running runtime: the
// folder must be removed by a hook registered after the ones closing the runtimes using it
function removeStorage (t, storage) {
  t.after(() => rm(storage, { recursive: true, force: true, maxRetries: 10 }))
}

// The folder is removed by the caller when it is given
async function createQueuesRuntime (t, storage) {
  const folder = storage ?? (await createStorage())
  process.env.PLT_TESTS_DO_STORAGE = folder

  const result = await createRuntime(t, 'queues')

  if (!storage) {
    removeStorage(t, folder)
  }

  return result
}

async function post (url, path, payload) {
  const { statusCode, body } = await request(url + path, { method: 'POST', body: JSON.stringify(payload) })
  const result = await body.json()
  strictEqual(statusCode, 200, JSON.stringify(result))
  return result
}

async function getJSON (url, path) {
  const { statusCode, body } = await request(url + path)
  const result = await body.json()
  strictEqual(statusCode, 200, JSON.stringify(result))
  return result
}

// Waits until the queue handler received at least count messages from the queue
async function waitForDeliveries (url, queue, count, timeout = 20000) {
  const deadline = Date.now() + timeout

  while (true) {
    const deliveries = await getJSON(url, `/consumer/received?queue=${queue}`)

    if (deliveries.length >= count || Date.now() > deadline) {
      return deliveries
    }

    await sleep(100)
  }
}

test('Queues deliver messages sent from another application in batches', async t => {
  const { url } = await createQueuesRuntime(t)

  await post(url, '/send/JOBS', { body: { key: 'single' } })
  await post(url, '/batch/JOBS', { messages: Array.from({ length: 11 }, (_, i) => ({ body: { key: `batch-${i}` } })) })

  const deliveries = await waitForDeliveries(url, 'jobs', 12)
  strictEqual(deliveries.length, 12)

  // Batches have at most max_batch_size messages, and all are delivered once
  ok(deliveries.every(delivery => delivery.size <= 5))
  deepStrictEqual(deliveries.map(delivery => delivery.body.key).sort(), ['single', ...Array.from({ length: 11 }, (_, i) => `batch-${i}`)].sort())
  ok(deliveries.every(delivery => delivery.attempts === 1))
  ok(deliveries.every(delivery => /^[0-9a-f]{32}$/.test(delivery.id)))
  strictEqual(new Set(deliveries.map(delivery => delivery.id)).size, 12)

  // The queue is stored by a single object, so its handler runs on one thread
  strictEqual(new Set(deliveries.map(delivery => delivery.thread)).size, 1)

  // Nothing is delivered again
  await sleep(1500)
  strictEqual((await getJSON(url, '/consumer/received?queue=jobs')).length, 12)
})

test('Queues support all the content types', async t => {
  const { url } = await createQueuesRuntime(t)

  await getJSON(url, '/types')

  const deliveries = await waitForDeliveries(url, 'jobs', 4)

  deepStrictEqual(
    deliveries.map(delivery => delivery.body),
    ['hello', { bytes: [1, 2, 3] }, { a: 1 }, { date: new Date(0).toISOString(), map: [['k', 1]] }]
  )
})

test('Queues retry messages and move them to the dead letter queue', async t => {
  const { url } = await createQueuesRuntime(t)

  // When the handler throws, the messages which were not acknowledged are retried
  await post(url, '/batch/JOBS', {
    messages: [{ body: { key: 'acked', action: 'ack' } }, { body: { key: 'failing', action: 'fail' } }, { body: { key: 'implicit' } }]
  })

  // max_retries is 2, so each message is delivered 3 times before moving to the dead letter queue
  const dead = await waitForDeliveries(url, 'jobs-dlq', 2)
  const deliveries = await getJSON(url, '/consumer/received?queue=jobs')

  const attempts = key => deliveries.filter(delivery => delivery.body.key === key).map(delivery => delivery.attempts)
  deepStrictEqual(attempts('acked'), [1])
  deepStrictEqual(attempts('failing'), [1, 2, 3])
  deepStrictEqual(attempts('implicit'), [1, 2, 3])

  deepStrictEqual(dead.map(delivery => delivery.body.key).sort(), ['failing', 'implicit'])
  ok(dead.every(delivery => delivery.attempts === 1))

  // Messages keep their ID and timestamp in the dead letter queue
  const failing = deliveries.find(delivery => delivery.body.key === 'failing')
  const moved = dead.find(delivery => delivery.body.key === 'failing')
  deepStrictEqual({ id: moved.id, timestamp: moved.timestamp }, { id: failing.id, timestamp: failing.timestamp })
})

test('Queues retry messages with a delay', async t => {
  const { url } = await createQueuesRuntime(t)

  await post(url, '/send/JOBS', { body: { key: 'delayed', action: 'retry-delay' } })
  await post(url, '/send/JOBS', { body: { key: 'all', action: 'retry-all' } })

  await waitForDeliveries(url, 'jobs-dlq', 2)
  const deliveries = await getJSON(url, '/consumer/received?queue=jobs')
  const delayed = deliveries.filter(delivery => delivery.body.key === 'delayed')
  const all = deliveries.filter(delivery => delivery.body.key === 'all')

  deepStrictEqual(delayed.map(delivery => delivery.attempts), [1, 2, 3])
  deepStrictEqual(all.map(delivery => delivery.attempts), [1, 2, 3])

  for (let i = 1; i < delayed.length; i++) {
    ok(delayed[i].received - delayed[i - 1].received >= 900, 'The retry was not delayed')
  }
})

test('Queues delay messages', async t => {
  const { url } = await createQueuesRuntime(t)

  const start = Date.now()
  await post(url, '/send/JOBS', { body: { key: 'later' }, options: { delaySeconds: 2 } })

  // The producer binding sets delivery_delay
  await post(url, '/batch/DELAYED', { messages: [{ body: { key: 'default-delay' } }] })
  await post(url, '/batch/DELAYED', { messages: [{ body: { key: 'no-delay' }, delaySeconds: 0 }] })

  const [first] = await waitForDeliveries(url, 'jobs', 1)
  strictEqual(first.body.key, 'no-delay')

  const deliveries = await waitForDeliveries(url, 'jobs', 3)
  deepStrictEqual(deliveries.map(delivery => delivery.body.key).sort(), ['default-delay', 'later', 'no-delay'])

  for (const delivery of deliveries.filter(delivery => delivery.body.key !== 'no-delay')) {
    ok(delivery.received - start >= 2000, `${delivery.body.key} was not delayed`)
  }
})

test('Queues enforce the limits of Cloudflare', async t => {
  const { url } = await createQueuesRuntime(t)
  const errors = await getJSON(url, '/limits')

  deepStrictEqual(errors.tooLarge, { name: 'RangeError', message: 'The message is larger than the limit of 131072 bytes.' })
  deepStrictEqual(errors.batchTooLarge, {
    name: 'RangeError',
    message: 'The total size of the messages of a batch is larger than the limit of 262144 bytes.'
  })
  deepStrictEqual(errors.tooMany, { name: 'RangeError', message: 'A batch can contain at most 100 messages.' })
  deepStrictEqual(errors.delayTooLong, { name: 'RangeError', message: 'The delaySeconds option must be a number between 0 and 43200.' })
  strictEqual(errors.wrongContentType.name, 'TypeError')
  deepStrictEqual(errors.notText, { name: 'TypeError', message: 'Content type "text" requires a value of type string.' })
  strictEqual(errors.notCloneable.name, 'TypeError')
})

test('Paused queues keep accepting messages', async t => {
  const { url } = await createQueuesRuntime(t)

  await post(url, '/send/PAUSED', { body: { key: 'kept' } })
  await sleep(1500)
  deepStrictEqual(await getJSON(url, '/consumer/received?queue=paused'), [])
})

test('Queues survive restarts', async t => {
  const storage = await createStorage()

  {
    const { runtime, url } = await createQueuesRuntime(t, storage)

    // Delivered after the runtime is restarted
    await getJSON(url, '/consumer/local?count=3&delay=2')
    await runtime.close()
  }

  const { url } = await createQueuesRuntime(t, storage)
  removeStorage(t, storage)

  const deliveries = await waitForDeliveries(url, 'local', 3)

  deepStrictEqual(deliveries.map(delivery => delivery.body.key).sort(), ['local-0', 'local-1', 'local-2'])
  ok(deliveries.every(delivery => delivery.attempts === 1))
})
