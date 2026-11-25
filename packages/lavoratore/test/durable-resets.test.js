import { backends } from '@platformatic/lavoratore-replication/test/backends.js'
import { deepStrictEqual, ok, strictEqual } from 'node:assert'
import { randomUUID } from 'node:crypto'
import { test } from 'node:test'
import { setImmediate as tick } from 'node:timers/promises'
import { BurstLog, kResetLogged, ResetLog, ResetQueue } from '../lib/durable/resets.js'
import { call, createCluster, createProxy, getJSON, valkeyUrl, waitFor } from './cluster.js'

const run = randomUUID().slice(0, 8)
const backend = backends.find(backend => !backend.skip) ?? null
const skip = !valkeyUrl ? 'PLT_TESTS_VALKEY_URL is not set' : backend === null ? 'No replica backend is configured' : process.platform !== 'linux' ? 'Linux only' : false

test('the reset objects are closed a few at a time, in the order they came', async () => {
  const queue = new ResetQueue(2)
  const closed = []

  for (const key of ['a', 'b', 'c', 'd', 'e']) {
    queue.acquire(key).then(() => closed.push(key))
  }

  await tick()
  deepStrictEqual(closed, ['a', 'b'])
  deepStrictEqual({ running: queue.running, waiting: queue.waiting }, { running: 2, waiting: 3 })

  queue.release()
  await tick()
  deepStrictEqual(closed, ['a', 'b', 'c'])

  queue.release()
  queue.release()
  await tick()
  deepStrictEqual(closed, ['a', 'b', 'c', 'd', 'e'])
  deepStrictEqual({ running: queue.running, waiting: queue.waiting }, { running: 2, waiting: 0 })
})

test('a reset object somebody waits for is closed before the others', async () => {
  const queue = new ResetQueue(1)
  const closed = []

  for (const key of ['a', 'b', 'c', 'd']) {
    queue.acquire(key).then(() => closed.push(key))
  }

  queue.hurry('d')
  // Neither waits: one is being closed, the other is unknown
  queue.hurry('a')
  queue.hurry('x')

  for (let i = 0; i < 3; i++) {
    queue.release()
    await tick()
  }

  deepStrictEqual(closed, ['a', 'd', 'b', 'c'])
})

test('no reset object waits once the thread stops', async () => {
  const queue = new ResetQueue(1)
  const closed = []

  for (const key of ['a', 'b', 'c']) {
    queue.acquire(key).then(() => closed.push(key))
  }

  queue.lift()
  queue.acquire('d').then(() => closed.push('d'))
  await tick()

  deepStrictEqual(closed, ['a', 'b', 'c', 'd'])
  strictEqual(queue.waiting, 0)
})

test('many resets are logged as one warning, by reason', () => {
  const lines = []
  const log = new ResetLog({ warn: (fields, message) => lines.push({ ...fields, message }) })

  for (let i = 0; i < kResetLogged + 600; i++) {
    log.add(`app/ns/${i}`, i % 3 === 0 ? 'error' : 'lease_lost', new Error('lost'))
  }

  strictEqual(lines.length, kResetLogged)
  strictEqual(lines[0].message, 'Resetting a Durable Object.')
  strictEqual(lines[0].objectKey, 'app/ns/0')

  log.flush()
  strictEqual(lines.length, kResetLogged + 1)
  deepStrictEqual(lines.at(-1), { objects: 600, reasons: { lease_lost: 400, error: 200 }, message: 'Reset 600 more Durable Objects.' })

  // Nothing more to say, and the next resets are logged one by one again
  log.flush()
  log.add('app/ns/x', 'abort', new Error('aborted'))
  log.flush()
  strictEqual(lines.length, kResetLogged + 2)
  strictEqual(lines.at(-1).objectKey, 'app/ns/x')
})

test('a burst of the same error is logged as its first entries and a count', () => {
  const lines = []
  const logger = { error: (context, message) => lines.push({ ...context, message }) }
  const log = new BurstLog(logger, 'error', 'Cannot release the lease of a Durable Object.', count => `Cannot release the lease of ${count} more Durable Objects.`)

  for (let i = 0; i < kResetLogged + 68; i++) {
    log.add({ objectKey: `app/ns/${i}` })
  }

  strictEqual(lines.length, kResetLogged)
  strictEqual(lines[0].objectKey, 'app/ns/0')
  log.flush()
  deepStrictEqual(lines.at(-1), { objects: 68, message: 'Cannot release the lease of 68 more Durable Objects.' })

  // Nothing to sum up: nothing is logged, and the next window starts over
  log.flush()
  log.add({ objectKey: 'app/ns/next' })
  strictEqual(lines.length, kResetLogged + 2)
  log.flush()
  strictEqual(lines.length, kResetLogged + 2)
})

test('a member which loses all its leases acknowledges nothing more, and its objects are read elsewhere with their last writes', { skip }, async t => {
  process.env.PLT_TESTS_REPLICA_URL = await backend.isolate(t, backend.url, `resets-${run}`)
  const cluster = await createCluster(t, 'durable-replicated')
  const proxy = await createProxy(t)
  const a = await cluster.start({ redis: proxy.url })
  const names = Array.from({ length: 80 }, (_, i) => `reset-${run}-${i}`)
  const acknowledged = new Map()

  const increment = async name => {
    const { statusCode, payload } = await call(a, `/counter/${name}/increment`)

    if (statusCode === 200) {
      acknowledged.set(name, Math.max(acknowledged.get(name) ?? 0, payload.value))
    }

    return statusCode
  }

  await Promise.all(names.map(increment))
  strictEqual(acknowledged.size, names.length)

  // The member cannot reach Valkey: the objects keep being written until their leases might have expired (leaseTtl is
  // 5000 milliseconds), then all of them are reset together
  const cutAt = Date.now()
  proxy.cut()

  const state = { writing: true }
  const writes = (async () => {
    while (state.writing) {
      await Promise.all(names.map(increment))
    }
  })()

  const summary = await waitFor(() => a.logs.find(({ time, line }) => time >= cutAt && /Reset \d+ more Durable Objects/.test(line)), 15000)
  state.writing = false
  await writes
  ok(summary, 'The resets were not logged together')

  // Each thread logged a few resets one by one, and the others in one line
  const logged = a.logs.filter(({ time, line }) => time >= cutAt && line.includes('Resetting a Durable Object')).length
  ok(logged > 0 && logged <= kResetLogged * 2, `${logged} resets were logged one by one`)

  // Nothing is acknowledged anymore
  const before = new Map(acknowledged)
  const statuses = await Promise.all(names.map(increment))
  ok(statuses.every(statusCode => statusCode !== 200), `Acknowledged after the leases expired: ${statuses.filter(statusCode => statusCode === 200).length}`)
  deepStrictEqual(acknowledged, before)

  // Another member takes the objects over, from the replica, once the record of the first one expires: it reads
  // every write which was acknowledged. The write in flight when an object was reset can be there too: it was
  // replicated, and its call failed before it was answered.
  await a.kill()
  const b = await cluster.start()

  for (const name of names) {
    const result = await waitFor(async () => {
      const { statusCode, payload } = await call(b, `/counter/${name}/read`)
      return statusCode === 200 ? payload : null
    }, 60000)

    ok(result, `${name} was not activated on the other member`)
    const value = acknowledged.get(name)
    strictEqual(result.member, b.memberId)
    ok(result.value === value || result.value === value + 1, `${name} has ${result.value}, ${value} was acknowledged`)
  }

  strictEqual((await getJSON(b, `/counter/${names[0]}/increment`)).member, b.memberId)
})
