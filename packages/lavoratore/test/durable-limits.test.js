import { deepStrictEqual, ok, rejects, strictEqual, throws } from 'node:assert'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { test } from 'node:test'
import { setTimeout as sleep } from 'node:timers/promises'
import { resolveLimits } from '../lib/durable/config.js'
import { Instance } from '../lib/durable/instance.js'
import { ObjectStorage } from '../lib/durable/storage.js'

const sqliteError = message => ({ code: 'ERR_SQLITE_ERROR', message })

// Databases are closed before their folder is removed, which Windows requires
async function createFolder (t) {
  const dir = await mkdtemp(join(tmpdir(), 'lavoratore-limits-'))
  const closers = []

  t.after(async () => {
    for (const close of closers.reverse()) {
      try {
        await close()
      } catch {}
    }

    await rm(dir, { recursive: true, force: true, maxRetries: 10 })
  })

  return { dir, onClose: close => closers.push(close) }
}

async function createStorage (t, limits) {
  const { dir, onClose } = await createFolder(t)
  const fatal = []

  const open = () => {
    const storage = new ObjectStorage({
      path: join(dir, 'object.sqlite'),
      token: 1,
      objectKey: 'app/ns/id',
      limits,
      hooks: { onFatal: err => fatal.push(err) }
    })

    onClose(() => storage.close())
    return storage
  }

  return { storage: open(), fatal, open }
}

test('SQL statements fail with the errors of SQLite past the limits of Cloudflare', async t => {
  const { storage, fatal } = await createStorage(t, resolveLimits())
  const { sql } = storage

  sql.exec('CREATE TABLE t (v)')

  throws(() => sql.exec('INSERT INTO t VALUES (?)', new Uint8Array(2 * 1024 * 1024 + 1)), sqliteError('string or blob too big'))
  throws(() => sql.exec('INSERT INTO t VALUES (?)', 'x'.repeat(2 * 1024 * 1024 + 1)), sqliteError('string or blob too big'))
  throws(() => sql.exec(`SELECT '${'x'.repeat(100 * 1024)}'`), sqliteError('string or blob too big'))
  throws(() => sql.exec(`SELECT ${Array(101).fill('?').join(', ')}`, ...Array(101).fill(1)), sqliteError('too many SQL variables'))

  // Values at the limits are accepted
  sql.exec('INSERT INTO t VALUES (?)', new Uint8Array(1024 * 1024))
  strictEqual(sql.exec(`SELECT ${Array(100).fill('?').join(' + ')} AS sum`, ...Array(100).fill(1)).one().sum, 100)

  // The writes before the failures are kept, and the object is not reset
  storage.flush()
  strictEqual(sql.exec('SELECT count(*) AS n FROM t').one().n, 1)
  deepStrictEqual(fatal, [])
})

test('SQL limits on columns, function arguments and LIKE patterns', async t => {
  const { storage } = await createStorage(t, resolveLimits())
  const { sql } = storage

  const columns = count => Array.from({ length: count }, (_, i) => `c${i}`).join(', ')
  throws(() => sql.exec(`CREATE TABLE wide (${columns(101)})`), sqliteError('too many columns on wide'))
  sql.exec(`CREATE TABLE wide (${columns(100)})`)

  throws(() => sql.exec(`SELECT max(${Array(33).fill('1').join(', ')})`), sqliteError('too many arguments on function max'))
  throws(() => sql.exec("SELECT 'a' LIKE ?", '%'.repeat(51)), sqliteError('LIKE or GLOB pattern too complex'))
  strictEqual(sql.exec("SELECT 'a' LIKE ? AS matched", '%'.repeat(50)).one().matched, 1)
})

test('key-value pairs cannot be larger than 2 MiB, including the key', async t => {
  const { storage } = await createStorage(t, resolveLimits())
  const value = 'x'.repeat(2 * 1024 * 1024 - 100)

  storage.kv.put('a', value)
  throws(() => storage.kv.put('a'.repeat(200), value), { name: 'RangeError', message: /including their key/ })
})

test('objects cannot grow past their storage limit, and can still be read and deleted', async t => {
  const { storage, fatal, open } = await createStorage(t, { ...resolveLimits(), maxStorageBytes: 256 * 1024 })

  storage.kv.put('kept', 1)
  storage.flush()

  // Turns of 5 writes each, until the database is full
  let written = 0

  throws(() => {
    while (true) {
      storage.kv.put(`big-${written}`, new Uint8Array(10 * 1024))

      if (++written % 5 === 0) {
        storage.flush()
      }
    }
  }, sqliteError('database or disk is full'))

  // The writes coalesced with the one which filled the database are lost, so the object is reset
  strictEqual(fatal.length, 1)
  throws(() => storage.kv.get('kept'), sqliteError('database or disk is full'))
  storage.close()

  // The next activation reads what was committed and frees space
  const reopened = open()

  const committed = written - (written % 5)
  strictEqual(reopened.kv.get('kept'), 1)
  strictEqual(reopened.kv.list({ prefix: 'big-' }).length, committed)
  strictEqual(reopened.kv.get(`big-${committed}`), undefined)

  for (const [key] of reopened.kv.list({ prefix: 'big-' })) {
    reopened.kv.delete(key)
  }

  reopened.kv.put('after', new Uint8Array(10 * 1024))
  reopened.flush()
  strictEqual(reopened.kv.get('after').byteLength, 10 * 1024)
})

test('limits can be disabled', async t => {
  const big = 'x'.repeat(3 * 1024 * 1024)

  for (const limits of [resolveLimits(false), { ...resolveLimits(), maxValueBytes: null, maxRowBytes: null }]) {
    const { storage } = await createStorage(t, limits)

    storage.kv.put('big', big)
    storage.sql.exec('CREATE TABLE t (v)')
    storage.sql.exec('INSERT INTO t VALUES (?)', big)
    storage.flush()

    strictEqual(storage.kv.get('big').length, big.length)
  }
})

class Blocked {
  constructor (ctx) {
    this.ctx = ctx
  }

  hold (promise) {
    return this.ctx.blockConcurrencyWhile(() => promise)
  }

  ping () {
    return 'pong'
  }

  spin (milliseconds) {
    const end = performance.now() + milliseconds

    while (performance.now() < end) {
      // Busy loop
    }

    return 'done'
  }

  async sleep (milliseconds) {
    await new Promise(resolve => setTimeout(resolve, milliseconds))
    return 'awake'
  }
}

function createMetrics () {
  const recorded = { cpu: [], overloaded: [] }

  return {
    recorded,
    eventCpu: (namespace, seconds) => recorded.cpu.push({ namespace, seconds }),
    overloaded: (namespace, reason) => recorded.overloaded.push({ namespace, reason })
  }
}

async function createInstance (t, limits) {
  const { dir, onClose } = await createFolder(t)
  const resets = []
  const metrics = createMetrics()

  const instance = new Instance({
    record: { className: 'Blocked', sql: true },
    objectKey: 'app/ns/id',
    id: { toString: () => 'id' },
    Class: Blocked,
    env: {},
    exports: {},
    idleTimeout: 60000,
    logger: { warn () {}, error () {}, debug () {} },
    onIdle () {},
    onReset: (_, reason, err) => resets.push(err),
    onAlarmChange () {},
    renewLease () {},
    limits: { ...resolveLimits(), ...limits },
    metrics
  })

  instance.leaseValidUntil = Infinity
  instance.ready = instance.start(join(dir, 'object.sqlite'), 1)
  await instance.ready

  onClose(() => instance.close(() => {}))
  return { instance, resets, metrics: metrics.recorded }
}

function overloaded (message) {
  return { code: 'PLT_LAVORATORE_DO_OVERLOADED', overloaded: true, notStarted: false, message: `Durable Object is overloaded. ${message}` }
}

test('objects reject new events when too many are waiting at the input gate', async t => {
  const { instance, resets, metrics } = await createInstance(t, { maxQueuedEvents: 2 })
  const { promise, resolve } = Promise.withResolvers()

  const holding = instance.call('hold', [promise])
  await sleep(10)

  const waiting = [instance.call('ping', []), instance.call('ping', [])]
  await rejects(instance.call('ping', []), overloaded('Too many requests queued.'))

  resolve()
  await holding
  deepStrictEqual(await Promise.all(waiting), ['pong', 'pong'])

  // Once the queue drains, events are accepted again, and the object was never reset
  strictEqual(await instance.call('ping', []), 'pong')
  deepStrictEqual(resets, [])
  deepStrictEqual(metrics.overloaded, [{ namespace: 'Blocked', reason: 'queued_events' }])
})

test('objects reject new events when the oldest waiting one has waited too long', async t => {
  const { instance, metrics } = await createInstance(t, { maxQueueTime: 50 })
  const { promise, resolve } = Promise.withResolvers()

  const holding = instance.call('hold', [promise])
  await sleep(10)

  const waiting = instance.call('ping', [])
  strictEqual(await Promise.race([waiting, sleep(10, 'waiting')]), 'waiting')
  await sleep(100)

  await rejects(instance.call('ping', []), overloaded('Requests queued for too long.'))

  resolve()
  await holding
  strictEqual(await waiting, 'pong')
  strictEqual(await instance.call('ping', []), 'pong')
  deepStrictEqual(metrics.overloaded, [{ namespace: 'Blocked', reason: 'queue_time' }])
})

test('queue limits can be disabled', async t => {
  const { instance } = await createInstance(t, { maxQueuedEvents: null, maxQueueTime: null })
  const { promise, resolve } = Promise.withResolvers()

  const holding = instance.call('hold', [promise])
  await sleep(10)

  const waiting = Array.from({ length: 1100 }, () => instance.call('ping', []))
  resolve()
  await holding

  ok((await Promise.all(waiting)).every(result => result === 'pong'))
})

test('objects report the CPU time of the synchronous part of each event', async t => {
  const { instance, metrics } = await createInstance(t)

  strictEqual(await instance.call('spin', [100]), 'done')
  strictEqual(await instance.call('sleep', [100]), 'awake')

  strictEqual(metrics.cpu.length, 2)
  ok(metrics.cpu.every(({ namespace }) => namespace === 'Blocked'))

  // A busy loop is CPU time, while waiting on a timer is not
  const [spin, sleeping] = metrics.cpu.map(({ seconds }) => seconds)
  ok(spin >= 0.05, `The busy loop took ${spin} seconds of CPU`)
  ok(sleeping < 0.05, `The timer took ${sleeping} seconds of CPU`)

  // Failed events are reported too
  await rejects(instance.call('missing', []))
  strictEqual(metrics.cpu.length, 3)
})
