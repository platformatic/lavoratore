import { deepStrictEqual, strictEqual, throws } from 'node:assert'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { test } from 'node:test'
import { ObjectStorage } from '../lib/durable/storage.js'
import { KVNamespaceObject } from '../lib/kv/object.js'

// The object on top of a real storage, without a host. Alarms are recorded rather than scheduled.
async function createObject (t) {
  const dir = await mkdtemp(join(tmpdir(), 'lavoratore-kv-object-'))
  const alarms = []

  const storage = new ObjectStorage({
    path: join(dir, 'object.sqlite'),
    token: 1,
    objectKey: 'app/kv/id',
    hooks: { onAlarmChange: time => alarms.push(time) }
  })

  // After hooks run in order, so the database is closed before its folder is removed
  t.after(() => storage.close())
  t.after(() => rm(dir, { recursive: true, force: true, maxRetries: 10 }))

  const pending = []
  const ctx = {
    storage,
    blockConcurrencyWhile (fn) {
      const promise = fn()
      pending.push(promise)
      return promise
    }
  }

  const object = new KVNamespaceObject(ctx, {})
  await Promise.all(pending)

  return { object, storage, alarms }
}

const encode = value => new TextEncoder().encode(value)
const tick = () => new Promise(resolve => setImmediate(resolve))

test('expired keys are hidden by reads and deleted by the alarm', async t => {
  const { object, storage, alarms } = await createObject(t)
  let time = 1_000_000_000_000
  t.mock.method(Date, 'now', () => time)

  object.put('0/1', 'later', encode('b'), time / 1000 + 120, null)
  object.put('0/1', 'soon', encode('a'), time / 1000 + 60, '{"m":1}')
  object.put('0/1', 'forever', encode('c'), null, null)
  await tick()

  // The alarm is set to the earliest expiration
  strictEqual(await storage.getAlarm(), time + 60_000)
  deepStrictEqual(alarms, [time + 60_000])
  deepStrictEqual(object.get('0/1', 'soon'), { value: encode('a'), expiration: time / 1000 + 60, metadata: '{"m":1}' })

  // Expired keys are hidden before the alarm runs
  time += 60_000
  strictEqual(object.get('0/1', 'soon'), null)
  deepStrictEqual(object.getMany('0/1', ['soon', 'forever']).map(entry => entry?.value ?? null), [null, encode('c')])
  deepStrictEqual(object.list('0/1', null, null, 10).keys.map(key => key.name), ['forever', 'later'])

  // The alarm deletes them, and moves to the next expiration
  object.alarm()
  await tick()
  strictEqual(storage.sql.exec("SELECT count(*) AS count FROM kv WHERE key = 'soon'").one().count, 0)
  strictEqual(await storage.getAlarm(), time + 60_000)

  time += 60_000
  object.alarm()
  await tick()
  deepStrictEqual(storage.sql.exec('SELECT key FROM kv').toArray(), [{ key: 'forever' }])
  strictEqual(await storage.getAlarm(), null)
})

test('the number of shards of a namespace cannot change', async t => {
  const { object } = await createObject(t)

  object.put('1/4', 'key', encode('value'), null, null)
  throws(() => object.get('1/8', 'key'), { message: 'The KV namespace was created with 4 shards, and its number of shards cannot be changed.' })
  deepStrictEqual(object.get('1/4', 'key').value, encode('value'))
})
