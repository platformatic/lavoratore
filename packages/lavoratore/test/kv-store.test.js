import { ListObjectsV2Command, S3Client } from '@aws-sdk/client-s3'
import { deepStrictEqual, ok, strictEqual } from 'node:assert'
import { test } from 'node:test'
import postgres from 'postgres'
import { parseS3Url, S3BlobStore } from '../lib/kv/blobs.js'
import { KVBackend } from '../lib/kv/backend.js'
import { KVCache } from '../lib/kv/cache.js'
import { prefixUpperBound } from '../lib/kv/store.js'
import { parsePostgresUrl, PostgresKVStore } from '../lib/kv/stores/postgres.js'
import { SqliteKVStore } from '../lib/kv/stores/sqlite.js'
import { parseValkeyUrl, ValkeyKVStore } from '../lib/kv/stores/valkey.js'
import { Redis } from 'iovalkey'
import { waitFor } from './cluster.js'
import { isolateKVStore, kvStores, retainKVStore } from './kv-stores.js'

const encoder = new TextEncoder()
const decoder = new TextDecoder()
const now = () => Math.floor(Date.now() / 1000)

function openStore (store, environment) {
  const url = environment.PLT_TESTS_KV_STORE
  const blobs = environment.PLT_TESTS_KV_BLOBS ? new S3BlobStore(environment.PLT_TESTS_KV_BLOBS) : null

  if (store.valkey) {
    return new ValkeyKVStore({ url, blobs, blobThreshold: 16 })
  }

  return url ? new PostgresKVStore({ url, blobs, blobThreshold: 16 }) : new SqliteKVStore({ path: environment.PLT_TESTS_KV_STORAGE })
}

async function createStore (t, store) {
  const environment = await isolateKVStore(store)
  const instance = openStore(store, environment)

  t.after(() => instance.close())
  retainKVStore(t, environment)
  return { instance, environment }
}

function connectValkey (t, environment) {
  const { connection, keyPrefix } = parseValkeyUrl(environment.PLT_TESTS_KV_STORE)
  const client = new Redis(connection)
  t.after(() => client.quit())
  return { client, keyPrefix }
}

function mockTime (t, offset) {
  const original = Date.now
  Date.now = () => original() + offset * 1000
  t.after(() => {
    Date.now = original
  })
  return () => {
    Date.now = original
  }
}

test('prefixUpperBound returns the smallest string after every string with the prefix', () => {
  strictEqual(prefixUpperBound('user:'), 'user;')
  strictEqual(prefixUpperBound('a\u{10ffff}'), 'b')
  strictEqual(prefixUpperBound('a퟿'), 'a')
  strictEqual(prefixUpperBound('\u{10ffff}\u{10ffff}'), null)
  strictEqual(prefixUpperBound('🍕'), '🍖')

  // Every string starting with the prefix sorts before the bound in UTF-8 byte order
  for (const prefix of ['user:', 'a\u{10ffff}', 'città/', '🍕']) {
    const bound = Buffer.from(prefixUpperBound(prefix))

    for (const suffix of ['', '\u{10ffff}', 'zzz', '\u{10ffff}\u{10ffff}x']) {
      ok(Buffer.compare(Buffer.from(prefix + suffix), bound) < 0)
    }
  }
})

test('The cache honors the TTL of each read, its size, and the notifications of writes', t => {
  const cache = new KVCache({ maxBytes: 16 * 1024 })
  const entry = { value: encoder.encode('value'), expiration: null, metadata: null }

  // Nothing is cached before the store confirms that notifications are delivered
  cache.fill('ns', 'key', cache.begin('ns', 'key'), entry)
  strictEqual(cache.get('ns', 'key', 60), undefined)

  cache.invalidate(null)
  cache.fill('ns', 'key', cache.begin('ns', 'key'), entry)
  strictEqual(cache.get('ns', 'key', 60), entry)

  // Missing keys are cached too
  cache.fill('ns', 'missing', cache.begin('ns', 'missing'), null)
  strictEqual(cache.get('ns', 'missing', 60), null)

  // Each read sets its TTL
  const restore = mockTime(t, 45)
  strictEqual(cache.get('ns', 'key', 60), entry)
  strictEqual(cache.get('ns', 'key', 30), undefined)
  restore()

  // A write notified while a read is in progress prevents the read from filling the cache
  const token = cache.begin('ns', 'racing')
  cache.invalidate('ns', 'racing')
  cache.fill('ns', 'racing', token, entry)
  strictEqual(cache.get('ns', 'racing', 60), undefined)

  // Entries are dropped when they expire
  cache.fill('ns', 'expiring', cache.begin('ns', 'expiring'), { ...entry, expiration: now() + 60 })
  mockTime(t, 61)
  strictEqual(cache.get('ns', 'expiring', 3600), undefined)

  // Entries larger than a sixteenth of the cache are not cached, and the least recently used are evicted
  const evicting = new KVCache({ maxBytes: 16 * 1024 })
  evicting.invalidate(null)
  evicting.fill('ns', 'large', evicting.begin('ns', 'large'), { value: new Uint8Array(1024), expiration: null, metadata: null })
  strictEqual(evicting.get('ns', 'large', 60), undefined)

  for (let i = 0; i < 64; i++) {
    evicting.fill('ns', `key-${i}`, evicting.begin('ns', `key-${i}`), { value: new Uint8Array(512), expiration: null, metadata: null })
    evicting.get('ns', 'key-0', 60)
  }

  ok(evicting.size < 64)
  ok(evicting.get('ns', 'key-0', 60))
  strictEqual(evicting.get('ns', 'key-1', 60), undefined)
})

test('The backend serves reads from the cache, and drops the keys a thread writes', async t => {
  let reads = 0
  let listener
  const data = new Map()

  const store = {
    subscribe (fn) {
      listener = fn
      fn(null)
      return () => {}
    },
    async getMany (ns, keys) {
      reads++
      return keys.map(key => data.get(key) ?? null)
    },
    async put (ns, key, value) {
      data.set(key, { value, expiration: null, metadata: null })
    },
    async delete (ns, key) {
      data.delete(key)
    },
    async close () {}
  }

  const backend = new KVBackend({ store, cache: { ttl: 60, maxBytes: 1024 * 1024 } })
  t.after(() => backend.close())

  await backend.put('ns', 'key', encoder.encode('one'))
  strictEqual(decoder.decode((await backend.getMany('ns', ['key']))[0].value), 'one')
  strictEqual(decoder.decode((await backend.getMany('ns', ['key']))[0].value), 'one')
  strictEqual(reads, 1)

  // Read your writes
  await backend.put('ns', 'key', encoder.encode('two'))
  strictEqual(decoder.decode((await backend.getMany('ns', ['key']))[0].value), 'two')
  strictEqual(reads, 2)

  // Writes of other threads, as notified by the store
  data.set('key', { value: encoder.encode('three'), expiration: null, metadata: null })
  listener('ns', 'key')
  strictEqual(decoder.decode((await backend.getMany('ns', ['key']))[0].value), 'three')

  // Bulk reads only read the keys which are not cached
  reads = 0
  await backend.getMany('ns', ['key', 'missing'])
  await backend.getMany('ns', ['key', 'missing'])
  strictEqual(reads, 1)
})

for (const store of kvStores) {
  test(`Expired entries are hidden, and deleted by the sweep (${store.name})`, { skip: store.skip || (store.valkey && 'Valkey expires the entries itself') }, async t => {
    const { instance } = await createStore(t, store)

    await instance.put('ns', 'expiring', encoder.encode('soon'), now() + 60, null)
    await instance.put('ns', 'permanent', encoder.encode('forever'), null, '{"a":1}')
    await instance.put('other', 'expiring', encoder.encode('other namespace'), now() + 60, null)

    deepStrictEqual((await instance.list('ns', null, null, 10)).keys.map(({ name }) => name), ['expiring', 'permanent'])

    const restore = mockTime(t, 61)

    deepStrictEqual(await instance.getMany('ns', ['expiring']), [null])
    deepStrictEqual((await instance.list('ns', null, null, 10)).keys, [{ name: 'permanent', metadata: '{"a":1}' }])

    await instance.sweep()

    // Back to the present, the expired entries are gone, in every namespace
    restore()
    deepStrictEqual(await instance.getMany('ns', ['expiring']), [null])
    deepStrictEqual(await instance.getMany('other', ['expiring']), [null])
    strictEqual(decoder.decode((await instance.getMany('ns', ['permanent']))[0].value), 'forever')
  })

  test(`Large values are stored in the blob store when there is one (${store.name})`, { skip: store.skip || !store.shared }, async t => {
    const { instance, environment } = await createStore(t, store)
    const large = new Uint8Array(1024).fill(7)

    await instance.put('ns', 'large', large, null, null)
    await instance.put('ns', 'small', encoder.encode('tiny'), null, null)
    deepStrictEqual((await instance.getMany('ns', ['large', 'small'])).map(entry => entry.value.byteLength), [1024, 4])
    deepStrictEqual((await instance.list('ns', null, null, 10, true)).keys.map(({ value }) => value.byteLength), [1024, 4])

    const row = await readRow(t, store, environment, 'large')

    if (!store.blobs) {
      strictEqual(row.blob, null)
      strictEqual(row.value.byteLength, 1024)
      return
    }

    strictEqual(row.value, null)
    ok(row.blob)

    // Overwritten blobs are deleted by the sweep once the grace period is over
    await instance.put('ns', 'large', encoder.encode('now small'), null, null)
    await instance.sweep()
    strictEqual((await listBlobs(environment.PLT_TESTS_KV_BLOBS)).length, 1)

    mockTime(t, 3601)
    await instance.sweep()
    strictEqual((await listBlobs(environment.PLT_TESTS_KV_BLOBS)).length, 0)
    strictEqual(decoder.decode((await instance.getMany('ns', ['large']))[0].value), 'now small')
  })
}

// The stored value and blob of a key, as { value: Buffer | null, blob: string | null }
async function readRow (t, store, environment, key) {
  if (store.valkey) {
    const { client, keyPrefix } = connectValkey(t, environment)
    const [value, blob] = await client.hmgetBuffer(`${keyPrefix}:{ns}:e:${key}`, 'v', 'b')
    return { value: blob ? null : value, blob: blob?.toString() ?? null }
  }

  const { connection, schema, tablePrefix } = parsePostgresUrl(environment.PLT_TESTS_KV_STORE)
  const sql = postgres(connection, { onnotice () {} })
  t.after(() => sql.end({ timeout: 1 }))

  const [row] = await sql`SELECT value, blob FROM ${sql(`${schema}.${tablePrefix}`)} WHERE key = ${key}`
  return row
}

async function listBlobs (url) {
  const { bucket, prefix, region, endpoint, forcePathStyle } = parseS3Url(url)
  const client = new S3Client({ region, endpoint, forcePathStyle })

  try {
    const { Contents = [] } = await client.send(new ListObjectsV2Command({ Bucket: bucket, Prefix: `${prefix}/` }))
    return Contents
  } finally {
    client.destroy()
  }
}

test('With SQLite, writes are announced to the caches of the other threads', async t => {
  const environment = await isolateKVStore(kvStores[0])

  // Two stores on the same folder stand for two threads
  const writer = new KVBackend({ store: new SqliteKVStore({ path: environment.PLT_TESTS_KV_STORAGE }), cache: { ttl: 60 } })
  const reader = new KVBackend({ store: new SqliteKVStore({ path: environment.PLT_TESTS_KV_STORAGE }), cache: { ttl: 60 } })
  t.after(() => Promise.all([writer.close(), reader.close()]))
  retainKVStore(t, environment)

  await writer.put('ns', 'key', encoder.encode('one'), null, null)
  strictEqual(decoder.decode((await reader.getMany('ns', ['key']))[0].value), 'one')
  strictEqual(reader.cache.size, 1)

  await writer.put('ns', 'key', encoder.encode('two'), null, null)
  ok(await waitFor(() => reader.cache.size === 0, 2000))
  strictEqual(decoder.decode((await reader.getMany('ns', ['key']))[0].value), 'two')
})

for (const store of kvStores.filter(({ valkey }) => valkey)) {
  test(`Valkey expires the entries, and the sweep removes them from the indexes (${store.name})`, { skip: store.skip }, async t => {
    const { instance, environment } = await createStore(t, store)
    const { client, keyPrefix } = connectValkey(t, environment)
    const entry = key => `${keyPrefix}:{ns}:e:${key}`

    await instance.put('ns', 'expiring', new Uint8Array(32).fill(1), now() + 60, null)
    await instance.put('ns', 'permanent', encoder.encode('forever'), null, null)

    const ttl = await client.ttl(entry('expiring'))
    ok(ttl > 55 && ttl <= 60)
    strictEqual(await client.ttl(entry('permanent')), -1)

    // Hidden as soon as they expire for the process, even before Valkey deletes them
    const restore = mockTime(t, 61)
    deepStrictEqual(await instance.getMany('ns', ['expiring']), [null])
    deepStrictEqual((await instance.list('ns', null, null, 10)).keys.map(({ name }) => name), ['permanent'])

    // Valkey deleted it: the sweep removes it from the indexes, and its blob becomes garbage
    await client.pexpire(entry('expiring'), 1)
    await new Promise(resolve => setTimeout(resolve, 10))
    await instance.sweep()
    restore()

    deepStrictEqual(await client.zrange(`${keyPrefix}:{ns}:i`, 0, -1), ['permanent'])
    deepStrictEqual(await client.zrange(`${keyPrefix}:{ns}:x`, 0, -1), [])
    deepStrictEqual(await client.hkeys(`${keyPrefix}:{ns}:b`), [])
    strictEqual(await client.zcard(`${keyPrefix}:{ns}:g`), store.blobs ? 1 : 0)
  })

  test(`Valkey tracks the keys each thread read, and invalidates them in its cache (${store.name})`, { skip: store.skip }, async t => {
    const environment = await isolateKVStore(store)

    // Two stores on the same server stand for two threads, or two Watt instances
    const writer = new KVBackend({ store: openStore(store, environment), cache: { ttl: 60 } })
    const reader = new KVBackend({ store: openStore(store, environment), cache: { ttl: 60 } })
    t.after(() => Promise.all([writer.close(), reader.close()]))
    retainKVStore(t, environment)

    // The cache is used once the tracking is enabled
    await writer.put('ns', 'key', encoder.encode('one'), null, null)
    ok(await waitFor(async () => {
      await reader.getMany('ns', ['key', 'missing'])
      return reader.cache.size === 2
    }, 5000))

    strictEqual(decoder.decode((await reader.getMany('ns', ['key']))[0].value), 'one')

    // Writes and deletes from the other thread invalidate the keys, missing ones included
    await writer.put('ns', 'key', encoder.encode('two'), null, null)
    ok(await waitFor(() => reader.cache.size === 1, 2000))
    strictEqual(decoder.decode((await reader.getMany('ns', ['key']))[0].value), 'two')

    await writer.put('ns', 'missing', encoder.encode('found'), null, null)
    ok(await waitFor(async () => decoder.decode((await reader.getMany('ns', ['missing']))[0]?.value ?? new Uint8Array()) === 'found', 2000))

    await writer.delete('ns', 'key')
    ok(await waitFor(async () => (await reader.getMany('ns', ['key']))[0] === null, 2000))

    // When the connections of the reader are killed, its cache is emptied and disabled until the tracking is enabled
    // again, on the new connections
    await reader.getMany('ns', ['key'])
    // Only the subscribers of this test, which share the prefix: the server can be shared
    const { client, keyPrefix } = connectValkey(t, environment)
    const subscribers = (await client.client('LIST'))
      .split('\n')
      .filter(line => line.includes(` name=${keyPrefix}:subscriber `))
      .map(line => line.match(/\bid=(\d+)/)[1])
    strictEqual(subscribers.length, 2)

    for (const id of subscribers) {
      await client.client('KILL', 'ID', id)
    }

    ok(await waitFor(() => reader.cache.size === 0, 2000))

    ok(await waitFor(async () => {
      await reader.getMany('ns', ['missing'])
      return reader.cache.size === 1
    }, 5000))

    await writer.put('ns', 'missing', encoder.encode('after the reconnection'), null, null)
    ok(await waitFor(async () => decoder.decode((await reader.getMany('ns', ['missing']))[0].value) === 'after the reconnection', 2000))
  })
}
