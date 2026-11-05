import { deepStrictEqual, ok, rejects as assertRejects, strictEqual } from 'node:assert'
import { test } from 'node:test'
import { request } from 'undici'
import { waitFor } from './cluster.js'
import { createRuntime } from './helper.js'
import { isolateKVStore, kvStores, retainKVStore } from './kv-stores.js'

// A new store, unless the environment of a previous runtime is given. Its data is removed after the runtimes using it
// are closed.
async function createKVRuntime (t, store, environment) {
  environment ??= await isolateKVStore(store)
  Object.assign(process.env, environment)

  const result = await createRuntime(t, 'kv')
  retainKVStore(t, environment)

  // Calls a method of a binding in the Worker. Bytes are sent as { $bytes: base64 }, streams as { $stream: text }.
  const call = async (binding, method, ...args) => {
    const { body } = await request(result.url + '/call', { method: 'POST', body: JSON.stringify({ binding, method, args }) })
    const { result: value, error } = await body.json()

    if (error) {
      const err = new Error(error.message)
      err.name = error.name
      throw err
    }

    return value
  }

  const rejects = (promise, name, message) => assertRejects(promise, { name, message })

  return { ...result, environment, call, rejects }
}

const now = () => Math.floor(Date.now() / 1000)

for (const store of kvStores) {
  test(`KV get, put and delete (${store.name})`, { skip: store.skip }, async t => {
    const { call } = await createKVRuntime(t, store)

    strictEqual(await call('KV', 'get', 'missing'), null)
    deepStrictEqual(await call('KV', 'getWithMetadata', 'missing'), { value: null, metadata: null, cacheStatus: null })

    strictEqual(await call('KV', 'put', 'greeting', 'hello'), null)
    strictEqual(await call('KV', 'get', 'greeting'), 'hello')
    strictEqual(await call('KV', 'get', 'greeting', 'text'), 'hello')
    strictEqual(await call('KV', 'get', 'greeting', { type: 'text', cacheTtl: 60 }), 'hello')
    deepStrictEqual(await call('KV', 'get', 'greeting', 'arrayBuffer'), { $arrayBuffer: Buffer.from('hello').toString('base64') })
    deepStrictEqual(await call('KV', 'get', 'greeting', { type: 'stream' }), { $stream: 'hello' })

    // Overwrites
    await call('KV', 'put', 'greeting', JSON.stringify({ hello: 'world' }))
    deepStrictEqual(await call('KV', 'get', 'greeting', 'json'), { hello: 'world' })

    // Binary values, and values from streams
    await call('KV', 'put', 'binary', { $bytes: Buffer.from([0, 1, 2, 255]).toString('base64') })
    deepStrictEqual(await call('KV', 'get', 'binary', 'arrayBuffer'), { $arrayBuffer: Buffer.from([0, 1, 2, 255]).toString('base64') })
    await call('KV', 'put', 'streamed', { $stream: 'from a stream' })
    strictEqual(await call('KV', 'get', 'streamed'), 'from a stream')

    // Empty values are values
    await call('KV', 'put', 'empty', '')
    strictEqual(await call('KV', 'get', 'empty'), '')

    // Unicode keys
    await call('KV', 'put', 'città/🍕', 'pizza')
    strictEqual(await call('KV', 'get', 'città/🍕'), 'pizza')

    strictEqual(await call('KV', 'delete', 'greeting'), null)
    strictEqual(await call('KV', 'get', 'greeting'), null)

    // Deleting a missing key succeeds
    strictEqual(await call('KV', 'delete', 'greeting'), null)
  })

  test(`KV metadata and expiration (${store.name})`, { skip: store.skip }, async t => {
    const { call } = await createKVRuntime(t, store)

    await call('KV', 'put', 'with-metadata', 'value', { metadata: { owner: 'me', tags: ['a'] } })
    deepStrictEqual(await call('KV', 'getWithMetadata', 'with-metadata'), { value: 'value', metadata: { owner: 'me', tags: ['a'] }, cacheStatus: null })
    deepStrictEqual(await call('KV', 'getWithMetadata', 'with-metadata', 'json').catch(err => err.name), 'SyntaxError')

    // Overwriting without metadata removes it
    await call('KV', 'put', 'with-metadata', 'value')
    deepStrictEqual(await call('KV', 'getWithMetadata', 'with-metadata'), { value: 'value', metadata: null, cacheStatus: null })

    const before = now()
    await call('KV', 'put', 'ttl', 'value', { expirationTtl: 60 })
    await call('KV', 'put', 'expiration', 'value', { expiration: before + 3600, metadata: 42 })

    const { keys } = await call('KV', 'list')
    const ttl = keys.find(key => key.name === 'ttl')
    ok(ttl.expiration >= before + 60 && ttl.expiration <= now() + 60)
    deepStrictEqual(
      keys.find(key => key.name === 'expiration'),
      { name: 'expiration', expiration: before + 3600, metadata: 42 }
    )
    deepStrictEqual(keys.find(key => key.name === 'with-metadata'), { name: 'with-metadata' })
  })

  test(`KV bulk get (${store.name})`, { skip: store.skip }, async t => {
    const { call, rejects } = await createKVRuntime(t, store)

    await call('KV', 'put', 'a', '1', { metadata: { n: 1 } })
    await call('KV', 'put', 'b', '"two"')
    await call('KV', 'put', 'c', 'not json')

    deepStrictEqual(await call('KV', 'get', ['a', 'b', 'missing']), { $map: [['a', '1'], ['b', '"two"'], ['missing', null]] })
    deepStrictEqual(await call('KV', 'get', ['a', 'b'], 'json'), { $map: [['a', 1], ['b', 'two']] })
    deepStrictEqual(await call('KV', 'getWithMetadata', ['a', 'b', 'missing']), {
      $map: [
        ['a', { value: '1', metadata: { n: 1 } }],
        ['b', { value: '"two"', metadata: null }],
        ['missing', null]
      ]
    })

    // Keys spread over the shards of a namespace
    const keys = Array.from({ length: 100 }, (_, i) => `key-${i}`)
    await Promise.all(keys.map(key => call('OTHER_NAMESPACE', 'put', key, key.toUpperCase())))
    const { $map: entries } = await call('OTHER_NAMESPACE', 'get', keys)
    deepStrictEqual(entries, keys.map(key => [key, key.toUpperCase()]))

    await rejects(call('KV', 'get', ['a', 'c'], 'json'), 'Error', 'KV GET_BULK failed: 400 At least one of the requested keys corresponds to a non-json value')
    await rejects(call('KV', 'get', ['a'], 'arrayBuffer'), 'Error', 'KV GET_BULK failed: 400 "arrayBuffer" is not a valid type. Use "json" or "text"')
    await rejects(call('KV', 'get', [...keys, 'one-more']), 'Error', 'KV GET_BULK failed: 400 You can request a maximum of 100 keys')
    await rejects(call('KV', 'get', []), 'Error', 'KV GET_BULK failed: 400 You must request a minimum of 1 key')
  })

  test(`KV list (${store.name})`, { skip: store.skip }, async t => {
    const { call, rejects } = await createKVRuntime(t, store)

    for (const binding of ['KV', 'OTHER_NAMESPACE']) {
      const keys = Array.from({ length: 25 }, (_, i) => `user:${String(i).padStart(2, '0')}`)
      await Promise.all([...keys, 'other:1', 'user', 'users:1'].map(key => call(binding, 'put', key, 'value', { metadata: { key } })))

      // Keys are sorted, and paginated with cursors
      const listed = []
      let cursor

      while (true) {
        const result = await call(binding, 'list', { prefix: 'user:', limit: 10, cursor })
        listed.push(...result.keys)
        strictEqual(result.cacheStatus, null)

        if (result.list_complete) {
          strictEqual(result.cursor, undefined)
          ok(result.keys.length <= 10)
          break
        }

        strictEqual(result.keys.length, 10)
        ok(typeof result.cursor === 'string' && result.cursor.length > 0)
        cursor = result.cursor
      }

      deepStrictEqual(listed, keys.map(key => ({ name: key, metadata: { key } })))

      const all = await call(binding, 'list')
      strictEqual(all.list_complete, true)
      deepStrictEqual(
        all.keys.map(key => key.name),
        ['other:1', 'user', ...keys, 'users:1']
      )

      deepStrictEqual((await call(binding, 'list', { prefix: 'nothing' })).keys, [])
    }

    // UTF-8 byte order, as on Cloudflare
    await Promise.all(['z', 'é', '🍕', 'a'].map(key => call('KV', 'put', `order/${key}`, 'value')))
    deepStrictEqual(
      (await call('KV', 'list', { prefix: 'order/' })).keys.map(key => key.name),
      ['order/a', 'order/z', 'order/é', 'order/🍕']
    )

    await rejects(call('KV', 'list', { limit: 0 }), 'Error', 'KV GET failed: 400 Invalid key_count_limit of 0. Please specify an integer greater than 0.')
    await rejects(call('KV', 'list', { limit: 1001 }), 'Error', 'KV GET failed: 400 Invalid key_count_limit of 1001. Please specify an integer less than 1000.')
  })

  test(`KV validates keys, values, metadata and expirations as Cloudflare (${store.name})`, { skip: store.skip }, async t => {
    const { call, rejects } = await createKVRuntime(t, store)
    const time = now()

    await rejects(call('KV', 'get', ''), 'TypeError', 'Key name cannot be empty.')
    await rejects(call('KV', 'put', '.', 'value'), 'TypeError', '"." is not allowed as a key name.')
    await rejects(call('KV', 'delete', '..'), 'TypeError', '".." is not allowed as a key name.')
    await rejects(call('KV', 'get', 'a'.repeat(513)), 'Error', 'KV GET failed: 414 UTF-8 encoded length of 513 exceeds key length limit of 512.')
    await rejects(call('KV', 'put', 'è'.repeat(257), 'value'), 'Error', 'KV PUT failed: 414 UTF-8 encoded length of 514 exceeds key length limit of 512.')
    await rejects(call('KV', 'get', 'key', 'blob'), 'TypeError', 'Unknown response type. Possible types are "text", "arrayBuffer", "json", and "stream".')
    await rejects(call('KV', 'get', 'key', { cacheTtl: 10 }), 'Error', 'KV GET failed: 400 Invalid cache_ttl of 10. Cache TTL must be at least 30.')
    await rejects(call('KV', 'put', 'key', { an: 'object' }), 'TypeError', 'KV put() accepts only strings, ArrayBuffers, ArrayBufferViews, and ReadableStreams as values.')

    await rejects(call('KV', 'put', 'key', 'value', { expirationTtl: 59 }), 'Error', 'KV PUT failed: 400 Invalid expiration_ttl of 59. Expiration TTL must be at least 60.')
    await rejects(call('KV', 'put', 'key', 'value', { expirationTtl: 0 }), 'Error', 'KV PUT failed: 400 Invalid expiration_ttl of 0. Please specify integer greater than 0.')
    await rejects(
      call('KV', 'put', 'key', 'value', { expiration: time - 10 }),
      'Error',
      `KV PUT failed: 400 Invalid expiration of ${time - 10}. Please specify integer greater than the current number of seconds since the UNIX epoch.`
    )
    await rejects(
      call('KV', 'put', 'key', 'value', { expiration: time + 30 }),
      'Error',
      `KV PUT failed: 400 Invalid expiration of ${time + 30}. Expiration times must be at least 60 seconds in the future.`
    )
    await rejects(call('KV', 'put', 'key', 'value', { metadata: { data: 'x'.repeat(1024) } }), 'Error', 'KV PUT failed: 413 Metadata length of 1035 exceeds limit of 1024.')

    // 25 MiB values are accepted, larger ones are not
    const max = 25 * 1024 * 1024
    await call('KV', 'put', 'large', { $fill: [1, max] })
    strictEqual((await call('KV', 'list', { prefix: 'large' })).keys.length, 1)
    await rejects(call('KV', 'put', 'larger', { $fill: [1, max + 1] }), 'Error', `KV PUT failed: 413 Value length of ${max + 1} exceeds limit of ${max}.`)

    strictEqual(await call('KV', 'get', 'key'), null)
  })

  test(`KV namespaces can be imported from and exported to the format of Wrangler (${store.name})`, { skip: store.skip }, async t => {
    const { url, call } = await createKVRuntime(t, store)
    const time = now()

    const entries = [
      { key: 'plain', value: 'text value' },
      { key: 'encoded', value: Buffer.from([1, 2, 3]).toString('base64'), base64: true },
      { key: 'expiring', value: 'soon', expiration: time + 3600 },
      { key: 'ttl', value: 'later', expiration_ttl: 7200, metadata: { someMetadataKey: 'someMetadataValue' } }
    ]

    for (const binding of ['KV', 'OTHER_NAMESPACE']) {
      const { body } = await request(`${url}/import?binding=${binding}`, { method: 'POST', body: JSON.stringify(entries) })
      deepStrictEqual(await body.json(), { result: { count: 4 } })

      strictEqual(await call(binding, 'get', 'plain'), 'text value')
      deepStrictEqual(await call(binding, 'get', 'encoded', 'arrayBuffer'), { $arrayBuffer: Buffer.from([1, 2, 3]).toString('base64') })
      deepStrictEqual(await call(binding, 'getWithMetadata', 'ttl'), { value: 'later', metadata: { someMetadataKey: 'someMetadataValue' }, cacheStatus: null })

      const exported = await request(`${url}/export?binding=${binding}`).then(({ body }) => body.json())
      strictEqual(exported.error, undefined)
      const ttl = exported.result.find(entry => entry.key === 'ttl').expiration
      ok(ttl >= time + 7200)

      deepStrictEqual(exported.result, [
        { key: 'encoded', value: 'AQID', base64: true },
        { key: 'expiring', value: Buffer.from('soon').toString('base64'), base64: true, expiration: time + 3600 },
        { key: 'plain', value: Buffer.from('text value').toString('base64'), base64: true },
        { key: 'ttl', value: Buffer.from('later').toString('base64'), base64: true, expiration: ttl, metadata: { someMetadataKey: 'someMetadataValue' } }
      ])
    }

    // Invalid files are rejected before anything is written
    {
      const { body } = await request(`${url}/import?binding=KV`, { method: 'POST', body: JSON.stringify([{ key: 'valid', value: 'x' }, { key: 'invalid' }]) })
      const { error } = await body.json()
      strictEqual(error.name, 'TypeError')
      ok(error.message.includes('The item at index 1 is not a valid key-value object'))
      strictEqual(await call('KV', 'get', 'valid'), null)
    }

    {
      const { body } = await request(`${url}/import?binding=KV`, { method: 'POST', body: '{}' })
      deepStrictEqual((await body.json()).error, {
        name: 'TypeError',
        message: 'Unexpected JSON input. Expected an array of key-value objects but got type "object".'
      })
    }
  })

  test(`KV namespaces are shared by the applications binding them, and survive restarts (${store.name})`, { skip: store.skip }, async t => {
    const { runtime, url, call, environment } = await createKVRuntime(t, store)

    await call('KV', 'put', 'shared', 'across applications')

    // The other application binds the same namespace ID, in the same store
    {
      const { body } = await request(`${url}/other?key=shared`)
      deepStrictEqual(await body.json(), { value: 'across applications' })
    }

    // Writes from the other application drop the key from the caches of every thread as soon as they are notified, long
    // before the 60 seconds of the cache TTL
    for (let i = 0; i < 5; i++) {
      // Cached by both threads of the worker application
      await call('KV', 'get', 'shared')
      await call('KV', 'get', 'shared')

      const { statusCode } = await request(`${url}/other?key=shared&value=from-other-${i}`, { method: 'POST' })
      strictEqual(statusCode, 200)

      for (let thread = 0; thread < 2; thread++) {
        ok(await waitFor(async () => (await call('KV', 'get', 'shared')) === `from-other-${i}`, 2000))
      }
    }

    // Namespaces with different IDs do not share keys
    strictEqual(await call('OTHER_NAMESPACE', 'get', 'shared'), null)

    // Same store, new runtime
    await runtime.close()
    const restarted = await createKVRuntime(t, store, environment)

    strictEqual(await restarted.call('KV', 'get', 'shared'), 'from-other-4')
  })
}
