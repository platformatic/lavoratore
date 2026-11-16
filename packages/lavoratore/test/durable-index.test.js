import { backends } from '@platformatic/lavoratore-replication/test/backends.js'
import { deepStrictEqual, ok, strictEqual } from 'node:assert'
import { randomUUID } from 'node:crypto'
import { test } from 'node:test'
import { Redis } from 'iovalkey'
import { namespaceKeyId } from '../lib/durable/ids.js'
import { ValkeyRegistry } from '../lib/durable/valkey.js'
import { createCluster, getJSON, valkeyUrl, waitFor } from './cluster.js'

const run = randomUUID().slice(0, 8)
const linuxOnly = process.platform !== 'linux' ? 'Linux only' : false
const backend = backends.find(backend => !backend.skip) ?? null
const skip = !valkeyUrl ? 'PLT_TESTS_VALKEY_URL is not set' : backend === null ? 'No replica backend is configured' : linuxOnly
const logger = { warn () {}, debug () {} }
const counterKeyId = namespaceKeyId('objects', 'Counter')

async function findOwned (via, owner, prefix) {
  for (let i = 0; i < 40; i++) {
    const name = `${prefix}-${run}-${i}`
    const result = await getJSON(via, `/counter/${name}/increment`)

    if (result.member === owner.memberId) {
      return { name, ...result }
    }
  }

  throw new Error(`No object was placed on the member ${owner.memberId}`)
}

async function setup (t, name) {
  process.env.PLT_TESTS_REPLICA_URL = await backend.isolate(t, backend.url, `index-${name}-${run}`)
  const cluster = await createCluster(t, 'durable-replicated')
  const registry = new ValkeyRegistry({ url: valkeyUrl, keyPrefix: cluster.keyPrefix, application: 'objects', commandTimeout: 1000, logger })
  const redis = new Redis(valkeyUrl)
  t.after(() => Promise.all([registry.close(), redis.quit()]))
  return { cluster, registry, redis }
}

test('the members build the index of their Durable Objects, which the drain reads', { skip }, async t => {
  const { cluster, registry } = await setup(t, 'build')
  const [a, b] = await Promise.all([cluster.start(), cluster.start()])

  ok(await waitFor(() => registry.indexReady()), 'The index was not built')

  const own = await Promise.all(Array.from({ length: 3 }, (_, i) => findOwned(b, a, `build-${i}`)))
  deepStrictEqual((await registry.listOwned(a.memberId)).sort(), own.map(object => `objects/${counterKeyId}/${object.id}`).sort())

  deepStrictEqual((await getJSON(a, '/drain')).status, 'drained')
  deepStrictEqual(await registry.listOwned(a.memberId), [])
  strictEqual(await registry.countOwned(b.memberId), (await registry.listOwned(b.memberId)).length)
  ok((await registry.countOwned(b.memberId)) >= 3)
})

test('the index is not built while a member runs a version of Lavoratore without it', { skip }, async t => {
  const { cluster, registry, redis } = await setup(t, 'legacy')

  // A member which advertises no features, as the versions without the index do, and hosts no namespace, so that no
  // object is placed on it
  await redis.hset(`${cluster.keyPrefix}:objects:member:legacy`, 'address', 'ws://127.0.0.1:1', 'load', '0', 'namespaces', '[]')
  await redis.sadd(`${cluster.keyPrefix}:objects:members`, 'legacy')
  const a = await cluster.start()
  await findOwned(a, a, 'legacy')

  strictEqual(await registry.indexReady(), false)
  strictEqual(await registry.indexSupported(), false)

  // Once the legacy member is gone, the next refresh of the catalog (every 10 seconds in the fixture) builds the index
  await redis.del(`${cluster.keyPrefix}:objects:member:legacy`)
  ok(await waitFor(() => registry.indexReady(), 30000), 'The index was not built after the legacy member left')
  strictEqual((await registry.listOwned(a.memberId)).length, 1)
})
