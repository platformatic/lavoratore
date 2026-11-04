import { backends } from '@platformatic/lavoratore-replication/test/backends.js'
import { deepStrictEqual, strictEqual } from 'node:assert'
import { randomUUID } from 'node:crypto'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { test } from 'node:test'
import { request } from 'undici'
import { createCluster, getJSON, valkeyUrl } from './cluster.js'

// Members listen on the same port from all their threads, which requires SO_REUSEPORT
const skip = !valkeyUrl ? 'PLT_TESTS_VALKEY_URL is not set' : process.platform !== 'linux' ? 'Linux only' : false

// Replicas outlive the tests
const run = randomUUID().slice(0, 8)

async function put (member, key, value) {
  const { statusCode, body } = await request(`${member.url}/put?key=${encodeURIComponent(key)}`, { method: 'POST', body: value })
  strictEqual(statusCode, 200, await body.text())
}

test('KV namespaces are shared by the members, with their shards placed across them', { skip }, async t => {
  const cluster = await createCluster(t, 'kv-cluster')
  const members = await Promise.all([cluster.start(), cluster.start(), cluster.start()])
  const keys = Array.from({ length: 30 }, (_, i) => `key-${String(i).padStart(2, '0')}`)

  // Writes from every member
  await Promise.all(keys.map((key, i) => put(members[i % 3], key, `value of ${key}`)))

  // Reads from every member see every write
  for (const member of members) {
    for (const key of keys) {
      const { value } = await getJSON(member, `/get?key=${key}`)
      strictEqual(value, `value of ${key}`)
    }
  }

  // Lists merge the shards, wherever they are
  for (const member of members) {
    const listed = []
    let cursor = ''

    while (true) {
      const result = await getJSON(member, `/list?prefix=key-&limit=7&cursor=${cursor}`)
      listed.push(...result.keys.map(key => key.name))

      if (result.list_complete) {
        break
      }

      cursor = result.cursor
    }

    deepStrictEqual(listed, keys)
  }

  await getJSON(members[1], '/delete?key=key-00')
  strictEqual((await getJSON(members[2], '/get?key=key-00')).value, null)
})

for (const backend of backends) {
  const { name } = backend
  const skipReplicated = backend.skip || skip

  test(`KV namespaces are restored from the replica when their member restarts with empty storage (${name})`, { skip: skipReplicated }, async t => {
    process.env.PLT_TESTS_REPLICA_URL = await backend.isolate(t, backend.url, `kv-${name}-${run}`)

    const cluster = await createCluster(t, 'kv-replicated')
    const member = await cluster.start()

    await put(member, 'replicated', 'survives')
    await put(member, 'another', 'one')
    deepStrictEqual(await getJSON(member, '/get?key=replicated'), { value: 'survives', metadata: { member: member.memberId }, cacheStatus: null })

    await member.close()

    // Same identity, new volume: the shards are restored from the replica
    const storage = await mkdtemp(join(tmpdir(), 'lavoratore-cluster-'))
    t.after(() => rm(storage, { recursive: true, force: true, maxRetries: 10 }))

    const restarted = await cluster.start({ memberId: member.memberId, port: member.port, storage })
    strictEqual((await getJSON(restarted, '/get?key=replicated')).value, 'survives')
    deepStrictEqual((await getJSON(restarted, '/list')).keys.map(key => key.name), ['another', 'replicated'])
  })
}
