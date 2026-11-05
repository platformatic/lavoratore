import { deepStrictEqual, ok, strictEqual } from 'node:assert'
import { test } from 'node:test'
import { request } from 'undici'
import { createCluster, getJSON, waitFor } from './cluster.js'
import { isolateKVStore, kvStores, retainKVStore } from './kv-stores.js'

async function put (member, key, value) {
  const { statusCode, body } = await request(`${member.url}/put?key=${encodeURIComponent(key)}`, { method: 'POST', body: value })
  strictEqual(statusCode, 200, await body.text())
}

async function listAll (member, prefix, limit) {
  const listed = []
  let cursor = ''

  while (true) {
    const result = await getJSON(member, `/list?prefix=${prefix}&limit=${limit}&cursor=${cursor}`)
    listed.push(...result.keys.map(key => key.name))

    if (result.list_complete) {
      return listed
    }

    cursor = result.cursor
  }
}

// Watt instances sharing a Postgres store, with no coordination between them
for (const store of kvStores.filter(({ shared }) => shared)) {
  test(`KV namespaces are shared by the Watt instances using the same store (${store.name})`, { skip: store.skip }, async t => {
    const environment = await isolateKVStore(store)
    Object.assign(process.env, environment)

    const cluster = await createCluster(t, 'kv-cluster')
    retainKVStore(t, environment)
    const members = await Promise.all([cluster.start(), cluster.start(), cluster.start()])
    const keys = Array.from({ length: 30 }, (_, i) => `key-${String(i).padStart(2, '0')}`)

    // Writes from every member, some large enough for the blob store
    await Promise.all(keys.map((key, i) => put(members[i % 3], key, i % 5 === 0 ? key.repeat(200) : `value of ${key}`)))

    // Reads from every member see every write
    for (const member of members) {
      for (const [i, key] of keys.entries()) {
        const { value, metadata } = await getJSON(member, `/get?key=${key}`)
        strictEqual(value, i % 5 === 0 ? key.repeat(200) : `value of ${key}`)
        strictEqual(metadata.member, members[i % 3].memberId)
      }
    }

    // A list is one query, wherever it runs
    for (const member of members) {
      deepStrictEqual(await listAll(member, 'key-', 7), keys)
    }

    // The caches of the other members drop the keys written or deleted elsewhere
    await getJSON(members[2], '/get?key=key-01')
    await put(members[0], 'key-01', 'updated')
    ok(await waitFor(async () => (await getJSON(members[2], '/get?key=key-01')).value === 'updated', 5000))

    await getJSON(members[2], '/get?key=key-02')
    await getJSON(members[1], '/delete?key=key-02')
    ok(await waitFor(async () => (await getJSON(members[2], '/get?key=key-02')).value === null, 5000))

    // No member owns anything: the others keep reading and writing every key when one dies
    await members[0].kill()
    await put(members[1], 'key-00', 'after the crash')
    strictEqual((await getJSON(members[2], '/get?key=key-03')).value, 'value of key-03')
    ok(await waitFor(async () => (await getJSON(members[2], '/get?key=key-00')).value === 'after the crash', 5000))
  })
}
