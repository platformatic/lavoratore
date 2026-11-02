import { deepStrictEqual, ok, strictEqual } from 'node:assert'
import { randomUUID } from 'node:crypto'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { test } from 'node:test'
import { call, createCluster, getJSON, valkeyUrl, waitFor } from './cluster.js'

const postgresUrl = process.env.PLT_TESTS_POSTGRES_URL

// Replicas outlive the tests, and their prefix is derived from the name of the object
const run = randomUUID().slice(0, 8)

const skip = !valkeyUrl
  ? 'PLT_TESTS_VALKEY_URL is not set'
  : !postgresUrl
      ? 'PLT_TESTS_POSTGRES_URL is not set'
      : process.platform !== 'linux'
        ? 'Linux only'
        : false

test('Durable Objects keep their data when their member restarts with empty storage', { skip }, async t => {
  const cluster = await createCluster(t, 'durable-replicated')
  const member = await cluster.start()

  strictEqual((await getJSON(member, `/counter/restarted-${run}/increment`)).value, 1)
  strictEqual((await getJSON(member, `/counter/restarted-${run}/increment`)).value, 2)

  await member.close()

  // Same identity, new volume: the object is restored from the replica
  const storage = await mkdtemp(join(tmpdir(), 'lavoratore-cluster-'))
  t.after(() => rm(storage, { recursive: true, force: true, maxRetries: 10 }))

  const restarted = await cluster.start({ memberId: member.memberId, port: member.port, storage })
  strictEqual((await getJSON(restarted, `/counter/restarted-${run}/increment`)).value, 3)
  strictEqual((await getJSON(restarted, `/counter/restarted-${run}/read`)).value, 3)
})

test('Durable Objects of a dead member are restored by another member', { skip }, async t => {
  const cluster = await createCluster(t, 'durable-replicated')
  const [a, b] = await Promise.all([cluster.start(), cluster.start()])

  // Find an object owned by the member which will die
  let name

  for (let i = 0; i < 30 && !name; i++) {
    const result = await getJSON(b, `/counter/failover-${run}-${i}/increment`)

    if (result.member === a.memberId) {
      name = `failover-${run}-${i}`
    }
  }

  ok(name, 'No object was placed on the member which dies')
  strictEqual((await getJSON(b, `/counter/${name}/increment`)).value, 2)

  await a.kill()

  // Once the member is considered dead (ttl is 10 seconds), the object moves to the other member with its data
  const result = await waitFor(async () => {
    const { statusCode, payload } = await call(b, `/counter/${name}/increment`)
    return statusCode === 200 ? payload : null
  }, 30000)

  ok(result, 'The object was not restored')
  deepStrictEqual({ value: result.value, member: result.member }, { value: 3, member: b.memberId })
})
