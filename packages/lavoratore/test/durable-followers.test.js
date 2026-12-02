import { backends } from '@platformatic/lavoratore-replication/test/backends.js'
import { parseReplicaUrl } from '@platformatic/lavoratore-replication'
import { createTarget } from '@platformatic/lavoratore-replication/lib/targets.js'
import { deepStrictEqual, ok, strictEqual } from 'node:assert'
import { createHash, randomUUID } from 'node:crypto'
import { test } from 'node:test'
import postgres from 'postgres'
import { call, createCluster, getJSON, runCommand, sendCommand, valkeyUrl, waitFor } from './cluster.js'

const run = randomUUID().slice(0, 8)
const linuxOnly = process.platform === 'linux' ? false : 'the cluster tests run on Linux'
const drain = 'plt:lavoratore:drain'

// The follower of a member among the others, as the member chooses it: see DurableObjectHost
function followerOf (member, others) {
  const score = other => createHash('sha256').update(`${member.memberId}/${other.memberId}`).digest('hex')
  return others.toSorted((a, b) => (score(a) < score(b) ? 1 : -1))[0]
}

// An object which the first member owns, created through another one. Returns its name and how many were created.
async function counterOwnedBy (owner, through, prefix) {
  for (let i = 0; i < 40; i++) {
    const result = await getJSON(through, `/counter/${prefix}-${i}/increment`)

    if (result.member === owner.memberId) {
      return { counter: `${prefix}-${i}`, created: i + 1 }
    }
  }

  throw new Error('No object was placed on the member')
}

for (const backend of backends) {
  const { name } = backend
  const skip = backend.skip || (!valkeyUrl ? 'PLT_TESTS_VALKEY_URL is not set' : linuxOnly) ||
    (createTarget(backend.url).supportsFollowers ? false : 'the record of the followers is not supported by this backend yet')

  // A cluster whose members confirm their writes on followers: the switch of the application is on before they start
  async function setup (t) {
    const url = await backend.isolate(t, backend.url, `followers-${randomUUID().slice(0, 8)}`)
    const target = createTarget(url)
    await target.init()
    await target.commitCatalog('objects:followers', { on: true, revision: 1 }, null)

    const { connection, schema, tablePrefix } = parseReplicaUrl(url)
    const sql = postgres(connection, { onnotice () {} })
    const table = name => sql(`${schema}.${tablePrefix}_${name}`)

    t.after(async () => {
      await target.close()
      await sql.end({ timeout: 1 })
    })

    process.env.PLT_TESTS_REPLICA_URL = url
    const cluster = await createCluster(t, 'durable-followers')

    // The objects whose owner published its follower
    async function followed () {
      const [{ count }] = await sql`SELECT count(*)::int AS count FROM ${table('followers')} WHERE assignment IS NOT NULL`
      return count
    }

    // While it is held, no file reaches the replica: the uploads wait for the lock
    async function holdUploads () {
      const reserved = await sql.reserve()
      await reserved`BEGIN`
      await reserved`LOCK TABLE ${table('files')}, ${table('chunks')} IN EXCLUSIVE MODE`

      return async () => {
        await reserved`ROLLBACK`
        reserved.release()
      }
    }

    return { cluster, followed, holdUploads }
  }

  test(`the command turns the switch on when every member can follow, and off (${name})`, { skip }, async t => {
    const url = await backend.isolate(t, backend.url, `followers-${randomUUID().slice(0, 8)}`)
    const target = createTarget(url)
    await target.init()
    t.after(() => target.close())
    process.env.PLT_TESTS_REPLICA_URL = url

    const switchOf = async () => (await target.loadCatalog('objects:followers')).document
    const command = 'objects:durable-objects:followers'

    // A member whose storage does not ask for followers would take an object over without what a follower holds
    const plain = await createCluster(t, 'durable-replicated')
    const without = await plain.start()
    const refused = await runCommand(t, without, plain, command, ['on'])
    strictEqual(refused.failures.length, 1)
    ok(refused.failures[0].includes(without.memberId), refused.failures[0])
    strictEqual(await switchOf(), null)
    await without.close()

    const cluster = await createCluster(t, 'durable-followers')
    const member = await cluster.start()
    const options = { fixture: 'durable-followers' }

    deepStrictEqual((await runCommand(t, member, cluster, command, ['on'], options)).failures, [])
    deepStrictEqual(await switchOf(), { on: true, revision: 1 })
    ok((await runCommand(t, member, cluster, command, ['status'], options)).messages[0].includes('is on (switch 1)'))

    // Turning it off waits for the time a member uses its copy of the switch
    const started = Date.now()
    deepStrictEqual((await runCommand(t, member, cluster, command, ['off'], options)).failures, [])
    ok(Date.now() - started >= 10000)
    deepStrictEqual(await switchOf(), { on: false, revision: 2 })
  })

  test(`a write confirmed by a follower is served by another member when its owner dies before the upload (${name})`, { skip }, async t => {
    const { cluster, followed, holdUploads } = await setup(t)
    const [a, b] = await Promise.all([cluster.start(), cluster.start()])

    // An object owned by the member which will die
    let counter = null
    let created = 0

    for (let i = 0; i < 30 && counter === null; i++) {
      const result = await getJSON(b, `/counter/followed-${run}-${i}/increment`)
      created++

      if (result.member === a.memberId) {
        counter = `followed-${run}-${i}`
      }
    }

    ok(counter, 'No object was placed on the member which dies')

    // The first write of each object was confirmed by the replica: their owners publish their followers meanwhile
    strictEqual(await waitFor(async () => (await followed()) === created), true, 'The owners did not publish their followers')

    const release = await holdUploads()
    let released = false
    t.after(() => released || release())

    // The replica takes nothing: the write is confirmed all the same, by the follower
    const confirmed = await getJSON(b, `/counter/${counter}/increment`)
    deepStrictEqual({ value: confirmed.value, member: confirmed.member }, { value: 2, member: a.memberId })

    await a.kill()
    released = true
    await release()

    // Once the member is considered dead, the other one takes the object, with the write only its follower had
    const result = await waitFor(async () => {
      const { statusCode, payload } = await call(b, `/counter/${counter}/increment`)
      return statusCode === 200 ? payload : null
    }, 40000)

    ok(result, 'The object was not restored')
    deepStrictEqual({ value: result.value, member: result.member }, { value: 3, member: b.memberId })
  })

  test(`a follower which drains has the objects of a dead owner activated elsewhere before it reports drained (${name})`, { skip }, async t => {
    const { cluster, followed, holdUploads } = await setup(t)
    const [a, b, c] = await Promise.all([cluster.start(), cluster.start(), cluster.start()])
    const follower = followerOf(a, [b, c])
    const other = follower === b ? c : b

    const { counter, created } = await counterOwnedBy(a, other, `drained-${run}`)
    strictEqual(await waitFor(async () => (await followed()) === created), true, 'The owners did not publish their followers')

    // A write which only the follower has, then its owner dies
    const release = await holdUploads()
    let released = false
    t.after(() => released || release())
    strictEqual((await getJSON(other, `/counter/${counter}/increment`)).value, 2)
    await a.kill()
    released = true
    await release()

    // The follower is drained: it does not go before the last member has the write
    const result = await waitFor(async () => {
      const drained = await sendCommand(follower, 'objects', drain, {})
      return drained.status === 'drained' ? drained : null
    }, 90000)

    ok(result, 'The follower did not drain')
    strictEqual(result.followed, 0)

    await follower.close()
    const read = await getJSON(other, `/counter/${counter}/increment`)
    deepStrictEqual({ value: read.value, member: read.member }, { value: 3, member: other.memberId })
  })

  test(`a follower which drains is released by its owners which are alive (${name})`, { skip }, async t => {
    const { cluster, followed } = await setup(t)
    const [a, b, c] = await Promise.all([cluster.start(), cluster.start(), cluster.start()])
    const follower = followerOf(a, [b, c])
    const other = follower === b ? c : b

    const { counter, created } = await counterOwnedBy(a, other, `released-${run}`)
    strictEqual(await waitFor(async () => (await followed()) === created), true, 'The owners did not publish their followers')
    strictEqual((await getJSON(other, `/counter/${counter}/increment`)).value, 2)

    const result = await waitFor(async () => {
      const drained = await sendCommand(follower, 'objects', drain, {})
      return drained.status === 'drained' ? drained : null
    }, 90000)

    ok(result, 'The follower did not drain')
    strictEqual(result.followed, 0)

    // The owner keeps its object, and its writes are confirmed without the follower
    await follower.close()
    const read = await getJSON(other, `/counter/${counter}/increment`)
    deepStrictEqual({ value: read.value, member: read.member }, { value: 3, member: a.memberId })
  })

  test(`a follower which is resumed after a drain follows again (${name})`, { skip }, async t => {
    const { cluster, followed } = await setup(t)
    const [a, b, c] = await Promise.all([cluster.start(), cluster.start(), cluster.start()])
    const follower = followerOf(a, [b, c])
    const other = follower === b ? c : b

    const { counter, created } = await counterOwnedBy(a, other, `resumed-${run}`)
    strictEqual(await waitFor(async () => (await followed()) === created), true, 'The owners did not publish their followers')

    const result = await waitFor(async () => {
      const drained = await sendCommand(follower, 'objects', drain, {})
      return drained.status === 'drained' ? drained : null
    }, 90000)

    ok(result, 'The follower did not drain')
    const left = await followed()
    ok(left < created, 'The owners did not release the follower')

    // The scale-down is canceled: the member takes assignments again, and the owner which released it asks it again
    deepStrictEqual(await sendCommand(follower, 'objects', 'plt:lavoratore:resume', {}), { resumed: true })

    const again = await waitFor(async () => {
      await getJSON(other, `/counter/${counter}/increment`)
      return (await followed()) > left
    }, 60000)

    ok(again, 'The resumed member was not followed again')
  })
}
