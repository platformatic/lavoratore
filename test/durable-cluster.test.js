import { deepStrictEqual, notStrictEqual, ok, strictEqual } from 'node:assert'
import { fork } from 'node:child_process'
import { randomUUID } from 'node:crypto'
import { once } from 'node:events'
import { mkdtemp, rm, writeFile } from 'node:fs/promises'
import { createServer, connect } from 'node:net'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { test } from 'node:test'
import { setTimeout as sleep } from 'node:timers/promises'
import { request } from 'undici'
import { fixturesDir, linkPackage } from './helper.js'

const valkeyUrl = process.env.PLT_TESTS_VALKEY_URL

// Members listen on the same port from all their threads, which requires SO_REUSEPORT
const skip = !valkeyUrl ? 'PLT_TESTS_VALKEY_URL is not set' : process.platform !== 'linux' ? 'Linux only' : false

async function getFreePort () {
  const server = createServer().listen(0, '127.0.0.1')
  await once(server, 'listening')
  const { port } = server.address()
  server.close()
  return port
}

async function call (member, path) {
  const { statusCode, body } = await request(member.url + path, { signal: AbortSignal.timeout(30000) })
  return { statusCode, payload: await body.json() }
}

async function getJSON (member, path) {
  const { statusCode, payload } = await call(member, path)
  strictEqual(statusCode, 200, JSON.stringify(payload))
  return payload
}

async function waitFor (fn, timeout = 20000) {
  const deadline = Date.now() + timeout

  while (true) {
    const result = await fn()

    if (result || Date.now() > deadline) {
      return result
    }

    await sleep(100)
  }
}

// A TCP proxy between a member and Valkey, which can simulate a network partition
async function createProxy (t) {
  const target = new URL(valkeyUrl)
  const sockets = new Set()
  let blocked = false

  const server = createServer(client => {
    if (blocked) {
      client.destroy()
      return
    }

    const upstream = connect(Number(target.port || 6379), target.hostname)

    for (const socket of [client, upstream]) {
      sockets.add(socket)
      socket.on('close', () => sockets.delete(socket))
      socket.on('error', () => {})
    }

    client.pipe(upstream).pipe(client)
    client.on('close', () => upstream.destroy())
    upstream.on('close', () => client.destroy())
  })

  server.listen(0, '127.0.0.1')
  await once(server, 'listening')

  t.after(() => {
    for (const socket of sockets) {
      socket.destroy()
    }

    server.close()
  })

  return {
    url: `redis://127.0.0.1:${server.address().port}`,
    cut () {
      blocked = true

      for (const socket of sockets) {
        socket.destroy()
      }
    },
    heal () {
      blocked = false
    }
  }
}

async function createCluster (t) {
  await linkPackage()

  const keyPrefix = `lavoratore-test-${randomUUID()}`
  const members = new Set()
  const folders = []

  t.after(async () => {
    if (process.env.PLT_TESTS_LOGS) {
      for (const member of members) {
        await writeFile(join(process.env.PLT_TESTS_LOGS, `${member.memberId}.log`), member.logs.map(({ line }) => line).join('\n'))
      }
    }

    await Promise.all(Array.from(members, member => member.close()))
    await Promise.all(folders.map(folder => rm(folder, { recursive: true, force: true, maxRetries: 10 })))
  })

  // Restarting a member with the same options keeps its identity, address and storage
  async function start ({ memberId = randomUUID(), port, storage, redis = valkeyUrl } = {}) {
    port ??= await getFreePort()

    if (!storage) {
      storage = await mkdtemp(join(tmpdir(), 'lavoratore-cluster-'))
      folders.push(storage)
    }

    const child = fork(join(fixturesDir, 'durable-cluster/start.js'), {
      env: {
        ...process.env,
        PLT_TESTS_VALKEY_URL: redis,
        PLT_TESTS_KEY_PREFIX: keyPrefix,
        PLT_TESTS_MEMBER_ID: memberId,
        PLT_TESTS_DO_PORT: String(port),
        PLT_TESTS_DO_STORAGE: storage
      },
      stdio: ['ignore', 'pipe', 'pipe', 'ipc']
    })

    const member = { memberId, port, storage, redis, child, logs: [], url: null }
    const record = data => {
      for (const line of data.toString().split('\n')) {
        if (line.trim()) {
          member.logs.push({ time: Date.now(), line })
        }
      }
    }

    child.stdout.on('data', record)
    child.stderr.on('data', record)

    const exited = once(child, 'exit')

    member.kill = async () => {
      child.kill('SIGKILL')
      await exited
      members.delete(member)
    }

    member.close = async () => {
      if (child.exitCode === null && child.signalCode === null) {
        child.send('close')
        await Promise.race([exited, sleep(10000)])
        child.kill('SIGKILL')
      }

      members.delete(member)
    }

    members.add(member)

    const [message] = await Promise.race([
      once(child, 'message'),
      exited.then(() => {
        throw new Error(`The member exited during startup:\n${member.logs.map(({ line }) => line).join('\n')}`)
      })
    ])

    member.url = message.url
    return member
  }

  return { start }
}

test('Durable Objects have a single owner across members', { skip }, async t => {
  const cluster = await createCluster(t)
  const members = await Promise.all([cluster.start(), cluster.start(), cluster.start()])
  const names = Array.from({ length: 12 }, (_, i) => `object-${i}`)

  // Racing first touches from all the members, through all their threads
  const results = await Promise.all(
    names.flatMap(name => Array.from({ length: 15 }, (_, i) => getJSON(members[i % 3], `/counter/${name}/increment`).then(result => ({ name, ...result }))))
  )

  const owners = new Set()

  for (const name of names) {
    const own = results.filter(result => result.name === name)

    deepStrictEqual(
      own.map(result => result.value).sort((a, b) => a - b),
      Array.from({ length: 15 }, (_, i) => i + 1)
    )
    strictEqual(new Set(own.map(result => result.member)).size, 1, `${name} was activated by more than one member`)
    strictEqual(new Set(own.map(result => result.activation)).size, 1, `${name} was activated more than once`)

    owners.add(own[0].member)
  }

  // Objects are spread across the members
  ok(owners.size > 1, 'All the objects were placed on the same member')

  // Alarms are delivered by any member to the member owning the object
  const { member: owner } = await getJSON(members[0], '/alarm/clustered/schedule')

  const status = await waitFor(async () => {
    const status = await getJSON(members[1], '/alarm/clustered/status')
    return status.alarm === null && status.runs.length === 1 ? status : null
  })

  ok(status, 'The alarm did not run')
  deepStrictEqual(status.runs, [{ member: owner, retryCount: 0 }])
})

test('Durable Objects wait for their member to restart with the same storage', { skip }, async t => {
  const cluster = await createCluster(t)
  const [a, b, c] = await Promise.all([cluster.start(), cluster.start(), cluster.start()])

  // Find objects owned by members other than the one receiving the requests
  const owned = {}

  for (let i = 0; i < 30 && (!owned[b.memberId] || !owned[c.memberId]); i++) {
    const result = await getJSON(a, `/counter/restart-${i}/increment`)
    owned[result.member] ??= `restart-${i}`
  }

  const name = owned[c.memberId]
  const other = owned[b.memberId]
  ok(name && other, 'The objects were not spread across the members')

  strictEqual((await getJSON(a, `/counter/${name}/increment`)).value, 2)

  // While the member is down its objects are unavailable, the others keep working
  await c.kill()

  const failure = await call(a, `/counter/${name}/increment`)
  strictEqual(failure.statusCode, 503)
  strictEqual((await getJSON(a, `/counter/${other}/increment`)).member, b.memberId)

  // The member comes back with the same identity and volume, and gets its objects back with their data
  const restarted = await cluster.start({ memberId: c.memberId, port: c.port, storage: c.storage })
  const result = await getJSON(a, `/counter/${name}/increment`)

  deepStrictEqual({ value: result.value, member: result.member }, { value: 3, member: restarted.memberId })
})

test('Durable Objects are reset rather than writing after their lease might have expired', { skip }, async t => {
  const cluster = await createCluster(t)
  const member = await cluster.start()
  const first = await getJSON(member, '/counter/stalled/increment')

  // The thread is blocked longer than the lease (leaseTtl is 5000 milliseconds): writes started after the deadline fail,
  // and writes started before it are rolled back instead of being committed
  for (const action of ['stall-before', 'stall-after']) {
    const { statusCode, payload } = await call(member, `/counter/stalled/${action}`)

    strictEqual(statusCode, 503, JSON.stringify(payload))
    strictEqual(payload.code, 'PLT_LAVORATORE_DO_OWNERSHIP_LOST')
  }

  // The object is activated again, without the writes of the failed calls
  const result = await getJSON(member, '/counter/stalled/increment')

  strictEqual(result.value, 2)
  notStrictEqual(result.activation, first.activation)
})

test('Durable Objects stop before their lease expires when Valkey is unreachable', { skip }, async t => {
  const cluster = await createCluster(t)
  const proxy = await createProxy(t)
  const [a, b] = await Promise.all([cluster.start({ redis: proxy.url }), cluster.start()])

  // Find an object owned by the member which will be partitioned
  let name

  for (let i = 0; i < 30 && !name; i++) {
    const result = await getJSON(b, `/counter/partition-${i}/increment`)

    if (result.member === a.memberId) {
      name = `partition-${i}`
    }
  }

  ok(name, 'No object was placed on the partitioned member')
  strictEqual((await getJSON(a, `/counter/${name}/increment`)).value, 2)

  const cutAt = Date.now()
  proxy.cut()

  // The instance stops before its lease could expire (leaseTtl is 5000 milliseconds)
  const eviction = await waitFor(() => a.logs.find(({ time, line }) => time >= cutAt && line.includes('Resetting a Durable Object')), 10000)
  ok(eviction, 'The instance was not evicted')
  ok(eviction.time - cutAt < 5000, `The instance was evicted after ${eviction.time - cutAt} milliseconds`)

  // The member cannot activate the object without Valkey
  strictEqual((await call(a, `/counter/${name}/increment`)).statusCode, 503)

  // Once the partition heals, the member gets its objects back with their data
  proxy.heal()

  const result = await waitFor(async () => {
    const { statusCode, payload } = await call(b, `/counter/${name}/increment`)
    return statusCode === 200 ? payload : null
  })

  ok(result, 'The object did not recover')
  deepStrictEqual({ value: result.value, member: result.member }, { value: 3, member: a.memberId })
})
