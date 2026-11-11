import { deepStrictEqual, notStrictEqual, ok, strictEqual } from 'node:assert'
import { once } from 'node:events'
import { createServer, connect } from 'node:net'
import { test } from 'node:test'
import { setTimeout as sleep } from 'node:timers/promises'
import { call, createCluster, getJSON, valkeyUrl, waitFor } from './cluster.js'
import { connectWebSocket, joinChat } from './helper.js'

// Members listen on the same port from all their threads, which requires SO_REUSEPORT
const skip = !valkeyUrl ? 'PLT_TESTS_VALKEY_URL is not set' : process.platform !== 'linux' ? 'Linux only' : false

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
    // With the credentials of the Valkey server, if any
    url: `redis://${target.username || target.password ? `${target.username}:${target.password}@` : ''}127.0.0.1:${server.address().port}`,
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

test('alarms set while Valkey is unreachable are indexed once it is reachable again', { skip }, async t => {
  const cluster = await createCluster(t)
  const proxy = await createProxy(t)
  const a = await cluster.start({ redis: proxy.url })

  // The object is active before the outage
  deepStrictEqual((await getJSON(a, '/alarm/outage/status')).runs, [])

  proxy.cut()
  const scheduling = call(a, '/alarm/outage/schedule?delay=100')
  await sleep(1000)
  proxy.heal()

  // The call is acknowledged once the alarm is indexed, so the alarm runs
  const { statusCode, payload } = await scheduling
  strictEqual(statusCode, 200, JSON.stringify(payload))

  const status = await waitFor(async () => {
    const status = await getJSON(a, '/alarm/outage/status')
    return status.runs.length === 1 ? status : null
  }, 10000)

  ok(status, 'The alarm did not run')
  ok(a.logs.some(({ line }) => line.includes('Cannot update the alarm index of a Durable Object, retrying')), 'The update was not retried')
})

test('Durable Object WebSockets are forwarded between members', { skip }, async t => {
  const cluster = await createCluster(t)
  const [a, b, c] = await Promise.all([cluster.start(), cluster.start(), cluster.start()])

  // Find two objects owned by b
  const names = []

  for (let i = 0; i < 40 && names.length < 2; i++) {
    if ((await getJSON(a, `/counter/socket-${i}/increment`)).member === b.memberId) {
      names.push(`socket-${i}`)
    }
  }

  ok(names.length === 2, 'The objects were not spread across the members')
  const [dropped, lost] = names

  // A socket received by c is served by the object on b
  const viaC = await connectWebSocket(t, `${c.url}/socket/${dropped}`)
  deepStrictEqual(await viaC.json('hello'), { data: 'hello', member: b.memberId, activation: (await getJSON(a, `/counter/${dropped}/read`)).activation })

  // When the member which received the socket dies, the object sees an abnormal close
  await c.kill()

  const closes = await waitFor(async () => {
    const { closes } = await getJSON(a, `/counter/${dropped}/closes`)
    return closes.length > 0 ? closes : null
  })

  deepStrictEqual(closes, [{ code: 1006, wasClean: false }])

  // When the member owning the object dies, the client sees an abnormal close
  const viaA = await connectWebSocket(t, `${a.url}/socket/${lost}`)
  strictEqual((await viaA.json('x')).member, b.memberId)

  await b.kill()
  strictEqual((await viaA.closed).code, 1006)
})

test('The chat room example of Cloudflare runs unchanged across members', { skip }, async t => {
  const cluster = await createCluster(t, 'chat-cluster')
  const members = await Promise.all([cluster.start(), cluster.start(), cluster.start()])

  // Users connected to different members join the same room, owned by one of them
  const [alice, bob, carol] = await Promise.all(['alice', 'bob', 'carol'].map((name, i) => joinChat(t, members[i].url, 'lobby', name)))
  const clients = { alice, bob, carol }

  // Joins happen in parallel, so each user is told about the users who joined after it
  const joined = {}

  for (const [name, client] of Object.entries(clients)) {
    joined[name] = new Set(client.backlog.map(message => message.joined))
  }

  for (const [name, client] of Object.entries(clients)) {
    for (const other of Object.keys(clients)) {
      while (!joined[name].has(other)) {
        joined[name].add((await client.receive()).joined)
      }
    }
  }

  // Everybody sees the messages of everybody
  for (const [name, client] of Object.entries(clients)) {
    client.say(`hello from ${name}`)

    for (const receiver of Object.values(clients)) {
      deepStrictEqual(
        (({ name, message }) => ({ name, message }))(await receiver.receive()),
        { name, message: `hello from ${name}` }
      )
    }
  }

  // A user leaving is reported to the others, on the other members
  bob.ws.close(1000)
  await bob.closed
  deepStrictEqual(await alice.receive(), { quit: 'bob' })
  deepStrictEqual(await carol.receive(), { quit: 'bob' })
})
