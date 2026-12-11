import { deepStrictEqual, notStrictEqual, ok, strictEqual } from 'node:assert'
import { mkdtemp, readdir, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { test } from 'node:test'
import { setTimeout as sleep } from 'node:timers/promises'
import { request } from 'undici'
import { connectWebSocket, createRuntime } from './helper.js'

async function createChatRuntime (t) {
  const storage = await mkdtemp(join(tmpdir(), 'lavoratore-hibernation-'))
  process.env.PLT_TESTS_DO_STORAGE = storage

  const result = await createRuntime(t, 'websocket-hibernation')
  t.after(() => rm(storage, { recursive: true, force: true, maxRetries: 10 }))
  return result
}

async function getJSON (url, path) {
  const { statusCode, body } = await request(url + path)
  const payload = await body.json()
  strictEqual(statusCode, 200, JSON.stringify(payload))
  return payload
}

async function hibernated (runtime) {
  const { metrics } = await runtime.getMetrics('text')
  const match = metrics.match(/lavoratore_do_hibernated_instances\{[^}]*namespace="ChatRoom"[^}]*\} (\d+)/g) ?? []
  return match.reduce((sum, line) => sum + Number(line.split(' ').at(-1)), 0)
}

async function waitFor (fn, timeout = 10000) {
  const deadline = Date.now() + timeout

  while (true) {
    const result = await fn()

    if (result || Date.now() > deadline) {
      return result
    }

    await sleep(50)
  }
}

test('A hibernating chat room broadcasts, hibernates and wakes up with its sockets', async t => {
  const { runtime, url } = await createChatRuntime(t)

  const alice = await connectWebSocket(t, `${url}/rooms/lobby?name=alice`)
  const bob = await connectWebSocket(t, `${url}/rooms/lobby?name=bob`)

  const first = await alice.json('whoami')
  deepStrictEqual({ ...first, activation: undefined }, { name: 'alice', tags: ['user:alice'], activation: undefined, users: 2, autoResponseAt: null })

  // Messages are broadcast to every socket returned by getWebSockets()
  alice.ws.send('hello')
  deepStrictEqual(JSON.parse(await alice.next()), { from: 'alice', text: 'hello' })
  deepStrictEqual(JSON.parse(await bob.next()), { from: 'alice', text: 'hello' })

  // The object is evicted when idle, while the sockets stay open
  ok(await waitFor(async () => (await hibernated(runtime)) === 1), 'The object did not hibernate')

  // Automatic responses do not wake the object
  alice.ws.send('ping')
  strictEqual(await alice.next(), 'pong')
  await sleep(100)
  strictEqual(await hibernated(runtime), 1)

  // The next message activates it again: the constructor runs again, and the sockets keep their tags and attachments
  const woken = await bob.json('whoami')
  notStrictEqual(woken.activation, first.activation)
  deepStrictEqual({ ...woken, activation: undefined }, { name: 'bob', tags: ['user:bob'], activation: undefined, users: 2, autoResponseAt: null })
  strictEqual(await hibernated(runtime), 0)

  const after = await alice.json('whoami')
  ok(after.autoResponseAt > 0, 'The timestamp of the automatic response is not set')

  bob.ws.send('still here')
  deepStrictEqual(JSON.parse(await alice.next()), { from: 'bob', text: 'still here' })
  deepStrictEqual(JSON.parse(await bob.next()), { from: 'bob', text: 'still here' })

  // webSocketClose is delivered when a client closes, waking the object if needed
  ok(await waitFor(async () => (await hibernated(runtime)) === 1), 'The object did not hibernate again')
  bob.ws.close(4000, 'bye')
  deepStrictEqual(await bob.closed, { code: 4000, reason: 'bye', wasClean: true })

  const status = await waitFor(async () => {
    const status = await getJSON(url, '/rooms/lobby/status')
    return status.closes.length === 1 ? status : null
  })

  deepStrictEqual(status.closes, [{ name: 'bob', code: 4000, reason: 'bye', wasClean: true }])
  strictEqual(status.users, 1)
  ok(status.activations >= 3, `The object was activated ${status.activations} times`)

  // When the last socket closes, the object is evicted and its lease released
  alice.ws.close(1000)
  await alice.closed
  ok(await waitFor(async () => (await hibernated(runtime)) === 0))
})

test('The Hibernation API enforces the limits of Cloudflare', async t => {
  const { url } = await createChatRuntime(t)

  const errors = await getJSON(url, '/rooms/limits/limits')

  // The size of the serialization depends on V8
  ok(/^RangeError: The serialized attachment is \d+ bytes, larger than the limit of 16384 bytes\.$/.test(errors.attachment), errors.attachment)

  deepStrictEqual({ ...errors, attachment: undefined }, {
    tags: 'RangeError: A WebSocket can have at most 10 tags.',
    tagLength: 'RangeError: The tags of a WebSocket must be at most 256 characters.',
    accepted: 'TypeError: The WebSocket has already been accepted.',
    attachment: undefined,
    getTags: 'TypeError: getTags() can only be called on a WebSocket accepted with ctx.acceptWebSocket().',
    timeout: 'RangeError: The hibernatable WebSocket event timeout must be an integer between 0 and 604800000 milliseconds.',
    autoResponse: 'TypeError: setWebSocketAutoResponse() expects a WebSocketRequestResponsePair.'
  })
})

test('Hibernated sockets are closed with 1012 when the object changes owner', async t => {
  const { runtime, url } = await createChatRuntime(t)

  const alice = await connectWebSocket(t, `${url}/rooms/restart?name=alice`)
  const { activation } = await alice.json('whoami')
  ok(await waitFor(async () => (await hibernated(runtime)) === 1), 'The object did not hibernate')

  // The host keeps renewing the lease of the hibernated object (leaseTtl is 2000 milliseconds)
  await sleep(4500)
  const woken = await alice.json('whoami')
  notStrictEqual(woken.activation, activation)
  strictEqual(woken.users, 1)
  ok(await waitFor(async () => (await hibernated(runtime)) === 1), 'The object did not hibernate again')

  await runtime.restartApplication('chat')
  deepStrictEqual(await alice.closed, { code: 1012, reason: 'Durable Object reset', wasClean: true })

  // The lease was released, so the object can be activated again
  const again = await connectWebSocket(t, `${url}/rooms/restart?name=bob`)
  strictEqual((await again.json('whoami')).users, 1)
})

test('The list of the objects counts the hibernatable WebSockets of an object, active or hibernated', async t => {
  const { runtime, url } = await createChatRuntime(t)

  const alice = await connectWebSocket(t, `${url}/rooms/lobby?name=alice`)
  await connectWebSocket(t, `${url}/rooms/lobby?name=bob`)
  await alice.json('whoami')

  const list = () => runtime.sendCommandToApplication('chat', 'plt:lavoratore:objects')
  const describe = ({ objects }) => objects.map(object => [object.className, object.name, object.state, object.webSockets])

  // Listed again and again, a call keeps the object active long enough to be seen so
  const active = await waitFor(async () => {
    await alice.json('whoami')
    const listed = await list()
    return listed.objects[0]?.state === 'active' ? listed : null
  })
  deepStrictEqual(describe(active), [['ChatRoom', 'lobby', 'active', 2]])

  ok(await waitFor(async () => (await hibernated(runtime)) === 1))
  deepStrictEqual(describe(await list()), [['ChatRoom', 'lobby', 'hibernated', 2]])

  // Without the coordinator placement the classes have the objects of the instance, and no total: those which left
  // memory are counted nowhere
  const { status, complete, classes } = await runtime.sendCommandToApplication('chat', 'plt:lavoratore:classes')
  deepStrictEqual([status, complete], ['ok', false])
  deepStrictEqual(classes.find(entry => entry.className === 'ChatRoom'), { className: 'ChatRoom', internal: false, total: null, inMemory: 1 })
})

test('A registry which lost the lease of a hibernated object gives its token to a new lease: the next event runs under a higher fence', async t => {
  const { runtime, url } = await createChatRuntime(t)
  const storage = process.env.PLT_TESTS_DO_STORAGE

  const alice = await connectWebSocket(t, `${url}/rooms/lobby?name=alice`)
  const first = await alice.json('whoami')
  ok(await waitFor(async () => (await hibernated(runtime)) === 1), 'The object did not hibernate')

  // Closed before the test ends: the folder is removed by a hook which was added before, and Windows does not remove
  // a database which is open
  const registry = new DatabaseSync(join(storage, 'registry.db'))

  try {
    registry.exec('PRAGMA busy_timeout = 10000')

    // The lease the host keeps for the object, and the fence its database has: the token of that lease
    const lease = registry.prepare('SELECT object_key, owner, token FROM leases WHERE owner IS NOT NULL').get()
    const [file] = (await readdir(storage, { recursive: true })).filter(entry => entry.endsWith('.sqlite'))
    const fence = () => {
      const db = new DatabaseSync(join(storage, file), { readOnly: true })

      try {
        return db.prepare("SELECT value FROM _plt_meta WHERE key = 'fence'").get().value
      } finally {
        db.close()
      }
    }

    strictEqual(fence(), lease.token)

    // The registry as it was before it gave that token: nobody holds the lease, and the next token is the same one
    registry.prepare('UPDATE leases SET owner = NULL, expires_at = 0, token = token - 1, lease_id = NULL, released_by = NULL WHERE object_key = ?').run(lease.object_key)

    // The next event wakes the object: the lease it gets has the token it kept and is another lease, so the token is
    // raised before the object runs
    const woken = await alice.json('whoami')
    notStrictEqual(woken.activation, first.activation)
    strictEqual(woken.name, 'alice')

    const after = registry.prepare('SELECT owner, token FROM leases WHERE object_key = ?').get(lease.object_key)
    deepStrictEqual({ ...after }, { owner: lease.owner, token: lease.token + 1 })
    strictEqual(fence(), lease.token + 1)
  } finally {
    registry.close()
  }
})
