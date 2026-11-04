import { deepStrictEqual, ok, strictEqual } from 'node:assert'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { test } from 'node:test'
import { request } from 'undici'
import { connectWebSocket, createRuntime, joinChat } from './helper.js'

// The chat room of cloudflare/workers-chat-demo, without hibernation, runs unchanged
test('The chat room example of Cloudflare runs unchanged', async t => {
  const storage = await mkdtemp(join(tmpdir(), 'lavoratore-chat-'))
  process.env.PLT_TESTS_DO_STORAGE = storage

  const { url } = await createRuntime(t, 'chat')
  t.after(() => rm(storage, { recursive: true, force: true, maxRetries: 10 }))

  // Joins are broadcast to everybody, including the user joining
  const alice = await joinChat(t, url, 'lobby', 'alice')
  deepStrictEqual(alice.backlog, [{ joined: 'alice' }])

  // The roster of a new user lists the users already in the room, who are told about the new one
  const bob = await joinChat(t, url, 'lobby', 'bob')
  deepStrictEqual(bob.backlog, [{ joined: 'alice' }, { joined: 'bob' }])
  deepStrictEqual(await alice.receive(), { joined: 'bob' })

  // Messages are broadcast to everybody, including the sender
  alice.say('hello')

  for (const client of [alice, bob]) {
    const { name, message, timestamp } = await client.receive()
    deepStrictEqual({ name, message }, { name: 'alice', message: 'hello' })
    ok(timestamp > 0)
  }

  // The history is stored, and sent to users who join later
  const carol = await joinChat(t, url, 'lobby', 'carol')
  deepStrictEqual(
    carol.backlog.map(({ joined, name, message }) => ({ joined, name, message })),
    [
      { joined: 'alice', name: undefined, message: undefined },
      { joined: 'bob', name: undefined, message: undefined },
      { joined: undefined, name: 'alice', message: 'hello' },
      { joined: 'carol', name: undefined, message: undefined }
    ]
  )

  deepStrictEqual(await alice.receive(), { joined: 'carol' })
  deepStrictEqual(await bob.receive(), { joined: 'carol' })

  // A user leaving is reported to the others
  bob.ws.close(1000)
  await bob.closed
  deepStrictEqual(await alice.receive(), { quit: 'bob' })
  deepStrictEqual(await carol.receive(), { quit: 'bob' })

  carol.say('bye')
  strictEqual((await alice.receive()).message, 'bye')
  strictEqual((await carol.receive()).message, 'bye')

  // Rooms are separate
  const other = await joinChat(t, url, 'other', 'dave')
  deepStrictEqual(other.backlog, [{ joined: 'dave' }])

  // Private rooms use unique IDs
  const { statusCode, body } = await request(`${url}/api/room`, { method: 'POST' })
  strictEqual(statusCode, 200)
  const id = await body.text()
  ok(/^[0-9a-f]{64}$/.test(id))
  deepStrictEqual((await joinChat(t, url, id, 'erin')).backlog, [{ joined: 'erin' }])

  // Names longer than 32 characters are rejected
  const long = await connectWebSocket(t, `${url}/api/room/lobby/websocket`)
  long.ws.send(JSON.stringify({ name: 'x'.repeat(33) }))
  deepStrictEqual(JSON.parse(await long.next()), { error: 'Name too long.' })
  deepStrictEqual(await long.closed, { code: 1009, reason: 'Name too long.', wasClean: true })
})
