import { deepStrictEqual, match, ok, strictEqual } from 'node:assert'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { test } from 'node:test'
import { createCluster, getJSON, sendCommand, valkeyUrl, waitFor } from './cluster.js'
import { createRuntime } from './helper.js'

const skip = !valkeyUrl ? 'PLT_TESTS_VALKEY_URL is not set' : process.platform !== 'linux' ? 'Linux only' : false
const promote = 'plt:lavoratore:promote'
const drain = 'plt:lavoratore:drain'
const resume = 'plt:lavoratore:resume'
const objects = 'plt:lavoratore:objects'

// Without Durable Objects, and with Durable Objects kept on one Watt instance. One runtime per test: on Windows two
// runtimes of the same process cannot run at once, since they share the pipe of the management API
for (const [fixture, application, description] of [['kv', 'worker', 'without Durable Objects'], ['durable', 'objects', 'with Durable Objects kept on one Watt instance']]) {
  test(`an application ${description} answers the commands of ICC as unsupported`, async t => {
    const { runtime } = await createRuntime(t, fixture)

    deepStrictEqual(await runtime.sendCommandToApplication(application, promote, { generation: 1 }), { promoted: false, status: 'unsupported' })
    deepStrictEqual(await runtime.sendCommandToApplication(application, drain, { wait: false }), { status: 'unsupported' })
    deepStrictEqual(await runtime.sendCommandToApplication(application, resume), { resumed: false, status: 'unsupported' })
  })
}

test('the commands of ICC reach a member through the ITC of its runtime', { skip }, async t => {
  const cluster = await createCluster(t)
  const member = await cluster.start({ promoted: false })
  await cluster.start()

  // Every worker of the application answers, whichever the runtime picks
  for (let i = 0; i < 4; i++) {
    const promotion = await sendCommand(member, 'objects', promote)
    strictEqual(promotion.promoted, true)
    strictEqual(promotion.status, 'promoted')
  }

  // The drain ran in the member: this fixture has no replica, which a drain needs
  const drained = await sendCommand(member, 'objects', drain, { wait: false })
  strictEqual(drained.status, 'unsupported')
  match(drained.error, /storage\.replica/)
  strictEqual((await sendCommand(member, 'objects', resume)).resumed, true)

  // The application of the same Watt instance which places nothing
  deepStrictEqual(await sendCommand(member, 'front', promote, { generation: 1 }), { promoted: false, status: 'unsupported' })
})

test('a member whose deployment context says that its version is staged receives no objects until it is promoted', { skip }, async t => {
  const cluster = await createCluster(t)
  const live = await cluster.start()
  const staged = await cluster.start({ context: { version: { staged: true, generation: 2 } } })
  const run = Date.now()
  const owners = async (prefix, through) => {
    const members = new Set()

    for (let i = 0; i < 12; i++) {
      members.add((await getJSON(through, `/counter/${prefix}-${run}-${i}/increment`)).member)
    }

    return members
  }

  // Through either member: the staged one forwards the calls to the owners
  deepStrictEqual(await owners('before', live), new Set([live.memberId]))
  deepStrictEqual(await owners('forwarded', staged), new Set([live.memberId]))

  const promotion = await sendCommand(staged, 'objects', promote)
  deepStrictEqual([promotion.promoted, promotion.status], [true, 'promoted'])

  // The members read the records of the others at most once per second
  let round = 0
  ok(await waitFor(async () => (await owners(`after-${round++}`, live)).has(staged.memberId), 10000), 'The promoted member received no object')
})

test('an application without Durable Objects has no objects to list', async t => {
  const { runtime } = await createRuntime(t, 'kv')

  deepStrictEqual(await runtime.sendCommandToApplication('worker', objects), { status: 'unsupported' })
})

test('the objects of a Watt instance are listed with their class, name and state', async t => {
  const storage = await mkdtemp(join(tmpdir(), 'lavoratore-do-'))
  process.env.PLT_TESTS_DO_STORAGE = storage

  const { runtime, url } = await createRuntime(t, 'durable')
  t.after(() => rm(storage, { recursive: true, force: true, maxRetries: 10 }))

  deepStrictEqual((await runtime.sendCommandToApplication('objects', objects)).objects, [])

  for (const name of ['a', 'b']) {
    strictEqual((await fetch(`${url}/objects/counter/${name}/increment`)).status, 200)
  }

  const listed = await runtime.sendCommandToApplication('objects', objects)
  strictEqual(listed.status, 'ok')
  strictEqual(listed.total, 2)
  strictEqual(listed.truncated, false)
  deepStrictEqual(listed.objects.map(object => [object.className, object.name, object.state]).sort(), [['Counter', 'a', 'active'], ['Counter', 'b', 'active']])

  for (const object of listed.objects) {
    match(object.id, /^[0-9a-f]{64}$/)
    strictEqual(object.internal, false)
    strictEqual(object.storageBytes > 0, true)
  }

  const limited = await runtime.sendCommandToApplication('objects', objects, { limit: 1 })
  strictEqual(limited.objects.length, 1)
  strictEqual(limited.total, 2)
  strictEqual(limited.truncated, true)

  // Another application of the Watt instance asks the same through the messaging
  const messaged = await (await fetch(`${url}/list-objects`)).json()
  strictEqual(messaged.status, 'ok')
  deepStrictEqual(messaged.objects.map(object => object.name).sort(), ['a', 'b'])
})
