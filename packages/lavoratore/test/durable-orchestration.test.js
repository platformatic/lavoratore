import { deepStrictEqual, match, strictEqual } from 'node:assert'
import { test } from 'node:test'
import { createCluster, sendCommand, valkeyUrl } from './cluster.js'
import { createRuntime } from './helper.js'

const skip = !valkeyUrl ? 'PLT_TESTS_VALKEY_URL is not set' : false
const promote = 'plt:lavoratore:promote'
const drain = 'plt:lavoratore:drain'
const resume = 'plt:lavoratore:resume'

test('an application with nothing to place across members answers the commands of ICC as unsupported', async t => {
  // Without Durable Objects, and with Durable Objects kept on one Watt instance
  for (const [fixture, application] of [['kv', 'worker'], ['durable', 'objects']]) {
    const { runtime } = await createRuntime(t, fixture)

    deepStrictEqual(await runtime.sendCommandToApplication(application, promote, { generation: 1 }), { promoted: false, status: 'unsupported' }, fixture)
    deepStrictEqual(await runtime.sendCommandToApplication(application, drain, { wait: false }), { status: 'unsupported' }, fixture)
    deepStrictEqual(await runtime.sendCommandToApplication(application, resume), { resumed: false, status: 'unsupported' }, fixture)
  }
})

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
