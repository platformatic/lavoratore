import { deepStrictEqual, ok, strictEqual } from 'node:assert'
import { test } from 'node:test'
import { request } from 'undici'
import { createCluster, getJSON, valkeyUrl, waitFor } from './cluster.js'

// Members listen on the same port from all their threads, which requires SO_REUSEPORT
const skip = !valkeyUrl ? 'PLT_TESTS_VALKEY_URL is not set' : process.platform !== 'linux' ? 'Linux only' : false

async function post (member, path, payload) {
  const { statusCode, body } = await request(member.url + path, {
    method: 'POST',
    body: JSON.stringify(payload),
    signal: AbortSignal.timeout(30000)
  })
  const result = await body.json()
  strictEqual(statusCode, 200, JSON.stringify(result))
  return result
}

function waitForDeliveries (member, queue, count) {
  return waitFor(async () => {
    const deliveries = await getJSON(member, `/consumer/received?queue=${queue}`)
    return deliveries.length >= count ? deliveries : null
  }, 60000)
}

test('Queues are stored by one member and receive messages from all of them', { skip }, async t => {
  const cluster = await createCluster(t, 'queues-cluster')
  const members = await Promise.all([cluster.start(), cluster.start()])

  await Promise.all(
    Array.from({ length: 10 }, (_, i) => post(members[i % 2], '/send/JOBS', { body: { key: `message-${i}` } }))
  )

  const deliveries = await waitForDeliveries(members[1], 'jobs', 10)
  ok(deliveries, 'The messages were not delivered')

  deepStrictEqual(deliveries.map(delivery => delivery.body.key).sort(), Array.from({ length: 10 }, (_, i) => `message-${i}`).sort())

  // The handler runs on the member and the thread owning the queue
  strictEqual(new Set(deliveries.map(delivery => delivery.member)).size, 1)
  strictEqual(new Set(deliveries.map(delivery => delivery.thread)).size, 1)

  // Retries and dead letter queues work across members too
  await post(members[0], '/send/JOBS', { body: { key: 'failing', action: 'fail' } })
  const dead = await waitForDeliveries(members[0], 'jobs-dlq', 1)
  ok(dead, 'The message was not moved to the dead letter queue')
  strictEqual(dead[0].body.key, 'failing')
})

test('Queues keep their messages while their member restarts', { skip }, async t => {
  const cluster = await createCluster(t, 'queues-cluster')
  const [a, b] = await Promise.all([cluster.start(), cluster.start()])

  // Find the member storing the queue
  await post(a, '/send/JOBS', { body: { key: 'probe' } })
  const [probe] = await waitForDeliveries(a, 'jobs', 1)
  const [owner, other] = probe.member === a.memberId ? [a, b] : [b, a]

  // Delayed messages sent through the other member are stored by the owner, which is killed before delivering them
  await post(other, '/batch/JOBS', { messages: Array.from({ length: 3 }, (_, i) => ({ body: { key: `delayed-${i}` } })), options: { delaySeconds: 5 } })
  await owner.kill()

  // The member comes back with the same identity and volume, and delivers them
  const restarted = await cluster.start({ memberId: owner.memberId, port: owner.port, storage: owner.storage })
  const deliveries = await waitForDeliveries(restarted, 'jobs', 4)
  ok(deliveries, 'The messages were not delivered after the restart')

  const delayed = deliveries.filter(delivery => delivery.body.key.startsWith('delayed-'))
  deepStrictEqual(delayed.map(delivery => delivery.body.key).sort(), ['delayed-0', 'delayed-1', 'delayed-2'])
  ok(delayed.every(delivery => delivery.member === owner.memberId))
})
