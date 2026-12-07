import { rejects, strictEqual } from 'node:assert'
import { test } from 'node:test'
import { whileReplicaChanges } from '../lib/replicator.js'

function changing () {
  const error = new Error('the generations of the replica changed during each of 5 listings; retry')
  error.code = 'ERR_REPLICA_CHANGING'
  return error
}

test('a call which fails because the replica is changing is made again, and its result returned', async () => {
  let calls = 0
  const result = await whileReplicaChanges(async () => {
    if (++calls < 3) {
      throw changing()
    }

    return 42n
  }, { delay: 1 })

  strictEqual(result, 42n)
  strictEqual(calls, 3)
})

test('a replica which goes on changing fails the call, after a few attempts', async () => {
  let calls = 0

  await rejects(whileReplicaChanges(async () => {
    calls++
    throw changing()
  }, { attempts: 3, delay: 1 }), { code: 'ERR_REPLICA_CHANGING' })

  strictEqual(calls, 3)
})

test('another error is thrown at once', async () => {
  let calls = 0

  await rejects(whileReplicaChanges(async () => {
    calls++
    throw new Error('the replica does not answer')
  }, { delay: 1 }), /does not answer/)

  strictEqual(calls, 1)
})
