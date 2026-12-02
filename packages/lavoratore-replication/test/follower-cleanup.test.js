import { deepStrictEqual, strictEqual } from 'node:assert'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { test } from 'node:test'
import { cleanupFollowed, sameOwner } from '../lib/follower-cleanup.js'
import { FollowerStore } from '../lib/follower-store.js'

const owner = { member: 'member-1', pid: 100, started: 1000, session: 'session-1' }
const objectKey = 'app/0123456789abcdef/object-1'

// A store with one entry, and the replica and the owner as the test sets them: `states` are the answers of the
// replica, one for each time it is read, the last one for the times after it
async function setup (t, { states, answer = null, entryOwner = owner } = {}) {
  const path = await mkdtemp(join(tmpdir(), 'lavoratore-cleanup-'))
  t.after(() => rm(path, { recursive: true, force: true }))

  const store = new FollowerStore({ path, inspect: async () => ({ registered: true, deleting: false, tombstone: false, deletions: [] }) })
  await store.open()
  await store.assign({ objectKey, token: 5, assignment: 'assignment-1', recordId: 'record-1', owner: entryOwner, switchNumber: 1 })

  const calls = { inspect: 0, using: [], drop: [] }
  const run = () => cleanupFollowed({
    store,
    async inspect () {
      const state = states[Math.min(calls.inspect++, states.length - 1)]

      if (state instanceof Error) {
        throw state
      }

      return { tombstone: false, deletions: [], generation: '5', assignment: null, ...state }
    },
    async using (request) {
      calls.using.push(request)

      if (answer instanceof Error) {
        throw answer
      }

      return typeof answer === 'function' ? answer() : answer
    },
    async drop (request) {
      calls.drop.push(request)
    }
  })

  const entries = async () => (await store.entries()).map(entry => entry.assignment)
  return { store, run, calls, entries }
}

const kept = orphan => [{ objectKey, assignment: 'assignment-1', orphan }]

test('an owner is the same process and the same replication worker', () => {
  strictEqual(sameOwner(owner, { ...owner, started: 1500 }), true)
  strictEqual(sameOwner(owner, { ...owner, pid: 101 }), false)
  strictEqual(sameOwner(owner, { ...owner, started: 9000 }), false)
  strictEqual(sameOwner(owner, { ...owner, session: 'session-2' }), false)
  // An assignment or an answer without the session of its worker
  strictEqual(sameOwner({ pid: 100, started: 1000 }, { pid: 100, started: 1000 }), false)
  strictEqual(sameOwner(owner, { pid: 100, started: 1000 }), false)
  strictEqual(sameOwner(owner, null), false)
})

test('an entry its owner does not use and its record does not name is deleted', async t => {
  const { run, calls, entries } = await setup(t, { states: [{}], answer: { inUse: false, owner } })

  deepStrictEqual(await run(), [])
  deepStrictEqual(await entries(), [])
  deepStrictEqual(calls.using, [{ member: 'member-1', objectKey, assignment: 'assignment-1' }])
  // The record is read again after the owner answered
  strictEqual(calls.inspect, 2)
})

test('an entry published between the read of its record and the answer of its owner is kept', async t => {
  // The record names nothing, then the owner publishes the assignment and closes its database: it does not use it
  const { run, entries } = await setup(t, { states: [{}, { assignment: 'assignment-1' }], answer: { inUse: false, owner } })

  deepStrictEqual(await run(), kept(true))
  deepStrictEqual(await entries(), ['assignment-1'])
})

test('an entry is kept when its record cannot be read again', async t => {
  const { run, entries } = await setup(t, { states: [{}, new Error('the replica does not answer')], answer: { inUse: false, owner } })

  deepStrictEqual(await run(), kept(true))
  deepStrictEqual(await entries(), ['assignment-1'])
})

test('an entry is kept when another worker or another process answers for its owner, or nobody does', async t => {
  for (const answer of [
    { inUse: false, owner: { ...owner, session: 'session-2' } },
    { inUse: false, owner: { ...owner, pid: 101 } },
    new Error('the member is gone')
  ]) {
    const { run, entries, calls } = await setup(t, { states: [{}], answer })

    deepStrictEqual(await run(), kept(true))
    deepStrictEqual(await entries(), ['assignment-1'])
    strictEqual(calls.inspect, 1)
  }
})

test('an entry in use is kept, and its live owner releases it when the store drains', async t => {
  for (const states of [[{}], [{ assignment: 'assignment-1' }]]) {
    const { store, run, entries, calls } = await setup(t, { states, answer: { inUse: true, owner } })

    deepStrictEqual(await run(), kept(false))
    deepStrictEqual(calls.drop, [])

    store.draining = true
    deepStrictEqual(await run(), kept(false))
    deepStrictEqual(calls.drop, [{ member: 'member-1', objectKey, assignment: 'assignment-1' }])
    deepStrictEqual(await entries(), ['assignment-1'])
  }
})

test('an entry named by its record which its owner does not use anymore is kept for a takeover', async t => {
  // The owner closed its database with the record left as it was: it has nothing to release
  const { store, run, entries, calls } = await setup(t, { states: [{ assignment: 'assignment-1' }], answer: { inUse: false, owner } })

  deepStrictEqual(await run(), kept(true))

  store.draining = true
  deepStrictEqual(await run(), kept(true))
  deepStrictEqual(calls.drop, [])
  deepStrictEqual(await entries(), ['assignment-1'])
})

test('an entry is deleted after a takeover or a deletion, and kept when the replica cannot be read', async t => {
  for (const state of [{ generation: '6' }, { tombstone: true }, { deletions: ['v2'] }]) {
    const { run, entries, calls } = await setup(t, { states: [state] })

    deepStrictEqual(await run(), [])
    deepStrictEqual(await entries(), [])
    deepStrictEqual(calls.using, [])
  }

  // A later generation whose record names the assignment: the takeover is not done
  const named = await setup(t, { states: [{ generation: '6', assignment: 'assignment-1' }], answer: new Error('the member is gone') })
  deepStrictEqual(await named.run(), kept(true))

  const unread = await setup(t, { states: [new Error('the replica does not answer')] })
  deepStrictEqual(await unread.run(), kept(false))
  deepStrictEqual(await unread.entries(), ['assignment-1'])
})
