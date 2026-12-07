import { deepStrictEqual, ok, rejects, strictEqual } from 'node:assert'
import { createHash } from 'node:crypto'
import { mkdtemp, rm, symlink } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { test } from 'node:test'
import {
  FollowerStore,
  FollowerSwitch,
  kFollowerDraining,
  kFollowerModeOff,
  kFollowerNamespaceDeleted,
  kFollowerNotRegistered,
  kFollowerOutOfOrder,
  kFollowerSealed,
  kFollowerStaleToken,
  kFollowerUnknownAssignment
} from '../lib/follower-store.js'

const owner = { member: 'member-1', pid: 100, started: 1 }
const objectKey = 'app/0123456789abcdef/object-1'

// What the store asks the replica, as the tests set it
function createReplica () {
  return { registered: true, deleting: false, tombstone: false, deletions: [] }
}

async function createStore (t, { path = null, replica = createReplica(), allows, sync } = {}) {
  if (path === null) {
    path = await mkdtemp(join(tmpdir(), 'lavoratore-follower-'))
    t.after(() => rm(path, { recursive: true, force: true }))
  }

  const store = new FollowerStore({ path, inspect: async () => ({ ...replica, deletions: [...replica.deletions] }), allows, sync })
  await store.open()
  return { store, path, replica }
}

function assign (store, assignment, token = 5, extra = {}) {
  return store.assign({ objectKey, token, assignment, recordId: 'record-1', owner, switchNumber: 1, ...extra })
}

function append (store, assignment, txid, text = `file ${txid}`) {
  return store.append({ objectKey, assignment, txid, file: Buffer.from(text), switchNumber: 1 })
}

function refusedWith (code) {
  return err => err.code === code
}

async function filesOf (store, token = 9) {
  const { entries } = await store.seal({ objectKey, token })
  return entries.map(entry => ({ assignment: entry.assignment, files: entry.files.map(file => [file.txid, file.file.toString()]) }))
}

test('a store keeps its ID across restarts, and an empty directory is another store', async t => {
  const { store, path } = await createStore(t)
  const { store: reopened } = await createStore(t, { path })
  const { store: other } = await createStore(t)

  ok(store.id)
  strictEqual(reopened.id, store.id)
  ok(other.id !== store.id)
})

test('an assignment is accepted before its files, which a takeover gets with the ID of the store', async t => {
  const { store } = await createStore(t)

  deepStrictEqual(await assign(store, 'a'), { store: store.id })
  deepStrictEqual(await append(store, 'a', 41), { store: store.id })
  await append(store, 'a', 42)

  const sealed = await store.seal({ objectKey, token: 6 })
  strictEqual(sealed.store, store.id)
  strictEqual(sealed.entries.length, 1)
  strictEqual(sealed.entries[0].assignment, 'a')
  strictEqual(sealed.entries[0].recordId, 'record-1')
  deepStrictEqual(sealed.entries[0].files.map(file => [file.txid, file.file.toString()]), [['41', 'file 41'], ['42', 'file 42']])
})

test('the entries and their files survive a restart of the member', async t => {
  const { store, path } = await createStore(t)
  await assign(store, 'a')
  await append(store, 'a', 41)

  const { store: reopened } = await createStore(t, { path })
  deepStrictEqual(await filesOf(reopened), [{ assignment: 'a', files: [['41', 'file 41']] }])
})

test('a file is refused for an assignment which was not accepted', async t => {
  const { store } = await createStore(t)
  await rejects(append(store, 'a', 41), refusedWith(kFollowerUnknownAssignment))
})

test('an assignment and a file sent again are the first ones', async t => {
  const { store } = await createStore(t)
  await assign(store, 'a')
  await append(store, 'a', 41, 'first')
  await assign(store, 'a')
  await append(store, 'a', 41, 'again')

  deepStrictEqual(await filesOf(store), [{ assignment: 'a', files: [['41', 'first']] }])
})

test('a file which comes after a later one is refused', async t => {
  const { store } = await createStore(t)
  await assign(store, 'a')
  await append(store, 'a', 42)
  await rejects(append(store, 'a', 41), refusedWith(kFollowerOutOfOrder))
})

test('a trim deletes the uploaded files and keeps the entry, also when it arrives late', async t => {
  const { store } = await createStore(t)
  await assign(store, 'a')
  await append(store, 'a', 41)
  await append(store, 'a', 42)
  await append(store, 'a', 43)

  await store.trim({ objectKey, assignment: 'a', txid: 42 })
  await store.trim({ objectKey, assignment: 'a', txid: 41 })
  strictEqual((await store.entries()).length, 1)
  deepStrictEqual(await filesOf(store), [{ assignment: 'a', files: [['43', 'file 43']] }])

  // With every file uploaded the entry is still there: the record in the replica may still name it
  const { store: other } = await createStore(t)
  await assign(other, 'a')
  await append(other, 'a', 41)
  await other.trim({ objectKey, assignment: 'a', txid: 41 })
  deepStrictEqual(await filesOf(other), [{ assignment: 'a', files: [] }])
})

test('a forget which arrives late does not touch the next assignment of the same owner', async t => {
  const { store } = await createStore(t)

  // The object is hibernated and woken: the same token, another assignment
  await assign(store, 'a')
  await append(store, 'a', 41)
  await store.trim({ objectKey, assignment: 'a', txid: 41 })
  await store.forget({ objectKey, assignment: 'a' })
  await assign(store, 'b')
  await append(store, 'b', 42)

  // The forget of the first assignment is delivered again
  await store.forget({ objectKey, assignment: 'a' })

  deepStrictEqual(await filesOf(store), [{ assignment: 'b', files: [['42', 'file 42']] }])
})

test('a seal answers after an append which was running, and no file is saved after it', async t => {
  const { store } = await createStore(t)
  await assign(store, 'a')

  const appended = append(store, 'a', 41)
  const sealed = store.seal({ objectKey, token: 6 })
  await appended

  deepStrictEqual((await sealed).entries[0].files.map(file => file.txid), ['41'])
  await rejects(append(store, 'a', 42), refusedWith(kFollowerSealed))
})

test('a sealed entry stays, with its files, for the owner which comes after one which died uploading them', async t => {
  const { store, path } = await createStore(t)
  await assign(store, 'a')
  await append(store, 'a', 41)
  await store.seal({ objectKey, token: 6 })

  const { store: reopened } = await createStore(t, { path })
  deepStrictEqual(await filesOf(reopened, 7), [{ assignment: 'a', files: [['41', 'file 41']] }])
  await rejects(append(reopened, 'a', 42), refusedWith(kFollowerSealed))
})

test('a seal which names an entry seals it and those of the owners before, and leaves the others of its generation alone', async t => {
  const { store } = await createStore(t)
  await assign(store, 'old', 4)
  await append(store, 'old', 40)
  await assign(store, 'named', 5)
  await append(store, 'named', 41)
  await assign(store, 'current', 5)

  // It arrives after its owner released the object and woke it under the same generation, with another assignment
  const sealed = await store.seal({ objectKey, token: 5, assignment: 'named', record: 'record-1' })
  deepStrictEqual(sealed.entries.map(entry => [entry.assignment, entry.files.map(file => file.txid)]).sort(), [['named', ['41']], ['old', ['40']]])

  await rejects(append(store, 'old', 41), refusedWith(kFollowerSealed))
  await rejects(append(store, 'named', 42), refusedWith(kFollowerSealed))
  await append(store, 'current', 42)

  // The same assignment under another record is of another object
  deepStrictEqual((await store.seal({ objectKey, token: 9, assignment: 'current', record: 'record-2' })).entries, [])
  await append(store, 'current', 43)
  deepStrictEqual(await assign(store, 'again', 5), { store: store.id })
  await store.forget({ objectKey, assignment: 'again' })

  // An owner of a version before names nothing: every entry is sealed
  await store.seal({ objectKey, token: 5 })
  await rejects(append(store, 'current', 44), refusedWith(kFollowerSealed))
})

test('an owner with a token below the one of a seal starts no assignment', async t => {
  const { store } = await createStore(t)
  await assign(store, 'a', 5)
  await store.seal({ objectKey, token: 6 })

  await rejects(assign(store, 'b', 5), refusedWith(kFollowerStaleToken))
  deepStrictEqual(await assign(store, 'c', 6), { store: store.id })
})

test('an assignment is refused for a token which is not the generation of the replica', async t => {
  const { store, replica } = await createStore(t)
  replica.registered = false

  await rejects(assign(store, 'a'), refusedWith(kFollowerNotRegistered))
  deepStrictEqual(await store.entries(), [])
})

test('a seal of an object the store has nothing of leaves nothing behind', async t => {
  const { store } = await createStore(t)

  deepStrictEqual(await store.seal({ objectKey, token: 6 }), { store: store.id, entries: [] })
  deepStrictEqual(await store.entries(), [])

  // An owner with an earlier token is stopped by the replica, not by the store
  deepStrictEqual(await assign(store, 'a', 5), { store: store.id })
})

test('a draining member accepts no assignment and saves no file, and still answers a takeover', async t => {
  const { store } = await createStore(t)
  await assign(store, 'a')
  await append(store, 'a', 41)
  store.draining = true

  await rejects(assign(store, 'b'), refusedWith(kFollowerDraining))
  await rejects(append(store, 'a', 42), refusedWith(kFollowerDraining))
  deepStrictEqual(await filesOf(store), [{ assignment: 'a', files: [['41', 'file 41']] }])
})

test('with the mode off, neither an assignment nor a file is accepted', async t => {
  let on = true
  const { store } = await createStore(t, { allows: number => on && number === 1 })
  await assign(store, 'a')
  on = false

  await rejects(assign(store, 'b'), refusedWith(kFollowerModeOff))
  await rejects(append(store, 'a', 41), refusedWith(kFollowerModeOff))
})

test('the entries tell what they are of, who made them and what they hold', async t => {
  const { store } = await createStore(t)
  await assign(store, 'a')
  await append(store, 'a', 41, '12345')
  await store.assign({ objectKey: 'app/0123456789abcdef/object-2', token: 3, assignment: 'b', recordId: 'record-2', owner, switchNumber: 1 })

  const entries = (await store.entries()).sort((a, b) => a.assignment.localeCompare(b.assignment))
  deepStrictEqual(entries, [
    { objectKey, assignment: 'a', token: '5', recordId: 'record-1', owner, deletions: [], sealed: false, files: 1, bytes: 5 },
    { objectKey: 'app/0123456789abcdef/object-2', assignment: 'b', token: '3', recordId: 'record-2', owner, deletions: [], sealed: false, files: 0, bytes: 0 }
  ])
})

// The entries are listed beside the calls of the objects: a trim can delete a file between the listing of an entry and
// the reading of its files. A link to nothing stands for such a file: it is listed, and it is not there to read.
test('the entries do not count a file which is gone when it is read', { skip: process.platform === 'win32' }, async t => {
  const { store, path } = await createStore(t)
  await assign(store, 'a')
  await append(store, 'a', 41, '12345')

  const entry = join(path, 'objects', createHash('sha256').update(objectKey).digest('hex'), 'entries', 'a')
  await symlink(join(entry, 'missing'), join(entry, '00000000000000000042.ltx'))

  const [listed] = await store.entries()
  strictEqual(listed.files, 1)
  strictEqual(listed.bytes, 5)
})

test('an assignment is refused while the namespace is being deleted, and for a deleted one', async t => {
  const { store, replica } = await createStore(t)

  replica.deleting = true
  await rejects(assign(store, 'a'), refusedWith(kFollowerNamespaceDeleted))

  replica.deleting = false
  replica.tombstone = true
  await rejects(assign(store, 'a'), refusedWith(kFollowerNamespaceDeleted))
})

test('a class deleted and created again: the entry of the old object goes, and the new one starts from its own token', async t => {
  const { store, replica } = await createStore(t)
  await assign(store, 'a', 7)
  await append(store, 'a', 41)

  // The migration deleted the class, and an object with the same key starts again from a low token
  replica.deletions.push('v2')
  replica.record = 'record-2'
  deepStrictEqual(await assign(store, 'b', 1, { recordId: 'record-2' }), { store: store.id })
  await append(store, 'b', 1)

  // An assignment of the old object arrives now, with a token which is the one registered for the new one: it is
  // of another record, and is refused
  await rejects(assign(store, 'late', 1), refusedWith(kFollowerNotRegistered))

  // And so does the seal of a recovery of the old object, with its token: it changes nothing of the new one,
  // neither its entry nor the tokens it starts from
  deepStrictEqual(await store.seal({ objectKey, token: 8, assignment: 'a', record: 'record-1' }), { store: store.id, entries: [] })
  await append(store, 'b', 2)
  deepStrictEqual(await assign(store, 'c', 1, { recordId: 'record-2' }), { store: store.id })
  await store.forget({ objectKey, assignment: 'c' })

  const sealed = await store.seal({ objectKey, token: 2 })
  deepStrictEqual(sealed.entries.map(entry => [entry.assignment, entry.recordId, entry.files.map(file => file.txid)]), [['b', 'record-2', ['1', '2']]])

  // An entry accepted after the deletion knows it
  strictEqual(await store.deleteOlderThan({ objectKey, deletions: ['v2'] }), 0)
})

test('the cleanup deletes the entries which are older than a deletion of their namespace', async t => {
  const { store } = await createStore(t)
  await assign(store, 'a')
  await append(store, 'a', 41)

  strictEqual(await store.deleteOlderThan({ objectKey, deletions: [] }), 0)
  strictEqual(await store.deleteOlderThan({ objectKey, deletions: ['v2'] }), 1)
  deepStrictEqual(await store.entries(), [])
})

function createSwitch (state, lifetime = 1000) {
  const clock = { now: 0 }
  const reads = []

  // Each read answers when the test says, with what the catalog has then
  const read = () => new Promise(resolve => reads.push(() => resolve({ ...state })))
  const copy = new FollowerSwitch({ read, lifetime, now: () => clock.now })
  return { copy, clock, reads }
}

test('the switch allows nothing before it is read, then what the catalog says, for the number it has', async () => {
  const state = { on: true, number: 3 }
  const { copy, reads } = createSwitch(state)
  strictEqual(copy.allows(3), false)

  const refreshed = copy.refresh()
  reads.shift()()
  strictEqual(await refreshed, true)

  strictEqual(copy.allows(3), true)
  strictEqual(copy.allows(2), false)
  strictEqual(copy.number, 3)
})

test('a copy of the switch ends, and a read in time with the same number renews it from the start of that read', async () => {
  const state = { on: true, number: 3 }
  const { copy, clock, reads } = createSwitch(state)

  let refreshed = copy.refresh()
  reads.shift()()
  await refreshed

  clock.now = 900
  refreshed = copy.refresh()
  clock.now = 950
  reads.shift()()
  strictEqual(await refreshed, true)

  // Good until 1900, a lifetime after the start of the second read
  clock.now = 1900
  strictEqual(copy.allows(3), true)
  clock.now = 1901
  strictEqual(copy.allows(3), false)
})

test('an answer of the switch which comes after its time is thrown away', async () => {
  const state = { on: true, number: 3 }
  const { copy, clock, reads } = createSwitch(state)

  // The read is held, e.g. in the replica, while the mode is turned off and the time of a copy passes
  const refreshed = copy.refresh()
  clock.now = 1001
  reads.shift()()

  strictEqual(await refreshed, false)
  strictEqual(copy.allows(3), false)
})

test('a later switch replaces the copy, an earlier one does not, and the end of a copy never moves back', async () => {
  const state = { on: true, number: 3 }
  const { copy, clock, reads } = createSwitch(state)

  // Two reads: the first one answers last
  const first = copy.refresh()
  clock.now = 100
  const second = copy.refresh()
  reads[1]()
  strictEqual(await second, true)
  reads[0]()
  strictEqual(await first, true)
  clock.now = 1100
  strictEqual(copy.allows(3), true)

  // The mode is turned off: the number grows
  reads.length = 0
  state.on = false
  state.number = 4
  const off = copy.refresh()
  reads.shift()()
  strictEqual(await off, true)
  strictEqual(copy.allows(3), false)
  strictEqual(copy.allows(4), false)

  // An answer which was read before the change arrives now
  const { copy: other, reads: otherReads } = createSwitch(state)
  let refreshed = other.refresh()
  otherReads.shift()()
  await refreshed
  state.on = true
  state.number = 3
  refreshed = other.refresh()
  otherReads.shift()()
  strictEqual(await refreshed, false)
  strictEqual(other.number, 4)
})

test('an assignment is accepted only once the directories above its entry are synced, also after a sync which failed', async t => {
  // The sync of the directory which holds the objects fails once, after the directory of the object was created in it
  const synced = []
  let fail = false
  const sync = async directory => {
    if (fail && directory.endsWith('objects')) {
      fail = false
      throw new Error('the disk does not answer')
    }

    synced.push(directory)
  }

  const { store, path } = await createStore(t, { sync })
  fail = true
  await rejects(assign(store, 'assignment-1'), /the disk does not answer/)

  // The directory of the object is there now: the one which holds its name is synced all the same
  synced.length = 0
  await assign(store, 'assignment-1')
  ok(synced.includes(join(path, 'objects')), 'the directory of the objects was not synced')
  ok(synced.includes(path), 'the directory of the store was not synced')

  // And each time a directory is created under it
  synced.length = 0
  await assign(store, 'assignment-2', 6)
  ok(synced.includes(join(path, 'objects')))
})
