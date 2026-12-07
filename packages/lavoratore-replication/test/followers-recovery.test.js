import { deepStrictEqual, rejects, strictEqual } from 'node:assert'
import { randomUUID } from 'node:crypto'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { test } from 'node:test'
import { Replicator } from '../index.js'
import { kFollowersGap, kFollowersUnavailable } from '../lib/replicator.js'
import { createTarget } from '../lib/targets.js'
import { backends } from './backends.js'

// A follower as the replicator reaches it: what it answers to a seal, and what it was told to forget
function createFollowers () {
  const followers = {
    answer: null,
    sealed: [],
    forgotten: [],
    async seal (request) {
      followers.sealed.push(request)

      if (followers.answer === null) {
        throw new Error('The follower does not answer.')
      }

      return followers.answer
    },
    async forget (request) {
      followers.forgotten.push(request)
    }
  }

  return followers
}

async function setup (t, backend) {
  const folder = await mkdtemp(join(tmpdir(), 'lavoratore-followers-'))
  const url = backend.url
  const prefix = `test/${randomUUID()}`
  const target = createTarget(url)
  await target.init()
  const connections = []
  const replicators = []

  t.after(async () => {
    for (const connection of connections) {
      if (connection.isOpen) {
        connection.close()
      }
    }

    await Promise.all(replicators.map(replicator => replicator.close()))
    await target.close()
    await rm(folder, { recursive: true, force: true })
  })

  function open (name) {
    const path = join(folder, `${name}.sqlite`)
    const db = new DatabaseSync(path)
    db.exec('PRAGMA journal_mode = WAL; PRAGMA wal_autocheckpoint = 0')
    connections.push(db)
    return { path, db }
  }

  function replicatorFor (followers) {
    const replicator = new Replicator({ followers })
    replicators.push(replicator)
    return replicator
  }

  // The first owner: it confirmed three writes, the last of which is on its follower and not in the replica. Returns
  // the file of that write, as the follower holds it, and the record which names the follower.
  async function ownerWithPendingWrite () {
    const followers = createFollowers()
    const owner = replicatorFor(followers)
    const { path, db } = open('owner')
    await owner.activate({ path, url, prefix, token: 1, followers: true })

    db.exec('CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)')
    db.exec("INSERT INTO t (v) VALUES ('one')")
    await owner.sync({ path })
    db.exec("INSERT INTO t (v) VALUES ('two')")
    const { txid: before } = await owner.sync({ path })
    db.exec("INSERT INTO t (v) VALUES ('three')")
    const { txid } = await owner.sync({ path })

    // The file of the last write is taken out of the replica: it is as if its upload had not happened yet
    const client = target.createClient(prefix)
    await client.registerGeneration(1n)
    const chunks = []

    for await (const chunk of await client.openLtxFile({ level: 0, minTXID: BigInt(txid), maxTXID: BigInt(txid), offset: 0, size: 0 })) {
      chunks.push(chunk)
    }

    for await (const info of client.ltxFiles({ level: 0, seek: BigInt(txid), useMetadata: false })) {
      await client.deleteLtxFiles([info])
    }

    const record = await target.readFollowers(prefix)
    const published = await target.publishFollowers(prefix, { id: record.id, revision: record.revision, generation: 1n, assignment: 'a', followers: [{ member: 'member-2', store: 'store-2' }] })

    return { file: Buffer.concat(chunks), txid, before, record: published.record }
  }

  function values (path) {
    const db = new DatabaseSync(path, { readOnly: true })
    connections.push(db)
    return db.prepare('SELECT v FROM t ORDER BY id').all().map(row => row.v)
  }

  return { open, replicatorFor, ownerWithPendingWrite, values, target, url, prefix }
}

for (const backend of backends) {
  const { name } = backend
  const skip = backend.skip || (createTarget(backend.url).supportsFollowers ? false : 'the record of the followers is not supported by this backend yet')

  test(`the next owner serves a write which only the follower of the previous one has (${name})`, { skip }, async t => {
    const { open, replicatorFor, ownerWithPendingWrite, values, target, url, prefix } = await setup(t, backend)
    const { file, txid, record } = await ownerWithPendingWrite()

    const followers = createFollowers()
    followers.answer = { store: 'store-2', entries: [{ assignment: 'a', recordId: record.id, token: '1', files: [{ txid, file }] }] }
    const { path } = open('next')

    deepStrictEqual(await replicatorFor(followers).activate({ path, url, prefix, token: 2 }), { restored: true, paged: false, uri: null, txid })
    deepStrictEqual(values(path), ['one', 'two', 'three'])

    // The follower was sealed with the token of the new owner, for the entry the record named, the record names
    // nobody, and the follower is told
    deepStrictEqual(followers.sealed, [{ application: null, member: 'member-2', objectKey: prefix, token: '2', assignment: 'a', record: record.id }])
    const cleared = await target.readFollowers(prefix)
    strictEqual(cleared.assignment, null)
    strictEqual(cleared.revision, record.revision + 1)
    await new Promise(resolve => setImmediate(resolve))
    deepStrictEqual(followers.forgotten, [{ application: null, member: 'member-2', objectKey: prefix, assignment: 'a' }])
  })

  test(`without the previous owner's follower the object does not start, and starts when it answers (${name})`, { skip }, async t => {
    const { open, replicatorFor, ownerWithPendingWrite, values, target, url, prefix } = await setup(t, backend)
    const { file, txid, record } = await ownerWithPendingWrite()

    const followers = createFollowers()
    const next = replicatorFor(followers)
    const { path } = open('next')

    await rejects(next.activate({ path, url, prefix, token: 2 }), err => err.code === kFollowersUnavailable)
    strictEqual((await target.readFollowers(prefix)).assignment, 'a')

    // The follower comes back after another member tried
    followers.answer = { store: 'store-2', entries: [{ assignment: 'a', recordId: record.id, token: '1', files: [{ txid, file }] }] }
    await next.activate({ path, url, prefix, token: 3 })
    deepStrictEqual(values(path), ['one', 'two', 'three'])
  })

  test(`a follower which restarted with an empty disk is not an answer (${name})`, { skip }, async t => {
    const { open, replicatorFor, ownerWithPendingWrite, target, url, prefix } = await setup(t, backend)
    await ownerWithPendingWrite()

    const followers = createFollowers()
    followers.answer = { store: 'another-store', entries: [] }
    const { path } = open('next')

    await rejects(replicatorFor(followers).activate({ path, url, prefix, token: 2 }), err => err.code === kFollowersUnavailable)
    strictEqual((await target.readFollowers(prefix)).assignment, 'a')
  })

  test(`a store which does not have the assignment of the record is not an answer (${name})`, { skip }, async t => {
    const { open, replicatorFor, ownerWithPendingWrite, target, url, prefix } = await setup(t, backend)
    const { file, txid } = await ownerWithPendingWrite()

    // The entries of another assignment, and of the same one under the record of an object which was deleted
    const followers = createFollowers()
    followers.answer = {
      store: 'store-2',
      entries: [
        { assignment: 'b', recordId: 'record', token: '1', files: [{ txid, file }] },
        { assignment: 'a', recordId: 'the-record-of-a-deleted-object', token: '1', files: [{ txid, file }] }
      ]
    }
    const { path } = open('next')

    await rejects(replicatorFor(followers).activate({ path, url, prefix, token: 2 }), err => err.code === kFollowersUnavailable)
    strictEqual((await target.readFollowers(prefix)).assignment, 'a')
  })

  test(`an assignment whose files were all uploaded is cleared, and the object starts from the replica (${name})`, { skip }, async t => {
    const { open, replicatorFor, ownerWithPendingWrite, values, target, url, prefix } = await setup(t, backend)
    const { before, record } = await ownerWithPendingWrite()

    // The follower trimmed everything: the write which was taken out of the replica here stands for one which was
    // never confirmed
    const followers = createFollowers()
    followers.answer = { store: 'store-2', entries: [{ assignment: 'a', recordId: record.id, token: '1', files: [] }] }
    const { path } = open('next')

    strictEqual((await replicatorFor(followers).activate({ path, url, prefix, token: 2 })).txid, before)
    deepStrictEqual(values(path), ['one', 'two'])
    strictEqual((await target.readFollowers(prefix)).assignment, null)
  })

  test(`an owner which died while it recovered leaves the record to the next, which completes (${name})`, { skip }, async t => {
    const { open, replicatorFor, ownerWithPendingWrite, values, target, url, prefix } = await setup(t, backend)
    const { file, txid, record } = await ownerWithPendingWrite()

    // The second owner uploaded the file and died before it cleared the record
    const client = target.createClient(prefix)
    await target.claimGeneration(prefix, 2n, { followers: true })
    await client.registerGeneration(2n)
    await client.writeLtxFile({ level: 0, minTXID: BigInt(txid), maxTXID: BigInt(txid) }, (async function * () { yield file })())

    const followers = createFollowers()
    followers.answer = { store: 'store-2', entries: [{ assignment: 'a', recordId: record.id, token: '1', files: [{ txid, file }] }] }
    const { path } = open('next')

    await replicatorFor(followers).activate({ path, url, prefix, token: 3 })
    deepStrictEqual(values(path), ['one', 'two', 'three'])
    strictEqual((await target.readFollowers(prefix)).assignment, null)
  })

  test(`files which do not follow the replica are not applied, and the object does not start (${name})`, { skip }, async t => {
    const { open, replicatorFor, ownerWithPendingWrite, target, url, prefix } = await setup(t, backend)
    const { file, txid, record } = await ownerWithPendingWrite()

    const followers = createFollowers()
    followers.answer = { store: 'store-2', entries: [{ assignment: 'a', recordId: record.id, token: '1', files: [{ txid: String(BigInt(txid) + 1n), file }] }] }
    const { path } = open('next')

    await rejects(replicatorFor(followers).activate({ path, url, prefix, token: 2 }), err => err.code === kFollowersGap)
    strictEqual((await target.readFollowers(prefix)).assignment, 'a')
  })

  test(`once an operator gave up the follower, the object starts from the replica without its last write (${name})`, { skip }, async t => {
    const { open, replicatorFor, ownerWithPendingWrite, values, target, url, prefix } = await setup(t, backend)
    const { before } = await ownerWithPendingWrite()

    const followers = createFollowers()
    const next = replicatorFor(followers)
    const { path } = open('next')
    await rejects(next.activate({ path, url, prefix, token: 2 }), err => err.code === kFollowersUnavailable)

    deepStrictEqual(await target.abandonFollowers({ prefix }), [prefix])
    strictEqual((await next.activate({ path, url, prefix, token: 3 })).txid, before)
    deepStrictEqual(values(path), ['one', 'two'])
  })

  test(`a Watt instance which knows nothing of followers reads no record (${name})`, { skip }, async t => {
    const { open, replicatorFor, target, url, prefix } = await setup(t, backend)
    const { path } = open('owner')

    await replicatorFor(null).activate({ path, url, prefix, token: 1, followers: true })
    strictEqual(await target.readFollowers(prefix), null)
  })
}
