import { deepStrictEqual, notStrictEqual, ok, rejects, strictEqual } from 'node:assert'
import { randomUUID } from 'node:crypto'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { test } from 'node:test'
import { setTimeout as sleep } from 'node:timers/promises'
import { Replicator } from '../index.js'
import { FollowerStore } from '../lib/follower-store.js'
import { noopMetrics } from '../lib/metrics.js'
import { kFollowersUnavailable, kGenerationSuperseded } from '../lib/replicator.js'
import postgres from 'postgres'
import { createTarget, parseReplicaUrl } from '../lib/targets.js'
import { backends, ensureBucket } from './backends.js'

const owner = { member: 'member-1', pid: 1, started: 1 }

// A promise a test settles when it wants
function gate () {
  let open
  const closed = new Promise(resolve => {
    open = resolve
  })
  return { closed, open }
}

async function setup (t, backend, options = {}) {
  const folder = await mkdtemp(join(tmpdir(), 'lavoratore-following-'))
  const url = backend.url
  const prefix = `test/${randomUUID()}`

  // No other test of this file needs the bucket to be there
  if (backend.name === 's3') {
    await ensureBucket(url)
  }

  const target = createTarget(url)
  await target.init()
  const connections = []
  const replicators = []
  // What the tests hold back: the uploads of the files of the syncs, and the answers of the follower
  // And what they make of them: uploads which are done and whose answer is lost, and the requests the follower got
  // Also a publication which is written late, after its request failed, and cancellations which fail
  const held = { uploadErrors: [], uploads: null, appends: null, failAppends: false, lostAnswers: 0, appendCalls: 0, publication: null, published: null, slowPublication: null, slowPrefix: null, failUploads: false, failCancel: false, cancelCalls: 0, assignments: [], owners: [] }

  t.after(async () => {
    held.uploads?.open()
    held.appends?.open()

    for (const connection of connections) {
      if (connection.isOpen) {
        connection.close()
      }
    }

    await Promise.all(replicators.map(replicator => replicator.close().catch(() => {})))
    await target.close()
    await rm(folder, { recursive: true, force: true })
  })

  // The store of the member which follows, on its own disk, which asks the replica as a follower does
  const store = new FollowerStore({
    path: join(folder, 'follower'),
    inspect: async ({ objectKey, token }) => {
      const { generation, record } = await target.inspectFollowers(objectKey)
      return { registered: generation === BigInt(token), deleting: false, tombstone: false, deletions: [], record }
    }
  })
  await store.open()

  // The follower as an owner reaches it
  const followers = {
    assign ({ application, member, ...request }) {
      held.assignments.push(request.assignment)
      held.owners.push(request.owner)
      return store.assign(request)
    },
    async append ({ application, member, ...request }) {
      held.appendCalls++

      if (held.failAppends) {
        throw new Error('The follower does not answer.')
      }

      await held.appends?.closed
      return store.append(request)
    },
    trim: ({ application, member, ...request }) => store.trim(request),
    forget: ({ application, member, ...request }) => store.forget(request),
    seal: ({ application, member, ...request }) => store.seal(request)
  }

  function open (name) {
    const path = join(folder, `${name}.sqlite`)
    const db = new DatabaseSync(path)
    db.exec('PRAGMA journal_mode = WAL; PRAGMA wal_autocheckpoint = 0')
    connections.push(db)
    return { path, db }
  }

  // A replicator. The uploads of the files of the syncs of the first owner wait while the test holds them.
  function replicatorFor (holdable = false) {
    const replicator = new Replicator({
      ...options,
      followers,
      createTarget (url) {
        const target = createTarget(url)
        const createClient = target.createClient.bind(target)
        const publishFollowers = target.publishFollowers.bind(target)
        const cancelFollowers = target.cancelFollowers.bind(target)

        // A publication whose request fails and which is written all the same, once the test lets it
        target.publishFollowers = async (prefix, publication) => {
          // A publication which takes its time, the one of a replica or all of them
          if (held.slowPrefix === null || held.slowPrefix === prefix) {
            await held.slowPublication?.closed
          }

          if (held.publication === null) {
            return publishFollowers(prefix, publication)
          }

          held.published = held.publication.closed.then(() => publishFollowers(prefix, publication))
          throw new Error('the connection was lost')
        }

        target.cancelFollowers = (prefix, publication, options) => {
          held.cancelCalls++

          if (held.failCancel) {
            throw new Error('the replica does not answer')
          }

          return cancelFollowers(prefix, publication, options)
        }

        target.createClient = (prefix, options) => {
          const client = createClient(prefix, options)
          const writeLtxFile = client.writeLtxFile.bind(client)

          client.writeLtxFile = async (options, body) => {
            if (holdable && options.level === 0) {
              await held.uploads?.closed
            }

            if (held.failUploads && options.level === 0) {
              throw new Error('the replica does not answer')
            }

            let info

            try {
              info = await writeLtxFile(options, body)
            } catch (err) {
              held.uploadErrors.push(err)
              throw err
            }

            if (options.level === 0 && held.lostAnswers > 0) {
              held.lostAnswers--
              throw new Error('the connection was lost')
            }

            return info
          }

          return client
        }

        return target
      }
    })

    replicators.push(replicator)
    return replicator
  }

  const following = { member: 'member-2', switchNumber: 1, owner }

  // An owner with its follower: the first write, confirmed by the replica, then the assignment is published
  async function ownerWithFollower (options = {}) {
    const replicator = replicatorFor(true)
    const { path, db } = open('owner')
    await replicator.activate({ path, url, prefix, token: 1, followers: { ...following, ...options } })

    db.exec('CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)')
    db.exec("INSERT INTO t (v) VALUES ('one')")
    await replicator.sync({ path })
    await published()
    return { replicator, path, db }
  }

  async function published () {
    for (let i = 0; i < 200; i++) {
      const record = await target.readFollowers(prefix)

      if (record?.assignment) {
        return record
      }

      await sleep(10)
    }

    throw new Error('No assignment was published.')
  }

  function values (path) {
    const db = new DatabaseSync(path, { readOnly: true })
    connections.push(db)
    return db.prepare('SELECT v FROM t ORDER BY id').all().map(row => row.v)
  }

  // Another member takes the object over, with no copy of its database
  async function takeover (token = 2) {
    const { path } = open(`next-${token}`)
    const replicator = replicatorFor()
    const result = await replicator.activate({ path, url, prefix, token, followers: following })
    return { replicator, path, result }
  }

  return { ownerWithFollower, takeover, values, held, store, target, prefix, url, published, replicatorFor, open, following }
}

for (const backend of backends) {
  const { name } = backend
  const skip = backend.skip || (createTarget(backend.url).supportsFollowers ? false : 'the record of the followers is not supported by this backend yet')

  test(`a write is confirmed once the follower saved it, and the next owner serves it when the first one dies before the upload (${name})`, { skip }, async t => {
    const { ownerWithFollower, takeover, values, held, store, target, prefix } = await setup(t, backend)
    const { replicator, path, db } = await ownerWithFollower()

    // The replica does not take the file: the sync ends all the same
    held.uploads = gate()
    db.exec("INSERT INTO t (v) VALUES ('two')")
    const { txid } = await replicator.sync({ path })

    strictEqual((await store.entries())[0].files, 1)
    ok((await target.createClient(prefix).ltxFiles({ level: 0, seek: BigInt(txid), useMetadata: false })[Symbol.asyncIterator]().next()).done)

    // The owner dies with its upload held: another member takes the object
    const next = await takeover()
    deepStrictEqual(values(next.path), ['one', 'two'])
    strictEqual(next.result.txid, txid)
    strictEqual((await target.readFollowers(prefix)).assignment, null)
  })

  test(`what confirmed each write is counted: the replica for the first one, then whichever had the file first (${name})`, { skip }, async t => {
    const confirmed = []
    const { ownerWithFollower, held } = await setup(t, backend, { metrics: { ...noopMetrics, confirmed: by => confirmed.push(by) } })
    const { replicator, path, db } = await ownerWithFollower()

    // The first write of an activation waits for the replica
    ok(confirmed.length > 0)
    ok(confirmed.every(by => by === 'replica'))
    const first = confirmed.length

    // The replica does not take the file: the follower confirms it
    held.uploads = gate()
    db.exec("INSERT INTO t (v) VALUES ('two')")
    await replicator.sync({ path })
    deepStrictEqual(confirmed.slice(first), ['follower'])
    held.uploads.open()
    held.uploads = null

    // The follower does not answer: the replica confirms it
    held.failAppends = true
    db.exec("INSERT INTO t (v) VALUES ('three')")
    await replicator.sync({ path })
    deepStrictEqual(confirmed.slice(first), ['follower', 'replica'])
  })

  test(`the time a follower takes is told for each file it saved, also when the replica confirmed first (${name})`, { skip }, async t => {
    const appended = []
    const confirmed = []
    const late = Promise.withResolvers()
    let pending = 0
    const metrics = {
      ...noopMetrics,
      appendsPending: change => { pending += change },
      confirmed: by => confirmed.push(by),
      appended: milliseconds => {
        appended.push(milliseconds)
        late.resolve()
      }
    }
    const { ownerWithFollower, held } = await setup(t, backend, { metrics })
    const { replicator, path, db } = await ownerWithFollower()
    // The first write of an activation never goes to the follower
    strictEqual(appended.length, 0)
    const before = appended.length
    const first = confirmed.length

    // The follower does not answer yet: the replica confirms, and the caller does not wait for the follower
    held.appends = gate()
    db.exec("INSERT INTO t (v) VALUES ('two')")
    await replicator.sync({ path })
    deepStrictEqual(confirmed.slice(first), ['replica'])
    strictEqual(appended.length, before)
    // and it is counted as still to come
    strictEqual(pending, 1)

    // Its late answer is still timed
    held.appends.open()
    held.appends = null
    await late.promise
    strictEqual(appended.length, before + 1)
    ok(Number.isFinite(appended.at(-1)) && appended.at(-1) >= 0)
    await replicator.sync({ path })
    strictEqual(pending, 0)

    // A file the follower did not save is not
    held.failAppends = true
    db.exec("INSERT INTO t (v) VALUES ('three')")
    await replicator.sync({ path })
    strictEqual(appended.length, before + 1)
    strictEqual(pending, 0)
  })

  test(`the owner which was replaced confirms nothing more (${name})`, { skip }, async t => {
    const { ownerWithFollower, takeover, values, held } = await setup(t, backend)
    const { replicator, path, db } = await ownerWithFollower()

    held.uploads = gate()
    db.exec("INSERT INTO t (v) VALUES ('two')")
    await replicator.sync({ path })
    const next = await takeover()

    // It was only stopped: it writes again, and neither its follower nor the replica takes it
    held.uploads.open()
    held.uploads = null
    db.exec("INSERT INTO t (v) VALUES ('three')")
    await rejects(replicator.sync({ path }), err => err.code === 'ERR_GENERATION_SUPERSEDED')
    deepStrictEqual(values(next.path), ['one', 'two'])
  })

  test(`a follower which does not answer delays nothing the replica is ready to confirm (${name})`, { skip }, async t => {
    const { ownerWithFollower, takeover, values, held } = await setup(t, backend)
    const { replicator, path, db } = await ownerWithFollower()

    held.appends = gate()
    db.exec("INSERT INTO t (v) VALUES ('two')")
    await replicator.sync({ path })

    deepStrictEqual(values((await takeoverAfter(held, takeover)).path), ['one', 'two'])
  })

  test(`when the follower fails, the writes are confirmed by the replica and its record is cleared (${name})`, { skip }, async t => {
    const { ownerWithFollower, held, target, prefix, store } = await setup(t, backend)
    const { replicator, path, db } = await ownerWithFollower()

    held.failAppends = true
    db.exec("INSERT INTO t (v) VALUES ('two')")
    await replicator.sync({ path })
    db.exec("INSERT INTO t (v) VALUES ('three')")
    const { txid } = await replicator.sync({ path })

    strictEqual((await target.createClient(prefix).ltxFiles({ level: 0, seek: BigInt(txid), useMetadata: false })[Symbol.asyncIterator]().next()).done, false)

    for (let i = 0; i < 200 && (await target.readFollowers(prefix)).assignment !== null; i++) {
      await sleep(10)
    }

    strictEqual((await target.readFollowers(prefix)).assignment, null)

    for (let i = 0; i < 200 && (await store.entries()).length > 0; i++) {
      await sleep(10)
    }

    deepStrictEqual(await store.entries(), [])
  })

  test(`a file above the limit waits for the replica, and the follower gets the files after it (${name})`, { skip }, async t => {
    const { ownerWithFollower, takeover, values, held, store } = await setup(t, backend)
    const { replicator, path, db } = await ownerWithFollower({ maxFileSize: 16 * 1024 })

    db.exec('INSERT INTO t (v) VALUES (hex(randomblob(49152)))')
    await replicator.sync({ path })
    strictEqual((await store.entries())[0].files, 0)

    // With the large file uploaded, the follower confirms again
    held.uploads = gate()
    db.exec("INSERT INTO t (v) VALUES ('three')")
    await replicator.sync({ path })
    strictEqual((await store.entries())[0].files, 1)

    const next = await takeover()
    deepStrictEqual(values(next.path).map(value => value.length), [3, 98304, 5])
  })

  test(`an upload which is done and whose answer is lost is not sent again forever (${name})`, { skip }, async t => {
    // Without the batches, whose queue looks for the file too: the owner is the one which finds it
    const { ownerWithFollower, takeover, values, held, target, prefix } = await setup(t, backend, { batchUploads: false })
    const { replicator, path, db } = await ownerWithFollower()

    // The follower confirms the write, and the replica stores it without answering: writing it again fails, as a file
    // which is there already
    held.lostAnswers = 1
    db.exec("INSERT INTO t (v) VALUES ('two')")
    await replicator.sync({ path })

    // The uploads after it do not wait behind it, nor does the release
    db.exec("INSERT INTO t (v) VALUES ('three')")
    await replicator.sync({ path })
    await replicator.release({ path })
    strictEqual(held.lostAnswers, 0)
    strictEqual((await target.readFollowers(prefix)).assignment, null)

    const next = await takeover()
    deepStrictEqual(values(next.path), ['one', 'two', 'three'])
  })

  test(`a follower slower than the replica holds no more files than the owner allows (${name})`, { skip }, async t => {
    const { ownerWithFollower, takeover, values, held } = await setup(t, backend)
    const { replicator, path, db } = await ownerWithFollower({ maxPending: 64 * 1024 })

    // The follower does not answer, and the replica does: each write is confirmed by the replica, and its file stays
    // in memory for the follower. Only the first one is sent: the ones after it would be held past the limit.
    held.appends = gate()
    held.appendCalls = 0

    for (let i = 0; i < 4; i++) {
      db.exec('INSERT INTO t (v) VALUES (hex(randomblob(20480)))')
      await replicator.sync({ path })
    }

    strictEqual(held.appendCalls, 1)

    // Once the follower answers, it gets the files again
    held.appends.open()
    held.appends = null
    await sleep(100)
    held.uploads = gate()
    db.exec("INSERT INTO t (v) VALUES ('last')")
    await replicator.sync({ path })
    strictEqual(held.appendCalls, 2)

    const next = await takeover()
    deepStrictEqual(values(next.path).map(value => value.length), [3, 40960, 40960, 40960, 40960, 4])
  })

  test(`an assignment whose publication is neither known to be written nor canceled stays in use (${name})`, { skip }, async t => {
    // With no snapshot at the release, the database is closed as soon as it is released
    const { replicatorFor, open, following, held, store, target, prefix, url } = await setup(t, backend, { maxReleaseSnapshots: 0, settleDelay: 20 })
    const replicator = replicatorFor()
    const { path, db } = open('owner')
    await replicator.activate({ path, url, prefix, token: 1, followers: following })

    // The request of the publication fails, the publication is not written yet, and its cancellation fails too
    held.publication = gate()
    held.failCancel = true
    db.exec('CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)')
    db.exec("INSERT INTO t (v) VALUES ('one')")
    await replicator.sync({ path })

    for (let i = 0; i < 200 && held.cancelCalls === 0; i++) {
      await sleep(10)
    }

    strictEqual(held.cancelCalls, 1)
    const [assignment] = held.assignments

    // The assignment is the one of this replication worker, in its process: another worker of the process, after a
    // restart of the first, does not answer for it
    deepStrictEqual(held.owners[0], { ...owner, session: replicator.session })

    // A follower which cleans up asks the owner: the assignment is in use, and its entry is kept
    strictEqual(replicator.usesAssignment(assignment), true)
    strictEqual((await target.readFollowers(prefix)).assignment, null)

    // The publication is written at last: the record names an entry which is still there
    held.publication.open()
    held.publication = null
    strictEqual((await held.published).published, true)
    strictEqual((await target.readFollowers(prefix)).assignment, assignment)
    deepStrictEqual((await store.entries()).map(entry => entry.assignment), [assignment])

    // The object is released and its database closed while the replica still does not answer: the assignment stays
    // in use, and its entry is kept
    await replicator.release({ path })
    ok(held.cancelCalls > 1)
    strictEqual(replicator.usesAssignment(assignment), true)
    strictEqual((await target.readFollowers(prefix)).assignment, assignment)

    strictEqual(replicator.unsettledAssignments, 1)

    // Once the replica answers it is canceled, with nobody asking, and the follower forgets the entry
    held.failCancel = false

    for (let i = 0; i < 300 && replicator.unsettledAssignments > 0; i++) {
      await sleep(10)
    }

    strictEqual(replicator.unsettledAssignments, 0)
    strictEqual(replicator.usesAssignment(assignment), false)
    strictEqual((await target.readFollowers(prefix)).assignment, null)

    for (let i = 0; i < 200 && (await store.entries()).length > 0; i++) {
      await sleep(10)
    }

    deepStrictEqual(await store.entries(), [])
  })

  test(`an assignment which is being published when its database is closed stays in use until it is canceled (${name})`, { skip }, async t => {
    const { replicatorFor, open, following, held, store, target, prefix, url } = await setup(t, backend, { maxReleaseSnapshots: 0, settleDelay: 20 })
    const replicator = replicatorFor()
    const { path, db } = open('owner')
    await replicator.activate({ path, url, prefix, token: 1, followers: following })

    // The follower accepted the assignment, and its publication is on its way
    held.slowPublication = gate()
    db.exec('CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)')
    db.exec("INSERT INTO t (v) VALUES ('one')")
    await replicator.sync({ path })

    for (let i = 0; i < 200 && held.assignments.length === 0; i++) {
      await sleep(10)
    }

    const [assignment] = held.assignments
    ok(assignment)

    // The last sync of the release fails: the database is closed with the publication still on its way
    held.failUploads = true
    db.exec("INSERT INTO t (v) VALUES ('two')")
    await rejects(replicator.release({ path }), /the replica does not answer/)
    strictEqual(replicator.usesAssignment(assignment), true)
    strictEqual((await target.readFollowers(prefix)).assignment, null)

    // The publication is written, for an owner which is gone: it is canceled, and the follower forgets the entry
    held.slowPublication.open()
    held.slowPublication = null

    for (let i = 0; i < 300 && replicator.unsettledAssignments > 0; i++) {
      await sleep(10)
    }

    strictEqual(replicator.unsettledAssignments, 0)
    strictEqual(replicator.usesAssignment(assignment), false)
    const record = await target.readFollowers(prefix)
    strictEqual(record.assignment, null)
    strictEqual(record.revision, 2)

    for (let i = 0; i < 200 && (await store.entries()).length > 0; i++) {
      await sleep(10)
    }

    deepStrictEqual(await store.entries(), [])
  })

  test(`a publication which does not end holds no other assignment back (${name})`, { skip }, async t => {
    const { replicatorFor, open, following, held, target, prefix, url } = await setup(t, backend, { maxReleaseSnapshots: 0, settleDelay: 20 })
    const replicator = replicatorFor()

    // The first object is closed while its assignment is being published, which does not end
    const first = open('first')
    await replicator.activate({ path: first.path, url, prefix, token: 1, followers: following })
    held.slowPublication = gate()
    held.slowPrefix = prefix
    first.db.exec('CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)')
    await replicator.sync({ path: first.path })

    for (let i = 0; i < 200 && held.assignments.length === 0; i++) {
      await sleep(10)
    }

    held.failUploads = true
    first.db.exec("INSERT INTO t (v) VALUES ('one')")
    await rejects(replicator.release({ path: first.path }), /the replica does not answer/)
    held.failUploads = false
    strictEqual(replicator.unsettledAssignments, 1)

    // The second one is closed with a publication which has no answer and could not be canceled
    const other = `${prefix}-other`
    const second = open('second')
    await replicator.activate({ path: second.path, url, prefix: other, token: 1, followers: following })
    held.publication = gate()
    held.failCancel = true
    second.db.exec('CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)')
    await replicator.sync({ path: second.path })

    for (let i = 0; i < 200 && held.cancelCalls === 0; i++) {
      await sleep(10)
    }

    await replicator.release({ path: second.path })
    strictEqual(replicator.unsettledAssignments, 2)

    // Once the replica answers, the second one is canceled, with nobody asking and the first one still on its way
    held.failCancel = false

    for (let i = 0; i < 300 && replicator.unsettledAssignments > 1; i++) {
      await sleep(10)
    }

    strictEqual(replicator.unsettledAssignments, 1)
    strictEqual(replicator.usesAssignment(held.assignments[0]), true)
    strictEqual(replicator.usesAssignment(held.assignments[1]), false)

    // And the first one as soon as its publication ends
    held.slowPublication.open()
    held.slowPublication = null

    for (let i = 0; i < 300 && replicator.unsettledAssignments > 0; i++) {
      await sleep(10)
    }

    strictEqual(replicator.unsettledAssignments, 0)
    strictEqual((await target.readFollowers(prefix)).assignment, null)
  })

  test(`a cancellation which waits for a lock holds no other assignment back (${name})`, { skip }, async t => {
    const { replicatorFor, open, following, held, prefix, url } = await setup(t, backend, { maxReleaseSnapshots: 0, settleDelay: 20, cancelLockTimeout: 200 })
    const replicator = replicatorFor()
    const { connection, schema, tablePrefix } = parseReplicaUrl(url)
    const sql = postgres(connection, { onnotice () {} })
    t.after(() => sql.end({ timeout: 1 }))

    // Two objects are closed with a publication which has no answer and could not be canceled
    const prefixes = [prefix, `${prefix}-other`]
    held.publication = gate()
    held.failCancel = true

    for (const [index, objectPrefix] of prefixes.entries()) {
      const { path, db } = open(`object-${index}`)
      await replicator.activate({ path, url, prefix: objectPrefix, token: 1, followers: following })
      db.exec('CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)')
      await replicator.sync({ path })

      for (let i = 0; i < 200 && held.cancelCalls <= index; i++) {
        await sleep(10)
      }

      await replicator.release({ path })
    }

    strictEqual(replicator.unsettledAssignments, 2)

    // The record of the first one is locked by a write which is not committed
    const reserved = await sql.reserve()
    await reserved`BEGIN`
    await reserved`SELECT 1 FROM ${sql(`${schema}.${tablePrefix}_followers`)} WHERE prefix = ${prefixes[0]} FOR UPDATE`

    try {
      // The replica answers again: the second one is canceled while the first one waits for its lock
      held.failCancel = false

      for (let i = 0; i < 500 && replicator.unsettledAssignments > 1; i++) {
        await sleep(10)
      }

      strictEqual(replicator.unsettledAssignments, 1)
      strictEqual(replicator.usesAssignment(held.assignments[0]), true)
      strictEqual(replicator.usesAssignment(held.assignments[1]), false)
    } finally {
      await reserved`ROLLBACK`
      reserved.release()
    }

    for (let i = 0; i < 500 && replicator.unsettledAssignments > 0; i++) {
      await sleep(10)
    }

    strictEqual(replicator.unsettledAssignments, 0)
  })

  test(`an object which is released leaves no file on its follower and no record (${name})`, { skip }, async t => {
    const { ownerWithFollower, takeover, values, store, target, prefix } = await setup(t, backend)
    const { replicator, path, db } = await ownerWithFollower()

    db.exec("INSERT INTO t (v) VALUES ('two')")
    await replicator.sync({ path })
    await replicator.release({ path })

    strictEqual((await target.readFollowers(prefix)).assignment, null)

    for (let i = 0; i < 200 && (await store.entries()).length > 0; i++) {
      await sleep(10)
    }

    deepStrictEqual(await store.entries(), [])
    deepStrictEqual(values((await takeover()).path), ['one', 'two'])
  })

  test(`the files a follower saved are trimmed once they are uploaded (${name})`, { skip }, async t => {
    const { ownerWithFollower, store } = await setup(t, backend)
    const { replicator, path, db } = await ownerWithFollower()

    db.exec("INSERT INTO t (v) VALUES ('two')")
    await replicator.sync({ path })

    for (let i = 0; i < 200 && (await store.entries())[0].files > 0; i++) {
      await sleep(10)
    }

    const [entry] = await store.entries()
    strictEqual(entry.files, 0)
    strictEqual(entry.sealed, false)
  })

  test(`an object which wakes on the owner which released it keeps its generation, and gets a follower again (${name})`, { skip }, async t => {
    const { replicatorFor, open, following, held, store, target, prefix, url, published, takeover, values } = await setup(t, backend, { maxReleaseSnapshots: 0 })
    const replicator = replicatorFor(true)
    const { path, db } = open('owner')
    await replicator.activate({ path, url, prefix, token: 41, activation: 'first', followers: following })

    db.exec('CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)')
    db.exec("INSERT INTO t (v) VALUES ('one')")
    await replicator.sync({ path, activation: 'first' })
    const before = await published()

    // Nothing is left of the owner in the record: the release is clean
    strictEqual((await replicator.release({ path, activation: 'first' })).clean, true)
    strictEqual((await target.readFollowers(prefix)).assignment, null)

    // The lease is another one, the generation is the one of before
    const woken = await replicator.activate({ path, url, prefix, token: 42, activation: 'second', resumes: 41, followers: following })
    deepStrictEqual({ reused: woken.reused, generation: woken.generation }, { reused: true, generation: '41' })
    strictEqual(await target.readGeneration(prefix), 41n)

    // What the activation of before sends late does nothing
    strictEqual(await replicator.release({ path, activation: 'first' }), null)
    await rejects(replicator.sync({ path, activation: 'first' }))

    // A follower is assigned again, under the generation, which is what it knows its owner by
    db.exec("INSERT INTO t (v) VALUES ('two')")
    await replicator.sync({ path, activation: 'second' })
    const record = await published()
    notStrictEqual(record.assignment, before.assignment)
    strictEqual(record.generation, 41n)

    // The seal of a recovery of the assignment of before, under this generation, arrives now: the assignment the
    // owner has is left alone
    await store.seal({ objectKey: prefix, token: '41', assignment: before.assignment, record: before.id })
    strictEqual((await store.entries()).find(entry => entry.assignment === record.assignment).sealed, false)

    // The replica does not take the next file: the follower confirms it
    held.uploads = gate()
    db.exec("INSERT INTO t (v) VALUES ('three')")
    const { txid } = await replicator.sync({ path, activation: 'second' })
    strictEqual((await store.entries()).find(entry => entry.assignment === record.assignment).files, 1)

    // The owner dies with its upload held: another member recovers the write from the follower
    const next = await takeover(43)
    deepStrictEqual(values(next.path), ['one', 'two', 'three'])
    strictEqual(next.result.txid, txid)
    strictEqual((await target.readFollowers(prefix)).assignment, null)

    // The upload of the owner which died goes on at last: its client is fenced by the generation it kept, and the
    // replica refuses it
    held.uploads.open()
    held.uploads = null

    for (let i = 0; i < 200 && held.uploadErrors.length === 0; i++) {
      await sleep(10)
    }

    strictEqual(held.uploadErrors[0]?.code, kGenerationSuperseded)
    deepStrictEqual(values((await takeover(44)).path), ['one', 'two', 'three'])
  })

  test(`a release which leaves a publication which might still be written is not clean, and the wake recovers from the follower (${name})`, { skip }, async t => {
    const { replicatorFor, open, following, held, target, prefix, url, values } = await setup(t, backend, { maxReleaseSnapshots: 0, settleDelay: 20 })
    const replicator = replicatorFor()
    const { path, db } = open('owner')
    await replicator.activate({ path, url, prefix, token: 1, activation: 'first', followers: following })

    // The request of the publication fails, the publication is written later, and its cancellation fails
    held.publication = gate()
    held.failCancel = true
    db.exec('CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)')
    db.exec("INSERT INTO t (v) VALUES ('one')")
    await replicator.sync({ path, activation: 'first' })

    for (let i = 0; i < 200 && held.cancelCalls === 0; i++) {
      await sleep(10)
    }

    held.publication.open()
    held.publication = null
    strictEqual((await held.published).published, true)

    strictEqual((await replicator.release({ path, activation: 'first' })).clean, false)
    const [assignment] = held.assignments
    strictEqual((await target.readFollowers(prefix)).assignment, assignment)

    // The wake activates in full: it claims its token, and clears the record after it asked the follower
    held.failCancel = false
    const woken = await replicator.activate({ path, url, prefix, token: 2, activation: 'second', resumes: 1, followers: following })
    strictEqual(woken.reused, undefined)
    strictEqual(await target.readGeneration(prefix), 2n)
    strictEqual((await target.readFollowers(prefix)).assignment, null)
    deepStrictEqual(values(path), ['one'])
  })

  test(`a record which names an assignment when the object wakes is recovered from, whatever the release was (${name})`, { skip }, async t => {
    const { replicatorFor, open, following, target, prefix, url } = await setup(t, backend, { maxReleaseSnapshots: 0 })
    const replicator = replicatorFor()
    const { path, db } = open('owner')
    await replicator.activate({ path, url, prefix, token: 1, activation: 'first', followers: following })

    db.exec('CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)')
    await replicator.sync({ path, activation: 'first' })
    strictEqual((await replicator.release({ path, activation: 'first' })).clean, true)

    // An assignment is published under the generation after the release, to a follower which does not have it
    const { id, revision } = await target.readFollowers(prefix)
    await target.publishFollowers(prefix, { id, revision, generation: 1n, assignment: 'late', followers: [{ member: 'member-2', store: 'another' }] })

    // The local copy is not served on the word of the release: the activation asks the follower, which has nothing
    await rejects(replicator.activate({ path, url, prefix, token: 2, activation: 'second', resumes: 1, followers: following }), { code: kFollowersUnavailable })
    strictEqual(await target.readGeneration(prefix), 2n)
  })

  test(`an object whose replica has no record of followers activates in full when it wakes with a follower to get (${name})`, { skip }, async t => {
    const { replicatorFor, open, following, target, prefix, url } = await setup(t, backend, { maxReleaseSnapshots: 0 })
    const replicator = replicatorFor()
    const { path, db } = open('owner')

    // Claimed before the mode was on
    await replicator.activate({ path, url, prefix, token: 1, activation: 'first' })
    db.exec('CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)')
    await replicator.sync({ path, activation: 'first' })
    strictEqual((await replicator.release({ path, activation: 'first' })).clean, true)
    strictEqual(await target.readFollowers(prefix), null)

    const woken = await replicator.activate({ path, url, prefix, token: 2, activation: 'second', resumes: 1, followers: following })
    strictEqual(woken.reused, undefined)
    strictEqual(await target.readGeneration(prefix), 2n)
    strictEqual((await target.readFollowers(prefix)).assignment, null)
  })

  test(`an object which wakes under the lease it kept, with the followers turned on meanwhile, gets a follower (${name})`, { skip }, async t => {
    const { replicatorFor, open, following, held, store, target, prefix, url, published, takeover, values } = await setup(t, backend, { maxReleaseSnapshots: 0 })
    const replicator = replicatorFor(true)
    const { path, db } = open('owner')

    // Claimed before the mode was on: the replica has no record of followers
    await replicator.activate({ path, url, prefix, token: 41, activation: 'first' })
    db.exec('CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)')
    db.exec("INSERT INTO t (v) VALUES ('one')")
    await replicator.sync({ path, activation: 'first' })
    strictEqual((await replicator.release({ path, activation: 'first' })).clean, true)
    strictEqual(await target.readFollowers(prefix), null)

    // Dormant, and woken under the same lease with a follower to get: the activation is in full, under the
    // generation it has, and the record is there
    const woken = await replicator.activate({ path, url, prefix, token: 41, kept: true, activation: 'second', followers: following })
    strictEqual(woken.reused, undefined)
    strictEqual(await target.readGeneration(prefix), 41n)
    strictEqual((await target.readFollowers(prefix)).assignment, null)

    // A follower is assigned
    db.exec("INSERT INTO t (v) VALUES ('two')")
    await replicator.sync({ path, activation: 'second' })
    const record = await published()
    strictEqual(record.generation, 41n)

    // Dormant again: now the release left a record, and the wake under the lease which was kept reads nothing
    strictEqual((await replicator.release({ path, activation: 'second' })).clean, true)
    const reused = await replicator.activate({ path, url, prefix, token: 41, kept: true, activation: 'third', followers: following, steps: true })
    deepStrictEqual({ reused: reused.reused, generation: reused.generation, steps: reused.steps }, { reused: true, generation: '41', steps: {} })

    // A follower is assigned again, and confirms a write the replica does not take
    db.exec("INSERT INTO t (v) VALUES ('three')")
    await replicator.sync({ path, activation: 'third' })
    const assigned = await published()
    notStrictEqual(assigned.assignment, record.assignment)

    held.uploads = gate()
    db.exec("INSERT INTO t (v) VALUES ('four')")
    const { txid } = await replicator.sync({ path, activation: 'third' })
    strictEqual((await store.entries()).find(entry => entry.assignment === assigned.assignment).files, 1)

    // Another member recovers it from the follower
    const next = await takeover(42)
    deepStrictEqual(values(next.path), ['one', 'two', 'three', 'four'])
    strictEqual(next.result.txid, txid)
    held.uploads.open()
    held.uploads = null
  })
}

// Where the replica keeps no record of followers, there is nothing of a follower to recover: the mode changes nothing
for (const backend of backends) {
  const skip = backend.skip || (createTarget(backend.url).supportsFollowers ? 'the record of the followers is supported by this backend' : false)

  test(`an object which wakes on its owner keeps its generation, with the followers asked for and not supported (${backend.name})`, { skip }, async t => {
    const { open, following, target, prefix, url } = await setup(t, backend)
    // A replicator which can reach followers, as the one of a Watt instance with the mode on
    const replicator = new Replicator({ followers: {}, maxReleaseSnapshots: 0 })
    const { path, db } = open('owner')
    await replicator.activate({ path, url, prefix, token: 1, activation: 'first', followers: following })

    db.exec('CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)')
    await replicator.sync({ path, activation: 'first' })
    strictEqual((await replicator.release({ path, activation: 'first' })).clean, true)

    const woken = await replicator.activate({ path, url, prefix, token: 2, activation: 'second', resumes: 1, followers: following })
    deepStrictEqual({ reused: woken.reused, generation: woken.generation }, { reused: true, generation: '1' })
    strictEqual(await target.readGeneration(prefix), 1n)
    await replicator.close()
  })
}

// The answer of the follower is held for good: the takeover seals it all the same, once the append is let go
async function takeoverAfter (held, takeover) {
  held.appends.open()
  held.appends = null
  return takeover()
}
