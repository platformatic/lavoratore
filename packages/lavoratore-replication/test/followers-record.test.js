import { deepStrictEqual, ok, rejects, strictEqual } from 'node:assert'
import { randomUUID } from 'node:crypto'
import { test } from 'node:test'
import { createTarget, tombstoneGeneration } from '../lib/targets.js'
import { backends } from './backends.js'

const run = randomUUID().slice(0, 8)
const followers = [{ member: 'member-2', store: 'store-2' }]

async function isolatedTarget (t, backend, id) {
  const url = await backend.isolate(t, backend.url, `${id}-${run}`)
  const target = createTarget(url)
  t.after(() => target.close())
  await target.init()
  return target
}

function superseded (err) {
  return err.code === 'ERR_GENERATION_SUPERSEDED'
}

for (const backend of backends) {
  const { name } = backend
  // The record needs a replica client which keeps it when a generation is registered: not the S3 one yet
  const skip = backend.skip || (createTarget(backend.url).supportsFollowers ? false : 'the record of the followers is not supported by this backend yet')

  test(`a replica has no record of followers unless its generation is claimed with them (${name})`, { skip }, async t => {
    const target = await isolatedTarget(t, backend, 'followers-none')

    await target.claimGeneration('app/ns/a', 1n)
    strictEqual(await target.readFollowers('app/ns/a'), null)

    await target.claimGeneration('app/ns/a', 2n, { followers: true })
    const record = await target.readFollowers('app/ns/a')
    ok(record.id)
    deepStrictEqual(record, { id: record.id, revision: 0, generation: null, assignment: null, followers: null })
  })

  test(`an assignment is published and cleared by the owner, each write raising the revision (${name})`, { skip }, async t => {
    const target = await isolatedTarget(t, backend, 'followers-publish')
    await target.claimGeneration('app/ns/a', 1n, { followers: true })
    const { id } = await target.readFollowers('app/ns/a')

    const published = await target.publishFollowers('app/ns/a', { id, revision: 0, generation: 1n, assignment: 'a', followers })
    deepStrictEqual(published, { published: true, record: { id, revision: 1, generation: 1n, assignment: 'a', followers } })
    deepStrictEqual(await target.readFollowers('app/ns/a'), published.record)

    const cleared = await target.clearFollowers('app/ns/a', { id, revision: 1, generation: 1n, assignment: 'a' })
    deepStrictEqual(cleared, { cleared: true, record: { id, revision: 2, generation: null, assignment: null, followers: null } })
  })

  test(`the followers of an owner stay in the record when the next one registers, which clears them (${name})`, { skip }, async t => {
    const target = await isolatedTarget(t, backend, 'followers-takeover')
    await target.claimGeneration('app/ns/a', 1n, { followers: true })
    const { id } = await target.readFollowers('app/ns/a')
    await target.publishFollowers('app/ns/a', { id, revision: 0, generation: 1n, assignment: 'a', followers })

    await target.claimGeneration('app/ns/a', 2n, { followers: true })
    deepStrictEqual(await target.readFollowers('app/ns/a'), { id, revision: 1, generation: 1n, assignment: 'a', followers })

    // The owner which was replaced changes nothing anymore
    await rejects(target.clearFollowers('app/ns/a', { id, revision: 1, generation: 1n, assignment: 'a' }), superseded)
    await rejects(target.publishFollowers('app/ns/a', { id, revision: 1, generation: 1n, assignment: 'b', followers }), superseded)

    deepStrictEqual((await target.clearFollowers('app/ns/a', { id, revision: 1, generation: 2n, assignment: 'a' })).cleared, true)
    strictEqual((await target.readFollowers('app/ns/a')).assignment, null)
  })

  test(`a publication and a clear sent again are the first ones (${name})`, { skip }, async t => {
    const target = await isolatedTarget(t, backend, 'followers-retry')
    await target.claimGeneration('app/ns/a', 1n, { followers: true })
    const { id } = await target.readFollowers('app/ns/a')
    const publication = { id, revision: 0, generation: 1n, assignment: 'a', followers }

    await target.publishFollowers('app/ns/a', publication)
    const again = await target.publishFollowers('app/ns/a', publication)
    strictEqual(again.published, true)
    strictEqual(again.record.revision, 1)

    const clear = { id, revision: 1, generation: 1n, assignment: 'a' }
    await target.clearFollowers('app/ns/a', clear)
    const clearedAgain = await target.clearFollowers('app/ns/a', clear)
    strictEqual(clearedAgain.cleared, true)
    strictEqual(clearedAgain.record.revision, 2)
  })

  test(`the clear of an assignment sent again late does not clear the next one of the same generation (${name})`, { skip }, async t => {
    const target = await isolatedTarget(t, backend, 'followers-late-clear')
    await target.claimGeneration('app/ns/a', 1n, { followers: true })
    const { id } = await target.readFollowers('app/ns/a')

    // The object is hibernated and woken under the same token: assignment "a", then "b"
    await target.publishFollowers('app/ns/a', { id, revision: 0, generation: 1n, assignment: 'a', followers })
    const clear = { id, revision: 1, generation: 1n, assignment: 'a' }
    await target.clearFollowers('app/ns/a', clear)
    await target.publishFollowers('app/ns/a', { id, revision: 2, generation: 1n, assignment: 'b', followers })

    const late = await target.clearFollowers('app/ns/a', clear)
    strictEqual(late.cleared, true)
    deepStrictEqual(await target.readFollowers('app/ns/a'), { id, revision: 3, generation: 1n, assignment: 'b', followers })
  })

  test(`the generation of a replica and the assignment of its record are read together (${name})`, { skip }, async t => {
    const target = await isolatedTarget(t, backend, 'followers-inspect')
    deepStrictEqual(await target.inspectFollowers('app/ns/a'), { generation: null, assignment: null, record: null })

    // Without a record, with one, and with an assignment kept across the next generation
    await target.claimGeneration('app/ns/a', 1n)
    deepStrictEqual(await target.inspectFollowers('app/ns/a'), { generation: 1n, assignment: null, record: null })
    await target.claimGeneration('app/ns/b', 1n, { followers: true })
    const { id } = await target.readFollowers('app/ns/b')
    deepStrictEqual(await target.inspectFollowers('app/ns/b'), { generation: 1n, assignment: null, record: id })
    await target.publishFollowers('app/ns/b', { id, revision: 0, generation: 1n, assignment: 'a', followers })
    await target.claimGeneration('app/ns/b', 2n, { followers: true })
    deepStrictEqual(await target.inspectFollowers('app/ns/b'), { generation: 2n, assignment: 'a', record: id })
  })

  test(`a publication which is canceled is cleared if it was written, and refused if it comes later (${name})`, { skip }, async t => {
    const target = await isolatedTarget(t, backend, 'followers-cancel')

    // Written, with its answer lost: the cancellation clears it
    await target.claimGeneration('app/ns/a', 1n, { followers: true })
    const { id } = await target.readFollowers('app/ns/a')
    const publication = { id, revision: 0, generation: 1n, assignment: 'a', followers }
    await target.publishFollowers('app/ns/a', publication)
    deepStrictEqual(await target.cancelFollowers('app/ns/a', publication), { id, revision: 2, generation: null, assignment: null, followers: null })

    // Not written yet: the cancellation raises the revision the publication expects, which is refused when it comes
    await target.claimGeneration('app/ns/b', 1n, { followers: true })
    const other = await target.readFollowers('app/ns/b')
    const delayed = { id: other.id, revision: 0, generation: 1n, assignment: 'b', followers }
    strictEqual((await target.cancelFollowers('app/ns/b', delayed)).revision, 1)
    strictEqual((await target.publishFollowers('app/ns/b', delayed)).published, false)
    strictEqual((await target.readFollowers('app/ns/b')).assignment, null)

    // Sent again, it changes nothing, and it leaves the next assignment alone
    strictEqual((await target.cancelFollowers('app/ns/b', delayed)).revision, 1)
    await target.publishFollowers('app/ns/b', { ...delayed, revision: 1, assignment: 'c' })
    strictEqual((await target.cancelFollowers('app/ns/b', delayed)).assignment, 'c')

    // And it is the write of the owner: another generation is refused
    await target.claimGeneration('app/ns/b', 2n, { followers: true })
    await rejects(target.cancelFollowers('app/ns/b', delayed), { code: 'ERR_GENERATION_SUPERSEDED' })
  })

  test(`a publication sent again after its assignment was cleared does not put it back (${name})`, { skip }, async t => {
    const target = await isolatedTarget(t, backend, 'followers-late-publish')
    await target.claimGeneration('app/ns/a', 1n, { followers: true })
    const { id } = await target.readFollowers('app/ns/a')
    const publication = { id, revision: 0, generation: 1n, assignment: 'a', followers }

    await target.publishFollowers('app/ns/a', publication)
    await target.clearFollowers('app/ns/a', { id, revision: 1, generation: 1n, assignment: 'a' })

    const late = await target.publishFollowers('app/ns/a', publication)
    strictEqual(late.published, false)
    strictEqual((await target.readFollowers('app/ns/a')).assignment, null)
  })

  test(`a follower reads the record of a replica and the deletions of its namespace as they are together (${name})`, { skip }, async t => {
    const target = await isolatedTarget(t, backend, 'followers-inspected')
    deepStrictEqual(await target.inspectFollowed('app/ns/a', 'app/ns/'), { generation: null, assignment: null, record: null, tags: [] })

    await target.claimGeneration('app/ns/a', 7n, { followers: true })
    const old = await target.readFollowers('app/ns/a')
    deepStrictEqual(await target.inspectFollowed('app/ns/a', 'app/ns/'), { generation: 7n, assignment: null, record: old.id, tags: [] })

    // While a migration deletes the class, no reader sees the record of before with the tag of the deletion
    const reads = []

    for (let i = 0; i < 40; i++) {
      reads.push(target.inspectFollowed('app/ns/a', 'app/ns/'))
    }

    const [, ...seen] = await Promise.all([target.deleteNamespace('app/ns/', 'v2'), ...reads])

    for (const { record, tags } of seen) {
      ok(record === null || tags.length === 0, `The record ${record} was read with the deletions ${tags}`)
    }

    deepStrictEqual(await target.inspectFollowed('app/ns/a', 'app/ns/'), { generation: null, assignment: null, record: null, tags: ['v2'] })

    // The object created again, with the same key
    await target.claimGeneration('app/ns/a', 1n, { followers: true })
    const recreated = await target.readFollowers('app/ns/a')
    deepStrictEqual(await target.inspectFollowed('app/ns/a', 'app/ns/'), { generation: 1n, assignment: null, record: recreated.id, tags: ['v2'] })
  })

  test(`a publication held across the deletion of its class does not reach the class created again (${name})`, { skip }, async t => {
    const target = await isolatedTarget(t, backend, 'followers-recreated')
    await target.claimGeneration('app/ns/a', 1n, { followers: true })
    const old = await target.readFollowers('app/ns/a')
    const publication = { id: old.id, revision: 0, generation: 1n, assignment: 'a', followers }

    // A migration deletes the class, and an object with the same key starts again from the same token
    await target.deleteNamespace('app/ns/', 'v2')
    strictEqual(await target.readFollowers('app/ns/a'), null)
    await target.claimGeneration('app/ns/a', 1n, { followers: true })
    const recreated = await target.readFollowers('app/ns/a')
    ok(recreated.id !== old.id)
    strictEqual(recreated.revision, 0)

    const late = await target.publishFollowers('app/ns/a', publication)
    strictEqual(late.published, false)
    deepStrictEqual(await target.readFollowers('app/ns/a'), recreated)
  })

  test(`an operator lists the records which name followers, and gives up the ones of a store or of an object (${name})`, { skip }, async t => {
    const target = await isolatedTarget(t, backend, 'followers-abandon')
    const lost = [{ member: 'member-2', store: 'store-lost' }]

    for (const [prefix, list] of [['app/ns/a', lost], ['app/ns/b', lost], ['app/ns/c', followers], ['app/ns/d', followers]]) {
      await target.claimGeneration(prefix, 1n, { followers: true })
      const { id } = await target.readFollowers(prefix)
      await target.publishFollowers(prefix, { id, revision: 0, generation: 1n, assignment: `of-${prefix}`, followers: list })
    }

    await target.claimGeneration('app/ns/e', 1n, { followers: true })
    deepStrictEqual((await target.pendingFollowers()).map(record => [record.prefix, record.followers[0].store]), [
      ['app/ns/a', 'store-lost'], ['app/ns/b', 'store-lost'], ['app/ns/c', 'store-2'], ['app/ns/d', 'store-2']
    ])

    // Another application replicates to the same tables, and follows on the same store
    for (const prefix of ['other/ns/a', 'application/ns/a']) {
      await target.claimGeneration(prefix, 1n, { followers: true })
      const { id } = await target.readFollowers(prefix)
      await target.publishFollowers(prefix, { id, revision: 0, generation: 1n, assignment: `of-${prefix}`, followers: lost })
    }

    // The command of an application gives up its own records only, whatever it is given
    deepStrictEqual(await target.abandonFollowers({ prefix: 'other/ns/a', application: 'app' }), [])
    deepStrictEqual(await target.abandonFollowers({ store: '%', application: 'app' }), [])
    deepStrictEqual(await target.abandonFollowers({ store: 'store', application: 'app' }), [])
    deepStrictEqual(await target.abandonFollowers({ store: 'store-lost', application: 'app' }), ['app/ns/a', 'app/ns/b'])
    deepStrictEqual(await target.abandonFollowers({ prefix: 'app/ns/c', application: 'app' }), ['app/ns/c'])
    deepStrictEqual(await target.abandonFollowers({ prefix: 'app/ns/e', application: 'app' }), [])
    deepStrictEqual((await target.pendingFollowers()).map(record => record.prefix).sort(), ['app/ns/d', 'application/ns/a', 'other/ns/a'])

    // The owner which published the record finds it changed
    const record = await target.readFollowers('app/ns/a')
    strictEqual(record.assignment, null)
    strictEqual(record.revision, 2)
  })

  test(`a deletion through the catalog ends the assignments of its namespace (${name})`, { skip }, async t => {
    const target = await isolatedTarget(t, backend, 'followers-tombstone')
    await target.claimGeneration('app/ns/a', 1n, { followers: true })
    const { id } = await target.readFollowers('app/ns/a')
    await target.publishFollowers('app/ns/a', { id, revision: 0, generation: 1n, assignment: 'a', followers })

    await target.deleteNamespace('app/ns/', 'catalog:1')

    strictEqual(await target.readGeneration('app/ns/a'), tombstoneGeneration)
    deepStrictEqual(await target.readFollowers('app/ns/a'), { id, revision: 2, generation: null, assignment: null, followers: null })
  })
}
