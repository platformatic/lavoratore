// The cleanup of the entries a member keeps as a follower: which ones it deletes, and which ones stay. See "When a
// follower deletes an entry" in docs/design/follower-writes.md.

// Whether an answer comes from the owner which made an assignment: the same process, whose start is computed from its
// uptime in each of its threads and varies by some milliseconds, and the same replication worker in it. A worker
// which replaced another one in the same process knows nothing of the assignments of the first: its answer is not
// one. An assignment made without the session of its worker has no owner which can answer.
export function sameOwner (a, b) {
  return a?.pid === b?.pid && Math.abs((a?.started ?? 0) - (b?.started ?? Infinity)) < 2000 && typeof a?.session === 'string' && a.session === b?.session
}

// Deletes the entries of a store which are kept for nothing, and returns the ones which stay as
// [{ objectKey, assignment, orphan }]: orphan tells whether only a takeover can end the entry, i.e. whether the owner
// which made it is gone.
//
// - inspect(entry) reads the replica of the object of an entry: see Replicator.inspectFollowed()
// - using({ member, objectKey, assignment }) asks the owner of an entry whether it uses its assignment, and resolves
//   to { inUse, owner }
// - drop({ member, objectKey, assignment }) asks a live owner to release its assignment, for a store which drains
export async function cleanupFollowed ({ store, inspect, using, drop, logger = null }) {
  const remaining = []

  for (const entry of await store.entries()) {
    const { objectKey, assignment, owner } = entry
    let state

    try {
      state = await inspect(entry)
    } catch (err) {
      logger?.debug({ err, objectKey }, 'Cannot read the replica of a Durable Object this member follows.')
      remaining.push({ objectKey, assignment, orphan: false })
      continue
    }

    // The namespace was deleted: the entry is the one of an object which is gone
    if (state.tombstone || state.deletions.some(tag => !entry.deletions.includes(tag))) {
      await store.forget({ objectKey, assignment })
      continue
    }

    const named = state.assignment === assignment

    // A takeover is done: a later owner registered, and the record does not name the assignment
    if (!named && state.generation !== null && BigInt(state.generation) > BigInt(entry.token)) {
      await store.forget({ objectKey, assignment })
      continue
    }

    // The owner which made the assignment tells whether it uses it. Another process of the same member, or another
    // replication worker of its process, knows nothing of it: its answer is not one.
    let answer = null

    try {
      answer = await using({ member: owner.member, objectKey, assignment })
    } catch (err) {
      logger?.debug({ err, objectKey, member: owner.member }, 'The owner of a Durable Object this member follows does not answer.')
    }

    const alive = answer !== null && sameOwner(answer.owner, owner)

    // A record which names the assignment keeps the entry, whatever anyone answers
    if (!named && alive && !answer.inUse) {
      // The record was read before the owner answered: the owner may have published the assignment in between, and
      // closed its database since, which is why it does not use it. From its answer on it publishes it no more, so
      // the record read now tells for good.
      let published = true

      try {
        published = (await inspect(entry)).assignment === assignment
      } catch (err) {
        logger?.debug({ err, objectKey }, 'Cannot read the replica of a Durable Object this member follows.')
      }

      if (!published) {
        await store.forget({ objectKey, assignment })
        continue
      }

      // Published by an owner which does not use it: only a takeover ends it
      remaining.push({ objectKey, assignment, orphan: true })
      continue
    }

    // An owner which answers and does not use an assignment its record names closed its database with the record
    // left as it was, e.g. after a release which failed: it has nothing to release, and only a takeover ends the entry
    const used = alive && answer.inUse

    // A live owner of a draining follower releases its assignment: its files are uploaded, then its record cleared
    if (used && store.draining) {
      Promise.resolve(drop({ member: owner.member, objectKey, assignment })).catch(() => {})
    }

    remaining.push({ objectKey, assignment, orphan: !used })
  }

  return remaining
}
