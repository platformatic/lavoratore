// What the owners of the objects tell the index of the objects of each namespace, see docs/design/objects-index.md

// The time a renewal of the leases may spend reading the size of the databases which changed, in milliseconds: the
// leases are renewed after it, and must not wait for a query of every database
export const kIndexSampleBudget = 5

// What changed, since the renewal before, in the objects whose leases are renewed: their state, the size of their
// database and their open WebSockets, which go with the renewal, so that the index costs no command of its own. The
// objects are the active instances and the records of the hibernated ones; webSocketsOf(instance) counts the open
// WebSockets of an active one.
//
// The size of a database is read from SQLite, with two queries, after each of its commits: an object which did not
// write costs nothing, and those which did are read for budget milliseconds at most. The others keep the size they
// had, and are read by the next renewals, which start from the first object this one left: start is where to start
// from, and next where the following renewal does.
//
// Returns { updates, next }, where each update is { instance, signature, update }: the signature is what the index
// has once the update is written.
export function indexUpdatesOf (instances, { webSocketsOf, start = 0, budget = kIndexSampleBudget, now = () => performance.now() }) {
  const updates = []
  const count = instances.length
  const deadline = now() + budget
  let left = null

  for (let n = 0; n < count; n++) {
    const index = (start + n) % count
    const instance = instances[index]
    const hibernated = instance.hibernated === true
    // Evicted while its owner keeps its lease: with its hibernatable WebSockets open, or dormant
    const state = hibernated ? (instance.dormant ? 'dormant' : 'hibernated') : 'active'
    let storageBytes

    if (hibernated) {
      storageBytes = instance.storageBytes ?? null
    } else if (!instance.databaseSizeStale || (left === null && now() < deadline)) {
      storageBytes = instance.committedDatabaseSize
    } else {
      left ??= index
      storageBytes = instance.lastCommittedDatabaseSize
    }

    const webSockets = hibernated ? instance.size : webSocketsOf(instance)
    const signature = `${state}|${storageBytes}|${webSockets}`

    if (instance.indexed !== signature) {
      updates.push({ instance, signature, update: { objectKey: instance.objectKey, state, storageBytes, webSockets } })
    }
  }

  return { updates, next: left ?? 0 }
}
