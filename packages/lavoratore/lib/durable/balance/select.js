// The choice of the objects a member moves for the rebalancer, see DurableObjectHost.moveObjects().
//
// owned are the keys of the objects of a namespace placed on the member, activity the Map of the ones in memory, by
// key, { inflight, webSockets, lastUsed, moving }, and recent the Set of those moved within the cooldown. The objects
// which are not in memory go first, since only their placement moves; then the idle ones, i.e. with no event in flight
// and no open WebSocket, the least recently used first; then the busy ones. Those being moved, and those moved within
// the cooldown, are never chosen.
//
// Moving an object in memory restores it from the replica on its new member, and closes its WebSockets. activeObjects
// says what a move made to balance the members does with them: "move" moves them all, "idle" leaves the busy ones in
// place, and "keep" leaves every object in memory in place. An evacuation, i.e. of a member which is draining, not
// promoted or of an older deployment, moves every object whatever the setting, since the member has to be emptied.
//
// Returns { selected, skipped, kept }: the keys to move, how many objects could not be chosen at all, and how many
// were left in place for being in memory, among those the count asked for.
//
// The choice is made once for the objects of a request, from their activity at that time. The member checks each
// object again with isMovable() as its move begins, since the moves before it take time; an object which becomes
// active during its own move still moves. So "idle" and "keep" are what the rebalancer aims for, not a guarantee.
export const activeObjectsModes = ['move', 'idle', 'keep']

const kInactive = 0
const kIdle = 1
const kBusy = 2

function rankOfEntry (active) {
  if (!active) {
    return kInactive
  }

  return active.inflight === 0 && active.webSockets === 0 ? kIdle : kBusy
}

function rankOf (activity, objectKey) {
  return rankOfEntry(activity.get(objectKey))
}

function highestRank ({ evacuation = true, activeObjects = 'idle' }) {
  if (evacuation) {
    return kBusy
  }

  return activeObjects === 'keep' ? kInactive : activeObjects === 'idle' ? kIdle : kBusy
}

// Whether an object can be moved now, from its entry in the activity of the member, undefined when it is not in memory
export function isMovable (active, limits) {
  return !active?.moving && rankOfEntry(active) <= highestRank(limits)
}

export function selectObjects ({ owned, activity, recent, count, evacuation = true, activeObjects = 'idle' }) {
  const candidates = owned.filter(objectKey => !recent.has(objectKey) && !activity.get(objectKey)?.moving)

  candidates.sort((a, b) => {
    return rankOf(activity, a) - rankOf(activity, b) || (activity.get(a)?.lastUsed ?? 0) - (activity.get(b)?.lastUsed ?? 0) || a.localeCompare(b)
  })

  const highest = highestRank({ evacuation, activeObjects })

  const wanted = candidates.slice(0, count)
  const selected = wanted.filter(objectKey => rankOf(activity, objectKey) <= highest)

  return { selected, skipped: owned.length - candidates.length, kept: wanted.length - selected.length }
}
