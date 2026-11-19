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
export const activeObjectsModes = ['move', 'idle', 'keep']

const kInactive = 0
const kIdle = 1
const kBusy = 2

function rankOf (activity, objectKey) {
  const active = activity.get(objectKey)

  if (!active) {
    return kInactive
  }

  return active.inflight === 0 && active.webSockets === 0 ? kIdle : kBusy
}

export function selectObjects ({ owned, activity, recent, count, evacuation = true, activeObjects = 'move' }) {
  const candidates = owned.filter(objectKey => !recent.has(objectKey) && !activity.get(objectKey)?.moving)

  candidates.sort((a, b) => {
    return rankOf(activity, a) - rankOf(activity, b) || (activity.get(a)?.lastUsed ?? 0) - (activity.get(b)?.lastUsed ?? 0) || a.localeCompare(b)
  })

  let highest = kBusy

  if (!evacuation) {
    highest = activeObjects === 'keep' ? kInactive : activeObjects === 'idle' ? kIdle : kBusy
  }

  const wanted = candidates.slice(0, count)
  const selected = wanted.filter(objectKey => rankOf(activity, objectKey) <= highest)

  return { selected, skipped: owned.length - candidates.length, kept: wanted.length - selected.length }
}
