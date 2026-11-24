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

//
// With cold, only the objects without load are candidates, i.e. those which are not in memory and those in memory which
// nobody calls: it is how the "load" policy evens out the number of the objects, see load.js. An object in use would
// take its load to its new member, which the pass by load did not plan.
export const kColdLoad = 0.001
// The rounding of the sums of loads
const kLoadEpsilon = 1e-9
// The part of the load asked which can be left ungiven
const kLoadSlack = 0.1

export function isCold (active) {
  return !active || (active.load ?? 0) <= kColdLoad
}

//
// With inactive, only the objects which are not in memory are chosen: it is what a member which is busy receives, see
// docs/design/busy-members.md, since moving such an object changes its placement and nothing else. inMemory then
// counts the objects which would have been chosen and stay for being in memory.
export function selectObjects ({ owned, activity, recent, count, evacuation = true, activeObjects = 'idle', cold = false, inactive = false }) {
  const candidates = owned.filter(objectKey => !recent.has(objectKey) && !activity.get(objectKey)?.moving && (!cold || isCold(activity.get(objectKey))))

  if (inactive) {
    const selected = candidates.filter(objectKey => !activity.has(objectKey)).sort((a, b) => a.localeCompare(b)).slice(0, count)
    return { selected, skipped: owned.length - candidates.length, kept: 0, inMemory: Math.min(count, candidates.length) - selected.length }
  }

  candidates.sort((a, b) => {
    return rankOf(activity, a) - rankOf(activity, b) || (activity.get(a)?.lastUsed ?? 0) - (activity.get(b)?.lastUsed ?? 0) || a.localeCompare(b)
  })

  const highest = highestRank({ evacuation, activeObjects })

  const wanted = candidates.slice(0, count)
  const selected = wanted.filter(objectKey => rankOf(activity, objectKey) <= highest)

  return { selected, skipped: owned.length - candidates.length, kept: wanted.length - selected.length }
}

// The choice of the objects a saturated member moves away to make room, see docs/design/saturation-relief.md: leftOut
// is the Set of the objects it left out for lack of room, i.e. evicted to make room or refused. They go first, since
// they are the ones its clients wait for and only their placement moves; then the objects in memory nobody uses, the
// least recently used first, which leave room for the others. The objects in use stay, as activeObjects says, and the
// other objects which are not in memory are not candidates: moving them makes no room.
//
// Returns { selected, skipped, kept } as selectObjects().
export function selectRelief ({ owned, activity, recent, count, leftOut, activeObjects = 'idle' }) {
  const candidates = owned.filter(objectKey => !recent.has(objectKey) && !activity.get(objectKey)?.moving && (activity.has(objectKey) || leftOut.has(objectKey)))

  candidates.sort((a, b) => {
    return rankOf(activity, a) - rankOf(activity, b) || (activity.get(a)?.lastUsed ?? 0) - (activity.get(b)?.lastUsed ?? 0) || a.localeCompare(b)
  })

  const highest = highestRank({ evacuation: false, activeObjects })
  const wanted = candidates.slice(0, count)
  const selected = wanted.filter(objectKey => rankOf(activity, objectKey) <= highest)

  return { selected, skipped: owned.length - candidates.length, kept: wanted.length - selected.length }
}

// The choice of the objects a member moves to give away some of its load, for the "load" policy: load is the load to
// give, in cores, maxLoad the most it may give, and count the most objects to move for it. Only the objects in memory
// have a load, so the others are not candidates. The most loaded ones which fit in what is left to give go first.
// Objects do not come in the size asked: when load is still left to give, one heavier object goes too, the lightest
// which fits in maxLoad, unless half of what was asked is given already and stopping there is closer to it. The policy planned the load of
// the target from maxLoad, so it is never passed. The objects in memory are left in place as activeObjects says, see
// selectObjects(): an object with events is idle between two of them, so "idle" leaves in place the ones caught during
// an event or holding a WebSocket.
//
// Returns { selected, skipped, kept, load }: the keys to move, the candidates which could not be chosen at all, those
// left in place for being in use, and the load of the ones selected.
export function selectByLoad ({ owned, activity, recent, count, load, maxLoad = load, activeObjects = 'idle' }) {
  const limits = { evacuation: false, activeObjects }
  // The objects without load move by count, see isCold(): they are no candidates, or they would fill what the heavier
  // ones left to give, and move for nothing
  const candidates = owned.filter(objectKey => !isCold(activity.get(objectKey)))
  const eligible = candidates.filter(objectKey => !recent.has(objectKey) && !activity.get(objectKey).moving)

  eligible.sort((a, b) => activity.get(b).load - activity.get(a).load || a.localeCompare(b))

  const selected = []
  const kept = new Set()
  // What is left to give is given once it is within this of what was asked: the rest is not worth a move
  const enough = load * kLoadSlack
  let remaining = load
  let taken = 0

  const take = objectKey => {
    const entry = activity.get(objectKey)

    if (!isMovable(entry, limits)) {
      kept.add(objectKey)
      return false
    }

    selected.push(objectKey)
    remaining -= entry.load
    taken += entry.load
    return true
  }

  for (const objectKey of eligible) {
    if (selected.length >= count || remaining <= enough) {
      break
    }

    if (activity.get(objectKey).load <= remaining + kLoadEpsilon) {
      take(objectKey)
    }
  }

  // From the lightest: the first which can move is the one which passes what was asked by the least
  const heavier = selected.length < count && remaining > enough ? eligible.slice().reverse() : []

  for (const objectKey of heavier) {
    const entry = activity.get(objectKey)

    if (selected.includes(objectKey) || kept.has(objectKey) || entry.load <= remaining + kLoadEpsilon) {
      continue
    }

    if (taken + entry.load > maxLoad + kLoadEpsilon) {
      break
    }

    // Once half of what was asked is given, a heavier object goes only if it gets closer to it than stopping here.
    // Before that the member gave next to nothing, and with many idle members what is asked is less than any of its
    // objects: one within maxLoad is better than none, round after round.
    if (taken >= load / 2 && entry.load >= remaining * 2) {
      break
    }

    if (take(objectKey)) {
      break
    }
  }

  return { selected, skipped: candidates.length - eligible.length, kept: kept.size, load: taken }
}
