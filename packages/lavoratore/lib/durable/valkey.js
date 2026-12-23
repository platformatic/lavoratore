import { ensureLoggableError } from '@platformatic/foundation'
import { createStrategy, Member, Registry } from '@platformatic/coordinator'
import { Redis } from 'iovalkey'
import { kPressureMaxAge, memberPressure } from './memory.js'
import { isRestricted } from './utilization.js'

// Every script runs atomically, so leases, fencing tokens, claims and destinations never race

// Acquires the lease, or extends it when the owner already holds it. A new owner gets a new fencing token. Only the
// member the object is placed on (KEYS[3] is its destination, ARGV[3] the member) can acquire it: after a move rebinds
// the destination, the former member cannot activate the object again. A destination without members (local placement,
// or an object which was never placed) does not restrict it.
//
// A new lease is an activation: with the index of the objects (ARGV[4] is "1"), it is written there, see
// docs/design/objects-index.md. ARGV[5] is the index of the namespace by name, ARGV[6] the one of its objects in
// memory, ARGV[7] the hash of the object, ARGV[8] its ID, ARGV[9] its name, empty when it is not known, and ARGV[10]
// the time. The entry by name is written once, and again by the first lease which knows the name.
//
// KEYS[4] is where a release leaves who released the lease, and under which token: see releaseLeaseScript. When it
// is this owner in this process (ARGV[11]) and the token is the one before the new one, i.e. nobody acquired the
// lease since, the new token is returned with that one after it. Whatever it says, it is deleted: it is the word of
// one acquisition.
//
// ARGV[12] is the ID the owner gives the lease it would acquire. The lease which is acquired keeps it, and the result
// has the ID of the lease which is held now, after the token and what it resumes (-1 for nothing): the one given, or
// the one of the lease the owner held already.
const acquireLeaseScript = `
  if redis.call('SCARD', KEYS[3]) > 0 and redis.call('SISMEMBER', KEYS[3], ARGV[3]) == 0 then
    return { -1 }
  end

  local current = redis.call('HMGET', KEYS[1], 'owner', 'token', 'id')

  if current[1] == false then
    local token = redis.call('INCR', KEYS[2])
    local released = redis.call('GET', KEYS[4])
    redis.call('DEL', KEYS[4])
    local resumed = ARGV[11] ~= '' and released == ARGV[11] .. '\\n' .. tostring(token - 1)
    redis.call('HSET', KEYS[1], 'owner', ARGV[1], 'token', token)

    if ARGV[12] ~= '' then
      redis.call('HSET', KEYS[1], 'id', ARGV[12])
    end

    redis.call('PEXPIRE', KEYS[1], ARGV[2])

    if ARGV[4] == '1' then
      local name = redis.call('HGET', ARGV[7], 'name')

      if name == false or (name == '' and ARGV[9] ~= '') then
        if name == '' then
          redis.call('ZREM', ARGV[5], '\\0' .. ARGV[8])
        end

        redis.call('ZADD', ARGV[5], 0, ARGV[9] .. '\\0' .. ARGV[8])
        redis.call('HSET', ARGV[7], 'name', ARGV[9])
      end

      redis.call('ZADD', ARGV[6], ARGV[10], ARGV[8])
      redis.call('HSET', ARGV[7], 'state', 'active', 'activatedAt', ARGV[10])
      redis.call('HDEL', ARGV[7], 'evictedAt')
    end

    if resumed then
      return { 1, token, token - 1, ARGV[12] }
    end

    return { 1, token, -1, ARGV[12] }
  end

  if current[1] == ARGV[1] then
    redis.call('PEXPIRE', KEYS[1], ARGV[2])
    return { 1, tonumber(current[2]), -1, current[3] or '' }
  end

  return { 0, current[1], redis.call('PTTL', KEYS[1]) }
`

// Extends the leases which the owner still holds, and returns the (1-based) indexes of the renewed leases, then those
// of the leases which the owner holds but whose object was moved to another member (ARGV[3]). KEYS holds the lease
// keys, then the destination key of each object. The lease of a moved object is neither extended nor deleted: its
// owner stops the object within the validity of the lease and releases it, see DurableObjectHost.
//
// The renewal carries what changed in the objects since the one before, for the index of the objects: after the
// IDs of the leases, seven values per object, i.e. its index in KEYS, its hash, its state, the size of its database
// and its open WebSockets, those two empty when they are not known, then the index of the objects in memory of its
// namespace and its ID. They are written for the leases which were renewed only.
//
// ARGV[4] has the token of each lease, separated by commas, or nothing: with them, a lease is extended only while its
// token is the one given, so that the renewal of an activation which arrives after the owner released the lease and
// acquired it again does not extend the new one. ARGV[5] has their IDs the same way, see acquireLeaseScript.
const renewLeasesScript = `
  local renewed = {}
  local moved = {}
  local held = {}
  local count = #KEYS / 2
  local tokens = nil
  local ids = nil

  if ARGV[4] ~= '' then
    tokens = {}

    for token in string.gmatch(ARGV[4], '[^,]+') do
      tokens[#tokens + 1] = token
    end
  end

  -- The ID of each lease, "-" for one without
  if ARGV[5] ~= '' then
    ids = {}

    for id in string.gmatch(ARGV[5], '[^,]+') do
      ids[#ids + 1] = id
    end
  end

  for i = 1, count do
    local lease = redis.call('HMGET', KEYS[i], 'owner', 'token', 'id')

    if lease[1] == ARGV[1] and (tokens == nil or lease[2] == tokens[i]) and (ids == nil or ids[i] == '-' or lease[3] == ids[i]) then
      local destination = KEYS[count + i]

      if redis.call('SCARD', destination) == 0 or redis.call('SISMEMBER', destination, ARGV[3]) == 1 then
        redis.call('PEXPIRE', KEYS[i], ARGV[2])
        renewed[#renewed + 1] = i
        held[i] = true
      else
        moved[#moved + 1] = i
      end
    end
  end

  for i = 6, #ARGV, 7 do
    if held[tonumber(ARGV[i])] then
      local info = ARGV[i + 1]
      redis.call('HSET', info, 'state', ARGV[i + 2])

      -- A dormant object is not in memory: it leaves the index of those which are, and comes back to it, where it
      -- was, when it wakes under the lease which was kept, which no acquisition tells
      if ARGV[i + 2] == 'dormant' then
        redis.call('ZREM', ARGV[i + 5], ARGV[i + 6])
      elseif redis.call('ZSCORE', ARGV[i + 5], ARGV[i + 6]) == false then
        redis.call('ZADD', ARGV[i + 5], tonumber(redis.call('HGET', info, 'activatedAt') or '0') or 0, ARGV[i + 6])
      end

      if ARGV[i + 3] ~= '' then
        redis.call('HSET', info, 'storageBytes', ARGV[i + 3])
      end

      if ARGV[i + 4] ~= '' then
        redis.call('HSET', info, 'webSockets', ARGV[i + 4])
      end
    end
  end

  return { renewed, moved }
`

// With the index of the objects (ARGV[2] is "1"), the object leaves the index of those in memory (ARGV[3]), and its
// hash (ARGV[4]) says that it is idle since now (ARGV[6]), with the size of its database (ARGV[7]) when it is known.
// ARGV[5] is the ID of the object.
//
// With a token (ARGV[8]), the lease is released only while it is the one of that token: the release of an activation
// which arrives after the owner acquired the lease again leaves the new one alone. With ARGV[9], who released, i.e.
// the owner and its process, it is left in KEYS[2] with the token, for ARGV[10] milliseconds: see acquireLeaseScript.
// With the ID of the lease (ARGV[11]), only while it is that lease.
const releaseLeaseScript = `
  local lease = redis.call('HMGET', KEYS[1], 'owner', 'token', 'id')

  if lease[1] == ARGV[1] and (ARGV[8] == '' or lease[2] == ARGV[8]) and (ARGV[11] == '' or lease[3] == ARGV[11]) then
    redis.call('DEL', KEYS[1])

    if ARGV[9] ~= '' then
      redis.call('SET', KEYS[2], ARGV[9] .. '\\n' .. lease[2], 'PX', ARGV[10])
    end

    if ARGV[2] == '1' then
      redis.call('ZREM', ARGV[3], ARGV[5])
      redis.call('HSET', ARGV[4], 'state', 'idle', 'evictedAt', ARGV[6], 'webSockets', '0')

      if ARGV[7] ~= '' then
        redis.call('HSET', ARGV[4], 'storageBytes', ARGV[7])
      end
    end
  end

  return 0
`

// Writes as idle an object whose owner died without releasing its lease (KEYS[1]), which expired: the object leaves
// the index of those in memory (ARGV[1]), and its hash (ARGV[2]) says that it is idle. ARGV[3] is its ID. Checked
// with the lease atomically: an object activated meanwhile is left alone. Returns whether it was repaired.
const repairObjectScript = `
  if redis.call('EXISTS', KEYS[1]) == 1 then
    return 0
  end

  redis.call('ZREM', ARGV[1], ARGV[3])

  if redis.call('EXISTS', ARGV[2]) == 1 then
    redis.call('HSET', ARGV[2], 'state', 'idle', 'webSockets', '0')
  end

  return 1
`

// Adds to the index by name (ARGV[1]) an object (ARGV[2] is its ID) which has no hash (KEYS[1]) yet, i.e. one placed
// before the index, without a name: the ID of an object does not tell its name. Returns whether it was added.
const indexObjectScript = `
  if redis.call('HEXISTS', KEYS[1], 'name') == 1 then
    return 0
  end

  redis.call('ZADD', ARGV[1], 0, '\\0' .. ARGV[2])
  redis.call('HSET', KEYS[1], 'name', '')
  redis.call('HSETNX', KEYS[1], 'state', 'idle')
  return 1
`

// Moves the fencing counter past the token stored in an object database, i.e. after the counters were lost
const raiseFenceScript = `
  if redis.call('HGET', KEYS[1], 'owner') ~= ARGV[1] then
    return false
  end

  local token = redis.call('INCR', KEYS[2])
  local minimum = tonumber(ARGV[2])

  if token < minimum then
    token = minimum
    redis.call('SET', KEYS[2], token)
  end

  redis.call('HSET', KEYS[1], 'token', token)
  return token
`

const addAlarmScript = `
  if redis.call('EXISTS', KEYS[2]) == 1 then
    return 0
  end

  redis.call('HSET', KEYS[2], 'namespace', ARGV[2], 'id', ARGV[3], 'time', ARGV[4], 'retry', 0)
  redis.call('ZADD', KEYS[1], ARGV[4], ARGV[1])
  return 1
`

const retryAlarmScript = `
  if redis.call('EXISTS', KEYS[2]) == 1 then
    redis.call('HSET', KEYS[2], 'retry', ARGV[3])
    redis.call('ZADD', KEYS[1], ARGV[2], ARGV[1])
  end

  return 0
`

// Due alarms get a score in the future, so that no other scheduler delivers them until the claim expires
const claimDueAlarmsScript = `
  local now = tonumber(ARGV[1])
  local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', now, 'LIMIT', 0, tonumber(ARGV[3]))
  local claimed = {}

  for _, objectKey in ipairs(due) do
    local alarm = redis.call('HMGET', ARGV[4] .. objectKey, 'namespace', 'id', 'time', 'retry')

    if alarm[1] then
      redis.call('ZADD', KEYS[1], now + tonumber(ARGV[2]), objectKey)
      claimed[#claimed + 1] = { objectKey, alarm[1], alarm[2], alarm[3], alarm[4] }
    else
      redis.call('ZREM', KEYS[1], objectKey)
    end
  end

  return claimed
`

// The alarm index is changed by the owner of the object, while it holds the lease with the token it knows: a delayed
// command of a former owner cannot change the alarm the new owner scheduled
const setAlarmScript = `
  if redis.call('HGET', KEYS[3], 'owner') ~= ARGV[5] or redis.call('HGET', KEYS[3], 'token') ~= ARGV[6] then
    return 0
  end

  redis.call('HSET', KEYS[2], 'namespace', ARGV[2], 'id', ARGV[3], 'time', ARGV[4], 'retry', 0)
  redis.call('ZADD', KEYS[1], ARGV[4], ARGV[1])
  return 1
`

const deleteAlarmScript = `
  if redis.call('HGET', KEYS[3], 'owner') ~= ARGV[2] or redis.call('HGET', KEYS[3], 'token') ~= ARGV[3] then
    return 0
  end

  redis.call('DEL', KEYS[2])
  redis.call('ZREM', KEYS[1], ARGV[1])
  return 1
`

// Writes the catalog unless another writer changed it since it was loaded. ARGV[1] is the loaded revision, empty when
// there was no catalog.
const commitCatalogScript = `
  local current = redis.call('HGET', KEYS[1], 'revision')

  if (current == false and ARGV[1] == '') or current == ARGV[1] then
    redis.call('HSET', KEYS[1], 'revision', ARGV[2], 'document', ARGV[3])
    return 1
  end

  return 0
`

// Moves the placement of an object from a member to another, unless the object moved meanwhile, or the target is not
// eligible anymore: the destination (KEYS[1]) must hold exactly the source (ARGV[1]), and the record of the target
// (KEYS[2]) must be live, host the namespace of the object (ARGV[3]), be promoted and not be draining. The checks and the
// update are atomic, so a move committed while the target starts draining is included in its drain, and one arriving
// afterward is refused. The owned sets of the source (KEYS[4]) and of the target (KEYS[5]) are updated with the
// destination, see indexDestinationScript. The object counts in the load of the target from now, see
// countPlacementScript.
const rebindDestinationScript = `
  local members = redis.call('SMEMBERS', KEYS[1])

  if #members ~= 1 or members[1] ~= ARGV[1] then
    return { 'moved' }
  end

  local target = redis.call('HMGET', KEYS[2], 'address', 'namespaces', 'draining', 'promoted')

  if not target[1] then
    return { 'dead' }
  end

  if target[3] == '1' then
    return { 'draining' }
  end

  if target[4] == '0' then
    return { 'unpromoted' }
  end

  if target[2] then
    local hosted = false

    for _, keyId in ipairs(cjson.decode(target[2])) do
      if keyId == ARGV[3] then
        hosted = true
      end
    end

    if not hosted then
      return { 'unhosted' }
    end
  end

  redis.call('DEL', KEYS[1])
  redis.call('SADD', KEYS[1], ARGV[2])
  redis.call('SREM', KEYS[4], ARGV[4])
  redis.call('SADD', KEYS[5], ARGV[4])
  -- Never fails the move, which is made: a load which is not a number is left to the next heartbeat
  redis.pcall('HINCRBY', KEYS[2], 'load', 1)
  local lease = redis.call('HMGET', KEYS[3], 'token', 'id')
  return { 'rebound', tonumber(lease[1]) or 0, lease[2] or '' }
`

// Counts an object which was just placed on a member (KEYS[1] is its record) in its load.
//
// The load of a member is the number of its objects in memory, which it writes with each heartbeat, every few
// seconds. Between two heartbeats the member with the lowest load is chosen for every new object, by every thread of
// every member, and each of them knows only what it sent itself: a member which just started, with no object, takes
// hundreds before its load says so. So whoever places an object adds it to the load of its member at once, in the
// record every choice reads: the next choice, of any thread, sees it. The next heartbeat of the member writes its
// real load over it, which has these objects once they are in memory.
//
// A record which expired is left alone: the field alone would create it again, without an expiry.
const countPlacementScript = `
  if redis.call('HEXISTS', KEYS[1], 'address') == 1 then
    redis.pcall('HINCRBY', KEYS[1], 'load', 1)
    return 1
  end

  return 0
`

// Deletes the placement of an object (KEYS[1]), removing it from the owned sets (ARGV[1] is their prefix) of the members
// it is placed on. ARGV[2] is the key of the object.
const deleteDestinationScript = `
  for _, memberId in ipairs(redis.call('SMEMBERS', KEYS[1])) do
    redis.call('SREM', ARGV[1] .. memberId, ARGV[2])
  end

  redis.call('DEL', KEYS[1])
  return 1
`

// Removes from the owned set of a member (KEYS[1], ARGV[1] is the member) the objects given (ARGV[3] and after) which are
// not placed on it (ARGV[2] is the prefix of the placements), atomically with the check: an object which moves back to
// the member meanwhile keeps its entry. Returns the number of entries removed.
const pruneOwnedScript = `
  local removed = 0

  for i = 3, #ARGV do
    if redis.call('SISMEMBER', ARGV[2] .. ARGV[i], ARGV[1]) == 0 then
      removed = removed + redis.call('SREM', KEYS[1], ARGV[i])
    end
  end

  return removed
`

// Indexes the placement of an object (KEYS[1]) in the owned sets of its members, "<prefix>:owned:<memberId>" (ARGV[1] is
// the prefix): the sets of the destinations of each member, which @platformatic/coordinator maintains with every binding
// (its memberIndex option) and which the scripts above maintain with every move and deletion, so that the objects of a
// member are listed without scanning every placement. The object (ARGV[2]) is added to the sets of the members it is
// placed on, and removed from those of the other members given (ARGV[3] and after), atomically with the read of the
// placement: a move committed meanwhile is not undone. Used to build the index for the placements made before it
// existed, see ValkeyRegistry.rebuildIndex().
const indexDestinationScript = `
  local members = redis.call('SMEMBERS', KEYS[1])
  local placed = {}

  for _, memberId in ipairs(members) do
    placed[memberId] = true
    redis.call('SADD', ARGV[1] .. memberId, ARGV[2])
  end

  for i = 3, #ARGV do
    if not placed[ARGV[i]] then
      redis.call('SREM', ARGV[1] .. ARGV[i], ARGV[2])
    end
  end

  return #members
`

// The member of an owner, "<memberId>#<worker>#<pid>#<thread>" (see DurableObjectHost)
function ownerMember (owner) {
  return owner.split('#')[0]
}

// Glob characters in key prefixes match literally in SCAN patterns
function escapeGlob (value) {
  return value.replace(/[*?[\]\\]/g, match => `\\${match}`)
}

// The namespaces advertised by the members are read at most this often
export const namespacesInterval = 1000

// The features of this version of Lavoratore, advertised with the record of the member so that the members can tell
// whether every live member maintains the index of the objects of each member, see ValkeyRegistry.indexSupported()
// "inactive-moves": a member asked to give objects to another gives only those which are not in memory when told to,
// see DurableObjectHost.moveObjects()
// "active-limit": the member moves at most the objects in memory a request allows, see DurableObjectHost.moveObjects()
// "objects-index": the member writes the index of the objects of each namespace, see docs/design/objects-index.md,
// unless its configuration turns it off, see featuresOf()
// "followers": the member recovers the writes a follower holds before it restores an object, and follows other
// members, see docs/design/follower-writes.md. Advertised when its configuration asks for it, see featuresOf()
export const memberFeatures = ['owned-index', 'inactive-moves', 'active-limit', 'objects-index']

// The features a member advertises with its configuration
export function featuresOf (placement, { followers = false } = {}) {
  const features = placement?.objectsIndex === false ? memberFeatures.filter(feature => feature !== 'objects-index') : memberFeatures
  return followers ? [...features, 'followers'] : features
}

// The most objects of a page of the index, and the most objects with a prefix which are read to keep the ones in
// memory, see ValkeyRegistry.listIndex()
export const kIndexPageLimit = 100
export const kIndexScanLimit = 1000
// The most objects placed on a member which are read to list those of a class, see ValkeyRegistry.listIndex()
export const kMemberScanLimit = 10000
// How many times a page of the objects in memory is read again after the objects a dead owner left were removed from it
const kRepairAttempts = 4

const kIdLength = 64

// The namespace key and the ID of an object key, "<application>/<namespace key>/<id>"
function splitObjectKey (objectKey) {
  const parts = objectKey.split('/')
  return { keyId: parts[parts.length - 2], id: parts[parts.length - 1] }
}

function numberOrNull (value) {
  if (value === null || value === undefined || value === '') {
    return null
  }

  const number = Number(value)
  return Number.isFinite(number) ? number : null
}
// What an application which does not tell its features has: it was written before they were advertised by the
// application itself
const legacyFeatures = ['owned-index']

// The claim of the build of the index is refreshed while the build runs, and expires if the builder dies
const indexClaimTtl = 30000

// Makes the draining flag of a member (KEYS[1]) follow its marker, drainingAt: a member with the marker is draining, one
// without is not, whatever a transition racing with a heartbeat left. ARGV[1] is the epoch of the drain the calling thread
// knows, or an empty string. A thread which knows a drain and finds no marker tells a resume from a record which expired
// and was written again without it: a resume leaves a tombstone (KEYS[2]) at least as recent as the drain, and anything
// else restores the marker. Returns the marker, "resumed", or an empty string when the member is not draining.
// Writes the utilization of a member in its record, only while the record is there: the record can expire or be removed
// between the heartbeat and this write, which would then create it again, without an expiry
const setUtilizationScript = `
  if redis.call('EXISTS', KEYS[1]) == 0 then
    return 0
  end

  redis.call('HSET', KEYS[1], 'utilization', ARGV[1])
  return 1
`

// Marks a member (KEYS[1]) as draining, with its marker (ARGV[1]), only while its record is there, as
// setUtilizationScript: written in a record which expired, the marker would create it again, without an expiry, and the
// member would be listed forever. That happens when a thread starts its drain after the heartbeats of the member
// stopped, i.e. at shutdown, when lavoratore-caposquadra, which writes the record, stops before a thread held by a
// request in flight. Returns 1 when the marker is written.
const setDrainingScript = `
  if redis.call('EXISTS', KEYS[1]) == 0 then
    return 0
  end

  redis.call('HSET', KEYS[1], 'drainingAt', ARGV[1], 'draining', '1')
  return 1
`

const syncDrainingScript = `
  local epoch = redis.call('HGET', KEYS[1], 'drainingAt')

  if epoch then
    redis.call('HSET', KEYS[1], 'draining', '1')
    return epoch
  end

  redis.call('HDEL', KEYS[1], 'draining')

  if ARGV[1] == '' then
    return ''
  end

  local resumed = redis.call('GET', KEYS[2])

  if resumed and tonumber(resumed) >= tonumber(ARGV[1]) then
    return 'resumed'
  end

  redis.call('HSET', KEYS[1], 'drainingAt', ARGV[1], 'draining', '1')
  return ARGV[1]
`

// Extends a claim (KEYS[1]) held by its owner (ARGV[1]) for ARGV[2] milliseconds. Returns 1, or 0 when the claim is held
// by someone else or expired.
const renewClaimScript = `
  if redis.call('GET', KEYS[1]) == ARGV[1] then
    redis.call('PEXPIRE', KEYS[1], ARGV[2])
    return 1
  end

  return 0
`

// Picks the member of a new object among those hosting its namespace, which they advertise with their records: not a
// deployment which was not applied yet, which hosts none, nor an older one which lacks the class. The records are read
// before resolving, at most once per second: a member which joined since is unknown, and not eligible until they are
// read again. Members running a version of Lavoratore which advertises nothing (null) are eligible for every namespace,
// and draining members for none; a member which is not promoted (a staged deployment) is eligible for none either. Among
// the eligible members, those of the newest deployment (the highest admission, see the catalog) are preferred, so that
// new objects go where the objects of the older deployments move, see the rebalancer. The keys of the objects are
// "<application>/<namespace key>/<id>".
//
// The members also publish the event loop utilization of their busiest thread, see utilization.js. A member which is
// busy, or whose utilization is not known, is restricted: the objects which move, with avoidRestricted, go to the
// members which are not, and to a restricted one only when there is no other. The placement of new objects does not
// look at it. The move of an object which is not in memory, with inactive, changes its placement and nothing else:
// it avoids the members which are busy, and not those whose utilization is not known, i.e. which just started.
export class NamespaceStrategy {
  #strategy
  #members
  #busyUtilization
  // The member chosen for each new object, by destination, until its placement is known: see chosen()
  #chosen

  constructor (strategy, members, busyUtilization = 0.8) {
    this.#strategy = typeof strategy === 'object' && strategy !== null ? strategy : createStrategy(strategy ?? 'least-loaded')
    this.#members = members
    this.#busyUtilization = busyUtilization
    this.#chosen = new Map()
  }

  // The member this strategy chose for a new object, once: null when the object was placed already, and nothing was
  // chosen
  chosen (destinationId) {
    const memberId = this.#chosen.get(destinationId) ?? null
    this.#chosen.delete(destinationId)
    return memberId
  }

  // Whether a member is sent no work it would have to do at once: it is busy, or its utilization is not known
  isRestricted (memberId) {
    return isRestricted(this.#members.get(memberId)?.utilization, this.#busyUtilization)
  }

  // refused are members which would not take the object, i.e. they restore too much already, and prefer one to choose
  // if it is eligible, i.e. the one the object waits on. Both apply after the deployment is chosen: an object refused by
  // the members of the newest deployment does not go to an older one, it has no member to go to.
  pick (candidates, ctx) {
    const keyId = ctx.destinationId?.split('/')[1]
    const eligible = keyId === undefined ? candidates : newest(candidates.filter(candidate => this.#hosts(candidate.memberId, keyId)), this.#members)
    const open = ctx.refused?.length > 0 ? eligible.filter(candidate => !ctx.refused.includes(candidate.memberId)) : eligible
    const preferredOf = candidates => (ctx.prefer ? candidates.find(candidate => candidate.memberId === ctx.prefer) : undefined)

    if (!ctx.avoidRestricted) {
      const picked = preferredOf(open) ?? this.#strategy.pick(open, ctx)

      // Asked by the coordinator, which is about to place the object there
      if (ctx.avoidRestricted === undefined && ctx.destinationId !== undefined && picked) {
        this.#chosen.set(ctx.destinationId, picked.memberId)
      }

      return picked
    }

    // The members which are not restricted come first, chosen by the strategy; then the restricted ones, from the
    // lowest utilization, those whose utilization is not known last. With restrictedOnly, only the latter. With
    // inactive, a member whose utilization is not known is not restricted.
    const avoided = ctx.inactive
      ? candidate => Number.isFinite(this.#members.get(candidate.memberId)?.utilization) && this.isRestricted(candidate.memberId)
      : candidate => this.isRestricted(candidate.memberId)
    const free = ctx.restrictedOnly ? [] : open.filter(candidate => !avoided(candidate))

    if (free.length > 0) {
      return preferredOf(free) ?? this.#strategy.pick(free, ctx)
    }

    const utilizationOf = candidate => this.#members.get(candidate.memberId)?.utilization ?? Infinity
    const restricted = open.filter(avoided).sort((a, b) => utilizationOf(a) - utilizationOf(b) || a.memberId.localeCompare(b.memberId))
    return preferredOf(restricted) ?? restricted[0] ?? null
  }

  #hosts (memberId, keyId) {
    const record = this.#members.get(memberId)

    if (record === undefined || !record.promoted) {
      return false
    }

    return record.hosted === null || record.hosted.has(keyId)
  }
}

// The members of the newest deployment among the given ones, see NamespaceStrategy. Members which advertise no
// deployment count as the oldest one.
function newest (candidates, members) {
  let highest = -1

  for (const candidate of candidates) {
    highest = Math.max(highest, members.get(candidate.memberId)?.admission ?? 0)
  }

  return candidates.filter(candidate => (members.get(candidate.memberId)?.admission ?? 0) === highest)
}

// The utilization of a member as its record has it: not known when it is empty, missing, or not a number
function parseUtilization (value) {
  if (value === null || value === undefined || value === '') {
    return null
  }

  const utilization = Number(value)
  return Number.isFinite(utilization) ? utilization : null
}

// The process running this thread, as { pid, started }, the start time in milliseconds: it tells a restart of the Watt
// instance from the restart of one of its threads, see DurableObjectHost.start(). The threads of a process compute its
// start time within milliseconds of each other, see sameIncarnation()
// How long the registry remembers who released a lease: past it, the owner which comes back activates in full
const releasedLifetime = 3600000

function releasedBy (owner, incarnation) {
  return `${owner}\n${incarnation}`
}

export function processIncarnation () {
  return { pid: process.pid, started: Math.round(Date.now() - process.uptime() * 1000) }
}

export function sameIncarnation (a, b) {
  return a !== null && b !== null && a.pid === b.pid && Math.abs(a.started - b.started) < 2000
}

// The registry used for multi-node placement. Members and destinations are managed by @platformatic/coordinator, under
// the "<keyPrefix>:<application>" prefix, so coordinator registries can read them. Leases, fencing counters and the
// alarm index are stored next to them, using the same connection, which can be shared with other registries.
export class ValkeyRegistry {
  #redis
  #logger
  #ownsRedis
  #prefix
  #coordinator
  #member
  #promoted
  #drainEpoch
  #onResume
  #members
  #draining
  #namespacesAt
  #namespacesLoading
  #strategy
  #getUtilization
  #application
  #objectsIndex

  // busyUtilization is the event loop utilization above which a member is busy, see NamespaceStrategy. With
  // objectsIndex, the leases write the index of the objects of each namespace, see docs/design/objects-index.md
  constructor ({ url, redis, keyPrefix, application, strategy, commandTimeout, logger, busyUtilization = 0.8, objectsIndex = false }) {
    this.#prefix = `${keyPrefix}:${application}`
    this.#application = application
    this.#objectsIndex = objectsIndex
    this.#ownsRedis = !redis
    this.#redis = redis ?? ValkeyRegistry.connect(url, commandTimeout, logger)
    this.#logger = logger

    this.#redis.defineCommand('doAcquireLease', { numberOfKeys: 4, lua: acquireLeaseScript })
    this.#redis.defineCommand('doRenewLeases', { lua: renewLeasesScript })
    this.#redis.defineCommand('doReleaseLease', { numberOfKeys: 2, lua: releaseLeaseScript })
    this.#redis.defineCommand('doRepairObject', { numberOfKeys: 1, lua: repairObjectScript })
    this.#redis.defineCommand('doIndexObject', { numberOfKeys: 1, lua: indexObjectScript })
    this.#redis.defineCommand('doRaiseFence', { numberOfKeys: 2, lua: raiseFenceScript })
    this.#redis.defineCommand('doSetAlarm', { numberOfKeys: 3, lua: setAlarmScript })
    this.#redis.defineCommand('doDeleteAlarm', { numberOfKeys: 3, lua: deleteAlarmScript })
    this.#redis.defineCommand('doAddAlarm', { numberOfKeys: 2, lua: addAlarmScript })
    this.#redis.defineCommand('doRetryAlarm', { numberOfKeys: 2, lua: retryAlarmScript })
    this.#redis.defineCommand('doClaimDueAlarms', { numberOfKeys: 1, lua: claimDueAlarmsScript })
    this.#redis.defineCommand('doCommitCatalog', { numberOfKeys: 1, lua: commitCatalogScript })
    this.#redis.defineCommand('doRebindDestination', { numberOfKeys: 5, lua: rebindDestinationScript })
    this.#redis.defineCommand('doCountPlacement', { numberOfKeys: 1, lua: countPlacementScript })
    this.#redis.defineCommand('doDeleteDestination', { numberOfKeys: 1, lua: deleteDestinationScript })
    this.#redis.defineCommand('doIndexDestination', { numberOfKeys: 1, lua: indexDestinationScript })
    this.#redis.defineCommand('doPruneOwned', { numberOfKeys: 1, lua: pruneOwnedScript })
    this.#redis.defineCommand('doRenewClaim', { numberOfKeys: 1, lua: renewClaimScript })
    this.#redis.defineCommand('doSetDraining', { numberOfKeys: 1, lua: setDrainingScript })
    this.#redis.defineCommand('doSyncDraining', { numberOfKeys: 2, lua: syncDrainingScript })
    this.#redis.defineCommand('doSetUtilization', { numberOfKeys: 1, lua: setUtilizationScript })

    this.#member = null
    this.#promoted = true
    this.#drainEpoch = null
    this.#onResume = null
    this.#members = new Map()
    this.#draining = new Set()
    this.#namespacesAt = 0
    this.#namespacesLoading = null

    // ClusterNode caches the owners, and only logs reassignments once
    this.#strategy = new NamespaceStrategy(strategy, this.#members, busyUtilization)
    this.#getUtilization = null
    // The coordinator maintains the owned sets with every binding, see indexDestinationScript
    this.#coordinator = new Registry({ redis: this.#redis, keyPrefix: this.#prefix, strategy: this.#strategy, cache: false, memberIndex: true })
  }

  // Commands must fail quickly when Valkey is unreachable: lease renewals cannot wait longer than the lease
  static connect (url, commandTimeout, logger) {
    const redis = new Redis(url, {
      commandTimeout,
      maxRetriesPerRequest: 1,
      retryStrategy: times => Math.min(times * 100, 1000)
    })

    let lastError = 0

    redis.on('error', err => {
      // Reconnection errors are reported at most every 10 seconds
      if (Date.now() - lastError > 10000) {
        lastError = Date.now()
        logger.warn({ err: ensureLoggableError(err) }, 'Cannot connect to Valkey.')
      }
    })

    return redis
  }

  // Returns a coordinator Member sharing this connection, whose heartbeats keep its record alive, see heartbeat(). This
  // registry holds whether the member is draining, see setMemberDraining(), and whether it is promoted, from the
  // configuration of its process until it is promoted, see setMemberPromoted(): the Member itself never writes the
  // draining flag, so that no thread writes a stale one.
  //
  // getUtilization() gives the event loop utilization of the busiest thread of the member, or null when it is not
  // known, see memberUtilization(): it is published with every heartbeat.
  member ({ memberId, address, ttl, getLoad, promoted = true, getUtilization = null }) {
    this.#member = new Member({ redis: this.#redis, keyPrefix: this.#prefix, memberId, address, ttl, getLoad, memberIndex: true })
    this.#promoted = promoted
    this.#getUtilization = getUtilization
    return this.#member
  }

  // Refreshes the record of the Member of this thread, and the state of its process in it, before the Member makes the
  // record live: a record is never live without the process which runs it and whether it is promoted. The record left by
  // a previous process of the Watt instance, told by its PID and start time, is taken over: its draining flag is cleared
  // and whether the member is promoted comes from the configuration again, see setMemberIncarnation(). A record which
  // expired meanwhile, for instance while Valkey was unreachable, is written again with the state this thread knows, so
  // that a member which is draining or not promoted stays so; a promotion written meanwhile by another thread stands.
  //
  // The record can be marked as draining, or promoted, by another thread of the member, by the command or by the
  // caposquadra, which this thread does not know: a thread which finds the record of its own process draining keeps it
  // so, and one which finds it promoted is promoted from then on, so that it never writes the record unpromoted again.
  //
  // Whether the member is draining is told by its marker, drainingAt, written with the flag when it starts draining and
  // removed with it when it resumes, see setMemberDraining(). Nothing else writes the flag: every heartbeat makes it
  // follow the marker, atomically (syncDrainingScript), which repairs whatever a transition racing with a heartbeat
  // left, and reads the marker as the epoch of the drain this thread knows. A thread which finds the marker gone while
  // it knew a drain resumes, i.e. stops the drain it runs, see onResume().
  async heartbeat () {
    const memberId = this.#member.memberId
    const key = this.#memberKey(memberId)
    const current = processIncarnation()
    const [pid, started, promoted] = await this.#redis.hmget(key, 'pid', 'started', 'promoted')
    const previous = pid === null ? null : { pid: Number(pid), started: Number(started) }

    if (sameIncarnation(previous, current)) {
      if (promoted !== '0') {
        this.#promoted = true
      }
    } else {
      await this.setMemberIncarnation(memberId, current, { promoted: this.#promoted, expired: previous === null })
    }

    // A record which expired is written again with the drain this thread knows, unless the member resumed since
    const epoch = await this.#redis.doSyncDraining(key, this.#resumedKey(memberId), this.#drainEpoch ?? '')

    if (epoch === 'resumed') {
      this.#drainEpoch = null
      await this.#onResume?.()
    } else if (epoch !== '') {
      this.#drainEpoch = epoch
    }

    await this.#member.heartbeat()

    // After the heartbeat, which writes the record and its expiry: an empty value says that it is not known. The record
    // is refreshed whatever the threads of the member could tell, see DurableObjectHost. It is written only in a record
    // which is there, see setUtilizationScript.
    if (this.#getUtilization) {
      const utilization = this.#getUtilization()
      await this.#redis.doSetUtilization(key, Number.isFinite(utilization) ? String(utilization) : '')
    }
  }

  // Called when a heartbeat finds that the member resumed, i.e. its marker is gone, while this thread knew a drain: the
  // thread stops the drain it runs, if any, see DurableObjectHost.resumeMember()
  onResume (fn) {
    this.#onResume = fn
  }

  // Returns { token } when the lease is acquired (or already held by the owner), { owner, expiresAt } when another owner
  // holds it, and { misrouted: true } when the object is placed on another member than the owner's. name is the name
  // of the object, when the owner knows it, for the index of the objects.
  //
  // With incarnation, the process of the owner, the result also has resumes, the token of the lease before, when the
  // one which released it is this owner in this process and nobody acquired the lease since: see LocalRegistry.
  //
  // With lease, an ID for the lease it would acquire, the result has the ID of the lease which is held now, as
  // LocalRegistry.acquireLease().
  async acquireLease (objectKey, owner, ttl, memberId = ownerMember(owner), { name = null, incarnation = null, lease: id = null } = {}) {
    const index = ['0', '', '', '', '', '', '']

    if (this.#objectsIndex) {
      const { keyId, id } = splitObjectKey(objectKey)
      index.splice(0, index.length, '1', this.#namesKey(keyId), this.#activeKey(keyId), this.#infoKey(objectKey), id, name ?? '', Date.now())
    }

    const [acquired, value, extra, held] = await this.#redis.doAcquireLease(this.#leaseKey(objectKey), this.#fenceKey(objectKey), this.#destinationKey(objectKey), this.#releasedKey(objectKey), owner, ttl, memberId, ...index, incarnation === null ? '' : releasedBy(owner, incarnation), id ?? '')

    if (acquired === -1) {
      return { misrouted: true }
    }

    if (acquired !== 1) {
      return { owner: value, expiresAt: Date.now() + Math.max(extra, 0) }
    }

    const lease = extra >= 0 ? { token: value, resumes: extra } : { token: value }
    return id === null ? lease : { ...lease, lease: held === '' ? null : held }
  }

  // Extends the leases of the owner. Returns { renewed, moved }: the keys of the objects whose lease was extended, and
  // those of the objects whose lease the owner still holds, but which were moved to another member.
  //
  // updates is what changed in some of the objects since the renewal before, for the index of the objects, as
  // { objectKey, state, storageBytes, webSockets }, where the last two are null when they are not known. They are
  // written with the leases, for those which were renewed.
  //
  // tokens, one for each of objectKeys, extends each lease only while its token is the one given.
  // leases, their IDs, null for one without, only while its ID is the one given.
  async renewLeases (owner, ttl, objectKeys, memberId = ownerMember(owner), updates = [], tokens = null, leases = null) {
    if (objectKeys.length === 0) {
      return { renewed: new Set(), moved: new Set() }
    }

    const keys = [...objectKeys.map(key => this.#leaseKey(key)), ...objectKeys.map(key => this.#destinationKey(key))]
    const changes = []

    if (this.#objectsIndex && updates.length > 0) {
      const indexes = new Map(objectKeys.map((key, i) => [key, i + 1]))

      for (const { objectKey, state, storageBytes = null, webSockets = null } of updates) {
        const index = indexes.get(objectKey)

        if (index !== undefined) {
          const { keyId, id } = splitObjectKey(objectKey)
          changes.push(index, this.#infoKey(objectKey), state, storageBytes ?? '', webSockets ?? '', this.#activeKey(keyId), id)
        }
      }
    }

    const [renewed, moved] = await this.#redis.doRenewLeases(keys.length, ...keys, owner, ttl, memberId, tokens === null ? '' : tokens.join(','), leases === null ? '' : leases.map(id => id ?? '-').join(','), ...changes)
    return { renewed: new Set(renewed.map(index => objectKeys[index - 1])), moved: new Set(moved.map(index => objectKeys[index - 1])) }
  }

  // The lease of an object, as { owner, token } (the owner is a thread of a member), or null when the object is not
  // active
  async getLease (objectKey) {
    const [owner, token] = await this.#redis.hmget(this.#leaseKey(objectKey), 'owner', 'token')
    return owner === null ? null : { owner, token: Number(token) }
  }

  // storageBytes is the size of the database of the object when it left memory, when the owner knows it, for the
  // index of the objects
  //
  // With token, the lease is released only while it is the one of that token. With incarnation, the process of the
  // owner, the registry remembers who released, for acquireLease().
  // With lease, its ID, only while it is that lease.
  async releaseLease (objectKey, owner, { storageBytes = null, token = null, incarnation = null, lease: id = null } = {}) {
    const index = ['0', '', '', '', '', '']

    if (this.#objectsIndex) {
      const { keyId, id } = splitObjectKey(objectKey)
      index.splice(0, index.length, '1', this.#activeKey(keyId), this.#infoKey(objectKey), id, Date.now(), storageBytes ?? '')
    }

    await this.#redis.doReleaseLease(this.#leaseKey(objectKey), this.#releasedKey(objectKey), owner, ...index, token ?? '', incarnation === null ? '' : releasedBy(owner, incarnation), releasedLifetime, id ?? '')
  }

  // Whether this registry writes the index of the objects, see docs/design/objects-index.md
  get objectsIndex () {
    return this.#objectsIndex
  }

  // Whether every live member writes the index of the objects: while one does not, the objects it activates are
  // missing or late in the index
  async objectsIndexComplete () {
    const members = await this.listLiveMembers()
    const pipeline = this.#redis.pipeline()

    for (const { memberId } of members) {
      pipeline.hget(this.#memberKey(memberId), 'features')
    }

    for (const [err, features] of await pipeline.exec()) {
      if (err) {
        throw err
      }

      if (features === null || !JSON.parse(features).includes('objects-index')) {
        return false
      }
    }

    return members.length > 0
  }

  // How many objects each namespace has, from the index, as a Map of the key of the namespace to { total, inMemory }:
  // total counts the objects which were ever activated, inMemory those the index has in memory. It reads two counters
  // per namespace and no object, so an object left in memory by an owner which died is counted until a page which
  // lists it repairs it, see listIndex().
  async countIndex (keyIds) {
    const counts = new Map()

    if (keyIds.length === 0) {
      return counts
    }

    const pipeline = this.#redis.pipeline()

    for (const keyId of keyIds) {
      pipeline.zcard(this.#namesKey(keyId)).zcard(this.#activeKey(keyId))
    }

    const answers = await pipeline.exec()

    for (let i = 0; i < keyIds.length; i++) {
      const [[totalErr, total], [activeErr, inMemory]] = answers.slice(i * 2, i * 2 + 2)

      if (totalErr || activeErr) {
        throw totalErr ?? activeErr
      }

      counts.set(keyIds[i], { total, inMemory })
    }

    return counts
  }

  // A page of the objects of a namespace (keyId is its key), from the index, see docs/design/objects-index.md.
  //
  // Without inMemory the objects are read by name: all of them, or those whose name starts with prefix. With it, the
  // objects in memory are read by activation, the newest first; with a prefix too, the first kIndexScanLimit objects
  // with the prefix are read by name, and the ones in memory are kept: truncated tells that there were more. An id
  // answers for that object alone.
  //
  // Returns { total, inMemory, truncated, nextOffset, objects }: total is the number of the objects which match,
  // inMemory the number of the objects of the namespace which are in memory, nextOffset the offset of the page after
  // this one, null when there is none, and each object is { id, name, memberId, state,
  // storageBytes, webSockets, activatedAt, evictedAt }, where the state is "active", "hibernated" or "idle", the member
  // is the one the object is placed on, and what is not known is null.
  //
  // With memberId, the objects of the namespace which are placed on that member are listed, in memory or not, by ID:
  // they are read from the set of the objects of the member, which has no order and no names, so prefix and inMemory
  // do not apply, and at most kMemberScanLimit objects of the member are read: truncated tells that it has more.
  // total then counts the objects of the namespace in that set, the same on every page: an object which moved away
  // and is still there is counted, and not listed.
  //
  // An object which is in memory by the index, and has no lease, was left so by an owner which died: it is written as
  // idle, and returned as such.
  async listIndex ({ keyId, prefix = null, id = null, inMemory = false, memberId = null, offset = 0, limit = 20 }) {
    const names = this.#namesKey(keyId)
    const active = this.#activeKey(keyId)
    const max = Math.min(Math.max(Math.trunc(limit) || 0, 1), kIndexPageLimit)
    const from = Math.max(Math.trunc(offset) || 0, 0)
    const byPrefix = typeof prefix === 'string' && prefix !== ''
    const [[cardErr, card], [activeErr, activeCard]] = await this.#redis.pipeline().zcard(names).zcard(active).exec()

    if (cardErr || activeErr) {
      throw cardErr ?? activeErr
    }

    let ids
    let total = null
    let truncated = false
    // How many objects the pages are cut from, when it is not the total: some of them are left out once they are read
    let population = null

    if (id !== null) {
      ids = [id]
    } else if (memberId !== null) {
      const owned = await this.#scanOwned(memberId)
      const placed = []

      for (const objectKey of owned.objectKeys) {
        const object = splitObjectKey(objectKey)

        if (object.keyId === keyId) {
          placed.push(object.id)
        }
      }

      truncated = owned.truncated
      total = placed.length
      population = placed.length
      ids = placed.sort().slice(from, from + max)
    } else if (byPrefix) {
      // The names are ordered by their bytes, and no byte of a name is 0xff
      const min = `[${prefix}`
      const end = Buffer.concat([Buffer.from(`[${prefix}`), Buffer.from([0xff])])

      if (inMemory) {
        const entries = await this.#redis.zrangebylex(names, min, end, 'LIMIT', 0, kIndexScanLimit + 1)
        truncated = entries.length > kIndexScanLimit
        const scanned = entries.slice(0, kIndexScanLimit).map(entry => entry.slice(-kIdLength))
        const pipeline = this.#redis.pipeline()

        for (const scannedId of scanned) {
          const scannedKey = `${this.#application}/${keyId}/${scannedId}`
          pipeline.zscore(active, scannedId).exists(this.#leaseKey(scannedKey)).hget(this.#infoKey(scannedKey), 'state')
        }

        // In memory are the objects with a lease, but the dormant ones, whose owner keeps the lease of an object it
        // evicted. Those the index has in memory without one were left by an owner
        // which died: they are repaired here, before the page is cut, so that it has no idle object and counts none
        const answers = scanned.length > 0 ? await pipeline.exec() : []
        const kept = []
        const dead = []

        for (let i = 0; i < scanned.length; i++) {
          const [[scoreErr, score], [leaseErr, held], [stateErr, state]] = answers.slice(i * 3, i * 3 + 3)

          if (scoreErr || leaseErr || stateErr) {
            throw scoreErr ?? leaseErr ?? stateErr
          }

          if (held === 1) {
            if (state !== 'dormant') {
              kept.push(scanned[i])
            }
          } else if (score !== null) {
            dead.push(`${this.#application}/${keyId}/${scanned[i]}`)
          }
        }

        if (dead.length > 0) {
          await this.#repairObjects(keyId, dead)
        }

        total = kept.length
        ids = kept.slice(from, from + max)
      } else {
        total = await this.#redis.zlexcount(names, min, end)
        ids = (await this.#redis.zrangebylex(names, min, end, 'LIMIT', from, max)).map(entry => entry.slice(-kIdLength))
      }
    } else if (inMemory) {
      total = activeCard
      ids = await this.#redis.zrevrange(active, from, from + max - 1)
    } else {
      total = card
      ids = (await this.#redis.zrange(names, from, from + max - 1)).map(entry => entry.slice(-kIdLength))
    }

    // The objects in memory are read by their rank, and the repair of those a dead owner left removes them from the
    // ranks: the page is read again after a repair, a few times, so that it holds objects which are in memory. The
    // objects which are not are left out of it, and nextOffset is where the page after this one starts, counting
    // what was removed: a caller which follows it misses no object, even when a page comes back short, or empty.
    const ranked = id === null && memberId === null && !byPrefix && inMemory
    let objects
    let repaired
    let dead
    let changed = false

    for (let attempt = 1; ; attempt++) {
      ;({ objects, repaired, dead } = await this.#readObjects(keyId, ids, { placeholders: memberId !== null }))

      if (!ranked || repaired === 0) {
        break
      }

      changed = true
      total = await this.#redis.zcard(active)

      if (attempt === kRepairAttempts) {
        break
      }

      ids = await this.#redis.zrevrange(active, from, from + max - 1)
    }

    // Where the page after this one starts, in what the pages are cut from: null after the last one. It does not
    // follow the objects returned, nor their count: a page can lose objects once they are read, i.e. those which
    // moved to another member, and still have others after it.
    let nextOffset = from + ids.length

    if (inMemory && id === null && memberId === null) {
      const live = objects.filter(object => object.state !== 'idle' && object.state !== 'dormant')

      // The objects removed from the ranks do not count, those which could not be removed still do
      if (ranked) {
        nextOffset = from + live.length + (dead - repaired)
      }

      objects = live
    }

    // The objects of a member are those placed on it when they are read: one which moved meanwhile, or whose entry in
    // the set of the member is stale, is not listed. The total stays the number of the objects of the namespace in
    // the set of the member, which the pages are cut from: it is the same on every page, and can count objects which
    // are not listed.
    if (memberId !== null) {
      objects = objects.filter(object => object.memberId === memberId)

      if (id !== null) {
        total = objects.length
      }
    } else if (id !== null) {
      total = objects.length
    }

    if (id !== null || nextOffset >= (population ?? total)) {
      nextOffset = null
    }

    return { total, inMemory: changed ? total : activeCard, truncated, nextOffset, objects }
  }

  // The objects of a namespace with the given IDs, as listIndex() returns them, as { objects, repaired, dead }: dead
  // counts those the index had in memory without a lease, and repaired those of them written as idle. An object the index does not have is left out, or, with
  // placeholders, returned with what is known of it, i.e. its placement and whether it has a lease: it was placed and
  // never activated, as when its first activation was refused.
  async #readObjects (keyId, ids, { placeholders = false } = {}) {
    if (ids.length === 0) {
      return { objects: [], repaired: 0, dead: 0 }
    }

    const pipeline = this.#redis.pipeline()
    const objectKeys = ids.map(id => `${this.#application}/${keyId}/${id}`)

    for (const objectKey of objectKeys) {
      pipeline.hgetall(this.#infoKey(objectKey)).smembers(this.#destinationKey(objectKey)).hget(this.#leaseKey(objectKey), 'owner').zscore(this.#activeKey(keyId), splitObjectKey(objectKey).id)
    }

    const results = await pipeline.exec()
    const objects = []
    const dead = []

    for (let i = 0; i < ids.length; i++) {
      const [[infoErr, info], [membersErr, members], [leaseErr, owner], [activeErr, score]] = results.slice(i * 4, i * 4 + 4)

      if (infoErr || membersErr || leaseErr || activeErr) {
        throw infoErr ?? membersErr ?? leaseErr ?? activeErr
      }

      if (info.name === undefined) {
        if (placeholders) {
          objects.push({ id: ids[i], name: null, memberId: members[0] ?? null, state: owner === null ? 'idle' : 'active', storageBytes: null, webSockets: 0, activatedAt: null, evictedAt: null })
        }

        continue
      }

      // A lease tells that the object is in memory, whatever its hash says: its owner can run a version of
      // Lavoratore which does not write it
      const state = owner === null ? 'idle' : info.state === 'hibernated' || info.state === 'dormant' ? info.state : 'active'

      if (owner === null && (info.state !== 'idle' || score !== null)) {
        dead.push(objectKeys[i])
      }

      objects.push({
        id: ids[i],
        name: info.name === '' ? null : info.name,
        memberId: members[0] ?? null,
        state,
        storageBytes: numberOrNull(info.storageBytes),
        webSockets: state === 'idle' ? 0 : (numberOrNull(info.webSockets) ?? 0),
        activatedAt: numberOrNull(info.activatedAt),
        evictedAt: state === 'idle' ? numberOrNull(info.evictedAt) : null
      })
    }

    let repaired = 0

    if (dead.length > 0) {
      try {
        repaired = await this.#repairObjects(keyId, dead)
      } catch (err) {
        this.#logger?.debug({ err: ensureLoggableError(err) }, 'Cannot repair the index of the Durable Objects.')
      }
    }

    return { objects, repaired, dead: dead.length }
  }

  // Writes as idle the objects without a lease, see repairObjectScript. Returns how many were.
  async #repairObjects (keyId, objectKeys) {
    const pipeline = this.#redis.pipeline()

    for (const objectKey of objectKeys) {
      pipeline.doRepairObject(this.#leaseKey(objectKey), this.#activeKey(keyId), this.#infoKey(objectKey), splitObjectKey(objectKey).id)
    }

    let repaired = 0

    for (const [err, result] of await pipeline.exec()) {
      if (err) {
        throw err
      }

      repaired += result
    }

    return repaired
  }

  // The keys of the objects placed on a member, read from its set up to kMemberScanLimit entries, in no order, as
  // { objectKeys, truncated }: the set of a member can hold every object it was ever given, and is never read whole
  async #scanOwned (memberId) {
    const objectKeys = new Set()
    let cursor = '0'
    let scanned = 0

    do {
      const [next, keys] = await this.#redis.sscan(this.#ownedKey(memberId), cursor, 'COUNT', 1000)
      cursor = next
      scanned += keys.length

      for (const key of keys) {
        objectKeys.add(key)
      }
    } while (cursor !== '0' && scanned < kMemberScanLimit)

    return { objectKeys, truncated: cursor !== '0' }
  }

  // The live members with what is placed on each, as { memberId, address, placed, inMemory, promoted, draining,
  // utilization, room, giving, deployment, features }: placed counts the objects placed on the member, from its owned
  // set, and inMemory the ones it has in memory, i.e. its load. room is the number of objects the member can still
  // take in memory, null when it has no cap or does not tell, and giving the objects it has to give away for lack of
  // room, see memberPressure(): a member which gives, or has no room, is saturated. saturation is the one of its
  // fullest thread, see Saturation in memory.js, null when the member does not tell.
  //
  // With memberId, only that member is returned, with placedByNamespace too: the objects placed on it counted by
  // namespace key, from its set, read up to kMemberScanLimit entries: placedPartial tells that the member has more
  // objects than those counted.
  async membersStatus ({ memberId: only = null } = {}) {
    const members = (await this.listLiveMembers()).filter(member => only === null || member.memberId === only)
    const pipeline = this.#redis.pipeline()

    for (const { memberId } of members) {
      pipeline.scard(this.#ownedKey(memberId))
    }

    const counts = members.length > 0 ? await pipeline.exec() : []
    const status = []

    const countByNamespace = async memberId => {
      const { objectKeys, truncated } = await this.#scanOwned(memberId)
      const counts = {}

      for (const objectKey of objectKeys) {
        const { keyId } = splitObjectKey(objectKey)
        counts[keyId] = (counts[keyId] ?? 0) + 1
      }

      return { placedByNamespace: counts, placedPartial: truncated }
    }

    for (let i = 0; i < members.length; i++) {
      const { memberId, address, load } = members[i]
      const record = await this.getMember(memberId)

      if (counts[i][0]) {
        throw counts[i][0]
      }

      // The record expired meanwhile
      if (record === null) {
        continue
      }

      const threads = await this.#readPressures(memberId)
      const pressure = memberPressure(threads)
      const now = Date.now()
      let saturation = null
      let giving = 0

      for (const thread of threads) {
        if (thread && now - thread.at <= kPressureMaxAge && Number.isFinite(thread.saturation)) {
          saturation = Math.max(saturation ?? 0, thread.saturation)
        }
      }

      for (const count of Object.values(pressure?.give ?? {})) {
        giving += count
      }

      status.push({
        memberId,
        address,
        placed: Number(counts[i][1]) || 0,
        inMemory: Number(load) || 0,
        promoted: record.promoted,
        draining: record.draining,
        utilization: record.utilization,
        room: pressure !== null && Number.isFinite(pressure.room) ? pressure.room : null,
        giving,
        saturation,
        deployment: record.deployment,
        features: record.features,
        ...(only === null ? {} : await countByNamespace(memberId))
      })
    }

    return status.sort((a, b) => a.memberId.localeCompare(b.memberId))
  }

  // The time Valkey takes to answer, in milliseconds
  async ping () {
    const start = process.hrtime.bigint()
    await this.#redis.ping()
    return Number(process.hrtime.bigint() - start) / 1e6
  }

  // Returns the new token, or null when the owner does not hold the lease anymore
  async raiseFence (objectKey, owner, minimum) {
    return this.#redis.doRaiseFence(this.#leaseKey(objectKey), this.#fenceKey(objectKey), owner, minimum)
  }

  // Sets the alarm of an object, for its owner: returns false when the lease is not held by the owner with the token,
  // and nothing was changed
  async setAlarm ({ objectKey, namespace, id, owner, token }, time) {
    const set = await this.#redis.doSetAlarm(this.#alarmsKey(), this.#alarmKey(objectKey), this.#leaseKey(objectKey), objectKey, namespace, id, time, owner, String(token))
    return set === 1
  }

  // Adds the alarm unless the object already has an entry, which the host keeps current. Returns true when added.
  async addAlarm ({ objectKey, namespace, id }, time) {
    return (await this.#redis.doAddAlarm(this.#alarmsKey(), this.#alarmKey(objectKey), objectKey, namespace, id, time)) === 1
  }

  // Deletes the alarm of an object. With the lease of its owner, as setAlarm(); without, i.e. for a deleted object,
  // unconditionally.
  async deleteAlarm (objectKey, lease = null) {
    if (lease === null) {
      await this.#redis.multi().del(this.#alarmKey(objectKey)).zrem(this.#alarmsKey(), objectKey).exec()
      return true
    }

    const deleted = await this.#redis.doDeleteAlarm(this.#alarmsKey(), this.#alarmKey(objectKey), this.#leaseKey(objectKey), objectKey, lease.owner, String(lease.token))
    return deleted === 1
  }

  async getAlarm (objectKey) {
    const [time, retry] = await this.#redis.hmget(this.#alarmKey(objectKey), 'time', 'retry')
    return time === null ? undefined : { time: Number(time), retry: Number(retry) }
  }

  async retryAlarm (objectKey, due, retry) {
    await this.#redis.doRetryAlarm(this.#alarmsKey(), this.#alarmKey(objectKey), objectKey, due, retry)
  }

  async claimDueAlarms (_application, claimTtl, limit = 100) {
    const claimed = await this.#redis.doClaimDueAlarms(this.#alarmsKey(), Date.now(), claimTtl, limit, `${this.#prefix}:do:alarm:`)

    return claimed.map(([objectKey, namespace, id, time, retry]) => ({
      objectKey,
      namespace,
      id,
      time: Number(time),
      retry: Number(retry)
    }))
  }

  // Returns the time of the next alarm which is not claimed, or when the earliest claim expires
  async nextAlarmTime () {
    const [, score] = await this.#redis.zrange(this.#alarmsKey(), 0, 0, 'WITHSCORES')
    return score === undefined ? null : Number(score)
  }

  // Deletes the alarms of the objects whose key starts with the prefix, i.e. all the objects of a namespace
  async deleteAlarms (objectKeyPrefix) {
    const keys = (await this.#redis.zrange(this.#alarmsKey(), 0, -1)).filter(key => key.startsWith(objectKeyPrefix))

    for (let i = 0; i < keys.length; i += 500) {
      const chunk = keys.slice(i, i + 500)
      await this.#redis
        .multi()
        .zrem(this.#alarmsKey(), ...chunk)
        .del(...chunk.map(key => this.#alarmKey(key)))
        .exec()
    }
  }

  // The catalog of the namespaces, used by the coordinator placement without replica. Returns { document, version },
  // with a null document when the application has no catalog yet.
  async loadCatalog () {
    const [revision, document] = await this.#redis.hmget(this.#catalogKey(), 'revision', 'document')
    return document === null ? { document: null, version: null } : { document: JSON.parse(document), version: Number(revision) }
  }

  // Writes the catalog unless another writer changed it since version was loaded. Returns whether it was written.
  async commitCatalog (document, version) {
    const committed = await this.#redis.doCommitCatalog(this.#catalogKey(), version === null ? '' : String(version), String(document.revision), JSON.stringify(document))
    return committed === 1
  }

  // Deletes the destinations, leases, fencing counters and alarms of the objects whose key starts with the prefix, i.e.
  // all the objects of a deleted namespace. Their owners lose the lease at the next renewal, and the namespace key is
  // never reused, so the fencing counters are not needed anymore.
  async deleteObjects (objectKeyPrefix) {
    const pattern = escapeGlob(objectKeyPrefix)
    const destinations = `${this.#prefix}:destination:`

    for (const match of [`${destinations}${pattern}*`, `${this.#prefix}:do:lease:${pattern}*`, `${this.#prefix}:do:fence:${pattern}*`, `${this.#prefix}:do:info:${pattern}*`]) {
      let cursor = '0'

      do {
        const [next, keys] = await this.#redis.scan(cursor, 'MATCH', match, 'COUNT', 500)
        cursor = next

        if (keys.length === 0) {
          continue
        }

        // The placements are removed from the owned sets of their members too, see indexDestinationScript
        if (match.startsWith(destinations)) {
          const pipeline = this.#redis.pipeline()

          for (const key of keys) {
            pipeline.doDeleteDestination(key, this.#ownedPrefix(), key.slice(destinations.length))
          }

          for (const [err] of await pipeline.exec()) {
            if (err) {
              throw err
            }
          }
        } else {
          await this.#redis.del(...keys)
        }
      } while (cursor !== '0')
    }

    // The index of the objects of the namespace, see docs/design/objects-index.md
    const keyId = objectKeyPrefix.split('/').filter(part => part !== '').at(-1)

    if (keyId !== undefined) {
      await this.#redis.del(this.#namesKey(keyId), this.#activeKey(keyId))
    }

    await this.deleteAlarms(objectKeyPrefix)
  }

  listLiveMembers () {
    return this.#coordinator.listLiveMembers()
  }

  // The record of a live member, as { memberId, address, namespaces, draining, features, deployment, promoted,
  // utilization }, where utilization is the event loop utilization of its busiest thread, null when not known, and
  // namespaces is null when the member advertises none (every namespace), features lists those of its version of
  // Lavoratore (see memberFeatures), deployment is { id, admission } or null when the member advertises none, and
  // promoted is false for a member which receives no objects yet; or null when the member is not live
  async getMember (memberId) {
    const [address, namespaces, draining, features, deployment, promoted, utilization] = await this.#redis.hmget(this.#memberKey(memberId), 'address', 'namespaces', 'draining', 'features', 'deployment', 'promoted', 'utilization')

    if (address === null) {
      return null
    }

    return {
      memberId,
      address,
      namespaces: namespaces === null ? null : JSON.parse(namespaces),
      draining: draining === '1',
      features: features === null ? [] : JSON.parse(features),
      deployment: deployment === null ? null : JSON.parse(deployment),
      promoted: promoted !== '0',
      utilization: parseUtilization(utilization)
    }
  }

  // The member an object is placed on, as { memberId, address }, or null when it was never placed, when its placement was
  // released, or when its member is not live anymore (the next resolution applies the orphan policy). Unlike resolve(),
  // it never places the object.
  async getDestination (objectKey) {
    const members = await this.#redis.smembers(this.#destinationKey(objectKey))

    if (members.length !== 1) {
      return null
    }

    const address = await this.#redis.hget(this.#memberKey(members[0]), 'address')
    return address === null ? null : { memberId: members[0], address }
  }

  // Moves the placement of an object from a member to another, see rebindDestinationScript. Returns { outcome, token }:
  // the outcome is 'rebound', or why the move was refused: 'moved' (the object is not placed on the source anymore),
  // 'dead', 'draining', 'unpromoted' or 'unhosted' (the target is not live, is draining, is not promoted or does not host
  // the namespace of the object).
  // The token is the fencing token of the lease held when the placement was rebound, or null when the object was not
  // active: it identifies the activation which the source has to stop.
  async rebindDestination (objectKey, from, to) {
    const keyId = objectKey.split('/')[1]
    const [outcome, token = 0, lease = ''] = await this.#redis.doRebindDestination(this.#destinationKey(objectKey), this.#memberKey(to), this.#leaseKey(objectKey), this.#ownedKey(from), this.#ownedKey(to), from, to, keyId, objectKey)
    // With the ID of the lease, which tells it from another lease with the same token: see acquireLease()
    return { outcome, token: token || null, lease: lease || null }
  }

  // The keys of the objects placed on a member, from its owned set, see indexDestinationScript. The set is complete once
  // the index is built, see indexReady(): before, the placements are scanned.
  async listOwned (memberId) {
    return this.#coordinator.listOwned(memberId)
  }

  // Writes what a thread of a member tells about the room of its objects, { give, room }, see threadPressure(). Each
  // thread writes its own, in a hash of the member which expires when no thread writes anymore.
  async setPressure (memberId, thread, pressure, now = Date.now()) {
    const key = this.#pressureKey(memberId)
    await this.#redis.multi().hset(key, String(thread), JSON.stringify({ ...pressure, at: now })).pexpire(key, kPressureMaxAge * 3).exec()
  }

  // The pressure of a member, from the ones of its threads, see memberPressure(): null when it tells none, as a member
  // of a version of Lavoratore before it
  async getPressure (memberId, now = Date.now()) {
    return memberPressure(await this.#readPressures(memberId), now)
  }

  // What each thread of a member last told, see setPressure(): null for a thread whose value cannot be read
  async #readPressures (memberId) {
    const threads = []

    for (const value of Object.values(await this.#redis.hgetall(this.#pressureKey(memberId)))) {
      try {
        threads.push(JSON.parse(value))
      } catch (err) {
        // Not written by this version: the thread tells nothing
        this.#logger?.debug({ err: ensureLoggableError(err), memberId }, 'Cannot read the pressure of a thread of a member.')
        threads.push(null)
      }
    }

    return threads
  }

  // The number of objects placed on a member, from its owned set
  countOwned (memberId) {
    return this.#redis.scard(this.#ownedKey(memberId))
  }

  // The objects placed on a member, counted by namespace key, as a Map, from its owned set
  async ownedCounts (memberId) {
    const counts = new Map()

    for (const objectKey of await this.listOwned(memberId)) {
      const keyId = objectKey.split('/')[1]
      counts.set(keyId, (counts.get(keyId) ?? 0) + 1)
    }

    return counts
  }

  // Claims the rebalancing of the application for an owner, for the time given in milliseconds: one member rebalances at
  // a time, see Rebalancer. Returns whether the claim was taken.
  async claimRebalance (owner, ttl) {
    return (await this.#redis.set(`${this.#prefix}:do:rebalance`, owner, 'PX', ttl, 'NX')) !== null
  }

  // Extends the claim of the owner. Returns false when the owner lost it, i.e. it expired and another member took it.
  async renewRebalance (owner, ttl) {
    return (await this.#redis.doRenewClaim(`${this.#prefix}:do:rebalance`, owner, ttl)) === 1
  }

  // Whether the owner holds the claim now: a member asked for moves by the rebalancer checks it before each, see
  // DurableObjectHost.moveObjects()
  async rebalanceHeldBy (owner) {
    return (await this.#redis.get(`${this.#prefix}:do:rebalance`)) === owner
  }

  // Remembers that an object moved, for the time given: the rebalancer leaves the objects moved recently alone, see
  // recentlyMoved()
  async markMoved (objectKey, ttl) {
    await this.#redis.set(this.#movedKey(objectKey), '1', 'PX', ttl)
  }

  // The keys, among the given ones, of the objects moved within the time of their marks, as a Set
  async recentlyMoved (objectKeys) {
    const recent = new Set()

    for (let i = 0; i < objectKeys.length; i += 500) {
      const chunk = objectKeys.slice(i, i + 500)
      const pipeline = this.#redis.pipeline()

      for (const objectKey of chunk) {
        pipeline.exists(this.#movedKey(objectKey))
      }

      const results = await pipeline.exec()

      for (let j = 0; j < chunk.length; j++) {
        const [err, exists] = results[j]

        if (err) {
          throw err
        }

        if (exists === 1) {
          recent.add(chunk[j])
        }
      }
    }

    return recent
  }

  // The keys of the objects placed on a member, up to the limit: from its owned set when the index is built, by scanning
  // the placements otherwise
  async placedOn (memberId, limit = Infinity) {
    if (await this.indexReady()) {
      const objectKeys = await this.listOwned(memberId)
      return objectKeys.length > limit ? objectKeys.slice(0, limit) : objectKeys
    }

    const objectKeys = []

    for await (const { objectKey, memberIds } of this.destinations()) {
      if (memberIds.includes(memberId)) {
        objectKeys.push(objectKey)

        if (objectKeys.length >= limit) {
          break
        }
      }
    }

    return objectKeys
  }

  // Whether the index of the objects of each member is built, i.e. whether the owned sets list every placement: the
  // placements made by the versions of Lavoratore without the index are added by rebuildIndex(), which writes the
  // marker once they are
  async indexReady () {
    return (await this.#redis.exists(this.#indexKey())) === 1
  }

  // Whether every live member runs a version of Lavoratore which maintains the index, see memberFeatures: until then,
  // a member of an older version can still place objects without indexing them, and the index cannot be built
  async indexSupported () {
    const members = await this.listLiveMembers()

    if (members.length === 0) {
      return false
    }

    const pipeline = this.#redis.pipeline()

    for (const { memberId } of members) {
      pipeline.hget(this.#memberKey(memberId), 'features')
    }

    for (const [err, features] of await pipeline.exec()) {
      if (err) {
        throw err
      }

      if (features === null || !JSON.parse(features).includes('owned-index')) {
        return false
      }
    }

    return true
  }

  // Builds the index of the objects of each member from the placements, see indexDestinationScript, then marks it as
  // built. Every placement is indexed, and the owned entries whose placement is gone, or on another member, are removed,
  // so the build is idempotent and can run while the members run, which maintain the index meanwhile. With claim, only
  // one builder runs at a time: the others return { status: 'claimed' } at once. A build interrupted leaves no marker,
  // and the next one starts over. Returns { status, destinations, removed }: the placements indexed and the stale
  // entries removed.
  //
  // With objects, the index of the objects of each namespace is completed too, see docs/design/objects-index.md: the
  // placed objects it does not have are added, without a name, and the objects it has in memory which have no lease
  // are written as idle. The result then has { objects, repaired }, how many were added and how many repaired.
  async rebuildIndex ({ claim = true, objects = false } = {}) {
    const claimKey = `${this.#indexKey()}:claim`
    const owner = `${process.pid}-${Math.random().toString(36).slice(2)}`

    if (claim && (await this.#redis.set(claimKey, owner, 'PX', indexClaimTtl, 'NX')) === null) {
      return { status: 'claimed', destinations: 0, removed: 0 }
    }

    const result = { status: 'built', destinations: 0, removed: 0 }
    const keyIds = new Set()

    if (objects) {
      result.objects = 0
      result.repaired = 0
    }

    try {
      const memberIds = await this.#redis.smembers(`${this.#prefix}:members`)
      const prefix = `${this.#prefix}:destination:`
      const seen = new Set()
      let cursor = '0'

      do {
        const [next, keys] = await this.#redis.scan(cursor, 'MATCH', `${escapeGlob(prefix)}*`, 'COUNT', 500)
        cursor = next
        const fresh = keys.filter(key => !seen.has(key))

        if (fresh.length === 0) {
          continue
        }

        const pipeline = this.#redis.pipeline()

        for (const key of fresh) {
          seen.add(key)
          pipeline.doIndexDestination(key, this.#ownedPrefix(), key.slice(prefix.length), ...memberIds)
        }

        if (objects) {
          for (const key of fresh) {
            const objectKey = key.slice(prefix.length)
            const { keyId, id } = splitObjectKey(objectKey)
            keyIds.add(keyId)
            pipeline.doIndexObject(this.#infoKey(objectKey), this.#namesKey(keyId), id)
          }
        }

        if (claim) {
          pipeline.pexpire(claimKey, indexClaimTtl)
        }

        const results = await pipeline.exec()

        for (let i = 0; i < results.length; i++) {
          const [err, value] = results[i]

          if (err) {
            throw err
          }

          if (objects && i >= fresh.length && i < fresh.length * 2) {
            result.objects += value
          }
        }

        result.destinations += fresh.length
      } while (cursor !== '0')

      // The entries of the objects which are not placed on the member anymore: deleted by a version without the index,
      // or left by a build interrupted before. Checked and removed atomically, see pruneOwnedScript.
      for (const memberId of memberIds) {
        const owned = await this.listOwned(memberId)

        for (let i = 0; i < owned.length; i += 500) {
          result.removed += await this.#redis.doPruneOwned(this.#ownedKey(memberId), memberId, `${this.#prefix}:destination:`, ...owned.slice(i, i + 500))
        }
      }

      await this.#redis.set(this.#indexKey(), String(Date.now()))

      // The objects in memory by the index which have no lease: their owner died
      for (const keyId of keyIds) {
        const ids = await this.#redis.zrange(this.#activeKey(keyId), 0, -1)

        for (let i = 0; i < ids.length; i += 500) {
          result.repaired += await this.#repairObjects(keyId, ids.slice(i, i + 500).map(id => `${this.#application}/${keyId}/${id}`))
        }
      }
    } finally {
      if (claim) {
        await this.#redis.del(claimKey)
      }
    }

    return result
  }

  // The placements of the objects of the application, as { objectKey, memberIds }, read with SCAN: for the drains and
  // the tools until the objects of each member are indexed, see placedOn()
  async * destinations () {
    const prefix = `${this.#prefix}:destination:`
    const seen = new Set()
    let cursor = '0'

    do {
      const [next, keys] = await this.#redis.scan(cursor, 'MATCH', `${escapeGlob(prefix)}*`, 'COUNT', 500)
      cursor = next

      // SCAN can return a key more than once
      const fresh = keys.filter(key => !seen.has(key))

      if (fresh.length === 0) {
        continue
      }

      const pipeline = this.#redis.pipeline()

      for (const key of fresh) {
        seen.add(key)
        pipeline.smembers(key)
      }

      const results = await pipeline.exec()

      for (let i = 0; i < fresh.length; i++) {
        const [err, memberIds] = results[i]

        if (err) {
          throw err
        }

        yield { objectKey: fresh[i].slice(prefix.length), memberIds }
      }
    } while (cursor !== '0')
  }

  // Picks the member a new object would be placed on, with the strategy, among the live members other than the excluded
  // ones: the members which do not host the namespace of the object, and the draining ones, are never picked. Returns
  // { memberId, address, load }, or null.
  //
  // The object moves, so the members which are restricted, i.e. busy or of unknown utilization, are avoided, see
  // NamespaceStrategy: the member returned says whether it is restricted. With restrictedOnly only such a member is
  // returned.
  //
  // With inactive the object is not in memory: its move changes its placement and nothing else, so a member whose
  // utilization is not known, i.e. one which just started, receives it as any other: only the busy ones are avoided.
  // And the members are compared by the objects placed on them, from their owned sets, which count it as soon as it is placed: their loads count the
  // objects in memory only, and would send every such object to the same member.
  async pickMember (objectKey, exclude = [], { refused = [], prefer = null, restrictedOnly = false, inactive = false } = {}) {
    await this.#loadNamespaces()
    let candidates = (await this.listLiveMembers()).filter(member => !exclude.includes(member.memberId))

    inactive &&= !restrictedOnly

    if (inactive && candidates.length > 1 && (await this.indexReady())) {
      const pipeline = this.#redis.pipeline()

      for (const { memberId } of candidates) {
        pipeline.scard(this.#ownedKey(memberId))
      }

      const counts = await pipeline.exec()
      candidates = candidates.map((candidate, i) => ({ ...candidate, load: Number(counts[i][1]) || 0 }))
    }

    const member = this.#strategy.pick(candidates, { destinationId: objectKey, refused, prefer, restrictedOnly, avoidRestricted: true, inactive }) ?? null
    return member === null ? null : { ...member, restricted: this.#strategy.isRestricted(member.memberId) }
  }

  // The process running a member, as { pid, started }, or null, see processIncarnation()
  async getMemberIncarnation (memberId) {
    const [pid, started] = await this.#redis.hmget(this.#memberKey(memberId), 'pid', 'started')
    return pid === null ? null : { pid: Number(pid), started: Number(started) }
  }

  // Records the process running a member, see heartbeat(). A new process is not draining: the flag of the previous one
  // is cleared with the same command, so that no heartbeat finds the new process draining. Whether the process is
  // promoted comes from its configuration, see setMemberPromoted(): a staged deployment starts unpromoted again. A record
  // which expired (no previous process) is written with the state of the process only where it has none: a draining
  // flag written again by another thread stays, and so does a promotion written meanwhile.
  async setMemberIncarnation (memberId, { pid, started }, { promoted = true, expired = false } = {}) {
    const key = this.#memberKey(memberId)
    const multi = this.#redis.multi().hset(key, 'pid', String(pid), 'started', String(started))

    if (expired) {
      if (!promoted) {
        multi.hsetnx(key, 'promoted', '0')
      }
    } else {
      multi.hdel(key, 'draining', 'drainingAt').del(this.#drainResultKey(memberId))

      if (promoted) {
        multi.hdel(key, 'promoted')
      } else {
        multi.hset(key, 'promoted', '0')
      }
    }

    await multi.exec()
  }

  // Promotes a member: it receives new, orphaned and moved objects from now on. The flag is kept in the record of the
  // member, for all its threads, until its process restarts, see setMemberIncarnation(); its threads learn it at their
  // next heartbeat, see heartbeat(). Promoting a promoted member changes nothing, so a promotion can be repeated.
  async setMemberPromoted (memberId) {
    await this.#redis.hset(this.#memberKey(memberId), 'promoted', '1')

    if (this.#member?.memberId === memberId) {
      this.#promoted = true
    }
  }

  // Marks a member as draining in its record, or not anymore: a draining member is bound to no new object by the
  // coordinator, atomically with the binding, and receives no moved one, see rebindDestinationScript. The flag outlives
  // the heartbeats, which rewrite the other fields only, and the record: a member which restarts within the TTL of its
  // record clears it, see setMemberIncarnation(). The Member of this thread, when it is the one marked, keeps the flag
  // in a record it writes again after it expired; the command, which has no Member, writes the record directly, and the
  // Members of the member learn the flag at their next heartbeat, see heartbeat().
  //
  // drainingAt, written with the flag and removed with it, tells the threads whether the flag is current, see
  // heartbeat(): a member resumes, i.e. receives objects again, when its deployment is promoted again after it started
  // draining toward a newer one.
  //
  // The marker and the flag are written, and removed, together: a heartbeat racing with the transition makes the flag
  // follow the marker, see heartbeat(), and never writes a stale one.
  //
  // They are written only in a record which is there, see setDrainingScript: a member whose record expired is not live,
  // so it receives no objects anyway. The Member of this thread still knows the drain, and writes the marker with the
  // record if its heartbeats write it again.
  async setMemberDraining (memberId, draining) {
    const key = this.#memberKey(memberId)
    const own = this.#member?.memberId === memberId

    if (draining) {
      const epoch = String(Date.now())
      await this.#redis.doSetDraining(key, epoch)

      if (own) {
        this.#drainEpoch = epoch
      }
    } else {
      // The tombstone tells the threads which still know the drain that the member resumed, even after its record
      // expired, see syncDrainingScript; the result of the drain goes with it
      await this.#redis.multi()
        .set(this.#resumedKey(memberId), String(Date.now()), 'PX', 86400000)
        .hdel(key, 'drainingAt', 'draining')
        .del(this.#drainResultKey(memberId))
        .exec()

      if (own) {
        this.#drainEpoch = null
      }
    }
  }

  // The result of the last drain of a member, shared by its threads: a poll reaches any of them, see
  // DurableObjectHost.requestDrain(). Cleared when the member resumes or restarts.
  // The result belongs to the process which drained: a member which restarted, even after its record expired, receives
  // objects again, and the result of its previous process says nothing about them.
  async setDrainResult (memberId, result) {
    await this.#redis.set(this.#drainResultKey(memberId), JSON.stringify({ result, incarnation: processIncarnation() }), 'PX', 86400000)
  }

  async getDrainResult (memberId) {
    const value = await this.#redis.get(this.#drainResultKey(memberId))

    if (value === null) {
      return null
    }

    const { result, incarnation } = JSON.parse(value)
    return sameIncarnation(incarnation ?? null, processIncarnation()) ? result : null
  }

  #resumedKey (memberId) {
    return `${this.#prefix}:do:resumed:${memberId}`
  }

  #drainResultKey (memberId) {
    return `${this.#prefix}:do:drain:${memberId}`
  }

  // Writes what a member advertises in its record, see NamespaceStrategy: the namespaces it hosts, the features of its
  // version of Lavoratore and its deployment ({ id, admission }, see the catalog). Written before the heartbeat which
  // makes the record live, so that the member is never eligible for namespaces it does not host; a record which expired
  // meanwhile is created without a TTL, and gets one from the heartbeat which follows. Whether the member is promoted is
  // state of the member, not of the thread, see setMemberPromoted().
  //
  // The features are those of the application the record is for, which gives them with what it advertises: the record
  // can be written by lavoratore-caposquadra, whose version of Lavoratore is not the one the application runs. An
  // application which gives none predates them, and has those of that time.
  async setMemberNamespaces (memberId, keyIds, { deployment = null, features = legacyFeatures } = {}) {
    const key = this.#memberKey(memberId)
    const multi = this.#redis.multi().hset(key, 'namespaces', JSON.stringify(keyIds), 'features', JSON.stringify(features))
    await (deployment ? multi.hset(key, 'deployment', JSON.stringify(deployment)) : multi.hdel(key, 'deployment')).exec()
  }

  // Removes a member from the placement of an object, so that the next resolution places it again: used by a member
  // which does not host the namespace of an object placed on it. Only that member is removed, atomically: a release
  // delayed past a new placement leaves the new member in place. The object leaves the owned set of the member too.
  async releaseDestination (objectKey, memberId) {
    await this.#redis.multi().srem(this.#destinationKey(objectKey), memberId).srem(this.#ownedKey(memberId), objectKey).exec()
  }

  // Returns { memberId, address, reassigned, previous } or null when every member owning the object is dead and
  // reassignment is not allowed, or when there are no live members, or when no live member hosts the namespace of a
  // new object. Concurrent resolutions agree on a single owner.
  async resolve (objectKey, reassign) {
    await this.#loadNamespaces()
    let owner
    let chosen = null

    try {
      owner = await this.#coordinator.resolveDestination(objectKey, { claimOnMiss: true, reassignOrphans: reassign })
    } finally {
      chosen = this.#strategy.chosen(objectKey)
    }

    if (!owner) {
      return null
    }

    // The object was placed now, on the member chosen here: it counts in its load at once, see countPlacementScript.
    // Not awaited: the next choice of this thread is sent after it, on the same connection.
    if (chosen === owner.memberId) {
      this.#redis.doCountPlacement(this.#memberKey(chosen)).catch(err => {
        this.#logger.debug({ err: ensureLoggableError(err), memberId: chosen }, 'Cannot count a new Durable Object in the load of its member.')
      })
    }

    // The coordinator binds no new object to a draining member, atomically with the flag. An object placed on the member
    // before it started draining, and not moved by its drain yet, is moved right away to a member which can receive
    // it, as the drain would, instead of being served by a member which is about to stop
    if (this.#draining.has(owner.memberId)) {
      const target = await this.pickMember(objectKey, [owner.memberId])

      if (target && (await this.rebindDestination(objectKey, owner.memberId, target.memberId)).outcome === 'rebound') {
        return { memberId: target.memberId, address: target.address, reassigned: false, previous: null }
      }
    }

    return { memberId: owner.memberId, address: owner.address, reassigned: owner.reassigned, previous: owner.previous ?? null }
  }

  async close () {
    if (!this.#ownsRedis) {
      return
    }

    try {
      await this.#redis.quit()
    } catch {
      this.#redis.disconnect()
    }
  }

  // The strategy picks synchronously, so the namespaces of the members are read before resolving, at most once per
  // second. Concurrent resolutions share the read.
  #loadNamespaces () {
    if (this.#namespacesLoading) {
      return this.#namespacesLoading
    }

    if (Date.now() - this.#namespacesAt < namespacesInterval) {
      return Promise.resolve()
    }

    this.#namespacesAt = Date.now()
    this.#namespacesLoading = this.#readNamespaces().finally(() => {
      this.#namespacesLoading = null
    })

    return this.#namespacesLoading
  }

  async #readNamespaces () {
    const memberIds = await this.#redis.smembers(`${this.#prefix}:members`)
    const pipeline = this.#redis.pipeline()

    for (const memberId of memberIds) {
      pipeline.hmget(this.#memberKey(memberId), 'namespaces', 'draining', 'deployment', 'promoted', 'utilization')
    }

    const results = await pipeline.exec()
    this.#members.clear()
    this.#draining.clear()

    for (let i = 0; i < memberIds.length; i++) {
      const [err, [value, draining, deployment, promoted, utilization]] = results[i]

      if (err) {
        throw err
      }

      if (draining === '1') {
        this.#draining.add(memberIds[i])
      }

      this.#members.set(memberIds[i], {
        hosted: draining === '1' ? new Set() : value === null ? null : new Set(JSON.parse(value)),
        promoted: promoted !== '0',
        admission: deployment === null ? 0 : (JSON.parse(deployment).admission ?? 0),
        utilization: parseUtilization(utilization)
      })
    }
  }

  // Whether a member is restricted, i.e. busy or of unknown utilization, as the strategy knows it
  async isMemberRestricted (memberId) {
    await this.#loadNamespaces()
    return this.#strategy.isRestricted(memberId)
  }

  // Whether a member is draining, as the strategy knows it, i.e. read at most namespacesInterval ago
  async isMemberDraining (memberId) {
    await this.#loadNamespaces()
    return this.#draining.has(memberId)
  }

  // Counts the leases held by the threads of a member, i.e. its active and hibernated objects, including the objects
  // moved away from it whose eviction is not complete: a lease is released once the last writes are replicated. Read
  // with SCAN, for the drain of a member.
  async countLeases (memberId) {
    const prefix = `${this.#prefix}:do:lease:`
    const owner = `${memberId}#`
    const seen = new Set()
    let count = 0
    let cursor = '0'

    do {
      const [next, keys] = await this.#redis.scan(cursor, 'MATCH', `${escapeGlob(prefix)}*`, 'COUNT', 500)
      cursor = next
      const fresh = keys.filter(key => !seen.has(key))

      if (fresh.length === 0) {
        continue
      }

      const pipeline = this.#redis.pipeline()

      for (const key of fresh) {
        seen.add(key)
        pipeline.hget(key, 'owner')
      }

      for (const [err, value] of await pipeline.exec()) {
        if (err) {
          throw err
        }

        if (typeof value === 'string' && value.startsWith(owner)) {
          count++
        }
      }
    } while (cursor !== '0')

    return count
  }

  // The record of a member, as @platformatic/coordinator keys it
  #memberKey (memberId) {
    return `${this.#prefix}:member:${memberId}`
  }

  #pressureKey (memberId) {
    return `${this.#prefix}:do:pressure:${memberId}`
  }

  // The placement of an object, as @platformatic/coordinator keys it
  #destinationKey (objectKey) {
    return `${this.#prefix}:destination:${objectKey}`
  }

  // The objects placed on a member, as @platformatic/coordinator keys them with the memberIndex option
  #ownedKey (memberId) {
    return `${this.#ownedPrefix()}${memberId}`
  }

  #ownedPrefix () {
    return `${this.#prefix}:owned:`
  }

  // The marker of the index of the objects of each member, see rebuildIndex()
  #indexKey () {
    return `${this.#prefix}:owned-index`
  }

  #leaseKey (objectKey) {
    return `${this.#prefix}:do:lease:${objectKey}`
  }

  // The index of the objects of a namespace, see docs/design/objects-index.md: the objects by name, the objects in
  // memory by activation, and what is shown of each object
  #namesKey (keyId) {
    return `${this.#prefix}:do:names:${keyId}`
  }

  #activeKey (keyId) {
    return `${this.#prefix}:do:active:${keyId}`
  }

  #infoKey (objectKey) {
    return `${this.#prefix}:do:info:${objectKey}`
  }

  #movedKey (objectKey) {
    return `${this.#prefix}:do:moved:${objectKey}`
  }

  // Who released the lease of an object last, see releaseLeaseScript
  #releasedKey (objectKey) {
    return `${this.#prefix}:do:released:${objectKey}`
  }

  #fenceKey (objectKey) {
    return `${this.#prefix}:do:fence:${objectKey}`
  }

  #alarmsKey () {
    return `${this.#prefix}:do:alarms`
  }

  #catalogKey () {
    return `${this.#prefix}:do:catalog`
  }

  #alarmKey (objectKey) {
    return `${this.#prefix}:do:alarm:${objectKey}`
  }
}
