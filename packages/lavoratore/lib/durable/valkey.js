import { ensureLoggableError } from '@platformatic/foundation'
import { createStrategy, Member, Registry } from '@platformatic/coordinator'
import { Redis } from 'iovalkey'

// Every script runs atomically, so leases, fencing tokens, claims and destinations never race

// Acquires the lease, or extends it when the owner already holds it. A new owner gets a new fencing token. Only the
// member the object is placed on (KEYS[3] is its destination, ARGV[3] the member) can acquire it: after a move rebinds
// the destination, the former member cannot activate the object again. A destination without members (local placement,
// or an object which was never placed) does not restrict it.
const acquireLeaseScript = `
  if redis.call('SCARD', KEYS[3]) > 0 and redis.call('SISMEMBER', KEYS[3], ARGV[3]) == 0 then
    return { -1 }
  end

  local current = redis.call('HMGET', KEYS[1], 'owner', 'token')

  if current[1] == false then
    local token = redis.call('INCR', KEYS[2])
    redis.call('HSET', KEYS[1], 'owner', ARGV[1], 'token', token)
    redis.call('PEXPIRE', KEYS[1], ARGV[2])
    return { 1, token }
  end

  if current[1] == ARGV[1] then
    redis.call('PEXPIRE', KEYS[1], ARGV[2])
    return { 1, tonumber(current[2]) }
  end

  return { 0, current[1], redis.call('PTTL', KEYS[1]) }
`

// Extends the leases which the owner still holds, and returns the (1-based) indexes of the renewed leases, then those
// of the leases which the owner holds but whose object was moved to another member (ARGV[3]). KEYS holds the lease
// keys, then the destination key of each object. The lease of a moved object is neither extended nor deleted: its
// owner stops the object within the validity of the lease and releases it, see DurableObjectHost.
const renewLeasesScript = `
  local renewed = {}
  local moved = {}
  local count = #KEYS / 2

  for i = 1, count do
    if redis.call('HGET', KEYS[i], 'owner') == ARGV[1] then
      local destination = KEYS[count + i]

      if redis.call('SCARD', destination) == 0 or redis.call('SISMEMBER', destination, ARGV[3]) == 1 then
        redis.call('PEXPIRE', KEYS[i], ARGV[2])
        renewed[#renewed + 1] = i
      else
        moved[#moved + 1] = i
      end
    end
  end

  return { renewed, moved }
`

const releaseLeaseScript = `
  if redis.call('HGET', KEYS[1], 'owner') == ARGV[1] then
    redis.call('DEL', KEYS[1])
  end

  return 0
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
// (KEYS[2]) must be live, host the namespace of the object (ARGV[3]) and not be draining. The checks and the update are
// atomic, so a move committed while the target starts draining is included in its drain, and one arriving afterward is
// refused.
const rebindDestinationScript = `
  local members = redis.call('SMEMBERS', KEYS[1])

  if #members ~= 1 or members[1] ~= ARGV[1] then
    return { 'moved' }
  end

  local target = redis.call('HMGET', KEYS[2], 'address', 'namespaces', 'draining')

  if not target[1] then
    return { 'dead' }
  end

  if target[3] == '1' then
    return { 'draining' }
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
  return { 'rebound', tonumber(redis.call('HGET', KEYS[3], 'token')) or 0 }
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

// Picks the member of a new object among those hosting its namespace, which they advertise with their records: not a
// deployment which was not applied yet, which hosts none, nor an older one which lacks the class. The namespaces are
// read before resolving, at most once per second: a member which joined since is unknown, and not eligible until they
// are read again. Members running a version of Lavoratore which advertises nothing (null) are eligible for every
// namespace, and draining members for none. The keys of the objects are "<application>/<namespace key>/<id>".
class NamespaceStrategy {
  #strategy
  #namespaces

  constructor (strategy, namespaces) {
    this.#strategy = typeof strategy === 'object' && strategy !== null ? strategy : createStrategy(strategy ?? 'least-loaded')
    this.#namespaces = namespaces
  }

  pick (candidates, ctx) {
    const keyId = ctx.destinationId?.split('/')[1]
    const eligible = keyId === undefined ? candidates : candidates.filter(candidate => this.#hosts(candidate.memberId, keyId))
    return this.#strategy.pick(eligible, ctx)
  }

  #hosts (memberId, keyId) {
    const hosted = this.#namespaces.get(memberId)
    return hosted === null || (hosted !== undefined && hosted.has(keyId))
  }
}

// The process running this thread, as { pid, started }, the start time in milliseconds: it tells a restart of the Watt
// instance from the restart of one of its threads, see DurableObjectHost.start(). The threads of a process compute its
// start time within milliseconds of each other, see sameIncarnation()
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
  #ownsRedis
  #prefix
  #coordinator
  #member
  #namespaces
  #draining
  #namespacesAt
  #namespacesLoading
  #strategy

  constructor ({ url, redis, keyPrefix, application, strategy, commandTimeout, logger }) {
    this.#prefix = `${keyPrefix}:${application}`
    this.#ownsRedis = !redis
    this.#redis = redis ?? ValkeyRegistry.connect(url, commandTimeout, logger)

    this.#redis.defineCommand('doAcquireLease', { numberOfKeys: 3, lua: acquireLeaseScript })
    this.#redis.defineCommand('doRenewLeases', { lua: renewLeasesScript })
    this.#redis.defineCommand('doReleaseLease', { numberOfKeys: 1, lua: releaseLeaseScript })
    this.#redis.defineCommand('doRaiseFence', { numberOfKeys: 2, lua: raiseFenceScript })
    this.#redis.defineCommand('doSetAlarm', { numberOfKeys: 3, lua: setAlarmScript })
    this.#redis.defineCommand('doDeleteAlarm', { numberOfKeys: 3, lua: deleteAlarmScript })
    this.#redis.defineCommand('doAddAlarm', { numberOfKeys: 2, lua: addAlarmScript })
    this.#redis.defineCommand('doRetryAlarm', { numberOfKeys: 2, lua: retryAlarmScript })
    this.#redis.defineCommand('doClaimDueAlarms', { numberOfKeys: 1, lua: claimDueAlarmsScript })
    this.#redis.defineCommand('doCommitCatalog', { numberOfKeys: 1, lua: commitCatalogScript })
    this.#redis.defineCommand('doRebindDestination', { numberOfKeys: 3, lua: rebindDestinationScript })

    this.#member = null
    this.#namespaces = new Map()
    this.#draining = new Set()
    this.#namespacesAt = 0
    this.#namespacesLoading = null

    // ClusterNode caches the owners, and only logs reassignments once
    this.#strategy = new NamespaceStrategy(strategy, this.#namespaces)
    this.#coordinator = new Registry({ redis: this.#redis, keyPrefix: this.#prefix, strategy: this.#strategy, cache: false })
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

  // Returns a coordinator Member sharing this connection, whose heartbeats keep its record alive, see heartbeat(). The
  // Member holds the draining state of the record, see setMemberDraining()
  member ({ memberId, address, ttl, getLoad }) {
    this.#member = new Member({ redis: this.#redis, keyPrefix: this.#prefix, memberId, address, ttl, getLoad })
    return this.#member
  }

  // Refreshes the record of the Member of this thread. The record can be marked as draining by another thread of the
  // member, by the command or by the caposquadra, which the Member does not know, and a Member which writes its record
  // again after it expired writes the flag it knows: a Member which finds its record draining keeps it so. The flag of
  // a record left by a previous process of the Watt instance is not kept: the new process clears it, see
  // setMemberIncarnation()
  async heartbeat () {
    const memberId = this.#member.memberId

    if (!this.#member.draining) {
      const [draining, pid, started] = await this.#redis.hmget(this.#memberKey(memberId), 'draining', 'pid', 'started')

      if (draining === '1' && sameIncarnation(pid === null ? null : { pid: Number(pid), started: Number(started) }, processIncarnation())) {
        await this.#member.setDraining(true)
      }
    }

    await this.#member.heartbeat()
  }

  // Returns { token } when the lease is acquired (or already held by the owner), { owner, expiresAt } when another owner
  // holds it, and { misrouted: true } when the object is placed on another member than the owner's
  async acquireLease (objectKey, owner, ttl, memberId = ownerMember(owner)) {
    const [acquired, value, pttl] = await this.#redis.doAcquireLease(this.#leaseKey(objectKey), this.#fenceKey(objectKey), this.#destinationKey(objectKey), owner, ttl, memberId)

    if (acquired === -1) {
      return { misrouted: true }
    }

    return acquired === 1 ? { token: value } : { owner: value, expiresAt: Date.now() + Math.max(pttl, 0) }
  }

  // Extends the leases of the owner. Returns { renewed, moved }: the keys of the objects whose lease was extended, and
  // those of the objects whose lease the owner still holds, but which were moved to another member
  async renewLeases (owner, ttl, objectKeys, memberId = ownerMember(owner)) {
    if (objectKeys.length === 0) {
      return { renewed: new Set(), moved: new Set() }
    }

    const keys = [...objectKeys.map(key => this.#leaseKey(key)), ...objectKeys.map(key => this.#destinationKey(key))]
    const [renewed, moved] = await this.#redis.doRenewLeases(keys.length, ...keys, owner, ttl, memberId)
    return { renewed: new Set(renewed.map(index => objectKeys[index - 1])), moved: new Set(moved.map(index => objectKeys[index - 1])) }
  }

  // The lease of an object, as { owner, token } (the owner is a thread of a member), or null when the object is not
  // active
  async getLease (objectKey) {
    const [owner, token] = await this.#redis.hmget(this.#leaseKey(objectKey), 'owner', 'token')
    return owner === null ? null : { owner, token: Number(token) }
  }

  async releaseLease (objectKey, owner) {
    await this.#redis.doReleaseLease(this.#leaseKey(objectKey), owner)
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

    for (const match of [`${this.#prefix}:destination:${pattern}*`, `${this.#prefix}:do:lease:${pattern}*`, `${this.#prefix}:do:fence:${pattern}*`]) {
      let cursor = '0'

      do {
        const [next, keys] = await this.#redis.scan(cursor, 'MATCH', match, 'COUNT', 500)
        cursor = next

        if (keys.length > 0) {
          await this.#redis.del(...keys)
        }
      } while (cursor !== '0')
    }

    await this.deleteAlarms(objectKeyPrefix)
  }

  listLiveMembers () {
    return this.#coordinator.listLiveMembers()
  }

  // The record of a live member, as { memberId, address, namespaces, draining }, where namespaces is null when the
  // member advertises none (every namespace), or null when the member is not live
  async getMember (memberId) {
    const [address, namespaces, draining] = await this.#redis.hmget(this.#memberKey(memberId), 'address', 'namespaces', 'draining')

    if (address === null) {
      return null
    }

    return { memberId, address, namespaces: namespaces === null ? null : JSON.parse(namespaces), draining: draining === '1' }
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
  // 'dead', 'draining' or 'unhosted' (the target is not live, is draining or does not host the namespace of the object).
  // The token is the fencing token of the lease held when the placement was rebound, or null when the object was not
  // active: it identifies the activation which the source has to stop.
  async rebindDestination (objectKey, from, to) {
    const keyId = objectKey.split('/')[1]
    const [outcome, token = 0] = await this.#redis.doRebindDestination(this.#destinationKey(objectKey), this.#memberKey(to), this.#leaseKey(objectKey), from, to, keyId)
    return { outcome, token: token || null }
  }

  // The placements of the objects of the application, as { objectKey, memberIds }, read with SCAN: for the tools which
  // run outside the Watt instances, until the objects of each member are indexed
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
  async pickMember (objectKey, exclude = []) {
    await this.#loadNamespaces()
    const candidates = (await this.listLiveMembers()).filter(member => !exclude.includes(member.memberId))
    return this.#strategy.pick(candidates, { destinationId: objectKey }) ?? null
  }

  // The process running a member, as { pid, started }, or null, see processIncarnation()
  async getMemberIncarnation (memberId) {
    const [pid, started] = await this.#redis.hmget(this.#memberKey(memberId), 'pid', 'started')
    return pid === null ? null : { pid: Number(pid), started: Number(started) }
  }

  // Records the process running a member. A new process is not draining: the flag of the previous one is cleared with
  // the same command, so that no heartbeat finds the new process draining, see heartbeat()
  async setMemberIncarnation (memberId, { pid, started }) {
    await this.#redis.multi().hset(this.#memberKey(memberId), 'pid', String(pid), 'started', String(started)).hdel(this.#memberKey(memberId), 'draining').exec()
  }

  // Marks a member as draining in its record, or not anymore: a draining member is bound to no new object by the
  // coordinator, atomically with the binding, and receives no moved one, see rebindDestinationScript. The flag outlives
  // the heartbeats, which rewrite the other fields only, and the record: a member which restarts within the TTL of its
  // record clears it, see setMemberIncarnation(). The Member of this thread, when it is the one marked, keeps the flag
  // in a record it writes again after it expired; the command, which has no Member, writes the record directly, and the
  // Members of the member learn the flag at their next heartbeat, see heartbeat().
  async setMemberDraining (memberId, draining) {
    if (this.#member?.memberId === memberId) {
      await this.#member.setDraining(draining)
    } else if (draining) {
      await this.#redis.hset(this.#memberKey(memberId), 'draining', '1')
    } else {
      await this.#redis.hdel(this.#memberKey(memberId), 'draining')
    }
  }

  // Writes the namespaces a member hosts in its record, see NamespaceStrategy. Written before the heartbeat which makes
  // the record live, so that the member is never eligible for namespaces it does not host; a record which expired
  // meanwhile is created without a TTL, and gets one from the heartbeat which follows.
  async setMemberNamespaces (memberId, keyIds) {
    await this.#redis.hset(this.#memberKey(memberId), 'namespaces', JSON.stringify(keyIds))
  }

  // Removes a member from the placement of an object, so that the next resolution places it again: used by a member
  // which does not host the namespace of an object placed on it. Only that member is removed, atomically: a release
  // delayed past a new placement leaves the new member in place.
  async releaseDestination (objectKey, memberId) {
    await this.#redis.srem(this.#destinationKey(objectKey), memberId)
  }

  // Returns { memberId, address, reassigned, previous } or null when every member owning the object is dead and
  // reassignment is not allowed, or when there are no live members, or when no live member hosts the namespace of a
  // new object. Concurrent resolutions agree on a single owner.
  async resolve (objectKey, reassign) {
    await this.#loadNamespaces()
    const owner = await this.#coordinator.resolveDestination(objectKey, { claimOnMiss: true, reassignOrphans: reassign })

    if (!owner) {
      return null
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
      pipeline.hmget(this.#memberKey(memberId), 'namespaces', 'draining')
    }

    const results = await pipeline.exec()
    this.#namespaces.clear()
    this.#draining.clear()

    for (let i = 0; i < memberIds.length; i++) {
      const [err, [value, draining]] = results[i]

      if (err) {
        throw err
      }

      if (draining === '1') {
        this.#draining.add(memberIds[i])
      }

      this.#namespaces.set(memberIds[i], draining === '1' ? new Set() : value === null ? null : new Set(JSON.parse(value)))
    }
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

  // The placement of an object, as @platformatic/coordinator keys it
  #destinationKey (objectKey) {
    return `${this.#prefix}:destination:${objectKey}`
  }

  #leaseKey (objectKey) {
    return `${this.#prefix}:do:lease:${objectKey}`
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
