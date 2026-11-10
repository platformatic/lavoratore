import { ensureLoggableError } from '@platformatic/foundation'
import { Member, Registry } from '@platformatic/coordinator'
import { Redis } from 'iovalkey'

// Every script runs atomically, so leases, fencing tokens, claims and destinations never race

// Acquires the lease, or extends it when the owner already holds it. A new owner gets a new fencing token.
const acquireLeaseScript = `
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

// Extends the leases which the owner still holds, and returns their (1-based) indexes
const renewLeasesScript = `
  local owned = {}

  for i, key in ipairs(KEYS) do
    if redis.call('HGET', key, 'owner') == ARGV[1] then
      redis.call('PEXPIRE', key, ARGV[2])
      owned[#owned + 1] = i
    end
  end

  return owned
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

// Glob characters in key prefixes match literally in SCAN patterns
function escapeGlob (value) {
  return value.replace(/[*?[\]\\]/g, match => `\\${match}`)
}

// The registry used for multi-node placement. Members and destinations are managed by @platformatic/coordinator, under
// the "<keyPrefix>:<application>" prefix, so coordinator registries can read them. Leases, fencing counters and the
// alarm index are stored next to them, using the same connection, which can be shared with other registries.
export class ValkeyRegistry {
  #redis
  #ownsRedis
  #prefix
  #coordinator

  constructor ({ url, redis, keyPrefix, application, strategy, commandTimeout, logger }) {
    this.#prefix = `${keyPrefix}:${application}`
    this.#ownsRedis = !redis
    this.#redis = redis ?? ValkeyRegistry.connect(url, commandTimeout, logger)

    this.#redis.defineCommand('doAcquireLease', { numberOfKeys: 2, lua: acquireLeaseScript })
    this.#redis.defineCommand('doRenewLeases', { lua: renewLeasesScript })
    this.#redis.defineCommand('doReleaseLease', { numberOfKeys: 1, lua: releaseLeaseScript })
    this.#redis.defineCommand('doRaiseFence', { numberOfKeys: 2, lua: raiseFenceScript })
    this.#redis.defineCommand('doAddAlarm', { numberOfKeys: 2, lua: addAlarmScript })
    this.#redis.defineCommand('doRetryAlarm', { numberOfKeys: 2, lua: retryAlarmScript })
    this.#redis.defineCommand('doClaimDueAlarms', { numberOfKeys: 1, lua: claimDueAlarmsScript })
    this.#redis.defineCommand('doCommitCatalog', { numberOfKeys: 1, lua: commitCatalogScript })

    // ClusterNode caches the owners, and only logs reassignments once
    this.#coordinator = new Registry({ redis: this.#redis, keyPrefix: this.#prefix, strategy, cache: false })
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

  // Returns a coordinator Member sharing this connection, whose heartbeats keep its record alive
  member ({ memberId, address, ttl, getLoad }) {
    return new Member({ redis: this.#redis, keyPrefix: this.#prefix, memberId, address, ttl, getLoad })
  }

  // Returns { token } when the lease is acquired (or already held by the owner), { owner, expiresAt } otherwise
  async acquireLease (objectKey, owner, ttl) {
    const [acquired, value, pttl] = await this.#redis.doAcquireLease(this.#leaseKey(objectKey), this.#fenceKey(objectKey), owner, ttl)
    return acquired === 1 ? { token: value } : { owner: value, expiresAt: Date.now() + Math.max(pttl, 0) }
  }

  // Extends the leases of the owner and returns the keys of the objects it still owns
  async renewLeases (owner, ttl, objectKeys) {
    if (objectKeys.length === 0) {
      return new Set()
    }

    const owned = await this.#redis.doRenewLeases(objectKeys.length, ...objectKeys.map(key => this.#leaseKey(key)), owner, ttl)
    return new Set(owned.map(index => objectKeys[index - 1]))
  }

  async releaseLease (objectKey, owner) {
    await this.#redis.doReleaseLease(this.#leaseKey(objectKey), owner)
  }

  // Returns the new token, or null when the owner does not hold the lease anymore
  async raiseFence (objectKey, owner, minimum) {
    return this.#redis.doRaiseFence(this.#leaseKey(objectKey), this.#fenceKey(objectKey), owner, minimum)
  }

  async setAlarm ({ objectKey, namespace, id }, time) {
    await this.#redis
      .multi()
      .hset(this.#alarmKey(objectKey), { namespace, id, time, retry: 0 })
      .zadd(this.#alarmsKey(), time, objectKey)
      .exec()
  }

  // Adds the alarm unless the object already has an entry, which the host keeps current. Returns true when added.
  async addAlarm ({ objectKey, namespace, id }, time) {
    return (await this.#redis.doAddAlarm(this.#alarmsKey(), this.#alarmKey(objectKey), objectKey, namespace, id, time)) === 1
  }

  async deleteAlarm (objectKey) {
    await this.#redis.multi().del(this.#alarmKey(objectKey)).zrem(this.#alarmsKey(), objectKey).exec()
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

  // Returns { memberId, address, reassigned, previous } or null when every member owning the object is dead and
  // reassignment is not allowed, or when there are no live members. Concurrent resolutions agree on a single owner.
  async resolve (objectKey, reassign) {
    const owner = await this.#coordinator.resolveDestination(objectKey, { claimOnMiss: true, reassignOrphans: reassign })

    if (!owner) {
      return null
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
