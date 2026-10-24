import { ensureLoggableError } from '@platformatic/foundation'
import { createStrategy } from '@platformatic/coordinator'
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

// Returns the member owning a destination. The set of members of a destination has a single member, unless the
// coordinator data model was changed by someone else: in that case the lowest live member wins, so every caller picks
// the same one. An empty set (or a set of dead members, when reassigning) is claimed by the candidate.
const resolveScript = `
  local members = redis.call('SMEMBERS', KEYS[1])
  table.sort(members)

  for _, member in ipairs(members) do
    local address = redis.call('HGET', ARGV[1] .. member, 'address')

    if address then
      return { 'owner', member, address }
    end
  end

  if #members > 0 and ARGV[3] ~= '1' then
    return { 'orphan', members[1] }
  end

  if ARGV[2] == '' then
    return { 'pick' }
  end

  local address = redis.call('HGET', ARGV[1] .. ARGV[2], 'address')

  if not address then
    return { 'pick' }
  end

  redis.call('DEL', KEYS[1])
  redis.call('SADD', KEYS[1], ARGV[2])

  if #members > 0 then
    return { 'reassigned', ARGV[2], address, members[1] }
  end

  return { 'claimed', ARGV[2], address }
`

// The registry used for multi-node placement. Members and destinations follow the data model of
// @platformatic/coordinator, under the "<keyPrefix>:<application>" prefix, so coordinator registries can read them.
// Leases, fencing counters and the alarm index are stored next to them.
export class ValkeyRegistry {
  #redis
  #prefix
  #strategy
  #logger
  #lastError

  constructor ({ url, keyPrefix, application, strategy, commandTimeout, logger }) {
    this.#prefix = `${keyPrefix}:${application}`
    this.#strategy = createStrategy(strategy)
    this.#logger = logger
    this.#lastError = 0

    // Commands must fail quickly when Valkey is unreachable: lease renewals cannot wait longer than the lease
    this.#redis = new Redis(url, {
      commandTimeout,
      maxRetriesPerRequest: 1,
      retryStrategy: times => Math.min(times * 100, 1000)
    })

    this.#redis.on('error', err => {
      // Reconnection errors are reported at most every 10 seconds
      if (Date.now() - this.#lastError > 10000) {
        this.#lastError = Date.now()
        this.#logger.warn({ err: ensureLoggableError(err) }, 'Cannot connect to Valkey.')
      }
    })

    this.#redis.defineCommand('doAcquireLease', { numberOfKeys: 2, lua: acquireLeaseScript })
    this.#redis.defineCommand('doRenewLeases', { lua: renewLeasesScript })
    this.#redis.defineCommand('doReleaseLease', { numberOfKeys: 1, lua: releaseLeaseScript })
    this.#redis.defineCommand('doRaiseFence', { numberOfKeys: 2, lua: raiseFenceScript })
    this.#redis.defineCommand('doRetryAlarm', { numberOfKeys: 2, lua: retryAlarmScript })
    this.#redis.defineCommand('doClaimDueAlarms', { numberOfKeys: 1, lua: claimDueAlarmsScript })
    this.#redis.defineCommand('doResolve', { numberOfKeys: 1, lua: resolveScript })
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

  // Same as Member.register() of the coordinator: the record expires unless refreshed
  async heartbeat (memberId, address, load, ttl) {
    await this.#redis
      .multi()
      .sadd(this.#membersKey(), memberId)
      .hset(this.#memberKey(memberId), { address, load: String(load) })
      .expire(this.#memberKey(memberId), ttl)
      .exec()
  }

  async listLiveMembers () {
    const memberIds = await this.#redis.smembers(this.#membersKey())

    if (memberIds.length === 0) {
      return []
    }

    const pipeline = this.#redis.pipeline()

    for (const memberId of memberIds) {
      pipeline.hmget(this.#memberKey(memberId), 'address', 'load')
    }

    const results = await pipeline.exec()
    const live = []

    for (let i = 0; i < memberIds.length; i++) {
      const [err, fields] = results[i]

      if (!err && fields?.[0]) {
        live.push({ memberId: memberIds[i], address: fields[0], load: parseInt(fields[1] ?? '0', 10) || 0 })
      }
    }

    return live
  }

  // Returns { memberId, address, reassigned, previous } or null when every member owning the object is dead and
  // reassignment is not allowed, or when there are no live members
  async resolve (objectKey, reassign) {
    const memberPrefix = `${this.#prefix}:member:`
    const destination = this.#destinationKey(objectKey)
    let result = await this.#redis.doResolve(destination, memberPrefix, '', reassign ? '1' : '0')

    if (result[0] === 'pick') {
      const candidate = this.#strategy.pick(await this.listLiveMembers(), { destinationId: objectKey })

      if (!candidate) {
        return null
      }

      result = await this.#redis.doResolve(destination, memberPrefix, candidate.memberId, reassign ? '1' : '0')
    }

    const [status, memberId, address, previous] = result

    if (status === 'orphan' || status === 'pick') {
      return null
    }

    return { memberId, address, reassigned: status === 'reassigned', previous: previous ?? null }
  }

  async close () {
    try {
      await this.#redis.quit()
    } catch {
      this.#redis.disconnect()
    }
  }

  #membersKey () {
    return `${this.#prefix}:members`
  }

  #memberKey (memberId) {
    return `${this.#prefix}:member:${memberId}`
  }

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

  #alarmKey (objectKey) {
    return `${this.#prefix}:do:alarm:${objectKey}`
  }
}
