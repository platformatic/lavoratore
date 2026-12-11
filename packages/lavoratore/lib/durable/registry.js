import { mkdirSync } from 'node:fs'
import { dirname } from 'node:path'
import { DatabaseSync } from 'node:sqlite'

const schema = `
  CREATE TABLE IF NOT EXISTS leases (
    object_key TEXT PRIMARY KEY,
    owner TEXT,
    token INTEGER NOT NULL,
    expires_at INTEGER NOT NULL
  );

  CREATE TABLE IF NOT EXISTS alarms (
    object_key TEXT PRIMARY KEY,
    application TEXT NOT NULL,
    namespace TEXT NOT NULL,
    id TEXT NOT NULL,
    time INTEGER NOT NULL,
    due INTEGER NOT NULL,
    retry INTEGER NOT NULL DEFAULT 0,
    claimed_until INTEGER
  );

  CREATE INDEX IF NOT EXISTS alarms_due ON alarms (application, due);

  CREATE TABLE IF NOT EXISTS migrations (
    application TEXT PRIMARY KEY,
    tag TEXT NOT NULL
  );

  CREATE TABLE IF NOT EXISTS catalog (
    application TEXT PRIMARY KEY,
    revision INTEGER NOT NULL,
    document TEXT NOT NULL
  );
`

function releasedBy (owner, incarnation) {
  return `${owner}\n${incarnation}`
}

// The node local registry, shared by all the threads of the process (and by other processes using the same folder).
// It holds object leases, the alarm index, the applied migrations and, with the local placement and no replica, the catalog
// of the namespaces. Every operation runs in its own transaction.
export class LocalRegistry {
  #db
  #statements

  constructor (path) {
    mkdirSync(dirname(path), { recursive: true })

    this.#db = new DatabaseSync(path)
    this.#db.exec('PRAGMA busy_timeout = 10000;')

    // Switching to WAL fails right away, without waiting for the busy timeout, while another connection is opening the
    // database, which happens when several applications of the process start together
    const deadline = Date.now() + 10000

    while (true) {
      try {
        this.#db.exec('PRAGMA journal_mode = WAL;')
        break
      } catch (err) {
        if (!/locked|busy/i.test(err.message) || Date.now() > deadline) {
          throw err
        }

        Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 10)
      }
    }

    this.#db.exec('PRAGMA synchronous = FULL;')
    this.#transaction(() => {
      this.#db.exec(schema)

      // Who released the lease last, see releaseLease(): added to the registries made before it
      if (!this.#db.prepare("SELECT 1 FROM pragma_table_info('leases') WHERE name = 'released_by'").get()) {
        this.#db.exec('ALTER TABLE leases ADD COLUMN released_by TEXT')
      }

      // The ID of the lease, see acquireLease()
      if (!this.#db.prepare("SELECT 1 FROM pragma_table_info('leases') WHERE name = 'lease_id'").get()) {
        this.#db.exec('ALTER TABLE leases ADD COLUMN lease_id TEXT')
      }
    })
    this.#statements = new Map()
  }

  // Operations are synchronous, so leases can be renewed in the middle of a write
  get synchronous () {
    return true
  }

  // Returns { token } when the lease is acquired (or already held by the owner), { owner, expiresAt } otherwise.
  //
  // Every acquisition of a lease which was not held gives a new token. With resumes, it also tells the token of the
  // lease before, when the one which released it is this owner in this process (incarnation), and nobody acquired
  // the lease since: what a wake needs to know before it reuses the generation of its replica, and no more than
  // that. It is not a proof: a registry which lost data says the same. See docs/design/wake-reuse.md.
  //
  // With lease, an ID the owner makes for the lease it would acquire, the result has the ID of the lease it holds
  // now: the one given when the lease was acquired by this call, and the one it was acquired with, or null, when the
  // owner held it already and it was extended. A token does not tell the two apart: a registry which lost data gives
  // one twice. The release and the renewals which carry an ID do nothing to a lease with another one.
  acquireLease (objectKey, owner, ttl, _memberId, { incarnation = null, lease: id = null } = {}) {
    return this.#transaction(() => {
      const now = Date.now()
      const lease = this.#get('SELECT owner, token, expires_at, released_by, lease_id FROM leases WHERE object_key = ?', objectKey)
      const withId = result => id === null ? result : { ...result, lease: result.lease ?? id }

      if (!lease) {
        this.#run('INSERT INTO leases (object_key, owner, token, expires_at, lease_id) VALUES (?, ?, 1, ?, ?)', objectKey, owner, now + ttl, id)
        return withId({ token: 1 })
      }

      if (lease.owner === owner) {
        this.#run('UPDATE leases SET expires_at = ? WHERE object_key = ?', now + ttl, objectKey)
        return id === null ? { token: lease.token } : { token: lease.token, lease: lease.lease_id }
      }

      if (lease.owner === null || lease.expires_at <= now) {
        const token = lease.token + 1
        // A lease which expired was not released: nothing is resumed
        const resumes = lease.owner === null && incarnation !== null && lease.released_by === releasedBy(owner, incarnation)
        this.#run('UPDATE leases SET owner = ?, token = ?, expires_at = ?, released_by = NULL, lease_id = ? WHERE object_key = ?', owner, token, now + ttl, id, objectKey)
        return withId(resumes ? { token, resumes: lease.token } : { token })
      }

      return { owner: lease.owner, expiresAt: lease.expires_at }
    })
  }

  // Extends all the leases of the owner and returns { renewed, moved }: the keys of the objects it still owns, and
  // those of the objects which moved to another member, always empty with the local placement
  //
  // With tokens, one for each of objectKeys, only those leases are extended, and each only while its token is the one
  // given: the renewal of an activation which arrives after the owner released the lease and acquired it again does
  // not extend the new one.
  // And with leases, the ID of each, null for one without, only while its ID is the one given.
  renewLeases (owner, ttl, objectKeys = [], _memberId, _updates, tokens = null, leases = null) {
    return this.#transaction(() => {
      if (tokens !== null) {
        const renewed = new Set()
        const expiresAt = Date.now() + ttl

        for (let i = 0; i < objectKeys.length; i++) {
          const id = leases?.[i] ?? null
          const { changes } = this.#run('UPDATE leases SET expires_at = ? WHERE object_key = ? AND owner = ? AND token = ? AND (? IS NULL OR lease_id = ?)', expiresAt, objectKeys[i], owner, tokens[i], id, id)

          if (changes > 0) {
            renewed.add(objectKeys[i])
          }
        }

        return { renewed, moved: new Set() }
      }

      this.#run('UPDATE leases SET expires_at = ? WHERE owner = ?', Date.now() + ttl, owner)
      return { renewed: new Set(this.#all('SELECT object_key FROM leases WHERE owner = ?', owner).map(row => row.object_key)), moved: new Set() }
    })
  }

  // With token, the lease is released only while it is the one of that token: the release of an activation which
  // arrives after the owner acquired the lease again leaves the new one alone. With incarnation, the registry
  // remembers who released, for acquireLease().
  // Extends one lease, while the owner holds it with the token: returns whether it did. Unlike acquireLease(), it
  // changes nothing of a lease the owner holds under another token.
  renewLease (objectKey, owner, ttl, token, id = null) {
    return this.#transaction(() => this.#run('UPDATE leases SET expires_at = ? WHERE object_key = ? AND owner = ? AND token = ? AND (? IS NULL OR lease_id = ?)', Date.now() + ttl, objectKey, owner, token, id, id).changes > 0)
  }

  // With lease, its ID, only while it is that lease: see acquireLease().
  releaseLease (objectKey, owner, { token = null, incarnation = null, lease: id = null } = {}) {
    this.#transaction(() => {
      this.#run(
        'UPDATE leases SET owner = NULL, expires_at = 0, released_by = ?, lease_id = NULL WHERE object_key = ? AND owner = ? AND (? IS NULL OR token = ?) AND (? IS NULL OR lease_id = ?)',
        incarnation === null ? null : releasedBy(owner, incarnation),
        objectKey,
        owner,
        token,
        token,
        id,
        id
      )
    })
  }

  // The lease of an object, as { owner, token, expiresAt }, or null when nobody holds it, as ValkeyRegistry.getLease()
  getLease (objectKey) {
    const lease = this.#get('SELECT owner, token, expires_at FROM leases WHERE object_key = ?', objectKey)
    return lease && lease.owner !== null ? { owner: lease.owner, token: lease.token, expiresAt: lease.expires_at } : null
  }

  // Moves the fencing token past the one stored in an object database, i.e. after the registry was lost. Returns the
  // new token, or null when the owner does not hold the lease anymore.
  raiseFence (objectKey, owner, minimum) {
    return this.#transaction(() => {
      const lease = this.#get('SELECT owner, token FROM leases WHERE object_key = ?', objectKey)

      if (lease?.owner !== owner) {
        return null
      }

      const token = Math.max(lease.token + 1, minimum)
      this.#run('UPDATE leases SET token = ? WHERE object_key = ?', token, objectKey)
      return token
    })
  }

  // "time" is the time the object scheduled, "due" the time of the next attempt, which differs from it when retrying.
  // Setting an alarm resets its retries and any claim. Set by the owner of the object: returns false, and changes
  // nothing, when the lease is not held by the owner with the token, see ValkeyRegistry.
  setAlarm ({ objectKey, application, namespace, id, owner, token }, time) {
    return this.#transaction(() => {
      if (!this.#holdsLease(objectKey, owner, token)) {
        return false
      }

      this.#run(
        `INSERT INTO alarms (object_key, application, namespace, id, time, due, retry, claimed_until) VALUES (?, ?, ?, ?, ?, ?, 0, NULL)
          ON CONFLICT (object_key) DO UPDATE SET time = excluded.time, due = excluded.due, retry = 0, claimed_until = NULL`,
        objectKey,
        application,
        namespace,
        id,
        time,
        time
      )

      return true
    })
  }

  #holdsLease (objectKey, owner, token) {
    const lease = this.#get('SELECT owner, token FROM leases WHERE object_key = ?', objectKey)
    return lease !== undefined && lease.owner === owner && lease.token === token
  }

  // Adds the alarm unless the object already has an entry, which the host keeps current. Returns true when added.
  addAlarm ({ objectKey, application, namespace, id }, time) {
    return this.#transaction(() => {
      const { changes } = this.#run(
        `INSERT INTO alarms (object_key, application, namespace, id, time, due, retry, claimed_until) VALUES (?, ?, ?, ?, ?, ?, 0, NULL)
          ON CONFLICT (object_key) DO NOTHING`,
        objectKey,
        application,
        namespace,
        id,
        time,
        time
      )

      return changes > 0
    })
  }

  // With the lease of the owner, as setAlarm(); without, unconditionally
  deleteAlarm (objectKey, lease = null) {
    return this.#transaction(() => {
      if (lease !== null && !this.#holdsLease(objectKey, lease.owner, lease.token)) {
        return false
      }

      this.#run('DELETE FROM alarms WHERE object_key = ?', objectKey)
      return true
    })
  }

  getAlarm (objectKey) {
    return this.#get('SELECT time, due, retry, claimed_until FROM alarms WHERE object_key = ?', objectKey)
  }

  retryAlarm (objectKey, due, retry) {
    this.#transaction(() => {
      this.#run('UPDATE alarms SET due = ?, retry = ?, claimed_until = NULL WHERE object_key = ?', due, retry, objectKey)
    })
  }

  // Claims the alarms of the application which are due, so that no other scheduler delivers them until the claim expires
  claimDueAlarms (application, claimTtl, limit = 100) {
    return this.#transaction(() => {
      const now = Date.now()
      const due = this.#all(
        `SELECT object_key, namespace, id, time, retry FROM alarms
          WHERE application = ? AND due <= ? AND (claimed_until IS NULL OR claimed_until <= ?)
          ORDER BY due LIMIT ?`,
        application,
        now,
        now,
        limit
      )

      for (const alarm of due) {
        this.#run('UPDATE alarms SET claimed_until = ? WHERE object_key = ?', now + claimTtl, alarm.object_key)
      }

      return due.map(({ object_key: objectKey, namespace, id, time, retry }) => ({ objectKey, namespace, id, time, retry }))
    })
  }

  // Returns the time of the next alarm of the application which is not claimed, if any
  nextAlarmTime (application) {
    const now = Date.now()
    const row = this.#get(
      `SELECT MIN(CASE WHEN claimed_until IS NOT NULL AND claimed_until > ? THEN claimed_until ELSE due END) AS next
        FROM alarms WHERE application = ?`,
      now,
      application
    )

    return row?.next ?? null
  }

  // Deletes the leases and the alarms of the objects whose key starts with the prefix, i.e. all the objects of a
  // namespace. Their owners lose the lease at the next renewal.
  deleteObjects (objectKeyPrefix) {
    this.#transaction(() => {
      this.#run('DELETE FROM alarms WHERE substr(object_key, 1, ?) = ?', objectKeyPrefix.length, objectKeyPrefix)
      this.#run('DELETE FROM leases WHERE substr(object_key, 1, ?) = ?', objectKeyPrefix.length, objectKeyPrefix)
    })
  }

  // Returns { document, version }, with a null document when the application has no catalog yet
  loadCatalog (application) {
    const row = this.#get('SELECT revision, document FROM catalog WHERE application = ?', application)
    return row ? { document: JSON.parse(row.document), version: row.revision } : { document: null, version: null }
  }

  // Writes the catalog unless another writer changed it since version was loaded. Returns whether it was written.
  commitCatalog (application, document, version) {
    return this.#transaction(() => {
      const current = this.#get('SELECT revision FROM catalog WHERE application = ?', application)?.revision ?? null

      if (current !== version) {
        return false
      }

      this.#run(
        'INSERT INTO catalog (application, revision, document) VALUES (?, ?, ?) ON CONFLICT (application) DO UPDATE SET revision = excluded.revision, document = excluded.document',
        application,
        document.revision,
        JSON.stringify(document)
      )

      return true
    })
  }

  deleteNamespaceAlarms (application, namespace) {
    this.#transaction(() => this.#run('DELETE FROM alarms WHERE application = ? AND namespace = ?', application, namespace))
  }

  // Runs fn with the last applied migration tag of the application, while holding the write lock of the registry.
  // fn returns the new tag.
  applyMigrations (application, fn) {
    return this.#transaction(() => {
      const current = this.#get('SELECT tag FROM migrations WHERE application = ?', application)?.tag ?? null
      const tag = fn(current)

      if (tag && tag !== current) {
        this.#run(
          'INSERT INTO migrations (application, tag) VALUES (?, ?) ON CONFLICT (application) DO UPDATE SET tag = excluded.tag',
          application,
          tag
        )
      }

      return tag
    })
  }

  close () {
    this.#statements.clear()
    this.#db.close()
  }

  // Nested calls (i.e. from the applyMigrations callback) join the current transaction
  #transaction (fn) {
    if (this.#db.isTransaction) {
      return fn()
    }

    this.#db.exec('BEGIN IMMEDIATE')

    try {
      const result = fn()
      this.#db.exec('COMMIT')
      return result
    } catch (err) {
      this.#db.exec('ROLLBACK')
      throw err
    }
  }

  #prepare (sql) {
    let statement = this.#statements.get(sql)

    if (!statement) {
      statement = this.#db.prepare(sql)
      this.#statements.set(sql, statement)
    }

    return statement
  }

  #get (sql, ...params) {
    return this.#prepare(sql).get(...params)
  }

  #all (sql, ...params) {
    return this.#prepare(sql).all(...params)
  }

  #run (sql, ...params) {
    return this.#prepare(sql).run(...params)
  }
}
