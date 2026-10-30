import { mkdirSync, statSync } from 'node:fs'
import { dirname } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { deserialize, serialize } from 'node:v8'
import { defaultLimits } from './config.js'
import { ownershipLost } from './errors.js'
import {
  containsTrigger,
  isReadOnly,
  splitStatements,
  SqlStorageCursor,
  toBinding,
  toResultValue,
  validateStatement
} from './sql.js'

// Same limit as SQLite-backed Durable Objects. The other limits are configurable, see defaultLimits.
const maxKeySize = 2048
const maxCachedStatements = 100

// node:sqlite exposes the run-time limits of SQLite from Node.js 24.15. Before, the limits which can be checked before
// running a statement are enforced by Lavoratore, with the same errors.
export const nativeLimits = (() => {
  // limits is an own property of each connection
  const db = new DatabaseSync(':memory:')
  const supported = typeof db.limits === 'object'
  db.close()
  return supported
})()
export const nativeOnlyLimits = ['maxColumns', 'maxFunctionArguments', 'maxLikePatternLength']

const sqliteLimits = {
  maxRowBytes: 'length',
  maxStatementLength: 'sqlLength',
  maxBoundParameters: 'variableNumber',
  maxColumns: 'column',
  maxFunctionArguments: 'functionArg',
  maxLikePatternLength: 'likePatternLength'
}

// The errors of node:sqlite
function sqliteError (message, errcode, errstr = message) {
  const error = new Error(message)
  error.code = 'ERR_SQLITE_ERROR'
  error.errcode = errcode
  error.errstr = errstr
  return error
}

const tooBig = () => sqliteError('string or blob too big', 18)

function bindingSize (value) {
  if (typeof value === 'string') {
    return Buffer.byteLength(value)
  }

  return value instanceof Uint8Array ? value.byteLength : 0
}

const noop = () => {}

function validateKey (key) {
  if (typeof key !== 'string') {
    throw new TypeError('Durable Object storage keys must be strings.')
  }

  if (Buffer.byteLength(key) > maxKeySize) {
    throw new RangeError(`Keys cannot be larger than ${maxKeySize} bytes.`)
  }
}

function serializeValue (key, value, maxValueBytes) {
  const serialized = serialize(value)

  if (maxValueBytes !== null && Buffer.byteLength(key) + serialized.length > maxValueBytes) {
    throw new RangeError(`Values cannot be larger than ${maxValueBytes} bytes, including their key.`)
  }

  return serialized
}

function toTime (scheduledTime) {
  const time = scheduledTime instanceof Date ? scheduledTime.getTime() : scheduledTime

  if (typeof time !== 'number' || !Number.isFinite(time)) {
    throw new TypeError('The alarm time must be a number of milliseconds since the epoch or a Date.')
  }

  return Math.trunc(time)
}

// The storage of a single Durable Object, in its own SQLite database.
//
// Writes made in the same turn of the event loop are coalesced in one implicit transaction, committed in a microtask.
// Every transaction checks the fencing token first, so a former owner can never write after a new owner took over.
export class ObjectStorage {
  #db
  #path
  #token
  #objectKey
  #sqlEnabled
  #limits
  #hooks
  #statements
  #open
  #explicitDepth
  #savepoints
  #alarmDirty
  #failure
  #sql
  #kv

  // hooks: lock/unlock the input gate, checkWritable (throws when the lease may have expired), onFatal (the instance
  // must be reset), onCommit (called after every commit), onAlarmChange (called after a commit which changed the alarm)
  // and hasAlarmHandler.
  //
  // With replicated storage, the WAL is checkpointed only by checkpoint(), once its content was replicated.
  constructor ({ path, token, objectKey, sql = true, replicated = false, limits = defaultLimits, hooks = {} }) {
    mkdirSync(dirname(path), { recursive: true })

    this.#path = path
    this.#token = token
    this.#objectKey = objectKey
    this.#sqlEnabled = sql
    this.#limits = limits
    this.#hooks = {
      lock: noop,
      unlock: noop,
      checkWritable: noop,
      onFatal: noop,
      onCommit: noop,
      onAlarmChange: noop,
      hasAlarmHandler: () => true,
      ...hooks
    }
    this.#statements = new Map()
    this.#open = false
    this.#explicitDepth = 0
    this.#savepoints = 0
    this.#alarmDirty = false
    this.#failure = null

    this.#db = new DatabaseSync(path)

    try {
      this.#db.exec(
        'PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL; PRAGMA foreign_keys = ON; PRAGMA busy_timeout = 1000;'
      )

      if (replicated) {
        this.#db.exec('PRAGMA wal_autocheckpoint = 0')
      }

      this.#applyLimits()
      this.#initialize()
    } catch (err) {
      this.#db.close()
      throw err
    }

    this.#sql = this.#createSqlApi()
    this.#kv = this.#createKvApi()
  }

  get sql () {
    if (!this.#sqlEnabled) {
      throw new Error('SQL is not enabled for this Durable Object class. Declare it in "new_sqlite_classes" in the migrations.')
    }

    return this.#sql
  }

  get kv () {
    return this.#kv
  }

  get databaseSize () {
    const { page_count: pages } = this.#prepare('PRAGMA page_count').get()
    const { page_size: size } = this.#prepare('PRAGMA page_size').get()
    return pages * size
  }

  get failure () {
    return this.#failure
  }

  // Asynchronous key-value API
  get (keys) {
    return this.#gated(() => {
      if (Array.isArray(keys)) {
        const result = new Map()

        for (const key of keys) {
          const value = this.#getValue(key)

          if (value !== undefined) {
            result.set(key, value)
          }
        }

        return result
      }

      return this.#getValue(keys)
    })
  }

  put (keyOrEntries, value) {
    return this.#gated(() => {
      if (typeof keyOrEntries === 'object' && keyOrEntries !== null) {
        for (const [key, entry] of Object.entries(keyOrEntries)) {
          this.#putValue(key, entry)
        }
      } else {
        this.#putValue(keyOrEntries, value)
      }
    })
  }

  delete (keys) {
    return this.#gated(() => {
      if (Array.isArray(keys)) {
        let deleted = 0

        for (const key of keys) {
          deleted += this.#deleteValue(key) ? 1 : 0
        }

        return deleted
      }

      return this.#deleteValue(keys)
    })
  }

  list (options) {
    return this.#gated(() => new Map(this.#listValues(options)))
  }

  // Removes all keys and SQL tables. As on Cloudflare, the alarm is kept.
  deleteAll () {
    return this.#gated(() => {
      this.#ensureTransaction()
      this.#guard(() => this.#deleteAll())
    })
  }

  getAlarm () {
    return this.#gated(() => {
      this.#checkFailure()
      return this.#readAlarm()
    })
  }

  setAlarm (scheduledTime) {
    return this.#gated(() => {
      const time = toTime(scheduledTime)

      if (!this.#hooks.hasAlarmHandler()) {
        throw new Error('Your Durable Object class must have an alarm() handler in order to call setAlarm().')
      }

      this.#ensureTransaction()
      this.#guard(() =>
        this.#prepare("INSERT INTO _plt_meta (key, value) VALUES ('alarm', ?) ON CONFLICT (key) DO UPDATE SET value = excluded.value").run(time)
      )
      this.#alarmDirty = true
    })
  }

  deleteAlarm () {
    return this.#gated(() => {
      this.#ensureTransaction()
      this.#guard(() => this.#prepare("DELETE FROM _plt_meta WHERE key = 'alarm'").run())
      this.#alarmDirty = true
    })
  }

  transactionSync (fn) {
    this.#ensureTransaction()

    const savepoint = `plt_savepoint_${++this.#savepoints}`
    this.#exec(`SAVEPOINT ${savepoint}`)

    try {
      const result = fn()
      this.#exec(`RELEASE ${savepoint}`)
      return result
    } catch (err) {
      this.#rollbackTo(savepoint)
      throw err
    } finally {
      this.#savepoints--
    }
  }

  // The input gate stays closed until the closure settles
  async transaction (closure) {
    this.#hooks.lock()

    try {
      this.#ensureTransaction()
    } catch (err) {
      this.#hooks.unlock()
      throw err
    }

    this.#explicitDepth++
    const savepoint = `plt_savepoint_${++this.#savepoints}`
    let rollback = false

    try {
      this.#exec(`SAVEPOINT ${savepoint}`)

      const txn = {
        get: keys => this.get(keys),
        put: (key, value) => this.put(key, value),
        delete: keys => this.delete(keys),
        deleteAll: () => this.deleteAll(),
        list: options => this.list(options),
        getAlarm: () => this.getAlarm(),
        setAlarm: time => this.setAlarm(time),
        deleteAlarm: () => this.deleteAlarm(),
        rollback () {
          rollback = true
        }
      }

      const result = await closure(txn)

      if (rollback) {
        this.#rollbackTo(savepoint)
      } else {
        this.#exec(`RELEASE ${savepoint}`)
      }

      return result
    } catch (err) {
      if (!this.#failure) {
        this.#rollbackTo(savepoint)
      }

      throw err
    } finally {
      this.#savepoints--
      this.#explicitDepth--

      if (this.#explicitDepth === 0) {
        this.#commit()
      }

      this.#hooks.unlock()
    }
  }

  // Resolves when all writes so far are durable. With local storage this means committed.
  sync () {
    return this.#gated(() => this.flush())
  }

  // Commits the implicit transaction, unless an explicit asynchronous transaction is still in progress
  flush () {
    if (this.#open && this.#explicitDepth === 0) {
      this.#commit()
    }

    if (this.#failure) {
      throw this.#failure
    }
  }

  // Checkpoints the WAL into the database when it is larger than threshold bytes and no transaction is open. With
  // replicated storage, this must only be called once everything in the WAL was replicated.
  checkpoint (threshold) {
    if (this.#open || this.#explicitDepth > 0 || this.#failure) {
      return false
    }

    let size

    try {
      size = statSync(`${this.#path}-wal`).size
    } catch {
      return false
    }

    if (size <= threshold) {
      return false
    }

    // The checkpoint does not wait for readers, i.e. a snapshot in progress: if it is busy, it is retried after the
    // next replication
    this.#exec('PRAGMA busy_timeout = 0')

    try {
      this.#exec('PRAGMA wal_checkpoint(TRUNCATE)')
    } finally {
      this.#exec('PRAGMA busy_timeout = 1000')
    }

    return true
  }

  // Discards the implicit transaction and rejects any further operation, used when the instance is reset
  abort (err) {
    if (this.#open) {
      this.#open = false

      try {
        this.#exec('ROLLBACK')
      } catch {
        // The transaction might already have been rolled back by SQLite
      }

      this.#hooks.unlock()
    }

    this.#failure ??= err
  }

  // The alarm time, read synchronously by the host
  peekAlarm () {
    return this.#readAlarm()
  }

  close () {
    try {
      if (!this.#failure) {
        this.flush()
      }
    } finally {
      this.#statements.clear()
      this.#db.close()
    }
  }

  // The limits apply to the connection, so they are set every time the database is opened
  #applyLimits () {
    const { maxStorageBytes } = this.#limits

    if (maxStorageBytes !== null) {
      const { page_size: size } = this.#prepare('PRAGMA page_size').get()
      this.#exec(`PRAGMA max_page_count = ${Math.max(Math.floor(maxStorageBytes / size), 1)}`)
    }

    if (nativeLimits) {
      for (const [name, limit] of Object.entries(sqliteLimits)) {
        if (this.#limits[name] !== null) {
          this.#db.limits[limit] = this.#limits[name]
        }
      }
    }
  }

  // Without native limits, the limits SQLite would check while preparing or binding a statement
  #checkStatement (text, bindings) {
    if (nativeLimits) {
      return
    }

    const { maxStatementLength, maxBoundParameters, maxRowBytes } = this.#limits

    if (maxStatementLength !== null && Buffer.byteLength(text) > maxStatementLength) {
      throw tooBig()
    }

    if (maxBoundParameters !== null && bindings.length > maxBoundParameters) {
      throw sqliteError('too many SQL variables', 1, 'SQL logic error')
    }

    if (maxRowBytes !== null && bindings.some(value => bindingSize(value) > maxRowBytes)) {
      throw tooBig()
    }
  }

  // SQLite rolls back the whole transaction on some errors, i.e. when the database is full, so the writes coalesced
  // with the failed one are lost too: the instance is reset, as when a commit fails
  #guard (fn) {
    try {
      return fn()
    } catch (err) {
      if (this.#open && !this.#db.isTransaction) {
        this.#open = false
        this.#hooks.unlock()
        this.#fail(err)
      }

      throw err
    }
  }

  #initialize () {
    this.#exec('BEGIN IMMEDIATE')

    try {
      this.#exec(`
        CREATE TABLE IF NOT EXISTS _cf_KV (key TEXT PRIMARY KEY, value BLOB) WITHOUT ROWID;
        CREATE TABLE IF NOT EXISTS _plt_meta (key TEXT PRIMARY KEY, value) WITHOUT ROWID;
      `)

      const fence = this.#readFence()

      // A newer owner wrote to the database. The token is reported, so that the host can tell a stale lease from a
      // registry which lost its fencing counters.
      if (fence !== null && fence > this.#token) {
        const error = ownershipLost(this.#objectKey)
        error.fence = fence
        throw error
      }

      this.#prepare("INSERT INTO _plt_meta (key, value) VALUES ('fence', ?) ON CONFLICT (key) DO UPDATE SET value = excluded.value").run(this.#token)
      this.#exec('COMMIT')
    } catch (err) {
      this.#exec('ROLLBACK')
      throw err
    }
  }

  #readFence () {
    const row = this.#prepare("SELECT value FROM _plt_meta WHERE key = 'fence'").get()
    return row ? row.value : null
  }

  #readAlarm () {
    const row = this.#prepare("SELECT value FROM _plt_meta WHERE key = 'alarm'").get()
    return row ? row.value : null
  }

  #ensureTransaction () {
    this.#checkFailure()

    if (this.#open) {
      return
    }

    this.#hooks.checkWritable()
    this.#exec('BEGIN IMMEDIATE')

    const fence = this.#readFence()

    if (fence !== this.#token) {
      this.#exec('ROLLBACK')
      this.#fail(ownershipLost(this.#objectKey))
      throw this.#failure
    }

    this.#open = true
    this.#hooks.lock()

    queueMicrotask(() => {
      if (this.#explicitDepth === 0) {
        this.#commit()
      }
    })
  }

  #commit () {
    if (!this.#open) {
      return
    }

    // The event loop might have been blocked since the transaction started: writes are never committed once the lease
    // might have expired
    try {
      this.#hooks.checkWritable()
    } catch (err) {
      this.abort(err)
      return
    }

    this.#open = false

    try {
      this.#exec('COMMIT')
    } catch (err) {
      try {
        this.#exec('ROLLBACK')
      } catch {
        // The transaction might already have been rolled back by SQLite
      }

      this.#fail(err)
    } finally {
      this.#hooks.unlock()
    }

    if (!this.#failure) {
      this.#hooks.onCommit()
    }

    if (!this.#failure && this.#alarmDirty) {
      this.#alarmDirty = false
      this.#hooks.onAlarmChange(this.#readAlarm())
    }
  }

  #rollbackTo (savepoint) {
    this.#exec(`ROLLBACK TO ${savepoint}`)
    this.#exec(`RELEASE ${savepoint}`)
  }

  #fail (err) {
    if (this.#failure) {
      return
    }

    this.#failure = err
    this.#hooks.onFatal(err)
  }

  // Storage operations are synchronous, but the asynchronous API keeps the input gate closed until the code awaiting
  // the result has run, so that no other event interleaves between a read and the write which follows it
  #gated (fn) {
    this.#hooks.lock()

    try {
      return Promise.resolve(fn())
    } catch (err) {
      return Promise.reject(err)
    } finally {
      setImmediate(this.#hooks.unlock)
    }
  }

  #checkFailure () {
    if (this.#failure) {
      throw this.#failure
    }
  }

  #deleteAll () {
    this.#exec('PRAGMA defer_foreign_keys = ON')

    const objects = this.#prepare(
      "SELECT type, name FROM sqlite_master WHERE type IN ('table', 'view') AND name NOT LIKE 'sqlite\\_%' ESCAPE '\\' AND name NOT LIKE '\\_cf\\_%' ESCAPE '\\' AND name NOT LIKE '\\_plt\\_%' ESCAPE '\\'"
    ).all()

    for (const { type, name } of objects) {
      this.#exec(`DROP ${type === 'view' ? 'VIEW' : 'TABLE'} IF EXISTS "${name.replaceAll('"', '""')}"`)
    }

    this.#prepare('DELETE FROM _cf_KV').run()
  }

  #getValue (key) {
    this.#checkFailure()
    validateKey(key)
    const row = this.#prepare('SELECT value FROM _cf_KV WHERE key = ?').get(key)
    return row ? deserialize(row.value) : undefined
  }

  #putValue (key, value) {
    validateKey(key)
    const serialized = serializeValue(key, value, this.#limits.maxValueBytes)

    this.#ensureTransaction()
    this.#guard(() =>
      this.#prepare('INSERT INTO _cf_KV (key, value) VALUES (?, ?) ON CONFLICT (key) DO UPDATE SET value = excluded.value').run(
        key,
        serialized
      )
    )
  }

  #deleteValue (key) {
    validateKey(key)
    this.#ensureTransaction()
    return this.#guard(() => this.#prepare('DELETE FROM _cf_KV WHERE key = ?').run(key).changes > 0)
  }

  #listValues ({ start, startAfter, end, prefix, reverse, limit } = {}) {
    this.#checkFailure()

    if (start !== undefined && startAfter !== undefined) {
      throw new TypeError('The "start" and "startAfter" options cannot be used together.')
    }

    const conditions = []
    const params = []

    if (start !== undefined) {
      conditions.push('key >= ?')
      params.push(start)
    }

    if (startAfter !== undefined) {
      conditions.push('key > ?')
      params.push(startAfter)
    }

    if (end !== undefined) {
      conditions.push('key < ?')
      params.push(end)
    }

    if (prefix !== undefined) {
      conditions.push('key >= ? AND substr(key, 1, length(?)) = ?')
      params.push(prefix, prefix, prefix)
    }

    let sql = 'SELECT key, value FROM _cf_KV'

    if (conditions.length > 0) {
      sql += ` WHERE ${conditions.join(' AND ')}`
    }

    sql += ` ORDER BY key ${reverse ? 'DESC' : 'ASC'}`

    if (limit !== undefined) {
      sql += ' LIMIT ?'
      params.push(limit)
    }

    return this.#prepare(sql)
      .all(...params)
      .map(({ key, value }) => [key, deserialize(value)])
  }

  #execSql (query, bindings) {
    this.#checkFailure()

    const statements = splitStatements(query)

    for (const statement of statements) {
      validateStatement(statement)
    }

    if (statements.length === 0) {
      return new SqlStorageCursor([], [], 0)
    }

    bindings = bindings.map(toBinding)

    for (let i = 0; i < statements.length; i++) {
      this.#checkStatement(statements[i].text, i === statements.length - 1 ? bindings : [])
    }

    if (statements.some(statement => !isReadOnly(statement))) {
      this.#ensureTransaction()
    }

    return this.#guard(() => this.#runSql(query, statements, bindings))
  }

  #runSql (query, statements, bindings) {
    if (statements.length > 1 && containsTrigger(statements)) {
      if (bindings.length > 0) {
        throw new TypeError('Bindings are not supported in SQL scripts which create triggers.')
      }

      this.#exec(query)
      return new SqlStorageCursor([], [], 0)
    }

    // Bindings apply to the last statement
    for (let i = 0; i < statements.length - 1; i++) {
      this.#prepare(statements[i].text).run()
    }

    const last = statements[statements.length - 1]
    const statement = this.#prepare(last.text, true)
    const columnNames = statement.columns().map(column => column.name)

    if (columnNames.length === 0) {
      const { changes } = statement.run(...bindings)
      return new SqlStorageCursor([], [], isReadOnly(last) ? 0 : Number(changes))
    }

    const rows = statement.all(...bindings).map(row => row.map(toResultValue))
    const written = isReadOnly(last) ? 0 : Number(this.#prepare('SELECT changes() AS changes').get().changes)
    return new SqlStorageCursor(columnNames, rows, written)
  }

  #createSqlApi () {
    const storage = this

    return {
      exec (query, ...bindings) {
        return storage.#execSql(query, bindings)
      },
      get databaseSize () {
        return storage.databaseSize
      },
      Cursor: SqlStorageCursor
    }
  }

  // Synchronous key-value API
  #createKvApi () {
    const storage = this

    return {
      get (key) {
        return storage.#getValue(key)
      },
      put (key, value) {
        storage.#putValue(key, value)
      },
      delete (key) {
        return storage.#deleteValue(key)
      },
      list (options) {
        return storage.#listValues(options)
      }
    }
  }

  #exec (sql) {
    this.#db.exec(sql)
  }

  // User queries return rows as arrays, so that duplicate column names are preserved
  #prepare (sql, arrays = false) {
    const key = (arrays ? 'a:' : 'o:') + sql
    let statement = this.#statements.get(key)

    if (statement) {
      // Keep the most recently used statements at the end
      this.#statements.delete(key)
    } else {
      statement = this.#db.prepare(sql)
      statement.setReturnArrays(arrays)

      if (this.#statements.size >= maxCachedStatements) {
        this.#statements.delete(this.#statements.keys().next().value)
      }
    }

    this.#statements.set(key, statement)
    return statement
  }
}
