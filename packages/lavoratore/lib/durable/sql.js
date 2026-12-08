// Helpers to run user SQL with the same rules as SQLite-backed Durable Objects

const transactionKeywords = new Set(['BEGIN', 'COMMIT', 'END', 'ROLLBACK', 'SAVEPOINT', 'RELEASE'])
const readKeywords = new Set(['SELECT', 'VALUES', 'EXPLAIN'])
const reservedTable = /(^|[^\w$])(_cf_|_plt_)\w*/i

export const transactionStatementError =
  'To execute a transaction, please use the state.storage.transaction() or state.storage.transactionSync() APIs instead of the SQL BEGIN TRANSACTION or SAVEPOINT statements. The JavaScript API is safer because it will automatically roll back on exceptions, and because it interacts correctly with Durable Objects\' automatic atomic write coalescing.'

export const reservedTableError = 'not authorized: SQLITE_AUTH'

// Splits a script into statements, ignoring semicolons in strings, quoted identifiers and comments.
// Returns each statement with its literals and comments removed too, used to validate it.
export function splitStatements (query) {
  const statements = []
  let start = 0
  let stripped = ''
  let i = 0

  const push = end => {
    const text = query.slice(start, end).trim()

    if (text.length > 0) {
      statements.push({ text, stripped: stripped.trim() })
    }

    stripped = ''
    start = end + 1
  }

  while (i < query.length) {
    const char = query[i]
    const next = query[i + 1]

    if (char === "'" || char === '"' || char === '`' || char === '[') {
      const close = char === '[' ? ']' : char
      let j = i + 1

      while (j < query.length) {
        if (query[j] === close) {
          // Doubled quotes are escapes
          if (close !== ']' && query[j + 1] === close) {
            j += 2
            continue
          }

          break
        }

        j++
      }

      // Identifiers are kept, so that reserved table names are still detected
      stripped += char === "'" ? "''" : query.slice(i, j + 1)
      i = j + 1
    } else if (char === '-' && next === '-') {
      const end = query.indexOf('\n', i)
      i = end === -1 ? query.length : end
    } else if (char === '/' && next === '*') {
      const end = query.indexOf('*/', i + 2)
      i = end === -1 ? query.length : end + 2
      stripped += ' '
    } else if (char === ';') {
      push(i)
      i++
    } else {
      stripped += char
      i++
    }
  }

  push(query.length)
  return statements
}

function firstKeyword (stripped) {
  return stripped.match(/^\s*(\w+)/)?.[1].toUpperCase()
}

// Triggers contain semicolons in their body, so scripts with triggers are not split
export function containsTrigger (statements) {
  return statements.some(({ stripped }) => /\bTRIGGER\b/i.test(stripped) && firstKeyword(stripped) === 'CREATE')
}

export function validateStatement ({ stripped }) {
  if (transactionKeywords.has(firstKeyword(stripped))) {
    throw new Error(transactionStatementError)
  }

  if (reservedTable.test(stripped.replace(/[`"[\]]/g, ' '))) {
    throw new Error(reservedTableError)
  }
}

export function isReadOnly ({ stripped }) {
  return readKeywords.has(firstKeyword(stripped))
}

// A statement which creates a table or an index if it is not there: when it is, it writes nothing. The schema of the
// database tells which of the two happened, see ObjectStorage. Nothing else is taken for it: a temporary table, a
// view, a trigger and a virtual table are writes as any other statement.
export function createsIfMissing ({ stripped }) {
  return /^CREATE\s+(?:TABLE|(?:UNIQUE\s+)?INDEX)\s+IF\s+NOT\s+EXISTS\b/i.test(stripped)
}

// SQLite returns blobs as Uint8Array, Durable Objects return ArrayBuffer
export function toResultValue (value) {
  if (value instanceof Uint8Array) {
    return value.buffer.slice(value.byteOffset, value.byteOffset + value.byteLength)
  }

  return value
}

export function toBinding (value) {
  if (value instanceof ArrayBuffer) {
    return new Uint8Array(value)
  }

  if (ArrayBuffer.isView(value) && !(value instanceof Uint8Array)) {
    return new Uint8Array(value.buffer, value.byteOffset, value.byteLength)
  }

  if (typeof value === 'boolean') {
    return value ? 1 : 0
  }

  if (value === undefined) {
    throw new TypeError('Durable Object SQL bindings cannot be undefined.')
  }

  return value
}

// The cursor returned by sql.exec(). Results are read eagerly, which keeps the statement cache simple.
export class SqlStorageCursor {
  #columnNames
  #rows
  #index
  #rowsRead
  #rowsWritten

  constructor (columnNames, rows, rowsWritten) {
    this.#columnNames = columnNames
    this.#rows = rows
    this.#index = 0
    this.#rowsRead = rows.length
    this.#rowsWritten = rowsWritten
  }

  get columnNames () {
    return this.#columnNames
  }

  get rowsRead () {
    return this.#rowsRead
  }

  get rowsWritten () {
    return this.#rowsWritten
  }

  next () {
    if (this.#index >= this.#rows.length) {
      return { done: true, value: undefined }
    }

    return { done: false, value: this.#toObject(this.#rows[this.#index++]) }
  }

  toArray () {
    const rows = []

    for (const row of this) {
      rows.push(row)
    }

    return rows
  }

  one () {
    const remaining = this.#rows.length - this.#index

    if (remaining === 0) {
      throw new Error('Expected exactly one result from SQL query, but got no results.')
    }

    if (remaining > 1) {
      throw new Error('Expected exactly one result from SQL query, but got multiple results.')
    }

    return this.next().value
  }

  * raw () {
    while (this.#index < this.#rows.length) {
      yield this.#rows[this.#index++]
    }
  }

  [Symbol.iterator] () {
    return this
  }

  #toObject (row) {
    const object = {}

    for (let i = 0; i < this.#columnNames.length; i++) {
      object[this.#columnNames[i]] = row[i]
    }

    return object
  }
}
