import {
  AbortMultipartUploadCommand,
  CompleteMultipartUploadCommand,
  CreateMultipartUploadCommand,
  DeleteObjectCommand,
  GetObjectCommand,
  HeadObjectCommand,
  ListObjectsV2Command,
  PutObjectCommand,
  S3Client,
  UploadPartCommand
} from '@aws-sdk/client-s3'
import { randomUUID } from 'node:crypto'
import { PgReplicaClient } from '@platformatic/sqlite-js-stream-pg'
import { GenerationObjectName, S3ReplicaClient } from '@platformatic/sqlite-js-stream-s3'
import postgres from 'postgres'

export const defaultTablePrefix = 'plt_ltx'
export const kGenerationSuperseded = 'ERR_GENERATION_SUPERSEDED'
export const kConditionalWritesUnsupported = 'PLT_LAVORATORE_REPLICA_CONDITIONAL_WRITES_UNSUPPORTED'

// Raised when a generation is not above the one registered on a replica, like the error of the replica clients, with
// the generation registered
export function superseded (generation) {
  const error = new Error(`The generation ${generation} is already registered on the replica.`)
  error.code = kGenerationSuperseded
  error.generation = generation
  return error
}

// Objects with lavoratore's own records, next to the replicas but never under the prefix of a namespace
const deletionsPrefix = '.lavoratore/deletions'
const catalogPrefix = '.lavoratore/catalog'
const probesPrefix = '.lavoratore/probes'

// An ETag no object has: a write conditional on it must be refused
const unknownETag = '"00000000000000000000000000000000"'

// The deletions made through the catalog of the namespaces have tags starting with this. Their namespaces are never
// created again, so activations under them are refused. Deletions made by migrations are not: a migration can create a
// deleted class again, with the same namespace.
const catalogDeletionTag = 'catalog:'

// The generation registered on the replicas of a namespace deleted through the catalog: higher than any lease token, so
// that a former owner can neither upload nor register again
export const tombstoneGeneration = 2n ** 62n

function isCatalogDeletion (tag) {
  return tag.startsWith(catalogDeletionTag)
}

function trimSlashes (value) {
  return value.replace(/^\/+/, '').replace(/\/+$/, '')
}

function joinKey (...parts) {
  return parts.map(trimSlashes).filter(Boolean).join('/')
}

function statusOf (err) {
  return err?.$metadata?.httpStatusCode
}

// Replica URLs are either Postgres connection URLs, plus the schema and the prefix of the tables storing the LTX files,
// or s3://bucket/prefix URLs, plus the region, the endpoint and the addressing style of S3-compatible stores.
// Credentials of S3 come from the standard AWS environment variables, configuration files and roles.
export function parseReplicaUrl (url) {
  const parsed = new URL(url)

  if (parsed.protocol === 'postgres:' || parsed.protocol === 'postgresql:') {
    const schema = parsed.searchParams.get('schema') ?? 'public'
    const tablePrefix = parsed.searchParams.get('tablePrefix') ?? defaultTablePrefix

    parsed.searchParams.delete('schema')
    parsed.searchParams.delete('tablePrefix')

    return { type: 'postgres', connection: parsed.toString(), schema, tablePrefix }
  }

  if (parsed.protocol === 's3:') {
    if (parsed.username || parsed.password) {
      throw new Error('S3 replica URLs cannot contain credentials: use the AWS environment variables or roles.')
    }

    if (!parsed.hostname) {
      throw new Error('S3 replica URLs must contain the bucket: s3://bucket/prefix.')
    }

    const endpoint = parsed.searchParams.get('endpoint') ?? undefined
    const forcePathStyle = parsed.searchParams.get('forcePathStyle')

    return {
      type: 's3',
      bucket: parsed.hostname,
      prefix: trimSlashes(decodeURIComponent(parsed.pathname)),
      // S3-compatible stores ignore the region, but the AWS SDK requires one
      region: parsed.searchParams.get('region') ?? (endpoint ? process.env.AWS_REGION ?? 'us-east-1' : undefined),
      endpoint,
      // Most S3-compatible stores, i.e. MinIO, only support path-style requests
      forcePathStyle: forcePathStyle === null ? Boolean(endpoint) : forcePathStyle === 'true'
    }
  }

  throw new Error(`Unsupported replica URL "${parsed.protocol}//…": only Postgres and S3 replicas are supported.`)
}

// The uploads of the small files of the syncs, of all the objects, are batched when several wait: see
// PostgresTarget.batchUploads(). A file above maxBatchFileSize is uploaded by itself, as a stream.
const maxBatchFileSize = 256 * 1024
const maxBatchFiles = 64
const maxBatchBytes = 4 * 1024 * 1024
// The uploads which run at once before the others wait, and are batched: below it, a file is uploaded as it comes
const maxBatchFlushes = 4

// Looks in a replica for a file which was written to it. Resolves to its info when it is there with the same bytes,
// and to null otherwise: for a write whose answer was lost, which is then done, and for which writing again fails for
// good, as a file which is there already. The size alone does not tell: another owner can have written other
// transactions under the same numbers. Nor is it the length of the file: a replica can store a file compressed, as S3
// does with a small one, and its size is then the one of what is stored. It is never more than the file.
export async function findStored (client, options, file) {
  const { level, minTXID, maxTXID } = options

  try {
    // The files come in the order of their transactions: the first one from this transaction on is the file, or the
    // file is not there
    const { value: info } = await client.ltxFiles({ level, seek: minTXID, useMetadata: false })[Symbol.asyncIterator]().next()

    if (!info || info.minTXID !== minTXID || info.maxTXID !== maxTXID || info.size > file.byteLength) {
      return null
    }

    const chunks = []

    for await (const chunk of await client.openLtxFile({ level, minTXID, maxTXID, offset: 0, size: 0 })) {
      chunks.push(chunk)
    }

    return Buffer.concat(chunks).equals(Buffer.from(file.buffer, file.byteOffset, file.byteLength)) ? info : null
  } catch {
    // The replica cannot be read: nothing tells that the file is there, and the failure of the write stands
    return null
  }
}

// Reads a body up to a size. Resolves to { file }, the whole body, when it fits, and to { stream }, the body again
// as it would have been read, when it does not: what was read so far, then the rest. A file of level 0 can be a
// snapshot of a whole database, after its WAL was reset: it is never held in memory to find out that it is large.
export async function readUpTo (body, limit) {
  const iterator = body[Symbol.asyncIterator]()
  const chunks = []
  let size = 0

  for (;;) {
    const { value, done } = await iterator.next()

    if (done) {
      return { file: chunks.length === 1 ? chunks[0] : Buffer.concat(chunks) }
    }

    const chunk = typeof value === 'string' ? Buffer.from(value) : value
    chunks.push(chunk)
    size += chunk.byteLength

    if (size > limit) {
      break
    }
  }

  async function * rest () {
    try {
      yield * chunks
      chunks.length = 0

      for (;;) {
        const { value, done } = await iterator.next()

        if (done) {
          return
        }

        yield value
      }
    } finally {
      // The writer stopped before the end: the source is closed
      await iterator.return?.()
    }
  }

  return { stream: rest() }
}

// A row of the followers table, as the record the owners read
function followersRecord (row) {
  return {
    id: row.id,
    revision: Number(row.revision),
    generation: row.generation === null ? null : BigInt(row.generation),
    assignment: row.assignment,
    followers: row.followers === null ? null : JSON.parse(row.followers)
  }
}

export function createTarget (url) {
  const options = parseReplicaUrl(url)
  return options.type === 's3' ? new S3Target(options) : new PostgresTarget(options)
}

// The init() of the clients of a target: a client checks that its replica can be reached, with a request, before its
// first sync. A target did that as it was initialized, and a client is made for each activation of a database, the
// ones under a lease which was kept included: its check is one request to the replica for each of them, to learn
// nothing. What cannot be reached fails the request which needs it.
async function initialized () {}

// Replicas stored in Postgres, in tables shared by all the objects
export class PostgresTarget {
  type = 'postgres'
  // The record of the followers of a replica is kept, see readFollowers()
  supportsFollowers = true
  // The replica client writes several files in one transaction: not before sqlite-js-stream-pg has writeLtxFiles()
  supportsBatches = typeof PgReplicaClient.writeLtxFiles === 'function'

  #batching = null
  #queue = []
  #flushes = 0
  // Postgres checks the generation in the transaction which deletes files, so retention is safe
  defaultRetention = true

  #sql
  #schema
  #tablePrefix

  constructor ({ connection, schema, tablePrefix }) {
    this.#sql = postgres(connection, { onnotice () {} })
    this.#schema = schema
    this.#tablePrefix = tablePrefix
  }

  // The tables are created once per replica, by a client which is only used for that. Lavoratore records the deleted
  // namespaces in a table of its own.
  //
  // CREATE TABLE IF NOT EXISTS fails when two sessions create the same table at the same time, which happens when Watt
  // instances start together: the creation is serialized with an advisory lock, held on a reserved connection.
  async init () {
    const sql = this.#sql
    const reserved = await sql.reserve()

    try {
      await reserved`SELECT pg_advisory_lock(hashtext(${`lavoratore:${this.#schema}.${this.#tablePrefix}`}))`
      await this.#createTables()
    } finally {
      await reserved`SELECT pg_advisory_unlock_all()`.catch(() => {})
      reserved.release()
    }
  }

  async #createTables () {
    const sql = this.#sql

    await new PgReplicaClient({ sql, schema: this.#schema, tablePrefix: this.#tablePrefix }).init()
    await sql`
      CREATE TABLE IF NOT EXISTS ${this.#table('deletions')} (
        prefix TEXT NOT NULL,
        tag TEXT NOT NULL,
        deleted_at TIMESTAMPTZ NOT NULL DEFAULT now(),
        PRIMARY KEY (prefix, tag)
      )
    `
    await sql`
      CREATE TABLE IF NOT EXISTS ${this.#table('catalog')} (
        application TEXT PRIMARY KEY,
        revision BIGINT NOT NULL,
        document TEXT NOT NULL,
        updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
      )
    `
    // The followers of the owner of each replica, see docs/design/follower-writes.md. A row lives as long as the
    // generation of its replica: the generations are in a table of the replica client, so the two are changed in one
    // transaction which locks the row of the generation.
    await sql`
      CREATE TABLE IF NOT EXISTS ${this.#table('followers')} (
        prefix TEXT PRIMARY KEY,
        id TEXT NOT NULL,
        revision BIGINT NOT NULL DEFAULT 0,
        generation BIGINT,
        assignment TEXT,
        followers TEXT
      )
    `
  }

  // Returns { document, version }, with a null document when the application has no catalog yet
  async loadCatalog (application) {
    const [row] = await this.#sql`SELECT revision, document FROM ${this.#table('catalog')} WHERE application = ${application}`
    return row ? { document: JSON.parse(row.document), version: Number(row.revision) } : { document: null, version: null }
  }

  // Writes the catalog unless another writer changed it since version was loaded. Returns whether it was written.
  async commitCatalog (application, document, version) {
    const sql = this.#sql
    const table = this.#table('catalog')
    const serialized = JSON.stringify(document)

    const rows =
      version === null
        ? await sql`
            INSERT INTO ${table} (application, revision, document) VALUES (${application}, ${document.revision}, ${serialized})
            ON CONFLICT DO NOTHING RETURNING application
          `
        : await sql`
            UPDATE ${table} SET revision = ${document.revision}, document = ${serialized}, updated_at = now()
            WHERE application = ${application} AND revision = ${version} RETURNING application
          `

    return rows.length > 0
  }

  // Whether the namespace under the prefix was deleted through the catalog
  async isNamespaceDeleted (prefix) {
    const rows = await this.#sql`
      SELECT 1 FROM ${this.#table('deletions')} WHERE prefix = ${prefix} AND starts_with(tag, ${catalogDeletionTag}) LIMIT 1
    `
    return rows.length > 0
  }

  // The generation registered on the replica, or null when none was registered yet
  async readGeneration (prefix) {
    const [row] = await this.#sql`SELECT generation FROM ${this.#table('generations')} WHERE prefix = ${prefix}`
    return row ? BigInt(row.generation) : null
  }

  // The deletions of a namespace which started, as { tags, deleting }: a follower tells from them the entries of
  // an object which was deleted. A migration writes its marker in the transaction which deletes, and a deletion
  // through the catalog leaves a tombstone, which is told from the generation: no deletion is ever seen half done.
  async deletions (prefix) {
    const rows = await this.#sql`SELECT tag FROM ${this.#table('deletions')} WHERE prefix = ${prefix} ORDER BY tag`
    return { tags: rows.map(row => row.tag), deleting: false }
  }

  // Registers a generation on the replica, above the registered one, and returns the registered one (null when none).
  // The claims of a replica are serialized: the row is locked until the end of the transaction, and its first insertion
  // by an advisory lock, so that the generation read is the one replaced, and two owners given the same token, after the
  // registry lost its counters, cannot both register it, unlike with the replica clients, which accept the registered
  // generation again. Throws ERR_GENERATION_SUPERSEDED when the generation is not above the registered one.
  //
  // With followers, the record of the followers of the replica is created with it, if it is not there: it gets its
  // ID, which a replica created again after a deletion does not share. The followers of the previous generation
  // stay in it, for the owner which registers to recover from them.
  claimGeneration (prefix, generation, { followers = false } = {}) {
    const table = this.#table('generations')

    return this.#sql.begin(async tx => {
      await tx`SELECT pg_advisory_xact_lock(hashtext(${`lavoratore:generation:${prefix}`}))`
      const [row] = await tx`SELECT generation FROM ${table} WHERE prefix = ${prefix} FOR UPDATE`
      const previous = row ? BigInt(row.generation) : null

      if (previous !== null && previous >= generation) {
        throw superseded(previous)
      }

      await tx`
        INSERT INTO ${table} (prefix, generation) VALUES (${prefix}, ${generation.toString()})
        ON CONFLICT (prefix) DO UPDATE SET generation = EXCLUDED.generation
      `

      if (followers) {
        await tx`INSERT INTO ${this.#table('followers')} (prefix, id) VALUES (${prefix}, ${randomUUID()}) ON CONFLICT DO NOTHING`
      }

      return previous
    })
  }

  // The generation registered on the replica, as readGeneration(), for the owner which claimed `generation` and
  // wakes under it with a follower to get: while that generation is the registered one, the record of the followers
  // is created if it is not there. An owner which claimed before the mode was on has none, and claims nothing when
  // it wakes under the same lease.
  ensureFollowers (prefix, generation) {
    const table = this.#table('generations')

    return this.#sql.begin(async tx => {
      const [row] = await tx`SELECT generation FROM ${table} WHERE prefix = ${prefix} FOR UPDATE`
      const registered = row ? BigInt(row.generation) : null

      if (registered !== null && registered === generation) {
        await tx`INSERT INTO ${this.#table('followers')} (prefix, id) VALUES (${prefix}, ${randomUUID()}) ON CONFLICT DO NOTHING`
      }

      return registered
    })
  }

  // The generation of a replica, the assignment its record names and the ID of that record, read together, as
  // { generation, assignment, record }:
  // for a follower which cleans up, which deletes an entry when a later generation registered and the record does not
  // name it. Read one after the other, the assignment could be the one before a publication and the generation the one
  // after the takeover which followed it.
  async inspectFollowers (prefix) {
    const [row] = await this.#sql`
      SELECT generations.generation, followers.assignment, followers.id
      FROM ${this.#table('generations')} AS generations
      LEFT JOIN ${this.#table('followers')} AS followers ON followers.prefix = generations.prefix
      WHERE generations.prefix = ${prefix}
    `
    // record is the ID of the record of the followers of the replica, null when it has none
    return row ? { generation: BigInt(row.generation), assignment: row.assignment, record: row.id } : { generation: null, assignment: null, record: null }
  }

  // The same, with the tags of the deletions of the namespace of the replica, as { generation, assignment, record,
  // tags }: for a follower which is asked to accept an assignment. One statement, so one state of the replica: the
  // deletion of a namespace commits its tag with the deletion of the records of its replicas, and read one after the
  // other, the record could be the one of before the deletion and the tags those of after it. The follower would
  // then take an assignment of the deleted object for one which knows the deletion, and keep its entry.
  async inspectFollowed (prefix, namespace) {
    const [row] = await this.#sql`
      SELECT generations.generation, followers.assignment, followers.id, deletions.tags
      FROM (
        SELECT COALESCE(array_agg(tag ORDER BY tag), '{}') AS tags FROM ${this.#table('deletions')} WHERE prefix = ${namespace}
      ) AS deletions
      LEFT JOIN ${this.#table('generations')} AS generations ON generations.prefix = ${prefix}
      LEFT JOIN ${this.#table('followers')} AS followers ON followers.prefix = generations.prefix
    `
    return { generation: row.generation === null ? null : BigInt(row.generation), assignment: row.assignment, record: row.id, tags: row.tags }
  }

  // The record of the followers of a replica, as { id, revision, generation, assignment, followers }, or null when
  // the replica has none: its generation was never claimed with followers. generation is the one which published the
  // assignment, and followers its list of { member, store }; all three are null when no assignment is published.
  async readFollowers (prefix) {
    const [row] = await this.#sql`
      SELECT id, revision, generation, assignment, followers FROM ${this.#table('followers')} WHERE prefix = ${prefix}
    `
    return row ? followersRecord(row) : null
  }

  // Publishes an assignment, for the owner whose generation is the registered one. The write names the record it
  // expects: its ID, its revision, and no assignment. Returns { published: true, record } when it was written, or was
  // written by an earlier attempt whose answer was lost, and { published: false, record } when the record is not the
  // expected one, with the record as it is, null when there is none. Throws ERR_GENERATION_SUPERSEDED when another
  // generation is registered.
  publishFollowers (prefix, { id, revision, generation, assignment, followers }) {
    return this.#changeFollowers(prefix, generation, async (tx, table) => {
      const [row] = await tx`
        UPDATE ${table} SET revision = revision + 1, generation = ${generation.toString()}, assignment = ${assignment}, followers = ${JSON.stringify(followers)}
        WHERE prefix = ${prefix} AND id = ${id} AND revision = ${revision} AND assignment IS NULL
        RETURNING id, revision, generation, assignment, followers
      `

      if (row) {
        return { published: true, record: followersRecord(row) }
      }

      const [current] = await tx`SELECT id, revision, generation, assignment, followers FROM ${table} WHERE prefix = ${prefix}`
      const record = current ? followersRecord(current) : null
      return { published: record !== null && record.id === id && record.assignment === assignment, record }
    })
  }

  // Clears an assignment, for the owner which releases its object or the one which recovered from its followers: the
  // generation is the registered one, the one of the caller. The write names the ID of the record, its revision and
  // the assignment. Returns { cleared: true, record } when the record does not name the assignment anymore, by this
  // write or an earlier attempt, and { cleared: false, record } when the record is not the expected one.
  clearFollowers (prefix, { id, revision, generation, assignment }) {
    return this.#changeFollowers(prefix, generation, async (tx, table) => {
      const [row] = await tx`
        UPDATE ${table} SET revision = revision + 1, generation = NULL, assignment = NULL, followers = NULL
        WHERE prefix = ${prefix} AND id = ${id} AND revision = ${revision} AND assignment = ${assignment}
        RETURNING id, revision, generation, assignment, followers
      `

      if (row) {
        return { cleared: true, record: followersRecord(row) }
      }

      const [current] = await tx`SELECT id, revision, generation, assignment, followers FROM ${table} WHERE prefix = ${prefix}`
      const record = current ? followersRecord(current) : null

      // A retry finds the record already cleared: later than the revision it named, with the same ID and no
      // assignment, or another one. A record with another ID is the one of another replica: nothing was cleared in it.
      return { cleared: record !== null && record.id === id && record.revision > revision && record.assignment !== assignment, record }
    })
  }

  // Cancels a publication whose answer was lost, for the owner which sent it: it may be written, be on its way, or
  // never come. In one write, the record is cleared if it names the assignment, and its revision is raised if it is
  // still the one the publication expects, so that a publication which comes later is refused. The write waits for one
  // which is being committed, for lockTimeout milliseconds at most: past it the cancellation fails, to be sent again,
  // so that one which waits for long holds nothing else back. After it the record does not name the assignment, and
  // never will: the follower can forget it. Returns the record.
  cancelFollowers (prefix, { id, revision, generation, assignment }, { lockTimeout = 5000 } = {}) {
    return this.#changeFollowers(prefix, generation, async (tx, table) => {
      await tx`
        UPDATE ${table} SET revision = revision + 1, generation = NULL, assignment = NULL, followers = NULL
        WHERE prefix = ${prefix} AND id = ${id} AND (assignment = ${assignment} OR (assignment IS NULL AND revision = ${revision}))
      `

      const [current] = await tx`SELECT id, revision, generation, assignment, followers FROM ${table} WHERE prefix = ${prefix}`
      return current ? followersRecord(current) : null
    }, { lockTimeout })
  }

  // The replicas whose record names followers, i.e. whose last writes may be on a follower and not here, as
  // [{ prefix, generation, assignment, followers }]: for the operator, and before a rollback to a version without
  // followers
  async pendingFollowers () {
    const rows = await this.#sql`
      SELECT prefix, id, revision, generation, assignment, followers FROM ${this.#table('followers')}
      WHERE assignment IS NOT NULL ORDER BY prefix
    `
    return rows.map(row => ({ prefix: row.prefix, ...followersRecord(row) }))
  }

  // Gives up what followers hold: clears the records which name a store, or the one of a replica, whatever their
  // generation, so that their objects start from the replica alone. For an operator, when a follower is gone for
  // good: the writes which were confirmed and not uploaded are lost. Returns the prefixes of the replicas.
  //
  // The table is shared by the applications which replicate here: with application, only its replicas are concerned,
  // whatever the store or the object named, and a command of one application cannot give up the writes of another.
  // The store is matched as a whole, not as a part of the record.
  async abandonFollowers ({ store = null, prefix = null, application = null }) {
    const sql = this.#sql
    const table = this.#table('followers')
    const mine = application === null ? sql`TRUE` : sql`starts_with(prefix, ${`${application}/`})`
    const rows = store !== null
      ? await sql`
          UPDATE ${table} SET revision = revision + 1, generation = NULL, assignment = NULL, followers = NULL
          WHERE assignment IS NOT NULL AND ${mine}
            AND EXISTS (SELECT 1 FROM jsonb_array_elements(followers::jsonb) AS follower WHERE follower->>'store' = ${store})
          RETURNING prefix
        `
      : await sql`
          UPDATE ${table} SET revision = revision + 1, generation = NULL, assignment = NULL, followers = NULL
          WHERE assignment IS NOT NULL AND ${mine} AND prefix = ${prefix} RETURNING prefix
        `

    return rows.map(row => row.prefix).sort()
  }

  // A change of the record of the followers, in a transaction which holds the row of the generation, so that no
  // generation is registered meanwhile: a former owner cannot change the record
  //
  // With lockTimeout, in milliseconds, the transaction gives up when it waits that long for a lock, i.e. for a write
  // of the same record which is not committed: it fails, and nothing is changed.
  #changeFollowers (prefix, generation, fn, { lockTimeout = null } = {}) {
    return this.#sql.begin(async tx => {
      if (lockTimeout !== null) {
        await tx.unsafe(`SET LOCAL lock_timeout = ${Math.max(1, Math.trunc(lockTimeout))}`)
      }

      const [row] = await tx`SELECT generation FROM ${this.#table('generations')} WHERE prefix = ${prefix} FOR SHARE`
      const registered = row ? BigInt(row.generation) : null

      if (registered !== generation) {
        throw superseded(registered ?? 0n)
      }

      return fn(tx, this.#table('followers'))
    })
  }

  // generation fences the client from the start, for an owner which keeps the generation the replica has: see
  // Replicator. The others register theirs.
  createClient (prefix, { generation = null } = {}) {
    const client = new PgReplicaClient({
      sql: this.#sql,
      prefix,
      generation,
      schema: this.#schema,
      tablePrefix: this.#tablePrefix,
      createTables: false
    })

    client.init = initialized

    if (this.#batching !== null) {
      const write = client.writeLtxFile.bind(client)

      // The files of the syncs are small and many, one per object which wrote: they go through the queue of the
      // target. The snapshots and the compactions are uploaded as before.
      client.writeLtxFile = async (options, body) => {
        if (options.level !== 0) {
          return write(options, body)
        }

        const { file, stream } = await readUpTo(body, maxBatchFileSize)

        if (stream) {
          return write(options, stream)
        }

        return this.#enqueue({ client, options, file, single: () => write(options, (async function * () { yield file })()) })
      }
    }

    return client
  }

  // Batches the uploads of the files of the syncs: each pays a transaction of its own otherwise, and with many
  // objects which write at once the commits of Postgres bound the writes of the Watt instance.
  //
  // A file is uploaded as it comes while few uploads run. Past that the files wait, and those which wait are written
  // together, in one transaction, by the next upload which ends: the more the replica is behind, the larger the
  // batches. The generation of each replica is checked in that transaction, and only the files of a replica which
  // was taken over fail. onBatch is called with the number of files of each upload.
  batchUploads ({ onBatch = null } = {}) {
    if (this.supportsBatches) {
      this.#batching = { onBatch }
    }
  }

  // Writes one file by itself: the only one which waits, or one of a batch which failed as a whole. The file may be
  // stored although the write failed, when the answer was lost: the one of its batch, or the one of this very write,
  // whatever became of the batch. It is then found there, with its bytes, and is written.
  async #writeAlone (entry) {
    try {
      entry.resolve(await entry.single())
    } catch (err) {
      const info = err.code !== kGenerationSuperseded ? await findStored(entry.client, entry.options, entry.file) : null

      if (info !== null) {
        entry.resolve(info)
      } else {
        entry.reject(err)
      }
    }
  }

  #enqueue (entry) {
    const { promise, resolve, reject } = Promise.withResolvers()
    this.#queue.push({ ...entry, resolve, reject })

    if (this.#flushes < maxBatchFlushes) {
      this.#flush()
    }

    return promise
  }

  async #flush () {
    this.#flushes++

    try {
      while (this.#queue.length > 0) {
        const batch = []
        const prefixes = new Set()
        const later = []
        let bytes = 0

        // One file for each replica in a batch: a second one waits for the next, so that it is never written when the
        // one before it was not, which would leave a hole in the history of its replica
        while (this.#queue.length > 0 && batch.length < maxBatchFiles && (batch.length === 0 || bytes + this.#queue[0].file.byteLength <= maxBatchBytes)) {
          const entry = this.#queue.shift()

          if (prefixes.has(entry.client.prefix)) {
            later.push(entry)
            continue
          }

          prefixes.add(entry.client.prefix)
          bytes += entry.file.byteLength
          batch.push(entry)
        }

        this.#queue.unshift(...later)

        this.#batching.onBatch?.(batch.length)

        if (batch.length === 1) {
          await this.#writeAlone(batch[0])
          continue
        }

        let results

        try {
          results = await PgReplicaClient.writeLtxFiles(batch.map(({ client, options, file }) => ({ client, level: options.level, minTXID: options.minTXID, maxTXID: options.maxTXID, body: file })))
        } catch (err) {
          // Nothing was written, e.g. for a file which is there already, or it is not known: each file gets its own
          // answer, and one which is stored already, by the batch or by its own write, is not a failure
          for (const entry of batch) {
            await this.#writeAlone(entry)
          }

          continue
        }

        for (let i = 0; i < batch.length; i++) {
          if (results[i].error) {
            batch[i].reject(results[i].error)
          } else {
            batch[i].resolve(results[i].info)
          }
        }
      }
    } finally {
      this.#flushes--
    }
  }

  // The deletion is recorded in the same transaction: concurrent deletions wait for this one on the primary key, then
  // find it done. Returns the number of deleted replicas, or null if the deletion already happened.
  //
  // Deletions through the catalog fence the namespace instead, since its key is never reused (see
  // #deleteCatalogNamespace).
  deleteNamespace (prefix, tag) {
    if (isCatalogDeletion(tag)) {
      return this.#deleteCatalogNamespace(prefix, tag)
    }

    const sql = this.#sql
    const table = name => this.#table(name)

    return sql.begin(async tx => {
      const [marker] = await tx`
        INSERT INTO ${table('deletions')} (prefix, tag) VALUES (${prefix}, ${tag})
        ON CONFLICT DO NOTHING
        RETURNING prefix
      `

      if (!marker) {
        return null
      }

      // sqlite-js-stream has no API to list the replicas, so they are listed from the tables of the Postgres client
      const rows = await tx`
        SELECT prefix FROM ${table('files')} WHERE starts_with(prefix, ${prefix})
        UNION
        SELECT prefix FROM ${table('generations')} WHERE starts_with(prefix, ${prefix})
      `

      for (const { prefix: replica } of rows) {
        await this.createClient(replica).deleteAll()
      }

      // The generations are not files, so deleteAll keeps them. The records of the followers go with them: a replica
      // created again under the same prefix gets a record with another ID.
      await tx`DELETE FROM ${table('generations')} WHERE starts_with(prefix, ${prefix})`
      await tx`DELETE FROM ${table('followers')} WHERE starts_with(prefix, ${prefix})`

      return rows.length
    })
  }

  // 1. The deletion marker is committed first: an activation registers its generation, then checks the marker (see
  //    Replicator.activate), so one registering from now on stops.
  // 2. The generation of every replica of the namespace is raised to the tombstone, which waits for the uploads in
  //    flight, since they lock the generation row: the uploads of the former owners are rejected from then on, and
  //    activations which registered before the marker cannot upload anymore.
  // 3. The files are deleted, including those uploaded before the tombstone. The generation rows stay.
  //
  // Each step is idempotent, so the deletion runs completely again whenever it is retried. Returns the number of
  // replicas whose files were deleted.
  async #deleteCatalogNamespace (prefix, tag) {
    const sql = this.#sql
    const table = name => this.#table(name)

    await sql`INSERT INTO ${table('deletions')} (prefix, tag) VALUES (${prefix}, ${tag}) ON CONFLICT DO NOTHING`

    return sql.begin(async tx => {
      await tx`UPDATE ${table('generations')} SET generation = ${tombstoneGeneration.toString()} WHERE starts_with(prefix, ${prefix})`
      // No owner will ever recover from the followers of a deleted namespace: their assignments end here
      await tx`
        UPDATE ${table('followers')} SET revision = revision + 1, generation = NULL, assignment = NULL, followers = NULL
        WHERE starts_with(prefix, ${prefix}) AND assignment IS NOT NULL
      `

      const rows = await tx`
        SELECT DISTINCT prefix FROM ${table('files')} WHERE starts_with(prefix, ${prefix})
      `

      for (const { prefix: replica } of rows) {
        await this.createClient(replica).deleteAll()
      }

      return rows.length
    })
  }

  close () {
    return this.#sql.end({ timeout: 1 })
  }

  #table (name) {
    return this.#sql(`${this.#schema}.${this.#tablePrefix}_${name}`)
  }
}

// Replicas stored in S3 or an S3-compatible store, under the prefix of the URL. One AWS SDK client serves all the
// objects.
export class S3Target {
  type = 's3'
  // Not yet: the record of the followers belongs in generation.json, which the S3 replica client writes again with
  // the generation and its fences only when a generation is registered. Until it keeps the other fields, a record
  // written there would not survive the takeover which must read it.
  supportsFollowers = false
  // S3 deletions are best effort: a superseded owner which pauses between its generation check and its DeleteObjects
  // request can still delete files after a new owner took over, which can leave a gap that a later restore hits. Files
  // are therefore kept unless retention is enabled explicitly.
  defaultRetention = false

  #client
  #bucket
  #prefix
  #endpoint
  #verified

  constructor ({ bucket, prefix, region, endpoint, forcePathStyle }) {
    this.#client = new S3Client({ region, endpoint, forcePathStyle })
    this.#bucket = bucket
    this.#prefix = prefix
    this.#endpoint = endpoint ?? null
    this.#verified = null
  }

  // With verify false nothing is written, for the callers which only read: the conditional writes are then verified
  // before the first write which depends on them
  async init ({ verify = true } = {}) {
    if (verify) {
      await this.verifyConditionalWrites()
    }
  }

  // The ownership of the replicas, the catalog and the deletions all rely on conditional writes: a former owner is
  // stopped by If-Match on the generation object, and two writers by If-None-Match. Several S3-compatible stores accept
  // these headers and ignore them, which would let a former owner overwrite the files of the new one without any
  // error. So the store is probed once, with a real object, and refused if it does not enforce them.
  verifyConditionalWrites () {
    this.#verified ??= this.#probeConditionalWrites().catch(err => {
      // A failure which is not the verdict, i.e. the store could not be reached, is tried again by the next caller
      if (err.code !== kConditionalWritesUnsupported) {
        this.#verified = null
      }

      throw err
    })

    return this.#verified
  }

  async #probeConditionalWrites () {
    const key = joinKey(this.#prefix, probesPrefix, randomUUID())
    const location = { Bucket: this.#bucket, Key: key }
    const expectRefusal = async (command, header) => {
      try {
        await this.#client.send(command)
      } catch (err) {
        if (statusOf(err) === 412) return
        throw err
      }

      const store = this.#endpoint ? `The S3-compatible store at ${this.#endpoint}` : 'The S3 store'
      const error = new Error(`${store} does not enforce ${header} on ${command.constructor.name.replace(/Command$/, '')} in the bucket "${this.#bucket}": it cannot safely store Durable Object replicas.`)
      error.code = kConditionalWritesUnsupported
      throw error
    }

    // A failed completion may consume the upload, so each condition completes an upload of its own, of one part
    const completion = async (header, condition) => {
      const { UploadId } = await this.#client.send(new CreateMultipartUploadCommand(location))
      const upload = { ...location, UploadId }

      try {
        const { ETag } = await this.#client.send(new UploadPartCommand({ ...upload, PartNumber: 1, Body: 'probe' }))
        await expectRefusal(new CompleteMultipartUploadCommand({ ...upload, MultipartUpload: { Parts: [{ PartNumber: 1, ETag }] }, ...condition }), header)
      } finally {
        await this.#client.send(new AbortMultipartUploadCommand(upload)).catch(() => {})
      }
    }

    try {
      await this.#client.send(new PutObjectCommand({ ...location, Body: 'probe', IfNoneMatch: '*' }))
      const conditions = [['If-None-Match', { IfNoneMatch: '*' }], ['If-Match', { IfMatch: unknownETag }]]

      // The object exists now, and every check expects a refusal, which leaves it as it is: the checks do not depend on
      // each other, and run together. They are all awaited, so that the probe is removed once none is in flight.
      const checks = await Promise.allSettled([
        ...conditions.map(([header, condition]) => expectRefusal(new PutObjectCommand({ ...location, Body: 'probe', ...condition }), header)),
        ...conditions.map(([header, condition]) => completion(header, condition))
      ])

      // The verdict comes before a check which could not be made, and the first one in the order above is reported
      const failures = checks.filter(check => check.status === 'rejected').map(check => check.reason)
      const failure = failures.find(err => err.code === kConditionalWritesUnsupported) ?? failures[0]

      if (failure) {
        throw failure
      }
    } finally {
      // Best effort: a probe left behind is a few bytes under its own prefix
      await this.#client.send(new DeleteObjectCommand({ Bucket: this.#bucket, Key: key })).catch(() => {})
    }
  }

  // Returns { document, version }, with a null document when the application has no catalog yet. The version is the
  // ETag of the object.
  async loadCatalog (application) {
    try {
      const result = await this.#client.send(new GetObjectCommand({ Bucket: this.#bucket, Key: this.#catalogKey(application) }))
      return { document: JSON.parse(await result.Body.transformToString()), version: result.ETag }
    } catch (err) {
      if (statusOf(err) === 404 || err.name === 'NoSuchKey' || err.name === 'NotFound') {
        return { document: null, version: null }
      }

      throw err
    }
  }

  // Writes the catalog unless another writer changed it since version was loaded, using conditional writes. Returns
  // whether it was written.
  async commitCatalog (application, document, version) {
    await this.verifyConditionalWrites()

    try {
      await this.#client.send(
        new PutObjectCommand({
          Bucket: this.#bucket,
          Key: this.#catalogKey(application),
          Body: JSON.stringify(document),
          ContentType: 'application/json',
          ...(version === null ? { IfNoneMatch: '*' } : { IfMatch: version })
        })
      )

      return true
    } catch (err) {
      if (statusOf(err) === 412 || statusOf(err) === 409) {
        return false
      }

      throw err
    }
  }

  // Whether the namespace under the prefix was deleted through the catalog, i.e. it has a deletion marker with a catalog
  // tag
  async isNamespaceDeleted (prefix) {
    const result = await this.#client.send(
      new ListObjectsV2Command({
        Bucket: this.#bucket,
        Prefix: joinKey(this.#prefix, deletionsPrefix, prefix) + '/' + encodeURIComponent(catalogDeletionTag),
        MaxKeys: 1
      })
    )

    return (result.KeyCount ?? result.Contents?.length ?? 0) > 0
  }

  // The generation registered on the replica, read from its generation object, or null when none was registered yet
  async readGeneration (prefix) {
    const { state } = await this.#readGenerationObject(prefix)
    return state === null ? null : BigInt(state.generation ?? '0')
  }

  // As PostgresTarget.claimGeneration(): the generation object is written with a conditional request, so that the
  // generation read is the one replaced, and the fences recorded by the replica client are kept
  async claimGeneration (prefix, generation) {
    await this.verifyConditionalWrites()

    const key = joinKey(this.#prefix, prefix, GenerationObjectName)

    for (let attempt = 0; attempt < 10; attempt++) {
      const { state, etag } = await this.#readGenerationObject(prefix)
      const previous = state === null ? null : BigInt(state.generation ?? '0')

      if (previous !== null && previous >= generation) {
        throw superseded(previous)
      }

      try {
        await this.#client.send(
          new PutObjectCommand({
            Bucket: this.#bucket,
            Key: key,
            Body: JSON.stringify({ generation: generation.toString(), fences: state?.fences ?? [] }),
            ContentType: 'application/json',
            ...(etag === null ? { IfNoneMatch: '*' } : { IfMatch: etag })
          })
        )

        return previous
      } catch (err) {
        // Another owner wrote the object in the meantime: read it again
        if (statusOf(err) !== 412 && statusOf(err) !== 409) {
          throw err
        }
      }
    }

    throw new Error(`Cannot register the generation of the replica "${prefix}": too many concurrent writers.`)
  }

  async #readGenerationObject (prefix) {
    try {
      const result = await this.#client.send(new GetObjectCommand({ Bucket: this.#bucket, Key: joinKey(this.#prefix, prefix, GenerationObjectName) }))
      return { state: JSON.parse(await result.Body.transformToString()), etag: result.ETag }
    } catch (err) {
      if (statusOf(err) === 404 || err.name === 'NoSuchKey' || err.name === 'NotFound') {
        return { state: null, etag: null }
      }

      throw err
    }
  }

  createClient (prefix, { generation = null } = {}) {
    const client = new S3ReplicaClient({ bucket: this.#bucket, prefix: joinKey(this.#prefix, prefix), client: this.#client, generation })
    client.init = initialized
    return client
  }

  // The deletion is recorded with a marker object, checked first and written with If-None-Match once the replicas are
  // deleted, so that it is not applied again, in particular to the objects of a namespace created again later with
  // the same name. Returns the number of deleted replicas, or null if the deletion already happened.
  //
  // Unlike Postgres, S3 cannot check the marker and delete in one step, so some races remain:
  // - Watt instances starting at the same time can all find no marker and delete the replicas. This is harmless: the
  //   deletions are idempotent, and only the one which writes the marker reports them.
  // - A Watt instance which finds no marker, then pauses until the class was created again and its new objects were
  //   replicated by other Watt instances, deletes the new replicas too. This needs the migration which creates the
  //   class again to be deployed while the one which deletes it is still starting.
  // - Instances of the deleted class still running on Watt instances with the previous migrations can replicate after
  //   the deletion, as with Postgres.
  async deleteNamespace (prefix, tag) {
    await this.verifyConditionalWrites()

    if (isCatalogDeletion(tag)) {
      return this.#deleteCatalogNamespace(prefix, tag)
    }

    const marker = joinKey(this.#prefix, deletionsPrefix, prefix, encodeURIComponent(tag))

    if (await this.#exists(marker)) {
      return null
    }

    const replicas = await this.#listReplicas(joinKey(this.#prefix, prefix) + '/')

    for (const replica of replicas) {
      // deleteAll keeps generation.json, which would make a new object with the same ID fail to register its lower
      // lease token
      await new S3ReplicaClient({ bucket: this.#bucket, prefix: replica, client: this.#client }).deleteAll()
      await this.#client.send(new DeleteObjectCommand({ Bucket: this.#bucket, Key: joinKey(replica, GenerationObjectName) }))
    }

    try {
      await this.#client.send(
        new PutObjectCommand({
          Bucket: this.#bucket,
          Key: marker,
          Body: JSON.stringify({ prefix, tag, deletedAt: new Date().toISOString(), replicas: replicas.length }),
          ContentType: 'application/json',
          IfNoneMatch: '*'
        })
      )
    } catch (err) {
      // Another Watt instance deleted the replicas at the same time, and recorded it first
      if (statusOf(err) === 412 || statusOf(err) === 409) {
        return null
      }

      throw err
    }

    return replicas.length
  }

  // As with Postgres: the marker first, then the tombstone generation on every replica, whose fence hides any file a
  // former owner uploads afterwards, then the files. generation.json stays, so that no owner can register again.
  // Idempotent: it runs completely again whenever it is retried.
  async #deleteCatalogNamespace (prefix, tag) {
    const marker = joinKey(this.#prefix, deletionsPrefix, prefix, encodeURIComponent(tag))

    try {
      await this.#client.send(
        new PutObjectCommand({
          Bucket: this.#bucket,
          Key: marker,
          Body: JSON.stringify({ prefix, tag, deletedAt: new Date().toISOString() }),
          ContentType: 'application/json',
          IfNoneMatch: '*'
        })
      )
    } catch (err) {
      if (statusOf(err) !== 412 && statusOf(err) !== 409) {
        throw err
      }
    }

    const replicas = await this.#listReplicas(joinKey(this.#prefix, prefix) + '/')

    for (const replica of replicas) {
      const client = new S3ReplicaClient({ bucket: this.#bucket, prefix: replica, client: this.#client })
      await client.registerGeneration(tombstoneGeneration)
      await client.deleteAll()
    }

    return replicas.length
  }

  close () {
    this.#client.destroy()
  }

  #catalogKey (application) {
    return joinKey(this.#prefix, catalogPrefix, `${encodeURIComponent(application)}.json`)
  }

  async #exists (key) {
    try {
      await this.#client.send(new HeadObjectCommand({ Bucket: this.#bucket, Key: key }))
      return true
    } catch (err) {
      if (statusOf(err) === 404 || err.name === 'NotFound' || err.name === 'NoSuchKey') {
        return false
      }

      throw err
    }
  }

  // Each object has its own replica, i.e. a "folder" under the prefix of its namespace
  async #listReplicas (prefix) {
    const replicas = []
    let token

    do {
      const result = await this.#client.send(
        new ListObjectsV2Command({ Bucket: this.#bucket, Prefix: prefix, Delimiter: '/', ContinuationToken: token })
      )

      for (const { Prefix } of result.CommonPrefixes ?? []) {
        replicas.push(trimSlashes(Prefix))
      }

      token = result.IsTruncated ? result.NextContinuationToken : undefined
    } while (token)

    return replicas
  }
}
