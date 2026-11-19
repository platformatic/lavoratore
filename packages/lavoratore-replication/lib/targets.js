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

export function createTarget (url) {
  const options = parseReplicaUrl(url)
  return options.type === 's3' ? new S3Target(options) : new PostgresTarget(options)
}

// Replicas stored in Postgres, in tables shared by all the objects
export class PostgresTarget {
  type = 'postgres'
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

  // Registers a generation on the replica, above the registered one, and returns the registered one (null when none).
  // The claims of a replica are serialized: the row is locked until the end of the transaction, and its first insertion
  // by an advisory lock, so that the generation read is the one replaced, and two owners given the same token, after the
  // registry lost its counters, cannot both register it, unlike with the replica clients, which accept the registered
  // generation again. Throws ERR_GENERATION_SUPERSEDED when the generation is not above the registered one.
  claimGeneration (prefix, generation) {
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

      return previous
    })
  }

  createClient (prefix) {
    return new PgReplicaClient({
      sql: this.#sql,
      prefix,
      schema: this.#schema,
      tablePrefix: this.#tablePrefix,
      createTables: false
    })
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

      // The generations are not files, so deleteAll keeps them
      await tx`DELETE FROM ${table('generations')} WHERE starts_with(prefix, ${prefix})`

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

  createClient (prefix) {
    return new S3ReplicaClient({ bucket: this.#bucket, prefix: joinKey(this.#prefix, prefix), client: this.#client })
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
