import {
  DeleteObjectCommand,
  HeadObjectCommand,
  ListObjectsV2Command,
  PutObjectCommand,
  S3Client
} from '@aws-sdk/client-s3'
import { PgReplicaClient } from '@platformatic/sqlite-js-stream-pg'
import { GenerationObjectName, S3ReplicaClient } from '@platformatic/sqlite-js-stream-s3'
import postgres from 'postgres'

export const defaultTablePrefix = 'plt_ltx'

// Objects with lavoratore's own records, next to the replicas but never under the prefix of a namespace
const deletionsPrefix = '.lavoratore/deletions'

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
  async init () {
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
  deleteNamespace (prefix, tag) {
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

  constructor ({ bucket, prefix, region, endpoint, forcePathStyle }) {
    this.#client = new S3Client({ region, endpoint, forcePathStyle })
    this.#bucket = bucket
    this.#prefix = prefix
  }

  async init () {}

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

  close () {
    this.#client.destroy()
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
