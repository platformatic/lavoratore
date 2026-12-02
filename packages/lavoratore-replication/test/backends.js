import { CreateBucketCommand, ListObjectsV2Command, S3Client } from '@aws-sdk/client-s3'
import postgres from 'postgres'
import { parseReplicaUrl } from '../index.js'
import { createTarget } from '../lib/targets.js'

const postgresUrl = process.env.PLT_TESTS_POSTGRES_URL
const s3Url = process.env.PLT_TESTS_S3_URL

// The tests run against every replica backend which is configured. The tests of @platformatic/lavoratore use them too.
export const backends = [
  {
    name: 'postgres',
    url: postgresUrl,
    skip: postgresUrl ? false : 'PLT_TESTS_POSTGRES_URL is not set',
    retention: true,
    connect: connectPostgres,
    isolate: isolatePostgres
  },
  {
    name: 's3',
    url: s3Url,
    skip: s3Url ? false : 'PLT_TESTS_S3_URL is not set',
    retention: false,
    connect: connectS3,
    isolate: isolateS3
  }
]

// Returns a replica URL whose replicas are not shared with other tests, for tests whose replica prefixes are fixed

async function isolatePostgres (t, url, id) {
  const tablePrefix = `ltx_${id.replaceAll('-', '_')}`
  const { connection, schema } = parseReplicaUrl(url)

  t.after(async () => {
    const sql = postgres(connection, { onnotice () {} })

    for (const table of ['files', 'chunks', 'generations', 'leases', 'deletions', 'catalog', 'followers']) {
      await sql`DROP TABLE IF EXISTS ${sql(`${schema}.${tablePrefix}_${table}`)}`
    }

    await sql.end({ timeout: 1 })
  })

  const isolated = new URL(url)
  isolated.searchParams.set('tablePrefix', tablePrefix)
  return isolated.toString()
}

async function isolateS3 (t, url, id) {
  await ensureBucket(url)

  const isolated = new URL(url)
  isolated.pathname = `${isolated.pathname.replace(/\/+$/, '')}/${id}`
  return isolated.toString()
}

// Lists the files of a level of a replica, as a restore would see them
async function files (target, prefix, level) {
  const result = []

  for await (const file of target.createClient(prefix).ltxFiles({ level, seek: 0n, useMetadata: false })) {
    result.push(file)
  }

  return result
}

async function connectPostgres (t, url) {
  const target = createTarget(url)
  await target.init()
  const { connection, schema, tablePrefix } = parseReplicaUrl(url)
  const sql = postgres(connection, { onnotice () {} })
  const table = name => sql(`${schema}.${tablePrefix}_${name}`)

  t.after(async () => {
    await target.close()
    await sql.end({ timeout: 1 })
  })

  return {
    files: (prefix, level) => files(target, prefix, level),

    // The prefixes of the replicas under base, with files or a generation
    async replicas (base) {
      const rows = await sql`
        SELECT prefix FROM ${table('files')} WHERE starts_with(prefix, ${base})
        UNION SELECT prefix FROM ${table('chunks')} WHERE starts_with(prefix, ${base})
        UNION SELECT prefix FROM ${table('generations')} WHERE starts_with(prefix, ${base})
        ORDER BY prefix
      `
      return rows.map(row => row.prefix)
    }
  }
}

export async function ensureBucket (url) {
  const { bucket, region, endpoint, forcePathStyle } = parseReplicaUrl(url)
  const client = new S3Client({ region, endpoint, forcePathStyle })

  const error = await client.send(new CreateBucketCommand({ Bucket: bucket })).then(() => null, err => err)
  client.destroy()

  if (error && error.name !== 'BucketAlreadyOwnedByYou' && error.name !== 'BucketAlreadyExists') {
    throw error
  }
}

async function connectS3 (t, url) {
  await ensureBucket(url)

  const target = createTarget(url)
  const { bucket, prefix: root, region, endpoint, forcePathStyle } = parseReplicaUrl(url)
  const client = new S3Client({ region, endpoint, forcePathStyle })

  t.after(() => {
    target.close()
    client.destroy()
  })

  return {
    files: (prefix, level) => files(target, prefix, level),

    // The prefixes of the replicas under base, with files or a generation
    async replicas (base) {
      const replicas = new Set()
      const start = root ? `${root}/` : ''
      let token

      do {
        const result = await client.send(new ListObjectsV2Command({ Bucket: bucket, Prefix: start + base, ContinuationToken: token }))

        for (const { Key } of result.Contents ?? []) {
          replicas.add(Key.slice(start.length).replace(/\/(ltx\/.*|generation\.json)$/, ''))
        }

        token = result.IsTruncated ? result.NextContinuationToken : undefined
      } while (token)

      return [...replicas].sort()
    }
  }
}
