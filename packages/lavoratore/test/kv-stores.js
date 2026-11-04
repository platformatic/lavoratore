import { CreateBucketCommand, S3Client } from '@aws-sdk/client-s3'
import { randomUUID } from 'node:crypto'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { Redis } from 'iovalkey'
import postgres from 'postgres'
import { parseS3Url } from '../lib/kv/blobs.js'
import { parsePostgresUrl } from '../lib/kv/stores/postgres.js'
import { parseValkeyUrl } from '../lib/kv/stores/valkey.js'

export const postgresUrl = process.env.PLT_TESTS_POSTGRES_URL
export const s3Url = process.env.PLT_TESTS_S3_URL
export const valkeyUrl = process.env.PLT_TESTS_VALKEY_URL

// The KV tests run against every store which is configured. Each run gets its own folder, tables and S3 prefix.
export const kvStores = [
  { name: 'sqlite', skip: false, shared: false },
  { name: 'postgres', skip: postgresUrl ? false : 'PLT_TESTS_POSTGRES_URL is not set', shared: true },
  {
    name: 'postgres with S3 blobs',
    skip: !postgresUrl ? 'PLT_TESTS_POSTGRES_URL is not set' : !s3Url ? 'PLT_TESTS_S3_URL is not set' : false,
    shared: true,
    blobs: true
  },
  { name: 'valkey', skip: valkeyUrl ? false : 'PLT_TESTS_VALKEY_URL is not set', shared: true, valkey: true },
  {
    name: 'valkey with S3 blobs',
    skip: !valkeyUrl ? 'PLT_TESTS_VALKEY_URL is not set' : !s3Url ? 'PLT_TESTS_S3_URL is not set' : false,
    shared: true,
    valkey: true,
    blobs: true
  }
]

// Returns the environment variables of the fixtures for the store. The data is removed after the test, unless the
// options of a previous call are given.
export async function isolateKVStore (t, store) {
  const id = randomUUID().replaceAll('-', '').slice(0, 12)

  if (store.name === 'sqlite') {
    const folder = await mkdtemp(join(tmpdir(), 'lavoratore-kv-'))
    t.after(() => rm(folder, { recursive: true, force: true, maxRetries: 10 }))
    return { PLT_TESTS_KV_STORE: '', PLT_TESTS_KV_STORAGE: folder, PLT_TESTS_KV_BLOBS: '' }
  }

  let blobs = ''

  if (store.blobs) {
    await ensureBucket(s3Url)

    const isolated = new URL(s3Url)
    isolated.pathname = `${isolated.pathname.replace(/\/+$/, '')}/kv-${id}`
    blobs = isolated.toString()
  }

  if (store.valkey) {
    const url = new URL(valkeyUrl)
    url.searchParams.set('keyPrefix', `kv-test-${id}`)

    t.after(async () => {
      const { connection, keyPrefix } = parseValkeyUrl(url.toString())
      const client = new Redis(connection)
      const keys = await client.keys(`${keyPrefix}:*`)

      if (keys.length > 0) {
        await client.del(...keys)
      }

      await client.quit()
    })

    return { PLT_TESTS_KV_STORE: url.toString(), PLT_TESTS_KV_STORAGE: '', PLT_TESTS_KV_BLOBS: blobs }
  }

  const tablePrefix = `kv_${id}`
  const url = new URL(postgresUrl)
  url.searchParams.set('tablePrefix', tablePrefix)

  t.after(async () => {
    const { connection, schema } = parsePostgresUrl(url.toString())
    const sql = postgres(connection, { onnotice () {} })

    for (const table of [tablePrefix, `${tablePrefix}_blobs`]) {
      await sql`DROP TABLE IF EXISTS ${sql(`${schema}.${table}`)}`
    }

    await sql.end({ timeout: 1 })
  })

  return { PLT_TESTS_KV_STORE: url.toString(), PLT_TESTS_KV_STORAGE: '', PLT_TESTS_KV_BLOBS: blobs }
}

export async function ensureBucket (url) {
  const { bucket, region, endpoint, forcePathStyle } = parseS3Url(url)
  const client = new S3Client({ region, endpoint, forcePathStyle })

  try {
    await client.send(new CreateBucketCommand({ Bucket: bucket }))
  } catch (err) {
    if (err.name !== 'BucketAlreadyOwnedByYou' && err.name !== 'BucketAlreadyExists') {
      throw err
    }
  } finally {
    client.destroy()
  }
}
