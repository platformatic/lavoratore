import { CreateBucketCommand, S3Client } from '@aws-sdk/client-s3'
import { randomUUID } from 'node:crypto'
import { parseR2BucketUrl } from '../lib/r2/config.js'

// The R2 tests use the S3-compatible store of the replication tests, under their own prefix
export const s3Url = process.env.PLT_TESTS_S3_URL
export const skip = s3Url ? false : 'PLT_TESTS_S3_URL is not set'

// Returns the URL of a bucket whose objects are not shared with other tests
export async function isolatedBucketUrl () {
  const url = new URL(s3Url)
  url.pathname = `/r2/${randomUUID()}`

  const { bucket, region, endpoint, forcePathStyle } = parseR2BucketUrl('TEST', url.toString())
  const client = new S3Client({ region, endpoint, forcePathStyle })
  const error = await client.send(new CreateBucketCommand({ Bucket: bucket })).then(() => null, err => err)
  client.destroy()

  if (error && error.name !== 'BucketAlreadyOwnedByYou' && error.name !== 'BucketAlreadyExists') {
    throw error
  }

  return url.toString()
}
