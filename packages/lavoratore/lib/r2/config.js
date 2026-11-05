import { S3Client } from '@aws-sdk/client-s3'
import { R2Bucket } from './bucket.js'

function trimSlashes (value) {
  return value.replace(/^\/+/, '').replace(/\/+$/, '')
}

// Parses the s3://bucket/prefix URL of an R2 binding, with the same format as the S3 replicas of Durable Objects (see
// parseReplicaUrl in @platformatic/lavoratore-replication): the "region", "endpoint" and "forcePathStyle" query
// parameters configure S3-compatible stores. Credentials come from the standard AWS environment variables,
// configuration files and roles.
export function parseR2BucketUrl (binding, url) {
  let parsed

  try {
    parsed = new URL(url)
  } catch {
    throw new Error(`The R2 bucket "${binding}" must be an S3 URL, i.e. "s3://bucket/prefix".`)
  }

  if (parsed.protocol !== 's3:') {
    throw new Error(`The R2 bucket "${binding}" must be an S3 URL, i.e. "s3://bucket/prefix", got "${parsed.protocol}//…".`)
  }

  if (parsed.username || parsed.password) {
    throw new Error(`The URL of the R2 bucket "${binding}" cannot contain credentials: use the AWS environment variables or roles.`)
  }

  if (!parsed.hostname) {
    throw new Error(`The URL of the R2 bucket "${binding}" must contain the bucket, i.e. "s3://bucket/prefix".`)
  }

  const endpoint = parsed.searchParams.get('endpoint') ?? undefined
  const forcePathStyle = parsed.searchParams.get('forcePathStyle')

  return {
    bucket: parsed.hostname,
    prefix: trimSlashes(decodeURIComponent(parsed.pathname)),
    // S3-compatible stores ignore the region, but the AWS SDK requires one
    region: parsed.searchParams.get('region') ?? (endpoint ? process.env.AWS_REGION ?? 'us-east-1' : undefined),
    endpoint,
    // Most S3-compatible stores only support path-style requests
    forcePathStyle: forcePathStyle === null ? Boolean(endpoint) : forcePathStyle === 'true'
  }
}

// Maps each R2 binding to the URL of its bucket. Bindings of the Wrangler configuration file which are not mapped in
// lavoratore.r2Buckets use the S3 bucket with the same name, configured by the AWS environment variables.
export function resolveR2Buckets (wrangler = [], options = {}) {
  const buckets = {}

  for (const { binding, bucket_name: bucketName } of wrangler) {
    if (!binding) {
      continue
    }

    buckets[binding] = options[binding] ?? (bucketName ? `s3://${bucketName}` : undefined)

    if (!buckets[binding]) {
      throw new Error(`The R2 bucket "${binding}" has no "bucket_name" and is not mapped in "lavoratore.r2Buckets".`)
    }
  }

  for (const [binding, url] of Object.entries(options)) {
    buckets[binding] = url
  }

  return Object.fromEntries(Object.entries(buckets).map(([binding, url]) => [binding, parseR2BucketUrl(binding, url)]))
}

// Creates the bindings, sharing an AWS SDK client among the buckets of the same store
export function createR2Bindings (buckets) {
  const clients = new Map()
  const bindings = {}

  for (const [binding, { bucket, prefix, region, endpoint, forcePathStyle }] of Object.entries(buckets)) {
    const id = JSON.stringify([region, endpoint, forcePathStyle])
    let client = clients.get(id)

    if (!client) {
      client = new S3Client({ region, endpoint, forcePathStyle })
      clients.set(id, client)
    }

    bindings[binding] = new R2Bucket({ client, bucket, prefix })
  }

  return {
    bindings,
    close () {
      for (const client of clients.values()) {
        client.destroy()
      }
    }
  }
}
