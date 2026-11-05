// The values of KV namespaces larger than the threshold of the Postgres store, stored as S3 objects. Each write uploads
// a new object, which is never changed: entries point to it, and the sweep of the store deletes the objects which no
// entry references.

function trimSlashes (value) {
  return value.replace(/^\/+/, '').replace(/\/+$/, '')
}

// s3://bucket/prefix, plus the region, the endpoint and the addressing style of S3-compatible stores, as for the
// replicas of Durable Objects. Credentials come from the standard AWS environment variables, files and roles.
export function parseS3Url (url) {
  const parsed = new URL(url)

  if (parsed.protocol !== 's3:') {
    throw new Error(`Unsupported KV blob store URL "${parsed.protocol}//…": only S3 URLs are supported.`)
  }

  if (parsed.username || parsed.password) {
    throw new Error('S3 URLs cannot contain credentials: use the AWS environment variables or roles.')
  }

  if (!parsed.hostname) {
    throw new Error('S3 URLs must contain the bucket: s3://bucket/prefix.')
  }

  const endpoint = parsed.searchParams.get('endpoint') ?? undefined
  const forcePathStyle = parsed.searchParams.get('forcePathStyle')

  return {
    bucket: parsed.hostname,
    prefix: trimSlashes(decodeURIComponent(parsed.pathname)),
    region: parsed.searchParams.get('region') ?? (endpoint ? (process.env.AWS_REGION ?? 'us-east-1') : undefined),
    endpoint,
    forcePathStyle: forcePathStyle === null ? Boolean(endpoint) : forcePathStyle === 'true'
  }
}

export class S3BlobStore {
  #options
  #client

  constructor (url) {
    this.#options = parseS3Url(url)
    this.#client = null
  }

  async put (ns, id, value) {
    const { client, sdk } = await this.#connect()
    await client.send(new sdk.PutObjectCommand({ Bucket: this.#options.bucket, Key: this.#key(ns, id), Body: value }))
  }

  async get (ns, id) {
    const { client, sdk } = await this.#connect()
    const { Body } = await client.send(new sdk.GetObjectCommand({ Bucket: this.#options.bucket, Key: this.#key(ns, id) }))
    return Body.transformToByteArray()
  }

  async delete (blobs) {
    const { client, sdk } = await this.#connect()

    for (let i = 0; i < blobs.length; i += 1000) {
      const objects = blobs.slice(i, i + 1000).map(({ ns, id }) => ({ Key: this.#key(ns, id) }))
      await client.send(new sdk.DeleteObjectsCommand({ Bucket: this.#options.bucket, Delete: { Objects: objects, Quiet: true } }))
    }
  }

  async close () {
    const { client } = (await this.#client) ?? {}
    client?.destroy()
  }

  #key (ns, id) {
    return [this.#options.prefix, encodeURIComponent(ns), id].filter(Boolean).join('/')
  }

  // The AWS SDK is only loaded when a blob store is configured
  #connect () {
    this.#client ??= import('@aws-sdk/client-s3').then(sdk => {
      const { region, endpoint, forcePathStyle } = this.#options
      return { sdk, client: new sdk.S3Client({ region, endpoint, forcePathStyle }) }
    })

    return this.#client
  }
}
