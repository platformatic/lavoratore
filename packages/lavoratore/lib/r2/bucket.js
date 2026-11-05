import {
  AbortMultipartUploadCommand,
  CompleteMultipartUploadCommand,
  CreateMultipartUploadCommand,
  DeleteObjectCommand,
  DeleteObjectsCommand,
  GetObjectCommand,
  HeadObjectCommand,
  ListObjectsV2Command,
  ListPartsCommand,
  PutObjectCommand,
  UploadPartCommand
} from '@aws-sdk/client-s3'
import { createHash } from 'node:crypto'
import { r2Error, s3ErrorType, toR2Error } from './errors.js'
import { encodeMetadata, fromS3Output, R2Object, R2ObjectBody, unquote } from './object.js'
import {
  limits,
  parseChecksum,
  parseConditional,
  parseCustomMetadata,
  parseHttpMetadata,
  readValue,
  testConditional,
  toRangeHeader,
  validateKey
} from './options.js'

// How many times a conditional operation is evaluated again when the object changes between the evaluation and the
// operation
const conditionalAttempts = 10

// HEAD requests performed in parallel to include the metadata of listed objects
const listConcurrency = 16

const kBucket = Symbol('lavoratore.r2.bucket')

function rejectSsec (options) {
  if (options?.ssecKey !== undefined) {
    throw new TypeError('Lavoratore does not support SSE-C keys in R2 bindings.')
  }
}

function toS3HttpMetadata (httpMetadata = {}) {
  return {
    ContentType: httpMetadata.contentType,
    ContentLanguage: httpMetadata.contentLanguage,
    ContentDisposition: httpMetadata.contentDisposition,
    ContentEncoding: httpMetadata.contentEncoding,
    CacheControl: httpMetadata.cacheControl,
    Expires: httpMetadata.cacheExpiry
  }
}

function toS3StorageClass (storageClass) {
  if (storageClass === undefined || storageClass === 'Standard') {
    return undefined
  }

  if (storageClass === 'InfrequentAccess') {
    return 'STANDARD_IA'
  }

  throw new TypeError(`Unsupported storage class "${storageClass}".`)
}

function checkPartNumber (partNumber) {
  if (!Number.isInteger(partNumber) || partNumber < 1 || partNumber > limits.maxPartNumber) {
    throw new TypeError(`Part number must be between 1 and 10000 (inclusive). Actual value was: ${partNumber}`)
  }
}

async function mapLimit (items, concurrency, fn) {
  const results = new Array(items.length)
  let next = 0

  async function worker () {
    while (next < items.length) {
      const index = next++
      results[index] = await fn(items[index])
    }
  }

  await Promise.all(Array.from({ length: Math.min(concurrency, items.length) }, worker))
  return results
}

// An R2 bucket binding backed by an S3-compatible bucket, with the API and the semantics of Cloudflare:
// https://developers.cloudflare.com/r2/api/workers/workers-api-reference/
export class R2Bucket {
  #client
  #bucket
  #prefix

  constructor ({ client, bucket, prefix = '' }) {
    this.#client = client
    this.#bucket = bucket
    this.#prefix = prefix ? `${prefix}/` : ''
  }

  async head (key) {
    validateKey('head', key, r2Error)

    const object = await this.#head('head', key)
    return object ? new R2Object(object) : null
  }

  async get (key, options = {}) {
    validateKey('get', key, r2Error)
    rejectSsec(options)

    const conditional = parseConditional(options.onlyIf)
    const range = toRangeHeader(options.range)

    if (range === null) {
      throw r2Error('get', 'invalidRange')
    }

    for (let attempt = 0; ; attempt++) {
      let etag

      // S3 evaluates conditional headers with a different precedence, and with a precision of seconds, so the
      // conditional is evaluated here, then the object is read only if it did not change in the meantime
      if (conditional) {
        const current = await this.#head('get', key)

        if (!current) {
          return null
        }

        if (!testConditional(conditional, new R2Object(current))) {
          return new R2Object(current)
        }

        etag = current.etag
      }

      let output

      try {
        output = await this.#client.send(
          new GetObjectCommand({ Bucket: this.#bucket, Key: this.#key(key), Range: range, IfMatch: etag })
        )
      } catch (err) {
        const type = s3ErrorType(err)

        if (type === 'noSuchKey') {
          return null
        }

        if (type === 'preconditionFailed' && etag && attempt < conditionalAttempts) {
          continue
        }

        throw toR2Error('get', err)
      }

      return new R2ObjectBody(fromS3Output(key, output), output.Body.transformToWebStream())
    }
  }

  async put (key, value, options = {}) {
    validateKey('put', key, r2Error)
    rejectSsec(options)

    const conditional = parseConditional(options.onlyIf)
    const httpMetadata = parseHttpMetadata(options.httpMetadata) ?? {}
    const { metadata: customMetadata, size: metadataSize } = parseCustomMetadata(options.customMetadata)
    const requested = parseChecksum(options)
    const storageClass = toS3StorageClass(options.storageClass)
    const body = await readValue(value)

    if (body.length > limits.maxValueBytes) {
      throw r2Error('put', 'entityTooLarge')
    }

    if (metadataSize > limits.maxMetadataBytes) {
      throw r2Error('put', 'metadataTooLarge')
    }

    // The MD5 is always computed, as R2 does, and the requested checksum is verified before the upload
    const md5 = createHash('md5').update(body).digest()
    const checksums = {}

    if (requested) {
      const computed = requested.field === 'md5' ? md5 : createHash(requested.hash).update(body).digest()

      if (!computed.equals(requested.value)) {
        throw r2Error('put', 'badDigest', {
          message: [
            `The ${requested.name} checksum you specified did not match what we received.`,
            `You provided a ${requested.name} checksum with value: ${requested.value.toString('hex')}`,
            `Actual ${requested.name} was: ${computed.toString('hex')}`
          ].join('\n')
        })
      }

      if (requested.field !== 'md5') {
        checksums[requested.field] = computed.toString('hex')
      }
    }

    const command = {
      Bucket: this.#bucket,
      Key: this.#key(key),
      Body: body,
      ContentLength: body.length,
      ContentMD5: md5.toString('base64'),
      Metadata: encodeMetadata({ customMetadata, checksums, httpMetadata }),
      StorageClass: storageClass,
      ...toS3HttpMetadata(httpMetadata)
    }

    for (let attempt = 0; ; attempt++) {
      let condition = {}

      // S3 only supports If-Match and If-None-Match on writes, so the conditional is evaluated here, then the object
      // is written only if it did not change in the meantime
      if (conditional) {
        const current = await this.#head('put', key)

        if (!testConditional(conditional, current ? new R2Object(current) : undefined)) {
          return null
        }

        condition = current ? { IfMatch: current.etag } : { IfNoneMatch: '*' }
      }

      let output

      try {
        output = await this.#client.send(new PutObjectCommand({ ...command, ...condition }))
      } catch (err) {
        const type = s3ErrorType(err)

        // Some stores reply 404 to If-Match when the object is missing, and 409 to concurrent conditional writes
        if (conditional && attempt < conditionalAttempts && (type === 'preconditionFailed' || type === 'noSuchKey' || err.$metadata?.httpStatusCode === 409)) {
          continue
        }

        throw toR2Error('put', err)
      }

      const uploaded = await this.#uploaded(key, output.ETag)

      return new R2Object({
        key,
        etag: output.ETag,
        uploaded,
        size: body.length,
        httpMetadata,
        customMetadata: customMetadata ?? {},
        checksums,
        storageClass
      })
    }
  }

  async delete (keys) {
    if (!Array.isArray(keys)) {
      validateKey('delete', keys, r2Error)

      try {
        await this.#client.send(new DeleteObjectCommand({ Bucket: this.#bucket, Key: this.#key(keys) }))
      } catch (err) {
        if (s3ErrorType(err) !== 'noSuchKey') {
          throw toR2Error('delete', err)
        }
      }

      return
    }

    for (const key of keys) {
      validateKey('delete', key, r2Error)
    }

    for (let i = 0; i < keys.length; i += limits.maxListKeys) {
      const batch = keys.slice(i, i + limits.maxListKeys)
      let output

      try {
        output = await this.#client.send(
          new DeleteObjectsCommand({
            Bucket: this.#bucket,
            Delete: { Objects: batch.map(key => ({ Key: this.#key(key) })), Quiet: true }
          })
        )
      } catch (err) {
        throw toR2Error('delete', err)
      }

      const error = output.Errors?.find(({ Code }) => Code !== 'NoSuchKey')

      if (error) {
        throw toR2Error('delete', { name: error.Code, message: error.Message })
      }
    }
  }

  async list (options = {}) {
    const { limit = limits.maxListKeys, prefix = '', cursor, delimiter, startAfter, include = [] } = options ?? {}

    if (!Number.isInteger(limit) || limit < 1 || limit > limits.maxListKeys) {
      throw r2Error('list', 'invalidMaxKeys')
    }

    for (const field of include) {
      if (field !== 'httpMetadata' && field !== 'customMetadata') {
        throw new RangeError(`Unsupported include value ${field}`)
      }
    }

    let output

    try {
      output = await this.#client.send(
        new ListObjectsV2Command({
          Bucket: this.#bucket,
          Prefix: this.#prefix + prefix,
          Delimiter: delimiter || undefined,
          MaxKeys: limit,
          ContinuationToken: cursor || undefined,
          StartAfter: startAfter !== undefined ? this.#key(startAfter) : undefined
        })
      )
    } catch (err) {
      throw toR2Error('list', err)
    }

    const strip = key => key.slice(this.#prefix.length)
    const includeHttp = include.includes('httpMetadata')
    const includeCustom = include.includes('customMetadata')

    const objects = await mapLimit(output.Contents ?? [], listConcurrency, async entry => {
      const key = strip(entry.Key)
      const object = {
        key,
        etag: entry.ETag,
        uploaded: entry.LastModified,
        size: entry.Size ?? 0,
        storageClass: entry.StorageClass
      }

      // S3 does not return metadata when listing
      if (includeHttp || includeCustom) {
        const current = await this.#head('list', key)

        if (includeHttp) {
          object.httpMetadata = current?.httpMetadata ?? {}
        }

        if (includeCustom) {
          object.customMetadata = current?.customMetadata ?? {}
        }

        object.checksums = current?.checksums
      }

      return new R2Object(object)
    })

    const result = {
      objects,
      delimitedPrefixes: (output.CommonPrefixes ?? []).map(({ Prefix }) => strip(Prefix)),
      truncated: Boolean(output.IsTruncated)
    }

    if (result.truncated) {
      result.cursor = output.NextContinuationToken
    }

    return result
  }

  async createMultipartUpload (key, options = {}) {
    validateKey('createMultipartUpload', key, r2Error)
    rejectSsec(options)

    const httpMetadata = parseHttpMetadata(options.httpMetadata) ?? {}
    const { metadata: customMetadata, size: metadataSize } = parseCustomMetadata(options.customMetadata)

    if (metadataSize > limits.maxMetadataBytes) {
      throw r2Error('createMultipartUpload', 'metadataTooLarge')
    }

    let output

    try {
      output = await this.#client.send(
        new CreateMultipartUploadCommand({
          Bucket: this.#bucket,
          Key: this.#key(key),
          Metadata: encodeMetadata({ customMetadata, httpMetadata }),
          StorageClass: toS3StorageClass(options.storageClass),
          ...toS3HttpMetadata(httpMetadata)
        })
      )
    } catch (err) {
      throw toR2Error('createMultipartUpload', err)
    }

    return new R2MultipartUpload(this, key, output.UploadId)
  }

  resumeMultipartUpload (key, uploadId) {
    validateKey('resumeMultipartUpload', key, r2Error)

    if (typeof uploadId !== 'string') {
      throw new TypeError('The upload ID must be a string.')
    }

    return new R2MultipartUpload(this, key, uploadId)
  }

  // Used by R2MultipartUpload
  get [kBucket] () {
    return {
      send: command => this.#client.send(command),
      bucket: this.#bucket,
      key: key => this.#key(key),
      head: (method, key, etag) => this.#head(method, key, etag)
    }
  }

  get [Symbol.toStringTag] () {
    return 'R2Bucket'
  }

  #key (key) {
    return this.#prefix + key
  }

  // Returns the options of R2Object for the current object, or null if it does not exist
  async #head (method, key, etag) {
    try {
      const output = await this.#client.send(new HeadObjectCommand({ Bucket: this.#bucket, Key: this.#key(key), IfMatch: etag }))
      return fromS3Output(key, output)
    } catch (err) {
      if (s3ErrorType(err) === 'noSuchKey') {
        return null
      }

      throw toR2Error(method, err)
    }
  }

  // PutObject does not return the upload time. The object might have been replaced in the meantime, in which case the
  // current time is close enough.
  async #uploaded (key, etag) {
    try {
      const current = await this.#head('put', key, etag)
      return current?.uploaded ?? new Date()
    } catch {
      return new Date()
    }
  }
}

export class R2MultipartUpload {
  #bucket

  constructor (bucket, key, uploadId) {
    this.#bucket = bucket[kBucket]
    this.key = key
    this.uploadId = uploadId
  }

  async uploadPart (partNumber, value, options = {}) {
    checkPartNumber(partNumber)
    rejectSsec(options)

    const body = await readValue(value)
    const { send, bucket, key } = this.#bucket

    try {
      const output = await send(
        new UploadPartCommand({
          Bucket: bucket,
          Key: key(this.key),
          UploadId: this.uploadId,
          PartNumber: partNumber,
          Body: body,
          ContentLength: body.length,
          ContentMD5: createHash('md5').update(body).digest('base64')
        })
      )

      return { partNumber, etag: unquote(output.ETag) }
    } catch (err) {
      throw toR2Error('uploadPart', err)
    }
  }

  async abort () {
    const { send, bucket, key } = this.#bucket

    try {
      await send(new AbortMultipartUploadCommand({ Bucket: bucket, Key: key(this.key), UploadId: this.uploadId }))
    } catch (err) {
      // As on Cloudflare, aborting an upload which was already completed or aborted succeeds
      if (s3ErrorType(err) !== 'noSuchUpload' && s3ErrorType(err) !== 'noSuchKey') {
        throw toR2Error('abortMultipartUpload', err)
      }
    }
  }

  async complete (uploadedParts) {
    const method = 'completeMultipartUpload'

    if (!Array.isArray(uploadedParts)) {
      throw new TypeError('The uploaded parts must be an array.')
    }

    const numbers = new Set()

    for (const part of uploadedParts) {
      checkPartNumber(part?.partNumber)

      if (numbers.has(part.partNumber)) {
        throw r2Error(method, 'internal')
      }

      numbers.add(part.partNumber)
    }

    const { send, bucket, key, head } = this.#bucket
    const uploaded = await this.#listParts(method)
    const parts = uploadedParts.map(part => {
      const found = uploaded.get(part.partNumber)

      if (!found || unquote(found.ETag) !== unquote(part.etag)) {
        throw r2Error(method, 'invalidPart')
      }

      return found
    })

    // R2 requires all the parts but the last to be at least 5 MiB, and of the same size, and the last one to be not
    // larger than the others
    for (const part of parts.slice(0, -1)) {
      if (part.Size < limits.minPartBytes) {
        throw r2Error(method, 'entityTooSmall')
      }
    }

    parts.sort((a, b) => a.PartNumber - b.PartNumber)
    const size = parts[0]?.Size

    for (const part of parts.slice(0, -1)) {
      if (part.Size !== size) {
        throw r2Error(method, 'badUpload')
      }
    }

    if (parts.length > 1 && parts.at(-1).Size > size) {
      throw r2Error(method, 'badUpload')
    }

    let output

    try {
      output = await send(
        new CompleteMultipartUploadCommand({
          Bucket: bucket,
          Key: key(this.key),
          UploadId: this.uploadId,
          MultipartUpload: { Parts: parts.map(({ PartNumber, ETag }) => ({ PartNumber, ETag })) }
        })
      )
    } catch (err) {
      throw toR2Error(method, err)
    }

    const object = await head(method, this.key, output.ETag)

    if (!object) {
      throw r2Error(method, 'internal')
    }

    return new R2Object(object)
  }

  get [Symbol.toStringTag] () {
    return 'R2MultipartUpload'
  }

  async #listParts (method) {
    const { send, bucket, key } = this.#bucket
    const parts = new Map()
    let marker

    do {
      let output

      try {
        output = await send(
          new ListPartsCommand({ Bucket: bucket, Key: key(this.key), UploadId: this.uploadId, PartNumberMarker: marker })
        )
      } catch (err) {
        throw toR2Error(method, err)
      }

      for (const part of output.Parts ?? []) {
        parts.set(part.PartNumber, part)
      }

      marker = output.IsTruncated ? output.NextPartNumberMarker : undefined
    } while (marker)

    return parts
  }
}
