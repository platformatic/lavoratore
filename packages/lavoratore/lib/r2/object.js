import { createHash } from 'node:crypto'
import { hashAlgorithms, writeHttpMetadata } from './options.js'

// The S3 user metadata which stores what S3 cannot represent: custom metadata with any case and any characters, the
// checksums other than MD5, and whether a content type was set. S3 lowercases the names of user metadata, and only
// accepts ASCII values. The cache expiry is stored too, since some S3-compatible stores do not return the Expires
// header in GET responses.
export const metadataKey = 'lavoratore-r2'

export function encodeMetadata ({ customMetadata, checksums, httpMetadata }) {
  const record = { c: customMetadata ?? {} }

  if (checksums && Object.keys(checksums).length > 0) {
    record.s = checksums
  }

  // S3 always returns a content type
  if (httpMetadata?.contentType === undefined) {
    record.t = 0
  }

  if (httpMetadata?.cacheExpiry !== undefined) {
    record.e = httpMetadata.cacheExpiry.getTime()
  }

  return { [metadataKey]: Buffer.from(JSON.stringify(record)).toString('base64url') }
}

function decodeMetadata (metadata = {}) {
  const encoded = metadata[metadataKey]

  if (encoded !== undefined) {
    try {
      const { c, s, t, e } = JSON.parse(Buffer.from(encoded, 'base64url').toString())
      return { customMetadata: c ?? {}, checksums: s ?? {}, hasContentType: t !== 0, cacheExpiry: e }
    } catch {
      // Not written by Lavoratore, exposed as is
    }
  }

  // Objects written by other S3 clients
  return { customMetadata: { ...metadata }, checksums: {}, hasContentType: true }
}

export function unquote (etag) {
  return etag?.replace(/^"(.*)"$/, '$1') ?? ''
}

// S3 returns Last-Modified with a precision of seconds in HEAD and GET, and sometimes milliseconds when listing
function truncateDate (date) {
  return new Date(Math.floor(new Date(date).getTime() / 1000) * 1000)
}

const storageClasses = { STANDARD: 'Standard', STANDARD_IA: 'InfrequentAccess' }

export function toStorageClass (storageClass) {
  return storageClasses[storageClass] ?? storageClass ?? 'Standard'
}

// R2 versions are unique IDs of each upload. S3 has no equivalent without versioning, so the version is derived from the
// ETag and the upload time, which are returned by every S3 operation, including listing.
function deriveVersion (etag, uploaded) {
  return createHash('sha256').update(`${etag}:${uploaded.getTime()}`).digest('hex').slice(0, 32)
}

export class R2Checksums {
  constructor (checksums) {
    for (const { field } of hashAlgorithms) {
      if (checksums[field] !== undefined) {
        const buffer = Buffer.from(checksums[field], 'hex')
        this[field] = buffer.buffer.slice(buffer.byteOffset, buffer.byteOffset + buffer.byteLength)
      }
    }
  }

  toJSON () {
    const result = {}

    for (const { field } of hashAlgorithms) {
      if (this[field] !== undefined) {
        result[field] = Buffer.from(this[field]).toString('hex')
      }
    }

    return result
  }
}

export class R2Object {
  constructor ({ key, etag, uploaded, size, httpMetadata, customMetadata, checksums, range, storageClass }) {
    this.key = key
    this.uploaded = truncateDate(uploaded)
    this.etag = unquote(etag)
    this.version = deriveVersion(this.etag, this.uploaded)
    this.size = size
    this.httpEtag = `"${this.etag}"`

    // The ETag of objects uploaded in one part, and not encrypted with KMS, is their MD5
    const all = { ...checksums }
    if (/^[0-9a-f]{32}$/.test(this.etag)) {
      all.md5 = this.etag
    }

    this.checksums = new R2Checksums(all)
    this.httpMetadata = httpMetadata
    this.customMetadata = customMetadata
    this.range = range
    this.storageClass = toStorageClass(storageClass)
    this.ssecKeyMd5 = undefined
  }

  writeHttpMetadata (headers) {
    if (!this.httpMetadata) {
      throw new TypeError(
        `HTTP metadata unknown for key \`${this.key}\`. Did you forget to add 'httpMetadata' to \`include\` when listing?`
      )
    }

    writeHttpMetadata(this.httpMetadata, headers)
  }

  get [Symbol.toStringTag] () {
    return 'R2Object'
  }
}

export class R2ObjectBody extends R2Object {
  #response

  constructor (options, body) {
    super(options)
    this.#response = new Response(body)
  }

  get body () {
    return this.#response.body
  }

  get bodyUsed () {
    return this.#response.bodyUsed
  }

  arrayBuffer () {
    return this.#response.arrayBuffer()
  }

  async bytes () {
    return new Uint8Array(await this.#response.arrayBuffer())
  }

  text () {
    return this.#response.text()
  }

  json () {
    return this.#response.json()
  }

  async blob () {
    return new Blob([await this.#response.arrayBuffer()], { type: this.httpMetadata?.contentType ?? '' })
  }

  get [Symbol.toStringTag] () {
    return 'R2ObjectBody'
  }
}

function defined (object) {
  return Object.fromEntries(Object.entries(object).filter(([, value]) => value !== undefined && value !== null))
}

// Converts the output of HeadObject or GetObject to the options of R2Object
export function fromS3Output (key, output) {
  const { customMetadata, checksums, hasContentType, cacheExpiry } = decodeMetadata(output.Metadata)
  let size = output.ContentLength ?? 0
  let range = { offset: 0, length: size }

  const contentRange = output.ContentRange?.match(/^bytes (\d+)-(\d+)\/(\d+)$/)

  if (contentRange) {
    const start = Number(contentRange[1])
    range = { offset: start, length: Number(contentRange[2]) - start + 1 }
    size = Number(contentRange[3])
  }

  return {
    key,
    etag: output.ETag,
    uploaded: output.LastModified,
    size,
    range,
    httpMetadata: defined({
      contentType: hasContentType ? output.ContentType : undefined,
      contentLanguage: output.ContentLanguage,
      contentDisposition: output.ContentDisposition,
      contentEncoding: output.ContentEncoding,
      cacheControl: output.CacheControl,
      cacheExpiry: cacheExpiry !== undefined ? new Date(cacheExpiry) : output.Expires
    }),
    customMetadata,
    checksums,
    storageClass: output.StorageClass
  }
}
