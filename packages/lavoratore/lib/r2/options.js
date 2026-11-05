// Validation and normalization of the options of the R2 API, as in workerd

export const limits = {
  maxKeyBytes: 1024,
  maxListKeys: 1000,
  // 5 GiB - 5 MiB
  maxValueBytes: 5 * 1024 ** 3 - 5 * 1024 ** 2,
  maxMetadataBytes: 8192,
  minPartBytes: 5 * 1024 ** 2,
  maxPartNumber: 10000
}

export const hashAlgorithms = [
  { field: 'md5', name: 'MD5', hash: 'md5', bytes: 16 },
  { field: 'sha1', name: 'SHA-1', hash: 'sha1', bytes: 20 },
  { field: 'sha256', name: 'SHA-256', hash: 'sha256', bytes: 32 },
  { field: 'sha384', name: 'SHA-384', hash: 'sha384', bytes: 48 },
  { field: 'sha512', name: 'SHA-512', hash: 'sha512', bytes: 64 }
]

function isHeaders (value) {
  return value instanceof Headers
}

function isQuoted (etag) {
  return etag.startsWith('"') && etag.endsWith('"')
}

function parseDate (value) {
  const date = new Date(value)

  if (Number.isNaN(date.getTime())) {
    throw new TypeError(`"${value}" is not a valid date.`)
  }

  return date
}

// Parses the If-Match and If-None-Match headers as workerd: a list of strong and weak etags, or a wildcard
export function parseEtagHeader (header, name) {
  const etags = []
  let rest = header
  let commaRequired = false

  while (true) {
    rest = rest.replace(/^[ \t]+/, '')

    if (rest.length === 0) {
      break
    }

    const char = rest[0]

    if (char === ',') {
      rest = rest.slice(1)
      commaRequired = false
      continue
    }

    if (char !== '*' && char !== 'W' && char !== '"') {
      break
    }

    if (commaRequired) {
      throw new Error(`Comma was expected to separate etags. Encountered "${char}" instead.`)
    }

    if (char === '*') {
      return [{ type: 'wildcard' }]
    }

    let type = 'strong'

    if (char === 'W') {
      if (!rest.startsWith('W/"')) {
        throw new Error('Weak etags must start with W/ and their value must be quoted')
      }

      type = 'weak'
      rest = rest.slice(2)
    }

    const end = rest.indexOf('"', 1)

    if (end === -1) {
      throw new Error('Unclosed double quote for Etag')
    }

    etags.push({ type, value: rest.slice(1, end) })
    rest = rest.slice(end + 1)
    commaRequired = true
  }

  if (etags.length === 0) {
    throw new Error(`Invalid ETag in ${name} header`)
  }

  return etags
}

function singleEtag (value) {
  if (typeof value !== 'string') {
    throw new TypeError('Conditional ETags must be strings.')
  }

  if (isQuoted(value)) {
    throw new TypeError(`Conditional ETag should not be wrapped in quotes (${value}).`)
  }

  return value === '*' ? [{ type: 'wildcard' }] : [{ type: 'strong', value }]
}

// Converts an R2Conditional, or the conditional headers of a request, to the form evaluated by testConditional
export function parseConditional (onlyIf) {
  if (onlyIf === undefined || onlyIf === null) {
    return null
  }

  const conditional = {}

  if (isHeaders(onlyIf)) {
    conditional.secondsGranularity = true

    const ifMatch = onlyIf.get('if-match')
    const ifNoneMatch = onlyIf.get('if-none-match')
    const ifModifiedSince = onlyIf.get('if-modified-since')
    const ifUnmodifiedSince = onlyIf.get('if-unmodified-since')

    if (ifMatch !== null) {
      conditional.etagMatches = parseEtagHeader(ifMatch, 'if-match')
    }

    if (ifNoneMatch !== null) {
      conditional.etagDoesNotMatch = parseEtagHeader(ifNoneMatch, 'if-none-match')
    }

    if (ifModifiedSince !== null) {
      conditional.uploadedAfter = parseDate(ifModifiedSince)
    }

    if (ifUnmodifiedSince !== null) {
      conditional.uploadedBefore = parseDate(ifUnmodifiedSince)
    }
  } else if (typeof onlyIf === 'object') {
    conditional.secondsGranularity = Boolean(onlyIf.secondsGranularity)

    if (onlyIf.etagMatches !== undefined) {
      conditional.etagMatches = singleEtag(onlyIf.etagMatches)
    }

    if (onlyIf.etagDoesNotMatch !== undefined) {
      conditional.etagDoesNotMatch = singleEtag(onlyIf.etagDoesNotMatch)
    }

    if (onlyIf.uploadedAfter !== undefined) {
      conditional.uploadedAfter = parseDate(onlyIf.uploadedAfter)
    }

    if (onlyIf.uploadedBefore !== undefined) {
      conditional.uploadedBefore = parseDate(onlyIf.uploadedBefore)
    }
  } else {
    throw new TypeError('onlyIf must be an R2Conditional or a Headers object.')
  }

  const { etagMatches, etagDoesNotMatch, uploadedAfter, uploadedBefore } = conditional
  return etagMatches || etagDoesNotMatch || uploadedAfter || uploadedBefore ? conditional : null
}

function includesEtag (conditions, etag, comparison) {
  for (const condition of conditions) {
    if (condition.type === 'wildcard') {
      return true
    }

    if (condition.value === etag && (condition.type === 'strong' || comparison === 'weak')) {
      return true
    }
  }

  return false
}

function truncateToSeconds (ms) {
  return Math.floor(ms / 1000) * 1000
}

// Evaluates a conditional against the current object, or undefined if it does not exist, as the R2 gateway does.
// See also https://datatracker.ietf.org/doc/html/rfc7232#section-6.
export function testConditional (conditional, object) {
  if (!object) {
    return conditional.etagMatches === undefined && conditional.uploadedAfter === undefined
  }

  const { etag } = object
  const truncate = conditional.secondsGranularity ? truncateToSeconds : ms => ms
  const uploaded = truncate(object.uploaded.getTime())

  const ifMatch = conditional.etagMatches === undefined || includesEtag(conditional.etagMatches, etag, 'strong')
  const ifNoneMatch = conditional.etagDoesNotMatch === undefined || !includesEtag(conditional.etagDoesNotMatch, etag, 'weak')
  const ifModifiedSince =
    conditional.uploadedAfter === undefined ||
    truncate(conditional.uploadedAfter.getTime()) < uploaded ||
    (conditional.etagDoesNotMatch !== undefined && ifNoneMatch)
  const ifUnmodifiedSince =
    conditional.uploadedBefore === undefined ||
    uploaded < truncate(conditional.uploadedBefore.getTime()) ||
    (conditional.etagMatches !== undefined && ifMatch)

  return ifMatch && ifNoneMatch && ifModifiedSince && ifUnmodifiedSince
}

function checkInteger (value, name, label = 'Invalid range.') {
  if (typeof value !== 'number' || value < 0) {
    throw new RangeError(`${label} ${name} (${value}) must be greater than or equal to 0.`)
  }

  if (!Number.isInteger(value)) {
    throw new RangeError(`Invalid range. ${name} (${value}) must be an integer, not floating point.`)
  }
}

// Converts an R2Range, or the Range header of a request, to the Range header sent to S3. Headers with multiple or
// invalid ranges are ignored, and the whole object is returned, as on Cloudflare. Returns null for ranges which are never
// satisfiable.
export function toRangeHeader (range) {
  if (range === undefined || range === null) {
    return undefined
  }

  if (isHeaders(range)) {
    const header = range.get('range')
    const match = header?.trim().match(/^bytes=\s*(\d*)\s*-\s*(\d*)\s*$/)

    if (!match || (match[1] === '' && match[2] === '')) {
      return undefined
    }

    return `bytes=${match[1]}-${match[2]}`
  }

  if (typeof range !== 'object') {
    throw new TypeError('range must be an R2Range or a Headers object.')
  }

  const { offset, length, suffix } = range

  if (offset !== undefined) {
    checkInteger(offset, 'Starting offset')
  }

  if (length !== undefined) {
    checkInteger(length, 'Length')
  }

  if (suffix !== undefined) {
    if (offset !== undefined) {
      throw new TypeError('Suffix is incompatible with offset.')
    }

    if (length !== undefined) {
      throw new TypeError('Suffix is incompatible with length.')
    }

    checkInteger(suffix, 'Suffix', 'Invalid suffix.')
    return suffix === 0 ? null : `bytes=-${suffix}`
  }

  if (offset === undefined && length === undefined) {
    return undefined
  }

  if (length === 0) {
    return null
  }

  const start = offset ?? 0
  return `bytes=${start}-${length === undefined ? '' : start + length - 1}`
}

const httpMetadataFields = [
  ['contentType', 'content-type'],
  ['contentLanguage', 'content-language'],
  ['contentDisposition', 'content-disposition'],
  ['contentEncoding', 'content-encoding'],
  ['cacheControl', 'cache-control']
]

// Converts R2HTTPMetadata, or the headers of a request, to plain R2HTTPMetadata
export function parseHttpMetadata (httpMetadata) {
  if (httpMetadata === undefined || httpMetadata === null) {
    return undefined
  }

  const result = {}

  if (isHeaders(httpMetadata)) {
    for (const [field, header] of httpMetadataFields) {
      const value = httpMetadata.get(header)

      if (value !== null) {
        result[field] = value
      }
    }

    const expires = httpMetadata.get('expires')

    if (expires !== null) {
      result.cacheExpiry = parseDate(expires)
    }

    return result
  }

  if (typeof httpMetadata !== 'object') {
    throw new TypeError('httpMetadata must be an R2HTTPMetadata or a Headers object.')
  }

  for (const [field] of httpMetadataFields) {
    if (httpMetadata[field] !== undefined) {
      result[field] = String(httpMetadata[field])
    }
  }

  if (httpMetadata.cacheExpiry !== undefined) {
    result.cacheExpiry = parseDate(httpMetadata.cacheExpiry)
  }

  return result
}

export function writeHttpMetadata (httpMetadata, headers) {
  for (const [field, header] of httpMetadataFields) {
    if (httpMetadata[field] !== undefined) {
      headers.set(header, httpMetadata[field])
    }
  }

  if (httpMetadata.cacheExpiry !== undefined) {
    headers.set('expires', httpMetadata.cacheExpiry.toUTCString())
  }
}

// workerd counts strings with characters outside Latin-1 as two bytes per character
function serializedLength (value) {
  for (let i = 0; i < value.length; i++) {
    if (value.charCodeAt(i) >= 256) {
      return value.length * 2
    }
  }

  return value.length
}

export function parseCustomMetadata (customMetadata) {
  if (customMetadata === undefined || customMetadata === null) {
    return { metadata: undefined, size: 0 }
  }

  if (typeof customMetadata !== 'object') {
    throw new TypeError('customMetadata must be an object.')
  }

  const metadata = {}
  let size = 0

  for (const [key, value] of Object.entries(customMetadata)) {
    metadata[key] = String(value)
    size += serializedLength(key) + serializedLength(metadata[key])
  }

  return { metadata, size }
}

// Returns the checksum requested by the options of put, as a Buffer. Only one algorithm can be specified.
export function parseChecksum (options) {
  let checksum = null

  for (const { field, name, bytes } of hashAlgorithms) {
    const value = options[field]

    if (value === undefined) {
      continue
    }

    if (checksum) {
      throw new TypeError('You cannot specify multiple hashing algorithms.')
    }

    let buffer

    if (typeof value === 'string') {
      if (value.length !== bytes * 2) {
        throw new TypeError(`${name} is ${bytes * 2} hex characters, not ${value.length}`)
      }

      if (!/^[0-9a-f]*$/i.test(value)) {
        throw new TypeError(`Provided ${name} wasn't a valid hex string`)
      }

      buffer = Buffer.from(value, 'hex')
    } else if (value instanceof ArrayBuffer) {
      buffer = Buffer.from(value)
    } else if (ArrayBuffer.isView(value)) {
      buffer = Buffer.from(value.buffer, value.byteOffset, value.byteLength)
    } else {
      throw new TypeError(`${name} must be an ArrayBuffer, an ArrayBufferView or a hex string.`)
    }

    if (buffer.length !== bytes) {
      throw new TypeError(`${name} is ${bytes} bytes, not ${buffer.length}`)
    }

    checksum = { field, name, hash: hashAlgorithms.find(algorithm => algorithm.field === field).hash, value: buffer }
  }

  return checksum
}

// Reads a value of put or uploadPart. Streams are read in memory, since S3 needs the length of the body before it
// starts and the checksums are verified before the upload.
export async function readValue (value) {
  if (value === null || value === undefined) {
    return Buffer.alloc(0)
  }

  if (typeof value === 'string') {
    return Buffer.from(value)
  }

  if (value instanceof ArrayBuffer) {
    return Buffer.from(value)
  }

  if (ArrayBuffer.isView(value)) {
    return Buffer.from(value.buffer, value.byteOffset, value.byteLength)
  }

  if (value instanceof Blob) {
    return Buffer.from(await value.arrayBuffer())
  }

  if (value instanceof ReadableStream) {
    return Buffer.from(await new Response(value).arrayBuffer())
  }

  throw new TypeError('The value must be a ReadableStream, an ArrayBuffer, an ArrayBufferView, a string, a Blob or null.')
}

export function validateKey (method, key, r2Error) {
  if (typeof key !== 'string') {
    throw new TypeError('The key must be a string.')
  }

  if (Buffer.byteLength(key) > limits.maxKeyBytes) {
    throw r2Error(method, 'invalidObjectName')
  }
}
