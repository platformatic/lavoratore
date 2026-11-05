// The errors of the R2 API, with the messages and the v4 codes of Cloudflare. As in workerd, they are thrown as plain
// Errors whose message is "<method>: <message> (<code>)".
export const r2Errors = {
  internal: [10001, 'We encountered an internal error. Please try again.'],
  noSuchKey: [10007, 'The specified key does not exist.'],
  entityTooLarge: [100100, 'Your proposed upload exceeds the maximum allowed object size.'],
  entityTooSmall: [10011, 'Your proposed upload is smaller than the minimum allowed object size.'],
  metadataTooLarge: [10012, 'Your metadata headers exceed the maximum allowed metadata size.'],
  invalidObjectName: [10020, 'The specified object name is not valid.'],
  invalidMaxKeys: [10022, 'MaxKeys params must be positive integer <= 1000.'],
  noSuchUpload: [10024, 'The specified multipart upload does not exist.'],
  invalidPart: [10025, 'One or more of the specified parts could not be found.'],
  preconditionFailed: [10031, 'At least one of the pre-conditions you specified did not hold.'],
  badDigest: [10037, 'The checksum you specified did not match what we received.'],
  invalidRange: [10039, 'The requested range is not satisfiable'],
  badUpload: [10048, 'There was a problem with the multipart upload.']
}

// The errors of S3 which have an equivalent in R2
const s3Errors = {
  NoSuchKey: 'noSuchKey',
  NotFound: 'noSuchKey',
  EntityTooLarge: 'entityTooLarge',
  EntityTooSmall: 'entityTooSmall',
  MetadataTooLarge: 'metadataTooLarge',
  KeyTooLongError: 'invalidObjectName',
  NoSuchUpload: 'noSuchUpload',
  InvalidPart: 'invalidPart',
  PreconditionFailed: 'preconditionFailed',
  BadDigest: 'badDigest',
  InvalidDigest: 'badDigest',
  InvalidRange: 'invalidRange'
}

export function r2Error (method, type, { message, cause } = {}) {
  const [code, defaultMessage] = r2Errors[type]
  return new Error(`${method}: ${message ?? defaultMessage} (${code})`, cause ? { cause } : undefined)
}

export function s3ErrorType (err) {
  return s3Errors[err?.name] ?? s3Errors[err?.Code] ?? (statusOf(err) === 404 ? 'noSuchKey' : statusOf(err) === 412 ? 'preconditionFailed' : null)
}

export function statusOf (err) {
  return err?.$metadata?.httpStatusCode
}

// Converts an error of the AWS SDK to an R2 error. Errors without an equivalent become internal errors, with the
// original error as their cause.
export function toR2Error (method, err) {
  return r2Error(method, s3ErrorType(err) ?? 'internal', { cause: err })
}
