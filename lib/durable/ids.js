import { createHash, createHmac, randomBytes, timingSafeEqual } from 'node:crypto'

const idPattern = /^[0-9a-f]{64}$/

function hmac (key, value) {
  return createHmac('sha256', key).update(value).digest()
}

// When no secret is configured, IDs are stable but can be forged by anyone who knows the application ID
export function defaultSecret (application) {
  return `lavoratore:${application}`
}

// IDs are scoped to the hosting application rather than to the class, so they survive class renames and other
// applications can derive them synchronously without knowing the migrations of the host
export function createApplicationKey (secret, application) {
  return hmac(secret, `durable-objects/${application}`)
}

// The stable identifier of a namespace, used in storage paths and object keys. It uses the class name of the
// migration which created the class, so renames do not move the data.
export function namespaceKeyId (application, originalClassName) {
  return createHash('sha256').update(`${application}/${originalClassName}`).digest('hex').slice(0, 16)
}

function sign (key, body) {
  return Buffer.concat([body, hmac(key, body).subarray(0, 16)]).toString('hex')
}

export function idFromName (key, name) {
  const body = hmac(key, `name:${name}`).subarray(0, 16)

  // The top bit distinguishes name derived IDs (cleared) from unique IDs (set)
  body[0] &= 0x7f
  return sign(key, body)
}

export function newUniqueId (key) {
  const body = randomBytes(16)
  body[0] |= 0x80
  return sign(key, body)
}

export function isValidId (key, id) {
  if (typeof id !== 'string' || !idPattern.test(id)) {
    return false
  }

  const raw = Buffer.from(id, 'hex')
  const expected = hmac(key, raw.subarray(0, 16)).subarray(0, 16)
  return timingSafeEqual(raw.subarray(16), expected)
}

export function objectKey (application, keyId, id) {
  return `${application}/${keyId}/${id}`
}
