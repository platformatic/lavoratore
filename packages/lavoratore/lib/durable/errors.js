// Errors are sent across Cap'n Web sessions, which keep the own properties of errors. Callers use "code" to recognize
// them and "notStarted" to know that the call never reached the object, so it can safely be retried.

export const kNotOwner = 'PLT_LAVORATORE_DO_NOT_OWNER'
export const kOwnershipLost = 'PLT_LAVORATORE_DO_OWNERSHIP_LOST'
export const kUnavailable = 'PLT_LAVORATORE_DO_UNAVAILABLE'
export const kAborted = 'PLT_LAVORATORE_DO_ABORTED'
export const kMisrouted = 'PLT_LAVORATORE_DO_MISROUTED'
export const kOverloaded = 'PLT_LAVORATORE_DO_OVERLOADED'
export const kClassDeleted = 'PLT_LAVORATORE_DO_CLASS_DELETED'
// The same code as the replication application, which raises it
export const kReservationExpired = 'PLT_LAVORATORE_RESTORE_RESERVATION_EXPIRED'

function createError (code, message, notStarted) {
  const error = new Error(message)
  error.code = code
  error.notStarted = notStarted
  return error
}

export function notOwner (objectKey) {
  return createError(kNotOwner, `This thread is not the owner of the Durable Object "${objectKey}".`, true)
}

export function ownershipLost (objectKey) {
  return createError(kOwnershipLost, `The lease of the Durable Object "${objectKey}" was lost.`, false)
}

export function unavailable (message, notStarted = false) {
  return createError(kUnavailable, message, notStarted)
}

// The class was deleted, possibly by a deployment newer than the one receiving the call. Not retried: it will not come back.
export function classDeleted (application, className) {
  return createError(kClassDeleted, `The Durable Object class "${className}" of the application "${application}" was deleted.`, false)
}

// The call reached a member which does not own the object, i.e. because the caller used a stale placement
export function misrouted (objectKey, owner) {
  const error = createError(kMisrouted, `This member is not the owner of the Durable Object "${objectKey}".`, true)
  error.owner = owner ?? null
  return error
}

// As on Cloudflare, overloaded errors are never retried, since retrying adds load to the object
export function overloaded (reason) {
  const error = createError(kOverloaded, `Durable Object is overloaded. ${reason}`, false)
  error.overloaded = true
  return error
}

export function aborted (reason) {
  if (reason instanceof Error) {
    return reason
  }

  return createError(kAborted, reason === undefined ? 'The Durable Object was aborted.' : String(reason), false)
}

export function isRetryable (error) {
  return error?.notStarted === true
}
