// Errors are sent across Cap'n Web sessions, which keep the own properties of errors. Callers use "code" to recognize
// them and "notStarted" to know that the call never reached the object, so it can safely be retried.

export const kNotOwner = 'PLT_LAVORATORE_DO_NOT_OWNER'
export const kOwnershipLost = 'PLT_LAVORATORE_DO_OWNERSHIP_LOST'
export const kUnavailable = 'PLT_LAVORATORE_DO_UNAVAILABLE'
export const kAborted = 'PLT_LAVORATORE_DO_ABORTED'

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

export function unavailable (message) {
  return createError(kUnavailable, message, false)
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
