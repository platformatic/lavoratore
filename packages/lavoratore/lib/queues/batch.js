import { deserialize } from 'node:v8'

export const kDecision = Symbol('plt.lavoratore.queues.decision')

// SQL returns blobs as ArrayBuffers
function decodeBody (body, contentType) {
  const buffer = Buffer.from(body)

  switch (contentType) {
    case 'text':
      return buffer.toString('utf8')
    case 'bytes':
      return body.slice(0)
    case 'json':
      return JSON.parse(buffer.toString('utf8'))
    default:
      return deserialize(buffer)
  }
}

function retryDecision (options) {
  const delaySeconds = options?.delaySeconds

  if (delaySeconds !== undefined && (typeof delaySeconds !== 'number' || delaySeconds < 0 || delaySeconds > 43200)) {
    throw new RangeError('The delaySeconds option must be a number between 0 and 43200.')
  }

  return { retry: true, delaySeconds }
}

// A message delivered to the queue handler. As on Cloudflare, the first call to ack() or retry() wins.
export class Message {
  #seq

  constructor ({ seq, id, body, contentType, timestamp, attempts }) {
    this.#seq = seq
    this.id = id
    this.timestamp = new Date(timestamp)
    this.body = decodeBody(body, contentType)
    this.attempts = attempts
    this[kDecision] = null
  }

  get seq () {
    return this.#seq
  }

  ack () {
    this[kDecision] ??= { retry: false }
  }

  retry (options) {
    this[kDecision] ??= retryDecision(options)
  }
}

// The batch received by the queue handler. Decisions on single messages take precedence over ackAll() and retryAll().
export class MessageBatch {
  constructor (queue, messages) {
    this.queue = queue
    this.messages = messages
    this[kDecision] = null
  }

  ackAll () {
    this[kDecision] ??= { retry: false }
  }

  retryAll (options) {
    this[kDecision] ??= retryDecision(options)
  }
}

// The outcome of each message once the handler has settled: explicit decisions, then the decision on the batch, then
// an implicit ack when the handler succeeded or an implicit retry when it threw
export function decide (batch, failed) {
  const implicit = { retry: failed }
  return batch.messages.map(message => ({ message, decision: message[kDecision] ?? batch[kDecision] ?? implicit }))
}
