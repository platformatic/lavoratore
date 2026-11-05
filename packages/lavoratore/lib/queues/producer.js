import { randomBytes } from 'node:crypto'
import { serialize } from 'node:v8'
import { idFromName } from '../durable/ids.js'
import { kQueueClass, queueLimits, queueObjectName } from './config.js'

const contentTypes = new Set(['text', 'bytes', 'json', 'v8'])

export function newMessageId () {
  return randomBytes(16).toString('hex')
}

function encodeBody (body, contentType) {
  switch (contentType) {
    case 'text':
      if (typeof body !== 'string') {
        throw new TypeError('Content type "text" requires a value of type string.')
      }

      return new Uint8Array(Buffer.from(body, 'utf8'))
    case 'bytes':
      if (body instanceof ArrayBuffer) {
        return new Uint8Array(body.slice(0))
      }

      if (ArrayBuffer.isView(body)) {
        return new Uint8Array(body.buffer.slice(body.byteOffset, body.byteOffset + body.byteLength))
      }

      throw new TypeError('Content type "bytes" requires a value of type ArrayBuffer or ArrayBufferView.')
    case 'json': {
      const json = JSON.stringify(body)

      if (json === undefined) {
        throw new TypeError('Content type "json" requires a value which can be serialized as JSON.')
      }

      return new Uint8Array(Buffer.from(json, 'utf8'))
    }
    default:
      try {
        return new Uint8Array(serialize(body))
      } catch (err) {
        throw new TypeError(`The message body cannot be serialized: ${err.message}`)
      }
  }
}

function resolveDelay (delaySeconds, fallback) {
  const delay = delaySeconds ?? fallback

  if (typeof delay !== 'number' || !Number.isFinite(delay) || delay < 0 || delay > queueLimits.maxDelaySeconds) {
    throw new RangeError(`The delaySeconds option must be a number between 0 and ${queueLimits.maxDelaySeconds}.`)
  }

  return Math.round(delay * 1000)
}

function createMessage (body, options, fallbackDelay) {
  const contentType = options?.contentType ?? 'v8'

  if (!contentTypes.has(contentType)) {
    throw new TypeError(`Unknown content type "${contentType}", expected one of "text", "bytes", "json" or "v8".`)
  }

  const encoded = encodeBody(body, contentType)

  if (encoded.byteLength > queueLimits.maxMessageBytes) {
    throw new RangeError(`The message is larger than the limit of ${queueLimits.maxMessageBytes} bytes.`)
  }

  return { id: newMessageId(), body: encoded, contentType, timestamp: Date.now(), delay: resolveDelay(options?.delaySeconds, fallbackDelay) }
}

// The env binding of a queue producer. Messages are stored by the Durable Object of the queue, hosted by the
// application consuming the queue.
export class WorkerQueue {
  #router
  #application
  #queue
  #id
  #deliveryDelay

  constructor ({ router, application, queue, key, deliveryDelay = 0 }) {
    this.#router = router
    this.#application = application
    this.#queue = queue
    this.#id = idFromName(key, queueObjectName(queue))
    this.#deliveryDelay = deliveryDelay
  }

  async send (body, options) {
    const message = createMessage(body, options, this.#deliveryDelay)
    await this.#send([message])
  }

  async sendBatch (messages, options) {
    if (!messages || typeof messages[Symbol.iterator] !== 'function') {
      throw new TypeError('sendBatch() requires an iterable of messages.')
    }

    const fallbackDelay = options?.delaySeconds ?? this.#deliveryDelay
    resolveDelay(fallbackDelay, 0)

    const batch = Array.from(messages, message => createMessage(message?.body, message, fallbackDelay))

    if (batch.length === 0) {
      return
    }

    if (batch.length > queueLimits.maxBatchMessages) {
      throw new RangeError(`A batch can contain at most ${queueLimits.maxBatchMessages} messages.`)
    }

    const size = batch.reduce((total, message) => total + message.body.byteLength, 0)

    if (size > queueLimits.maxBatchBytes) {
      throw new RangeError(`The total size of the messages of a batch is larger than the limit of ${queueLimits.maxBatchBytes} bytes.`)
    }

    await this.#send(batch)
  }

  #send (messages) {
    return this.#router.invoke(this.#application, kQueueClass, this.#id, queueObjectName(this.#queue), 'send', [this.#queue, messages])
  }
}
