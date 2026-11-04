// The internal Durable Object class storing the messages of each queue
export const kQueueClass = 'lavoratore:queue'

// The limits of Cloudflare Queues, see https://developers.cloudflare.com/queues/platform/limits/
export const queueLimits = {
  maxMessageBytes: 128 * 1024,
  maxBatchMessages: 100,
  maxBatchBytes: 256 * 1024,
  maxDelaySeconds: 43200,
  maxBatchSize: 100,
  maxBatchTimeout: 60,
  maxRetries: 100,
  maxConcurrency: 250,
  minRetentionPeriod: 60,
  maxRetentionPeriod: 14 * 86400
}

export const consumerDefaults = {
  maxBatchSize: 10,
  maxBatchTimeout: 5,
  maxRetries: 3,
  retryDelay: 0,
  maxConcurrency: queueLimits.maxConcurrency,
  deadLetterQueue: null
}

export const defaultRetentionPeriod = 4 * 86400

export function queueObjectName (queue) {
  return `queue:${queue}`
}

function checkRange (queue, option, value, min, max) {
  if (value === undefined || value === null) {
    return undefined
  }

  if (typeof value !== 'number' || !Number.isFinite(value) || value < min || value > max) {
    throw new Error(`The "${option}" option of the consumer of the queue "${queue}" must be a number between ${min} and ${max}.`)
  }

  return value
}

function resolveConsumer (consumer) {
  const { queue } = consumer

  if (typeof queue !== 'string' || queue.length === 0) {
    throw new Error('Every queue consumer must have the "queue" option.')
  }

  const settings = {
    maxBatchSize: checkRange(queue, 'max_batch_size', consumer.maxBatchSize, 1, queueLimits.maxBatchSize),
    maxBatchTimeout: checkRange(queue, 'max_batch_timeout', consumer.maxBatchTimeout, 0, queueLimits.maxBatchTimeout),
    maxRetries: checkRange(queue, 'max_retries', consumer.maxRetries, 0, queueLimits.maxRetries),
    retryDelay: checkRange(queue, 'retry_delay', consumer.retryDelay, 0, queueLimits.maxDelaySeconds),
    maxConcurrency: checkRange(queue, 'max_concurrency', consumer.maxConcurrency, 1, queueLimits.maxConcurrency),
    deadLetterQueue: consumer.deadLetterQueue
  }

  for (const [key, value] of Object.entries(settings)) {
    settings[key] = value ?? consumerDefaults[key]
  }

  if (settings.deadLetterQueue === queue) {
    throw new Error(`The queue "${queue}" cannot be its own dead letter queue.`)
  }

  return { queue, ...settings, paused: consumer.paused === true }
}

// Merges the "queues" property of the Wrangler configuration file with the "lavoratore.queues" option, which takes
// precedence. Each queue is stored by an internal Durable Object hosted by the application consuming it, set in
// "applications", or by this application.
export function resolveQueuesConfig ({ application, wrangler, options = {}, logger }) {
  const applications = { ...options.applications }
  const resolveApplication = queue => applications[queue] ?? application

  const producers = {}

  for (const { binding, queue, delivery_delay: deliveryDelay } of wrangler.queues?.producers ?? []) {
    producers[binding] = { queue, deliveryDelay }
  }

  for (const [binding, producer] of Object.entries(options.producers ?? {})) {
    producers[binding] = typeof producer === 'string' ? { queue: producer } : { ...producer }
  }

  for (const [binding, producer] of Object.entries(producers)) {
    if (typeof producer.queue !== 'string' || producer.queue.length === 0) {
      throw new Error(`The queue producer binding "${binding}" must have the "queue" option.`)
    }

    const deliveryDelay = producer.deliveryDelay ?? 0

    if (typeof deliveryDelay !== 'number' || deliveryDelay < 0 || deliveryDelay > queueLimits.maxDelaySeconds) {
      throw new Error(`The "delivery_delay" option of the queue producer binding "${binding}" must be a number between 0 and ${queueLimits.maxDelaySeconds}.`)
    }

    producers[binding] = { queue: producer.queue, application: resolveApplication(producer.queue), deliveryDelay }
  }

  const consumers = new Map()

  for (const consumer of wrangler.queues?.consumers ?? []) {
    if (consumer.type === 'http_pull') {
      logger?.warn(`The pull consumer of the queue "${consumer.queue}" is not supported and will be ignored.`)
      continue
    }

    consumers.set(consumer.queue, {
      queue: consumer.queue,
      maxBatchSize: consumer.max_batch_size,
      maxBatchTimeout: consumer.max_batch_timeout,
      maxRetries: consumer.max_retries,
      retryDelay: consumer.retry_delay,
      maxConcurrency: consumer.max_concurrency,
      deadLetterQueue: consumer.dead_letter_queue
    })
  }

  // The options of the application take precedence over those of the Wrangler configuration file
  for (const consumer of options.consumers ?? []) {
    consumers.set(consumer.queue, { ...consumers.get(consumer.queue), ...consumer })
  }

  for (const [queue, consumer] of consumers) {
    const resolved = resolveConsumer(consumer)

    // On Cloudflare a queue has one consumer, which hosts the queue here
    if (resolveApplication(queue) !== application) {
      throw new Error(`The application consumes the queue "${queue}", which "lavoratore.queues.applications" assigns to the application "${resolveApplication(queue)}".`)
    }

    if (resolved.deadLetterQueue) {
      resolved.deadLetterQueueApplication = resolveApplication(resolved.deadLetterQueue)
    }

    consumers.set(queue, resolved)
  }

  const retentionPeriod = options.messageRetentionPeriod ?? defaultRetentionPeriod

  if (retentionPeriod < queueLimits.minRetentionPeriod || retentionPeriod > queueLimits.maxRetentionPeriod) {
    throw new Error(`The "lavoratore.queues.messageRetentionPeriod" option must be between ${queueLimits.minRetentionPeriod} and ${queueLimits.maxRetentionPeriod} seconds.`)
  }

  // The application hosts the queues it consumes, the queues its producers send to when no other application is set,
  // and the dead letter queues of its consumers
  const hosted = new Set(consumers.keys())

  for (const { queue, application: target } of Object.values(producers)) {
    if (target === application) {
      hosted.add(queue)
    }
  }

  for (const { deadLetterQueue, deadLetterQueueApplication } of consumers.values()) {
    if (deadLetterQueue && deadLetterQueueApplication === application) {
      hosted.add(deadLetterQueue)
    }
  }

  return { application, producers, consumers, hosted, retentionPeriod: retentionPeriod * 1000 }
}

export function hasQueues (wrangler, options) {
  return Boolean(wrangler.queues?.producers?.length || wrangler.queues?.consumers?.length || options?.producers || options?.consumers?.length)
}
