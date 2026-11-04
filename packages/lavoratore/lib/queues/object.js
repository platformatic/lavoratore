import { ensureLoggableError } from '@platformatic/foundation'
import { randomUUID } from 'node:crypto'
import { idFromName } from '../durable/ids.js'
import { instanceStorage } from '../durable/instance.js'
import { decide, Message, MessageBatch } from './batch.js'
import { kQueueClass, queueObjectName } from './config.js'

// While batches are in flight, the alarm is kept at most this far in the future: if the thread dies, the next alarm
// activates the queue again, which delivers the messages of the lost batches again
const recoveryInterval = 60000

// When the dead letter queue cannot be reached, its messages are dead lettered again after this delay
const deadLetterRetryDelay = 10000

const schema = `
  CREATE TABLE IF NOT EXISTS messages (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    id TEXT NOT NULL UNIQUE,
    body BLOB NOT NULL,
    content_type TEXT NOT NULL,
    timestamp INTEGER NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0,
    visible_at INTEGER NOT NULL,
    delivery TEXT
  );
  CREATE INDEX IF NOT EXISTS messages_visible ON messages (visible_at, seq) WHERE delivery IS NULL;
  CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value)
`

// Creates the internal Durable Object class storing the messages of a queue. One object exists for each queue, hosted
// by the application consuming it, so queues inherit the placement, the replication and the failover of Durable
// Objects. Messages are delivered in batches to the queue handler of the thread owning the object, and every delivery
// is driven by the alarm of the object.
export function createQueueClass ({ queues, invokeHandler, router, getApplicationKey, logger }) {
  const { consumers, retentionPeriod } = queues

  return class LavoratoreQueue {
    #ctx
    #sql
    #name
    #alarm
    #batches

    constructor (ctx) {
      this.#ctx = ctx
      this.#sql = ctx.storage.sql
      this.#batches = new Set()
      this.#sql.exec(schema)
      this.#name = this.#sql.exec("SELECT value FROM meta WHERE key = 'name'").toArray()[0]?.value ?? null

      // The batches in flight in a previous activation are lost: their messages are delivered again, and the delivery
      // counts as an attempt
      this.#sql.exec('UPDATE messages SET delivery = NULL WHERE delivery IS NOT NULL')

      ctx.blockConcurrencyWhile(async () => {
        this.#alarm = await ctx.storage.getAlarm()
      })
    }

    send (queue, messages) {
      this.#setName(queue)

      if (!Array.isArray(messages) || messages.length > 100) {
        throw new TypeError('Invalid batch of messages.')
      }

      const now = Date.now()

      for (const { id, body, contentType, timestamp, delay } of messages) {
        this.#sql.exec(
          'INSERT OR IGNORE INTO messages (id, body, content_type, timestamp, visible_at) VALUES (?, ?, ?, ?, ?)',
          id,
          body,
          contentType,
          timestamp,
          now + delay
        )
      }

      this.#deliver()
    }

    // Called when the application starts, so that messages sent while no consumer was running are delivered
    wake (queue) {
      this.#setName(queue)
      this.#deliver()
    }

    alarm () {
      // The host clears the alarm which fired, unless it is changed
      const fired = this.#alarm
      this.#alarm = null
      this.#deliver(fired)
    }

    #setName (queue) {
      if (this.#name === null) {
        this.#name = queue
        this.#sql.exec("INSERT INTO meta (key, value) VALUES ('name', ?)", queue)
      }
    }

    #deliver (fired = null) {
      if (this.#name === null) {
        return
      }

      const now = Date.now()
      this.#sql.exec('DELETE FROM messages WHERE delivery IS NULL AND timestamp < ?', now - retentionPeriod)

      const consumer = consumers.get(this.#name)

      // Without a consumer, or while its delivery is paused, messages are kept, and delivered once a consumer starts
      if (!consumer || consumer.paused) {
        this.#setAlarm(null, fired)
        return
      }

      // Messages whose delivery failed with the thread running it, after their last attempt
      const exhausted = this.#sql
        .exec('SELECT * FROM messages WHERE delivery IS NULL AND attempts > ?', consumer.maxRetries)
        .toArray()

      if (exhausted.length > 0) {
        this.#deadLetter(consumer, this.#claim(exhausted))
      }

      while (this.#batches.size < consumer.maxConcurrency) {
        const { count, oldest } = this.#ready(now)

        // A batch starts once it is full, or once its oldest message waited max_batch_timeout
        if (count === 0 || (count < consumer.maxBatchSize && oldest + consumer.maxBatchTimeout * 1000 > now)) {
          break
        }

        const rows = this.#sql
          .exec('SELECT * FROM messages WHERE delivery IS NULL AND visible_at <= ? ORDER BY visible_at, seq LIMIT ?', now, consumer.maxBatchSize)
          .toArray()

        this.#start(consumer, this.#claim(rows))
      }

      this.#schedule(consumer, now, fired)
    }

    #ready (now) {
      return this.#sql
        .exec('SELECT count(*) AS count, min(visible_at) AS oldest FROM messages WHERE delivery IS NULL AND visible_at <= ?', now)
        .one()
    }

    // Marks messages as in flight, counting the attempt
    #claim (rows) {
      const token = randomUUID()

      for (const row of rows) {
        this.#sql.exec('UPDATE messages SET delivery = ?, attempts = attempts + 1 WHERE seq = ?', token, row.seq)
        row.attempts++
      }

      return { token, rows }
    }

    #schedule (consumer, now, fired) {
      let next = null

      if (this.#batches.size < consumer.maxConcurrency) {
        const { count, oldest } = this.#ready(now)

        if (count > 0) {
          next = oldest + consumer.maxBatchTimeout * 1000
        }

        const { future } = this.#sql
          .exec('SELECT min(visible_at) AS future FROM messages WHERE delivery IS NULL AND visible_at > ?', now)
          .one()

        if (future !== null) {
          next = next === null ? future : Math.min(next, future)
        }
      }

      if (this.#batches.size > 0) {
        next = Math.min(next ?? Infinity, now + recoveryInterval)
      }

      this.#setAlarm(next, fired)
    }

    #setAlarm (time, fired) {
      // The host deletes the alarm which fired if it is unchanged
      if (time !== null && time === fired) {
        time++
      }

      if (time === this.#alarm) {
        return
      }

      this.#alarm = time

      const update = time === null ? this.#ctx.storage.deleteAlarm() : this.#ctx.storage.setAlarm(time)

      // A failed write resets the object, whose next activation schedules the alarm again
      update.catch(err => logger.debug({ err: ensureLoggableError(err), queue: this.#name }, 'Cannot update the alarm of a queue.'))
    }

    #start (consumer, claimed) {
      this.#batches.add(claimed.token)
      this.#ctx.waitUntil(this.#run(consumer, claimed))
    }

    async #run (consumer, { token, rows }) {
      let outcomes

      try {
        let batch
        let failed = false

        try {
          const messages = rows.map(
            row =>
              new Message({ seq: row.seq, id: row.id, body: row.body, contentType: row.content_type, timestamp: row.timestamp, attempts: row.attempts })
          )

          batch = new MessageBatch(this.#name, messages)

          // The handler runs outside the object, like the handler of a Worker
          await instanceStorage.exit(() => invokeHandler(batch))
        } catch (err) {
          failed = true
          logger.error({ err: ensureLoggableError(err), queue: this.#name }, 'The queue handler failed, the messages of the batch will be retried.')
        }

        outcomes = batch
          ? decide(batch, failed)
          : rows.map(row => ({ message: { seq: row.seq }, decision: { retry: true } }))
      } catch (err) {
        logger.error({ err: ensureLoggableError(err), queue: this.#name }, 'Cannot process a batch of messages.')
        this.#batches.delete(token)
        return
      }

      try {
        const now = Date.now()
        const dead = []

        for (const { message, decision } of outcomes) {
          const row = rows.find(row => row.seq === message.seq)

          if (!decision.retry) {
            this.#sql.exec('DELETE FROM messages WHERE seq = ? AND delivery = ?', row.seq, token)
          } else if (row.attempts > consumer.maxRetries) {
            dead.push(row)
          } else {
            const delay = (decision.delaySeconds ?? consumer.retryDelay) * 1000
            this.#sql.exec('UPDATE messages SET delivery = NULL, visible_at = ? WHERE seq = ? AND delivery = ?', now + delay, row.seq, token)
          }
        }

        this.#batches.delete(token)

        if (dead.length > 0) {
          this.#deadLetter(consumer, { token, rows: dead })
        }

        this.#deliver()

        // With replicated storage, the writes are replicated before the next event
        await this.#ctx.storage.sync()
      } catch (err) {
        // The object was reset or evicted while the handler ran: the messages are delivered again by its next activation
        this.#batches.delete(token)
        logger.debug({ err: ensureLoggableError(err), queue: this.#name }, 'Cannot complete the delivery of a batch of messages.')
      }
    }

    // Messages which exhausted their retries move to the dead letter queue, or are deleted without one
    #deadLetter (consumer, { token, rows }) {
      const { deadLetterQueue, deadLetterQueueApplication } = consumer

      const remove = () => {
        for (const row of rows) {
          this.#sql.exec('DELETE FROM messages WHERE seq = ? AND delivery = ?', row.seq, token)
        }
      }

      if (!deadLetterQueue) {
        logger.warn({ queue: this.#name, messages: rows.map(row => row.id) }, 'Deleting messages which exhausted their retries, since the queue has no dead letter queue.')
        remove()
        return
      }

      const messages = rows.map(row => ({ id: row.id, body: row.body, contentType: row.content_type, timestamp: row.timestamp, delay: 0 }))
      const id = idFromName(getApplicationKey(deadLetterQueueApplication), queueObjectName(deadLetterQueue))

      const sending = router
        .invoke(deadLetterQueueApplication, kQueueClass, id, queueObjectName(deadLetterQueue), 'send', [deadLetterQueue, messages])
        .then(remove, err => {
          logger.error({ err: ensureLoggableError(err), queue: this.#name, deadLetterQueue }, 'Cannot move messages to the dead letter queue, retrying.')

          for (const row of rows) {
            this.#sql.exec(
              'UPDATE messages SET delivery = NULL, visible_at = ? WHERE seq = ? AND delivery = ?',
              Date.now() + deadLetterRetryDelay,
              row.seq,
              token
            )
          }

          this.#deliver()
        })
        .catch(err => {
          logger.debug({ err: ensureLoggableError(err), queue: this.#name }, 'Cannot complete the dead lettering of messages.')
        })

      this.#ctx.waitUntil(sending)
    }
  }
}
