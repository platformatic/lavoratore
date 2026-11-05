# Queues

Lavoratore implements the [Queues](https://developers.cloudflare.com/queues/) API of Cloudflare Workers: producer bindings with `send()` and `sendBatch()`, the `queue` handler of consumers with batching, explicit and implicit acknowledgements, retries, delays and dead letter queues.

Queues are built on [Durable Objects](durable-objects.md), not on an external broker. Each queue is stored by an internal Durable Object which Lavoratore registers in the application consuming the queue: its messages live in the SQLite database of the object, and their delivery is driven by its alarm. So queues inherit the placement, ownership, replication and failover of Durable Objects: they run on a single Watt instance or across several with the `coordinator` placement, are replicated to Postgres or S3 with `storage.replica`, and survive restarts.

## Producing and consuming messages

```js
export default {
  async fetch (request, env) {
    await env.JOBS.send({ url: request.url })
    await env.JOBS.sendBatch([{ body: 'a', contentType: 'text' }, { body: 'b', contentType: 'text', delaySeconds: 60 }])
    return new Response('Queued')
  },

  async queue (batch, env, ctx) {
    for (const message of batch.messages) {
      try {
        await process(message.body)
        message.ack()
      } catch {
        message.retry({ delaySeconds: 30 })
      }
    }
  }
}
```

Declare producers and consumers in the Wrangler configuration file:

```jsonc
{
  "queues": {
    "producers": [{ "binding": "JOBS", "queue": "jobs" }],
    "consumers": [
      {
        "queue": "jobs",
        "max_batch_size": 10,
        "max_batch_timeout": 5,
        "max_retries": 3,
        "retry_delay": 0,
        "max_concurrency": 10,
        "dead_letter_queue": "jobs-dlq"
      }
    ]
  }
}
```

Or in the application configuration file, where the options of the consumers are camel cased and take precedence over those of the Wrangler configuration file:

```json
{
  "lavoratore": {
    "queues": {
      "producers": { "JOBS": "jobs" },
      "consumers": [{ "queue": "jobs", "maxBatchSize": 10, "deadLetterQueue": "jobs-dlq" }]
    }
  }
}
```

Class based Workers implement the `queue(batch)` method of their `WorkerEntrypoint`.

## Producers and consumers in different applications

A queue is stored by the application consuming it. When the producer is another Lavoratore application of the Watt runtime, map the name of the queue to the ID of the consuming application in `lavoratore.queues.applications` of the producer:

```json
{
  "lavoratore": {
    "queues": {
      "producers": { "JOBS": "jobs" },
      "applications": { "jobs": "worker" }
    }
  }
}
```

Queues which are not listed are stored by the application itself, which also holds the queues it produces to without consuming them: their messages are kept until a consumer of the same application starts. The same mapping locates the dead letter queues of the consumers. As for Durable Objects bound across applications, both applications must use the same `durableObjects.secret`, if any.

## Producer API

| API | Notes |
| --- | --- |
| `send(body, { contentType, delaySeconds })` | Stores one message. It resolves once the message is durable: committed, and replicated with `storage.replica`. |
| `sendBatch(messages, { delaySeconds })` | Stores up to 100 messages atomically. Each message is `{ body, contentType, delaySeconds }`. |

- `contentType` is `v8` (the default: any value supported by the structured clone algorithm), `json`, `text` (a string) or `bytes` (an `ArrayBuffer` or a view, received as an `ArrayBuffer`). Bodies are serialized by the producer, so a value which cannot be serialized fails `send()`.
- `delaySeconds` delays the first delivery. The delay of a message takes precedence over the one of `sendBatch()`, which takes precedence over `delivery_delay` of the producer binding (`deliveryDelay` in the application configuration file).

## Consumer API

The `queue(batch, env, ctx)` handler receives a `MessageBatch`:

| API | Notes |
| --- | --- |
| `batch.queue` | The name of the queue. |
| `batch.messages` | The messages, each with `id` (32 hexadecimal characters), `timestamp` (a `Date`, when the message was sent), `body` and `attempts` (1 on the first delivery). |
| `message.ack()`, `message.retry({ delaySeconds })` | Acknowledges or retries a single message. The first call on a message wins. |
| `batch.ackAll()`, `batch.retryAll({ delaySeconds })` | Acknowledges or retries the messages without an explicit decision. The first call wins. |

When the handler returns, the messages without a decision are acknowledged. When it throws, they are retried, while the messages acknowledged explicitly are not. Retried messages are delivered again after `delaySeconds`, or after `retry_delay` of the consumer.

### Batching and concurrency

- A batch is delivered once `max_batch_size` messages are ready, or once the oldest ready message has waited `max_batch_timeout` seconds.
- Up to `max_concurrency` batches of the queue are delivered at the same time. When it is not set, as on Cloudflare the concurrency grows with the backlog, up to 250 batches.
- The handler runs on the thread owning the object of the queue, outside the object, like the handler of a Worker invoked by Cloudflare. Different queues are spread across the threads and the Watt instances of the application.

### Retries and dead letter queues

A message is delivered at most `max_retries + 1` times. After its last attempt fails, it moves to `dead_letter_queue`, keeping its ID, timestamp and body, with `attempts` starting again from 1. Without a dead letter queue, the message is deleted and a warning is logged.

### Pausing delivery

Set `paused: true` on a consumer in the application configuration file to stop delivering its messages, while producers keep sending them. Delivery resumes when the application starts without it. A queue without any consumer keeps its messages too.

## Delivery guarantees

Delivery is at least once:

- A message is deleted only after the handler acknowledged it, or it moved to the dead letter queue.
- When the thread running the handler dies, or the object of the queue is reset or moves to another thread or Watt instance, the batches in flight are delivered again by the next activation of the object. The interrupted delivery counts as an attempt. When an application consuming queues starts, it activates them, so their messages are delivered right away.
- Messages are not ordered: retried and delayed messages are delivered after newer ones.

## Limits

The limits of Cloudflare Queues are enforced, so an application which works in Lavoratore works on Cloudflare too:

| Limit | Value | Error |
| --- | --- | --- |
| Message size, serialized | 128 KiB | `RangeError` |
| Messages per `sendBatch()` | 100 | `RangeError` |
| Size of a `sendBatch()` | 256 KiB | `RangeError` |
| `delaySeconds`, `delivery_delay` and `retry_delay` | 12 hours (43,200 seconds) | `RangeError`, or a startup error for the configuration |
| `max_batch_size` | 100 | startup error |
| `max_batch_timeout` | 60 seconds | startup error |
| `max_retries` | 100 | startup error |
| `max_concurrency` | 250 | startup error |
| Message retention | 4 days by default, between 60 seconds and 14 days | messages are deleted |

The retention of the queues stored by an application is set by `lavoratore.queues.messageRetentionPeriod`, in seconds. The queue objects are Durable Objects, subject to their [limits](durable-objects.md#limits) too, such as the 10 GiB of storage.

## Limitations

- Pull consumers (`"type": "http_pull"`) are not supported, and are ignored with a warning.
- A queue has one consumer: the application storing it. Two applications cannot consume the same queue.
- The wall time of the handler is not limited, as it is on Cloudflare (15 minutes).
- The throughput of a queue is bounded by its object, which runs on a single thread.
- Queues cannot be created, listed, purged or paused with an API or the Wrangler CLI: they exist when they are configured.
