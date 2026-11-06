# Durable Objects

Lavoratore implements the [Durable Objects](https://developers.cloudflare.com/durable-objects/) API of Cloudflare Workers: namespaces, IDs and stubs, `fetch` and RPC calls, the SQLite storage API, alarms, `blockConcurrencyWhile`, migrations and WebSockets.

Each object is a single instance running on one worker thread of the application, with private, transactional storage in its own SQLite database. All calls for the same ID reach the same instance, from every thread and every application of the Watt runtime.

By default, objects are placed on the threads of the current process. To run them across several Watt instances, for example the pods of a Kubernetes StatefulSet, use the `coordinator` placement described in [running on multiple instances](#running-on-multiple-instances).

## Defining a class

```js
import { DurableObject } from 'cloudflare:workers'

export class Room extends DurableObject {
  constructor (ctx, env) {
    super(ctx, env)

    ctx.blockConcurrencyWhile(async () => {
      ctx.storage.sql.exec('CREATE TABLE IF NOT EXISTS messages (id INTEGER PRIMARY KEY, text TEXT)')
    })
  }

  post (text) {
    this.ctx.storage.sql.exec('INSERT INTO messages (text) VALUES (?)', text)
  }

  list () {
    return this.ctx.storage.sql.exec('SELECT text FROM messages ORDER BY id').toArray()
  }
}

export default {
  async fetch (request, env) {
    const room = env.ROOMS.getByName('lobby')
    await room.post('hello')
    return Response.json(await room.list())
  }
}
```

Classes must be exported by the Worker entrypoint and created by a migration, or declared in the [`exports`](#exports) of the Wrangler configuration file. Bind them in the Wrangler configuration file:

```jsonc
{
  "durable_objects": {
    "bindings": [{ "name": "ROOMS", "class_name": "Room" }]
  },
  "migrations": [{ "tag": "v1", "new_sqlite_classes": ["Room"] }]
}
```

Or in the application configuration file:

```json
{
  "lavoratore": {
    "durableObjects": {
      "bindings": { "ROOMS": "Room" },
      "migrations": [{ "tag": "v1", "new_sqlite_classes": ["Room"] }]
    }
  }
}
```

See the [configuration](configuration.md) page for all the options.

## Placement

The worker hosting each object is chosen by rendezvous hashing of the object ID over the workers of the application, using the affinity routing of Watt messaging. Every thread computes the same owner without coordination, and only the objects of a worker which is added or removed move.

Before activating an object, its thread acquires a lease in a registry database (`registry.db` in the storage folder), shared by all the threads of the process:

- The lease is renewed while the object is active and released when it is evicted.
- Every lease has a fencing token, stored in the object database. Every write transaction checks it, so a thread which lost the lease can never commit, even if it was paused.
- When the workers change, objects whose owner changed are drained: new calls are rejected and retried by the callers on the new owner, which acquires the lease once the previous owner releases it.
- If a worker crashes, its leases expire after `placement.leaseTtl` and its objects are activated on the new owner.

Calls are sent over one [Cap'n Web](https://github.com/cloudflare/capnweb) session per pair of threads, so arguments and results are serialized in the same way as service binding RPC, including `RpcTarget` stubs and callbacks. Calls to an object owned by the calling thread use an in-memory channel.

## Running on multiple instances

With the `coordinator` placement, the Watt instances running the application (the *members*) share a Valkey server, and each object is owned by one of them:

```json
{
  "lavoratore": {
    "durableObjects": {
      "storage": { "path": "/data/durable-objects" },
      "placement": {
        "type": "coordinator",
        "redis": "{PLT_VALKEY_URL}",
        "memberId": "{PLT_POD_NAME}",
        "address": "ws://{PLT_POD_NAME}.objects:3043"
      },
      "secret": "{PLT_DO_SECRET}"
    }
  }
}
```

- The first call to an object assigns it to a member, chosen with `placement.strategy`. The assignment is stored in Valkey by [`@platformatic/coordinator`](https://github.com/platformatic/coordinator), and claimed atomically, so racing first calls from different members agree on the same owner.
- Calls are always delivered to a thread of the hosting application on the calling member. When another member owns the object, that thread forwards the call over a [Cap'n Web](https://github.com/cloudflare/capnweb) session on WebSocket, authenticated with a token derived from `durableObjects.secret`. The owner member then routes it to its owner thread as described above.
- Leases and fencing tokens are stored in Valkey. An owner which cannot renew its leases stops writing, and evicts its objects, before the leases expire. Once the lease might have expired, for example because the event loop was blocked, writes are neither started nor committed and results are not returned: the instance is reset, the call fails with `PLT_LAVORATORE_DO_OWNERSHIP_LOST`, and the next call activates the object again.
- Without a replica, the object databases stay on the volume of their member. When a member dies, its objects are unavailable until it comes back with the same `memberId` and volume. Set `placement.orphanPolicy` to `reassign` to move them to another member instead, with empty storage: only use it for objects whose data can be lost. With a [replica](#replication), the objects of a dead member move to another member, which restores them.
- Alarms are indexed in Valkey and delivered by every member, to the member owning each object.

Every worker of the application listens on `placement.listen` with `SO_REUSEPORT`, which requires Linux. The listener must not be exposed outside the cluster. Set `durableObjects.secret`, since the default one is derived from the application ID.

### lavoratore-caposquadra

Each member keeps a record in Valkey, with its address and its load, which expires unless it is refreshed. Add `@platformatic/lavoratore-caposquadra` to the Watt instance to refresh the records and deliver the alarms of all its Lavoratore applications from one thread. It needs the `management` grant, since it reads the workers and the metrics of the Watt instance:

```json
{
  "applications": [
    { "id": "objects", "path": "./objects", "workers": 4 },
    { "id": "lavoratore-caposquadra", "path": "./caposquadra", "management": true }
  ]
}
```

with `caposquadra/watt.json` set to:

```json
{ "$schema": "https://schemas.platformatic.dev/@platformatic/lavoratore-caposquadra/0.3.0.json" }
```

- Lavoratore applications use it when the Watt instance has an application with the ID `lavoratore-caposquadra`, or the one set in `placement.caposquadra`. They declare it as a dependency, so it starts before them and stops after them.
- Their workers join it when they start, with their `placement` options. It refreshes the record of each application every `placement.ttl / 3` seconds while at least one of its workers is running.
- The load of the record is the number of active objects of all the workers of the application, read from the `lavoratore_do_active_instances` metric, so `least-loaded` places new objects on the member with the fewest. The metrics of the Watt instance must be enabled, which is the default.
- It claims the due alarms of each application, and sends each one to the worker owning the object.
- If it restarts, it asks the running Lavoratore applications for their options, so their records are kept.

Without it, every thread of the application refreshes the record, with an estimate of the load of the member (its own active objects times the number of workers), and the worker with the lowest index delivers the alarms. A warning is logged at startup.

## Storage

Each object has its own SQLite database in `<storage.path>/<application>/<namespace>/`, opened with `node:sqlite` in WAL mode with `synchronous=FULL`.

- `ctx.storage.sql.exec()` returns a cursor with `toArray()`, `one()`, `raw()`, `columnNames`, `rowsRead` and `rowsWritten`. Scripts with multiple statements are supported, and bindings apply to the last statement. Transaction statements and the `_cf_` and `_plt_` tables are rejected.
- `ctx.storage.kv` is the synchronous key-value API, and `ctx.storage.get()`, `put()`, `delete()`, `deleteAll()` and `list()` are the asynchronous one. Both use the same data, and values are serialized with the structured clone algorithm.
- `transactionSync()` and `transaction()` roll back when their callback throws, or when `txn.rollback()` is called.
- Writes made without an intervening `await` are committed together, in a single transaction.

The storage folder must be on a persistent volume in production, unless the objects are replicated.

## Limits

Objects have the limits of SQLite-backed Durable Objects on Cloudflare, so an application which works in Lavoratore works on Cloudflare too, and the other way around. Most of them are SQLite's own, and fail with SQLite's errors:

| Limit | Default | Error |
| --- | --- | --- |
| `maxStorageBytes` | 10 GiB | `database or disk is full`. Reads and deletes keep working. |
| `maxValueBytes`, a key plus its value in the key-value API | 2 MiB | `RangeError` |
| `maxRowBytes`, a row, string or BLOB in SQL | 2 MiB | `string or blob too big` |
| `maxStatementLength` | 100 KiB | `string or blob too big` |
| `maxBoundParameters` | 100 | `too many SQL variables` |
| `maxColumns` | 100 | `too many columns on <table>` |
| `maxFunctionArguments` | 32 | `too many arguments on function <name>` |
| `maxLikePatternLength` | 50 bytes | `LIKE or GLOB pattern too complex` |
| `maxQueuedEvents`, events waiting at the input gate | 1,000 | `Durable Object is overloaded. Too many requests queued.` |
| `maxQueueTime`, the wait of the oldest event at the input gate | 30 s | `Durable Object is overloaded. Requests queued for too long.` |

- When a write fills the database, SQLite discards the writes committed together with it, so the instance is reset.
- Overload errors have `overloaded: true` and the code `PLT_LAVORATORE_DO_OVERLOADED`, and are never retried, since retrying adds load to the object. Cloudflare does not publish its queue limits, so these two are Lavoratore's. Rejected events are counted by the `lavoratore_do_overloaded_total` metric.
- Set `durableObjects.limits` to `false` to disable all of them, or set one to `null` to disable it, for example to store more than 10 GiB:

```json
{
  "lavoratore": {
    "durableObjects": {
      "limits": { "maxStorageBytes": null, "maxQueuedEvents": 5000 }
    }
  }
}
```

CPU time per event, 30 seconds on Cloudflare, is not limited: a worker thread cannot stop an event without stopping every other object it runs.

## Replication

With `storage.replica`, every object is replicated to Postgres or S3 with [sqlite-js-stream](https://github.com/platformatic/sqlite-js-stream), and the storage folder only caches the databases, so it can be an `emptyDir`:

```json
{
  "lavoratore": {
    "durableObjects": {
      "storage": { "path": "/tmp/durable-objects", "replica": "{DATABASE_URL}" }
    }
  }
}
```

The replica is either:

- A Postgres URL, `postgres://user:password@host/database`. Tables are created on first use, in the schema and with the table prefix set by the `schema` and `tablePrefix` query parameters (`public` and `plt_ltx` by default). Besides the tables of sqlite-js-stream, `<tablePrefix>_deletions` records the namespaces deleted by migrations.
- An S3 URL, `s3://bucket/prefix`. Each object is stored under `<prefix>/<application>/<namespace>/<id>/`, and the namespaces deleted by migrations are recorded under `<prefix>/.lavoratore/deletions/`. Credentials come from the standard AWS environment variables (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, …), configuration files and roles: URLs with credentials are rejected. For other S3-compatible stores, set the `endpoint` query parameter; requests then use path-style addressing, unless `forcePathStyle=false`, and the region defaults to `AWS_REGION` or `us-east-1`. For example, `s3://durable-objects/production?endpoint=https://s3.example.com&region=eu-1`. The store must honor `If-None-Match` and `If-Match` on `PutObject` and `CompleteMultipartUpload`, as AWS S3 does.

Replication runs in its own application, `@platformatic/lavoratore-replication`, which serves all the Lavoratore applications of the Watt instance from one thread. Add it to the runtime, with the ID `lavoratore-replication`, or the one set in `storage.replication`:

```json
{
  "applications": [
    { "id": "objects", "path": "./objects" },
    { "id": "lavoratore-replication", "path": "./replication" }
  ]
}
```

where `replication/watt.json` is:

```json
{
  "$schema": "https://schemas.platformatic.dev/@platformatic/lavoratore-replication/0.3.0.json",
  "replication": { "snapshotTxids": 1000, "snapshotInterval": 86400000, "retention": true }
}
```

All the `replication` options are optional.

- The changes of each turn are uploaded before the output gate opens: results, `fetch()` requests, calls to other objects and service bindings, and `ctx.storage.sync()` wait for them, so every acknowledged write is in the replica. Turns committed while an upload is in progress are uploaded together by the next one.
- When an object is activated, the database is restored from the replica unless the local copy is current.
- The lease token of the owner is the generation of the replica. A new owner registers it before restoring the object, and the uploads of a former owner fail afterwards: the former owner is reset, and nothing it did after losing the lease is acknowledged. Postgres rejects them; S3 hides them from restores and the former owner learns it right after uploading.
- The WAL is checkpointed once it is larger than 4 MiB, after a replication covering all of it. The next uploads continue from the new WAL, so they only hold the changes.
- `placement.orphanPolicy` defaults to `restore`: the objects of a dead member move to another member, which restores them.
- A snapshot of a database is taken every `replication.snapshotTxids` transactions (`1000` by default) or `replication.snapshotInterval` milliseconds (24 hours) in the configuration of the replication application.
- With retention, the replica only keeps the files needed to restore the latest snapshot. Set `replication.retention` in the configuration of the replication application; it defaults to `true` with Postgres and `false` with S3:
  - Postgres checks the lease token in the transaction which deletes files, so a former owner never deletes anything.
  - S3 deletions are best effort: a former owner that pauses between its check of the generation and its `DeleteObjects` request, for longer than the lease, can delete files after the new owner took over, and a later restore could miss them. Without retention this cannot happen, but the replica grows with every change: snapshots are still taken, and restores read the latest one and the files after it, so only storage grows. Enable it if the storage costs matter more than that window.
- When an object is evicted, its last changes are uploaded before its lease is released. If it changed since its last snapshot, a snapshot follows in the background, so idle objects need no further work. The snapshot is rejected if another owner took over meanwhile. During shutdown, the replication application stops after these snapshots are done.

## Execution model

- **Input gates**: no other call is delivered to the object while a storage operation, a `blockConcurrencyWhile()` callback or a `transaction()` is in progress. Calls can still interleave at other `await` points, such as `fetch()`.
- **Output gates**: results, `fetch()` requests, calls to other objects (RPC and `stub.fetch()`), calls through service bindings and WebSocket messages sent by the object are released only after the preceding writes are committed, and replicated when the objects are replicated. Calls made on stubs that a call returned, after awaiting it, are not held.
- An object is evicted after `idleTimeout` milliseconds with no calls in flight, no pending `ctx.waitUntil()` promises, no running alarm and no open WebSocket accepted with `ws.accept()`.
- When `blockConcurrencyWhile()` throws, a write fails or `ctx.abort()` is called, the instance is reset: pending writes are discarded and the next call activates a new instance.
- When the application stops, calls in flight are allowed to complete for up to `placement.leaseTtl` milliseconds.

## WebSockets

The `fetch` handler of an object can accept a WebSocket, as a [Worker](overview.md#websockets) does, and the Worker returns the response of the stub:

```js
import { DurableObject } from 'cloudflare:workers'

export class Room extends DurableObject {
  fetch (request) {
    const [client, server] = Object.values(new WebSocketPair())

    server.accept()
    server.addEventListener('message', ({ data }) => server.send(`echo: ${data}`))

    return new Response(null, { status: 101, webSocket: client })
  }
}

export default {
  fetch (request, env) {
    return env.ROOMS.getByName('lobby').fetch(request)
  }
}
```

The [chat room fixture](../packages/lavoratore/test/fixtures/chat/services/chat/src/chat.mjs) of the tests is the chat room of [cloudflare/workers-chat-demo](https://github.com/cloudflare/workers-chat-demo), without the HTML page and the rate limiter, and otherwise unchanged. It runs on a single Watt instance and across several with the `coordinator` placement: the room keeps its sessions in memory, and users connected to different instances see each other's messages.

- The network connection stays on the thread, and the Watt instance, which received the upgrade. Messages, closes and errors travel over the [Cap'n Web](https://github.com/cloudflare/capnweb) sessions which carry the calls to the object, through every thread and member forwarding them.
- `stub.fetch()` returns a 101 response whose `webSocket` is connected to the object. The Worker can return it, or accept it and use it as a client.
- An object with open WebSockets is not evicted when idle.
- When an object is reset or evicted, because the application stops, its owner changes, its lease is lost, `ctx.abort()` is called or it fails, its WebSockets are closed with code 1012, as on Cloudflare.
- When the thread or the member at the other side goes away, both ends receive a `close` event with code 1006 and `wasClean` set to `false`.
- Objects can also connect to other servers, with `fetch()` and `Upgrade: websocket` or with `new WebSocket(url)`, as Workers do.
- Listeners run inside the object, so the messages they send wait for the output gate, like results: they are sent once the writes made before them are committed, and replicated when the objects are replicated. Unlike on Cloudflare, the events of the WebSocket are not held by the input gate.
- Between members, Cap'n Web encodes binary messages in base64 and limits each message to 32 MiB of text, so binary messages larger than about 24 MiB cannot cross members.

### Hibernation

With the [WebSocket Hibernation API](https://developers.cloudflare.com/durable-objects/best-practices/websockets/#websocket-hibernation-api), an object accepts the WebSocket with `ctx.acceptWebSocket()` instead of `ws.accept()`, and receives its events in methods of the class. It can then be evicted while its WebSockets stay open, and is activated again by their next event. A hibernating chat room:

```js
import { DurableObject } from 'cloudflare:workers'

export class ChatRoom extends DurableObject {
  constructor (ctx, env) {
    super(ctx, env)

    // Answered without activating the object
    ctx.setWebSocketAutoResponse(new WebSocketRequestResponsePair('ping', 'pong'))
  }

  fetch (request) {
    const name = new URL(request.url).searchParams.get('name')
    const [client, server] = Object.values(new WebSocketPair())

    this.ctx.acceptWebSocket(server, [`user:${name}`])
    server.serializeAttachment({ name })

    return new Response(null, { status: 101, webSocket: client })
  }

  webSocketMessage (ws, message) {
    const { name } = ws.deserializeAttachment()

    for (const socket of this.ctx.getWebSockets()) {
      socket.send(JSON.stringify({ from: name, text: message }))
    }
  }

  webSocketClose (ws, code, reason, wasClean) {
    ws.close(code, reason)
  }
}
```

The complete example is the [hibernating chat room fixture](../packages/lavoratore/test/fixtures/websocket-hibernation/services/chat/src/index.js) of the tests.

| API | Notes |
| --- | --- |
| `ctx.acceptWebSocket(ws, tags?)` | `ws` is the server end of a pair, not accepted yet. At most 10 tags of at most 256 characters, and at most 32,768 WebSockets per object. |
| `ctx.getWebSockets(tag?)` | The open WebSockets accepted by the object, optionally only those with the tag. |
| `ctx.getTags(ws)` | The tags of a WebSocket accepted with `ctx.acceptWebSocket()`. |
| `ctx.setWebSocketAutoResponse(pair?)`, `ctx.getWebSocketAutoResponse()` | Messages equal to `pair.request` are answered with `pair.response` without activating the object, or delivering the message. `WebSocketRequestResponsePair` is a global, and both strings are limited to 2,048 characters. |
| `ctx.getWebSocketAutoResponseTimestamp(ws)` | The `Date` of the last automatic response sent on the WebSocket, or `null`. |
| `ctx.setHibernatableWebSocketEventTimeout(ms?)`, `ctx.getHibernatableWebSocketEventTimeout()` | Up to 7 days. Handlers cannot be interrupted: after the timeout, the event is reported as failed, but the handler keeps running. |
| `ws.serializeAttachment(value)`, `ws.deserializeAttachment()` | A value stored with the WebSocket, which survives hibernation, serialized with the structured clone algorithm. At most 16 KiB serialized. |
| `webSocketMessage(ws, message)`, `webSocketClose(ws, code, reason, wasClean)`, `webSocketError(ws, error)` | Called for the events of the WebSockets. They are events of the object, like calls: they go through the input and output gates, count towards the queue limits and are measured by `lavoratore_do_event_cpu_seconds`. `webSocketMessage` is required. |

- An object whose only open WebSockets were accepted with `ctx.acceptWebSocket()` is evicted after `idleTimeout`, like any other: its instance and its storage are closed, and the constructor runs again when it is activated by the next event. `ctx.getWebSockets()` then returns the same WebSockets, with their tags and attachments.
- While an object hibernates, its thread keeps its lease, so the events of its WebSockets, and any call to the object, are delivered to the same thread. Hibernated objects count towards the load of the member, and are reported by the `lavoratore_do_hibernated_instances` metric. The lease is released when the last WebSocket closes and the object is evicted.
- When the thread gives up the object, because the application stops, the workers change, or the lease is lost, the WebSockets are closed with 1012, as when an object is reset.

## Alarms

`ctx.storage.setAlarm()` schedules a call to the `alarm({ retryCount, isRetry })` handler of the object, even if the object is not active at that time. Alarms are indexed in the registry and delivered by the worker of the application with the lowest index, or by [lavoratore-caposquadra](#lavoratore-caposquadra) with the `coordinator` placement.

If the handler throws, the alarm is retried with exponential backoff, starting at 2 seconds, up to 6 times. Delivery is at least once.

### Rebuilding the alarm index

The alarm index is in `registry.db`, in the storage folder, with the `local` placement, and in Valkey with the `coordinator` placement. The alarm itself is stored in the database of each object, so when an object is activated, its index entry is rebuilt if it is missing. If the index is lost (for example when `registry.db` is deleted or Valkey loses its data), the alarms of the objects which are not called anymore would not run. Rebuild the index from the databases of the objects with the command of the application:

```bash
wattpm <application>:durable-objects:rebuild-alarms
```

For example `wattpm objects:durable-objects:rebuild-alarms`, from the folder of the Watt runtime, with the same environment variables as the application (the command reads its configuration). It prints how many objects it scanned and how many entries it added:

```
Scanned 1200 Durable Objects of the application "objects": 35 with an alarm, 35 index entries rebuilt.
```

- The command only adds the entries which are missing, so it can run while the application runs. Running it again adds nothing.
- With the `coordinator` placement, each Watt instance stores its own objects: run it on every instance, for example in each pod.
- It only finds the objects stored in the storage folder. With replicated storage on an `emptyDir`, objects which have no local copy are not found; their alarms are rebuilt when they are activated.
- wattpm lists the commands of the applications whose configuration file it knows: applications found with `autoload`, or listed in `applications` with their `config` file (for example `{ "id": "objects", "path": "./objects", "config": "watt.json" }`).

## IDs

IDs are 64 hexadecimal characters, signed with a key derived from `durableObjects.secret` and the ID of the application hosting the class. `idFromString()` rejects malformed IDs and IDs of other applications.

Unlike on Cloudflare, IDs are scoped to the application hosting the classes rather than to each class. As a consequence `idFromName()` returns the same ID for the same name in two namespaces of the same application (they still address two different objects), and `idFromString()` accepts the IDs of the other namespaces of the same application. This keeps IDs unchanged when classes are renamed, and lets other applications derive IDs without knowing the migrations of the host.

## Using classes of other applications

Set `script_name` in Wrangler, or `application` in the application configuration file, to bind a class exported by another Lavoratore application of the same Watt runtime:

```json
{
  "lavoratore": {
    "durableObjects": {
      "bindings": {
        "COUNTERS": { "className": "Counter", "application": "counters" }
      }
    }
  }
}
```

The objects are hosted, and their storage owned, by the application exporting the class. If that application sets a `secret`, the calling application must set the same one.

## Migrations

| Directive | Behavior |
| --- | --- |
| `new_sqlite_classes` | Creates a class backed by SQLite. |
| `new_classes` | Creates a class with only the key-value API. `ctx.storage.sql` throws. |
| `renamed_classes` | Renames a class, keeping its IDs and data. The previous names are still accepted by the bindings of other applications. |
| `deleted_classes` | Deletes the data of the class when the migration is applied, including its replicas. |
| `transferred_classes` | Not supported. |

The last applied tag is stored in the registry, so each migration is applied once per Watt instance. Replicas are shared by all the Watt instances, so their deletion is recorded in the replica instead, with the tag of the migration: it happens once, even if the class is created again later with the same name, and a deletion that failed is retried at the next start.

### Exports

Instead of migrations, the Wrangler configuration file can declare the classes in the `exports` map:

```jsonc
{
  "durable_objects": {
    "bindings": [{ "name": "ROOMS", "class_name": "Room" }]
  },
  "exports": {
    "Room": { "type": "durable-object", "storage": "sqlite" }
  }
}
```

Only live classes are supported: entries with `storage` `sqlite` or `legacy-kv`, and without `state` or with `state: "created"`. They are hosted as if created by `new_sqlite_classes` and `new_classes`, in the same namespaces. Renamed, deleted and transferred entries are rejected: use migrations to rename or delete classes. Entries of other types, such as `worker` and `workflow`, are ignored.

The exports and the migrations of the Wrangler configuration file are mutually exclusive, while the migrations of the application configuration file take precedence over both. The data of a class renamed by migrations lives under its original name, which the exports do not record: an application which renamed classes keeps its migrations, in the application configuration file if its Wrangler configuration file moved to exports.

## Metrics

The following metrics are added to the application metrics:

| Metric | Type |
| --- | --- |
| `lavoratore_do_active_instances{namespace}` | gauge |
| `lavoratore_do_hibernated_instances{namespace}` | gauge: objects evicted while their hibernatable WebSockets are open |
| `lavoratore_do_storage_bytes{namespace}` | gauge |
| `lavoratore_do_activations_total{namespace}` | counter |
| `lavoratore_do_evictions_total{namespace,reason}` | counter (`idle`, `shutdown`, `rebalance`, `lease_lost`, `abort`, `error`) |
| `lavoratore_do_calls_total{namespace,result}` | counter |
| `lavoratore_do_call_duration_seconds{namespace}` | histogram |
| `lavoratore_do_routing_total{result}` | counter (`local`, `remote`, `not_owner_retry`, `unavailable`) |
| `lavoratore_do_lease_acquire_wait_seconds` | histogram |
| `lavoratore_do_alarm_lag_seconds` | histogram |
| `lavoratore_do_replication_seconds{namespace}` | histogram |
| `lavoratore_do_restores_total{namespace}` | counter |
| `lavoratore_do_event_cpu_seconds{namespace}` | histogram |
| `lavoratore_do_overloaded_total{namespace,reason}` | counter (`queued_events`, `queue_time`) |
| `lavoratore_do_replication_queue_seconds` | histogram, reported by the replication application: time a sync waits in its thread before it starts |

`lavoratore_do_event_cpu_seconds` is the CPU time of each call, fetch and alarm, measured on its thread from the start of the handler to its first `await`. Work done after an `await` is not counted, since other events can run in the meantime, so the values are a lower bound; long synchronous runs, which block the thread, are measured in full. Lavoratore does not limit the CPU time of events, as Cloudflare does with 30 seconds, because a worker thread cannot be interrupted.

## Limitations

- Without a replica, the data of an object is stored only on the volume of its member. Losing the volume loses the data.
- The `coordinator` placement requires Linux.
- WebSockets are closed whenever the owner of their object changes, since the connection to the client is not moved.
- Point in time recovery (`getBookmarkForTime()` and related methods) is not supported.
- `jurisdiction()` and `locationHint` are accepted and ignored.
- Stubs support method calls, and calling methods on returned stubs (`stub.getCounter().increment()`), but not reading properties.
- Durable Objects are not a security boundary: they run in the Worker thread with full access to Node.js.
