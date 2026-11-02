# Durable Objects

Lavoratore implements the [Durable Objects](https://developers.cloudflare.com/durable-objects/) API of Cloudflare Workers: namespaces, IDs and stubs, `fetch` and RPC calls, the SQLite storage API, alarms, `blockConcurrencyWhile` and migrations.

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

Classes must be exported by the Worker entrypoint and created by a migration. Bind them in the Wrangler configuration file:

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
- The object databases stay on the volume of their member. When a member dies, its objects are unavailable until it comes back with the same `memberId` and volume. Set `placement.orphanPolicy` to `reassign` to move them to another member instead, with empty storage: only use it for objects whose data can be lost.
- Alarms are indexed in Valkey and delivered by every member, to the member owning each object.

Every worker of the application listens on `placement.listen` with `SO_REUSEPORT`, which requires Linux. The listener must not be exposed outside the cluster. Set `durableObjects.secret`, since the default one is derived from the application ID.

## Storage

Each object has its own SQLite database in `<storage.path>/<application>/<namespace>/`, opened with `node:sqlite` in WAL mode with `synchronous=FULL`.

- `ctx.storage.sql.exec()` returns a cursor with `toArray()`, `one()`, `raw()`, `columnNames`, `rowsRead` and `rowsWritten`. Scripts with multiple statements are supported, and bindings apply to the last statement. Transaction statements and the `_cf_` and `_plt_` tables are rejected.
- `ctx.storage.kv` is the synchronous key-value API, and `ctx.storage.get()`, `put()`, `delete()`, `deleteAll()` and `list()` are the asynchronous one. Both use the same data, and values are serialized with the structured clone algorithm.
- `transactionSync()` and `transaction()` roll back when their callback throws, or when `txn.rollback()` is called.
- Writes made without an intervening `await` are committed together, in a single transaction.

The storage folder must be on a persistent volume in production.

## Execution model

- **Input gates**: no other call is delivered to the object while a storage operation, a `blockConcurrencyWhile()` callback or a `transaction()` is in progress. Calls can still interleave at other `await` points, such as `fetch()`.
- **Output gates**: results and `fetch()` requests made by the object are released only after the preceding writes are committed.
- An object is evicted after `idleTimeout` milliseconds with no calls in flight, no pending `ctx.waitUntil()` promises and no running alarm.
- When `blockConcurrencyWhile()` throws, a write fails or `ctx.abort()` is called, the instance is reset: pending writes are discarded and the next call activates a new instance.
- When the application stops, calls in flight are allowed to complete for up to `placement.leaseTtl` milliseconds.

## Alarms

`ctx.storage.setAlarm()` schedules a call to the `alarm({ retryCount, isRetry })` handler of the object, even if the object is not active at that time. Alarms are indexed in the registry and delivered by the worker of the application with the lowest index.

If the handler throws, the alarm is retried with exponential backoff, starting at 2 seconds, up to 6 times. Delivery is at least once.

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
| `deleted_classes` | Deletes the data of the class when the migration is applied. |
| `transferred_classes` | Not supported. |

The last applied tag is stored in the registry, so each migration is applied once.

## Metrics

The following metrics are added to the application metrics:

| Metric | Type |
| --- | --- |
| `lavoratore_do_active_instances{namespace}` | gauge |
| `lavoratore_do_storage_bytes{namespace}` | gauge |
| `lavoratore_do_activations_total{namespace}` | counter |
| `lavoratore_do_evictions_total{namespace,reason}` | counter (`idle`, `shutdown`, `rebalance`, `lease_lost`, `abort`, `error`) |
| `lavoratore_do_calls_total{namespace,result}` | counter |
| `lavoratore_do_call_duration_seconds{namespace}` | histogram |
| `lavoratore_do_routing_total{result}` | counter (`local`, `remote`, `not_owner_retry`, `unavailable`) |
| `lavoratore_do_lease_acquire_wait_seconds` | histogram |
| `lavoratore_do_alarm_lag_seconds` | histogram |

## Limitations

- With the `coordinator` placement, the data of an object is stored only on the volume of its member. Losing the volume loses the data.
- The `coordinator` placement requires Linux.
- WebSockets and the WebSocket Hibernation API are not supported.
- Point in time recovery (`getBookmarkForTime()` and related methods) is not supported.
- `jurisdiction()` and `locationHint` are accepted and ignored.
- Stubs support method calls, and calling methods on returned stubs (`stub.getCounter().increment()`), but not reading properties.
- Durable Objects are not a security boundary: they run in the Worker thread with full access to Node.js.
