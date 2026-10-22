# Durable Objects in Lavoratore: Design

Status: proposal
Scope: `@platformatic/lavoratore`, plus small changes to `@platformatic/runtime` and `@platformatic/coordinator`

## 1. Goals and non-goals

### Goals

- Implement the [Durable Objects](https://developers.cloudflare.com/durable-objects/) programming model for Workers running in Lavoratore, compatible with the Cloudflare API surface that real applications use:
  - namespaces, IDs and stubs
  - `fetch` and RPC
  - the SQLite storage API, `ctx.storage.sql` and the key-value API
  - alarms, `blockConcurrencyWhile` and Wrangler migrations
- Preserve the defining guarantee: **at most one live instance of each object at any time, across all threads and all pods, with storage that only that instance can write.**
- Work on a single node with no external dependencies, and scale to many pods by using [`@platformatic/coordinator`](https://github.com/platformatic/coordinator) for placement.
- Reuse what Lavoratore already has: Cap'n Web RPC over `MessagePort`, `RpcTarget`-based entrypoints, the `cloudflare:workers` stand-in module, and `ctx.exports`.

### Non-goals (for the first phases)

- WebSockets and the WebSocket Hibernation API. Lavoratore has no WebSocket support yet; see [§16](#16-phased-plan).
- Point-in-time recovery: `getBookmarkForTime`, `onNextSessionRestoreBookmark`.
- `jurisdiction()` and `locationHint` beyond accepting them as no-ops.
- Durable Object facets for dynamic Workers.
- Being a security boundary. Durable Objects run in the Worker's thread with full Node.js access, like the rest of Lavoratore.

## 2. Durable Objects recap

The semantics this design has to reproduce:

| Concept | Semantics |
| --- | --- |
| Namespace | A binding (`env.ROOMS`) bound to a class exported by a Worker (`class_name`), optionally in another Worker (`script_name`). |
| ID | 64 hex characters. `idFromName(name)` is deterministic, `newUniqueId()` is random, `idFromString(str)` parses and validates that the ID belongs to the namespace. |
| Stub | `namespace.get(id)` returns a stub synchronously. `stub.fetch()` invokes the `fetch` handler, any other method is an RPC call. `getByName(name)` combines `idFromName` and `get`. |
| Uniqueness | All calls to the same ID reach the same instance. There is never more than one live instance per ID. |
| Execution | An instance runs on one thread. Events can interleave at `await` points, except while storage operations are in progress (*input gates*). Responses and outgoing messages are held until preceding writes are durable (*output gates*). |
| Storage | Private to the object, strongly consistent and transactional. SQLite-backed objects expose `ctx.storage.sql` (synchronous) and `ctx.storage.kv` (synchronous key-value), plus the asynchronous key-value API. |
| Alarms | One alarm per object. `setAlarm(time)` makes the runtime invoke `alarm({ retryCount, isRetry })` at that time, even if the object is not active. At least once, retried with exponential backoff. |
| Lifecycle | Instances are created on demand and evicted when idle. Storage persists. |

## 3. Architecture overview

Placement happens on two levels:

1. **Pod**: which Watt instance (pod) owns the object. Decided by `@platformatic/coordinator`, backed by Valkey.
2. **Thread**: which worker thread of the Lavoratore application on that pod hosts the instance. Decided by rendezvous hashing over the application's workers, through Watt messaging.

```mermaid
flowchart TB
    subgraph PodA["Pod A (Watt)"]
        direction TB
        subgraph AppA["Lavoratore app 'chat' (workers: 2)"]
            A0["thread 0<br/>Worker + DO host"]
            A1["thread 1<br/>Worker + DO host"]
        end
        DA[("local disk<br/>object SQLite files")]
        A0 --- DA
        A1 --- DA
    end

    subgraph PodB["Pod B (Watt)"]
        direction TB
        subgraph AppB["Lavoratore app 'chat' (workers: 2)"]
            B0["thread 0"]
            B1["thread 1"]
        end
        DB[("local disk")]
        B0 --- DB
        B1 --- DB
    end

    V[("Valkey<br/>coordinator registry,<br/>leases, alarm index")]

    A0 -- "1. resolve owner pod (Registry)" --> V
    A0 -- "2. capnweb over WebSocket" --> B0
    B0 -- "3. capnweb over MessagePort<br/>(affinity routing)" --> B1
    AppA -. "Member heartbeat" .-> V
    AppB -. "Member heartbeat" .-> V
```

Every thread of a Lavoratore application that declares Durable Object classes is both a **caller** (its Worker code uses stubs) and a potential **host** (it runs instances). There is no separate tier. In the coordinator vocabulary, each pod is both the caller pod and the resource pod. The coordinator pattern explicitly allows this, because it doesn't mandate a transport or a topology.

### Modes

| Mode | Placement | Requires | Use case |
| --- | --- | --- | --- |
| `local` | Thread level only. Pod-local leases in a SQLite registry. | Nothing | Single node, development, tests |
| `coordinator` | Pod level via `@platformatic/coordinator`, then thread level. Leases in Valkey. | Valkey, a dialable address per pod | Multiple pods |

The API, storage format and execution model are identical in both modes; only the placement and lease backends change.

## 4. Configuration

### Wrangler

Standard Wrangler configuration is honored:

```jsonc
{
  "durable_objects": {
    "bindings": [
      { "name": "ROOMS", "class_name": "ChatRoom" },
      { "name": "COUNTERS", "class_name": "Counter", "script_name": "counters" }
    ]
  },
  "migrations": [
    { "tag": "v1", "new_sqlite_classes": ["ChatRoom"] },
    { "tag": "v2", "renamed_classes": [{ "from": "ChatRoom", "to": "Room" }] }
  ]
}
```

`script_name` refers to the Watt application ID that exports the class (see [§13](#13-cross-application-namespaces)).

### `watt.json`

Everything can also be set in the application configuration file, which takes precedence:

```json
{
  "lavoratore": {
    "durableObjects": {
      "bindings": {
        "ROOMS": "ChatRoom",
        "COUNTERS": { "className": "Counter", "application": "counters" }
      },
      "storage": {
        "path": "{PLT_DO_STORAGE_PATH}"
      },
      "placement": {
        "type": "coordinator",
        "redis": "{VALKEY_URL}",
        "keyPrefix": "lavoratore",
        "memberId": "{POD_NAME}",
        "address": "{MEMBER_ADDRESS}",
        "listen": { "host": "0.0.0.0", "port": 3043 },
        "strategy": "least-loaded",
        "ttl": 30,
        "leaseTtl": 10000,
        "orphanPolicy": "wait"
      },
      "idleTimeout": 70000,
      "secret": "{PLT_DO_SECRET}"
    }
  }
}
```

| Option | Default | Description |
| --- | --- | --- |
| `bindings` | from Wrangler | Binding name → class name, or `{ className, application }`. |
| `storage.path` | `.lavoratore/durable-objects` | Root folder for object databases and the local registry. Must be on a persistent volume in production. |
| `placement.type` | `local` | `local` or `coordinator`. |
| `placement.redis` | — | Valkey URL (`coordinator` only). |
| `placement.keyPrefix` | `lavoratore` | Prefix for all Valkey keys. The application ID is appended, see [§7.1](#71-level-1-pod-placement-with-the-coordinator). |
| `placement.memberId` | hostname | Stable identity of this pod. Must survive restarts when using local storage (for example a StatefulSet pod name). |
| `placement.address` | — | Base URL other pods use to reach this pod's Durable Object listener. |
| `placement.listen` | `{ port: 3043 }` | Internal listener for traffic between pods. Bound by every worker thread with `reusePort`. |
| `placement.strategy` | `least-loaded` | Coordinator allocation strategy for first touch and failover. |
| `placement.ttl` | `30` | Member heartbeat TTL in seconds (coordinator `Member`). |
| `placement.leaseTtl` | `10000` | Object lease TTL in milliseconds, see [§7.2](#72-exclusive-ownership-leases-and-fencing). |
| `placement.orphanPolicy` | `wait` | What to do with objects whose pod is dead, see [§10.3](#103-local-storage-and-pod-failure). |
| `idleTimeout` | `70000` | Milliseconds of inactivity, with no requests in flight and no pending alarm handler, before an instance is evicted. |
| `secret` | derived | Key used to derive and validate IDs, see [§6](#6-identity). |

## 5. API surface

Exposed through `env` and the `cloudflare:workers` module, matching Cloudflare's names and signatures.

### `DurableObjectNamespace` (`env.ROOMS`)

| Method | Notes |
| --- | --- |
| `newUniqueId(options?)` | Random ID. `options.jurisdiction` is accepted and ignored. |
| `idFromName(name)` | Deterministic ID, see [§6](#6-identity). |
| `idFromString(id)` | Validates the MAC and throws `TypeError` for malformed IDs or IDs from another namespace. |
| `get(id, options?)` | Returns a stub synchronously. `options.locationHint` is ignored. |
| `getByName(name, options?)` | `get(idFromName(name))`. |
| `jurisdiction(name)` | Returns the same namespace. |

### `DurableObjectId`

`toString()`, `equals(other)`, `name` (set for IDs created via `idFromName` in the current process, as on Cloudflare).

### `DurableObjectStub`

- `id`, `name`
- `fetch(input, init)`: invokes the `fetch` handler
- Any other property: a Cap'n Web RPC call on the instance, with pipelining, `RpcTarget` stubs and callbacks, exactly like service bindings today

The stub is lazy: nothing is resolved until the first call. Connection reuse, retries on owner changes and reconnection are handled by the stub (see [§8](#8-request-routing-and-transport)).

### `DurableObject` base class and `DurableObjectState` (`ctx`)

```js
import { DurableObject } from 'cloudflare:workers'

export class ChatRoom extends DurableObject {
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
    return this.ctx.storage.sql.exec('SELECT * FROM messages ORDER BY id').toArray()
  }
}
```

| `ctx` member | Notes |
| --- | --- |
| `id` | The `DurableObjectId`. |
| `storage` | See [§9](#9-storage). |
| `blockConcurrencyWhile(fn)` | Holds all incoming events until `fn` settles. If `fn` throws, the instance is reset (evicted) and the error is returned to waiting callers, as on Cloudflare. |
| `waitUntil(promise)` | Keeps the instance from being evicted until the promise settles. |
| `abort(reason)` | Evicts the instance immediately. In-flight and queued calls fail with `reason`. |
| `exports` | Loopback bindings, as for Workers. |
| `props` | `{}` (Durable Objects have no props). |
| `acceptWebSocket`, `getWebSockets`, … | Throw "not supported" until the WebSocket phase. |

## 6. Identity

- **Namespace key:** `nsKey = HMAC-SHA256(secret, "<application>/<className>")`. `secret` defaults to a value derived from the application ID, which makes IDs stable without configuration but forgeable by anyone who knows the class name. Set `durableObjects.secret` to make them unforgeable. Renaming a class via a migration keeps the original namespace key (see [§12](#12-migrations)).
- **ID:** 32 bytes (64 hex characters) = `body (16 bytes) || mac (16 bytes)`, with `mac = HMAC-SHA256(nsKey, body)[0:16]`.
  - `idFromName(name)`: `body = HMAC-SHA256(nsKey, "name:" + name)[0:16]`
  - `newUniqueId()`: `body = 16 random bytes` with the top bit set, so unique IDs and name IDs never collide (Cloudflare also distinguishes the two kinds)
  - `idFromString(s)`: parse, recompute `mac`, compare in constant time
- **Object key:** the internal routing and storage key is `objectKey = "<application>/<namespaceKeyId>/<id>"`. `namespaceKeyId` is a short hash of `nsKey`, so it survives class renames.

## 7. Placement

### 7.1 Level 1: pod placement with the coordinator

Each pod running the Lavoratore application registers as a coordinator `Member`:

```js
const member = new Member({
  redis,
  keyPrefix: `${keyPrefix}:${applicationId}`,
  memberId,                         // stable pod identity
  address,                          // URL of this pod's Durable Object listener
  ttl,
  getLoad: () => activeInstances    // summed across the app's threads on this pod
})
```

Registration, heartbeat and deregistration are done once per pod by thread 0 of the application. Thread 0 is the *pod leader*, and the load value is collected from the other threads through messaging. If thread 0 restarts, the next lowest thread takes over; heartbeat writes are idempotent, so a brief overlap is harmless.

A Durable Object is a coordinator **destination**: `destinationId = objectKey`. Callers resolve it with a `Registry`:

```js
const owner = await registry.resolveDestination(objectKey, { claimOnMiss: true, reassignOrphans })
```

- **First touch** (empty set): the strategy picks a live pod and `SADD`s it. That pod is now the object's *home*.
- **Hot path** (live pod in the set): the cached result is returned, using the coordinator's 5-second TTL cache, so most calls do no Valkey round trip.
- **Failover** (all pods in the set dead): depends on `orphanPolicy` and the storage backend; see [§10.3](#103-local-storage-and-pod-failure).

Each application gets its own key prefix, so members, destinations and load metrics of different applications never mix.

#### Single ownership on top of a multi-owner registry

The coordinator treats a destination served by several pods as a valid steady state. Two callers racing on first touch can each `SADD` a different pod, and pods can fan out on purpose. Durable Objects must not have two homes. Lavoratore therefore:

1. **Never fans out.** Lavoratore never calls `Member.addToDestination` for an object it doesn't own.
2. **Picks one owner deterministically when a set has several members**: the one holding the object lease ([§7.2](#72-exclusive-ownership-leases-and-fencing)). Without a lease holder, it picks the lowest `memberId` among live members. Every caller computes the same answer from the same set.
3. **Cleans up:** a pod that receives a call for an object it is not the deterministic owner of answers `NotOwner { owner }` and removes itself from the set (`Member.removeFromDestination`). The caller invalidates its cache entry (`registry.invalidateCache(objectKey)`) and retries once against the reported owner.
4. **Relies on the lease for safety.** Steps 2 and 3 only make routing converge quickly; correctness comes from the lease. Even if routing is briefly inconsistent, only the lease holder can activate the object.

The proposed coordinator additions in [§15.2](#152-platformaticcoordinator) (an `exclusive` destination mode with an atomic Lua claim, and leases on `Member`) would make steps 2 and 3 unnecessary.

### 7.2 Exclusive ownership: leases and fencing

Before an instance is created, its host thread must hold the object lease. The holder is identified as `ownerId = "<memberId>#<threadIndex>"`.

**Coordinator mode** (Valkey). Keys, in addition to the coordinator's:

| Key | Type | Purpose |
| --- | --- | --- |
| `<prefix>:do:lease:<objectKey>` | hash `{ owner, token }`, PX TTL | Current lease |
| `<prefix>:do:fence:<objectKey>` | integer | Monotonic fencing counter |
| `<prefix>:do:alarms` | sorted set (score = time) | Alarm index, see [§11](#11-alarms) |

Acquire, renew and release are Lua scripts, so each is atomic:

- **acquire(objectKey, ownerId, ttl):** if the lease is absent, `token = INCR fence`, `HSET owner token`, `PEXPIRE ttl`, return token. If held by the same owner, extend and return the existing token. Otherwise return the current owner.
- **renew:** extend only if `owner` matches.
- **release:** delete only if `owner` matches.

**Local mode.** The same three operations run against `registry.db`, a SQLite file in `storage.path`, inside `BEGIN IMMEDIATE` transactions. SQLite's unix VFS serializes connections correctly across threads of the same process, and the file survives restarts.

**Rules:**

- The host renews every `leaseTtl / 3`. If a renewal fails or finds another owner, the host *immediately* evicts the instance: queued and in-flight calls fail with a retryable `OwnershipLost` error, and nothing else is written.
- The host stops writing at `leaseExpiry - leaseTtl / 5` by its own clock, even if Valkey is unreachable. Together with the TTL, this bounds the effect of clock drift.
- **Fencing:** on activation the token is written to the object's database (`_plt_meta.fence`). Every implicit or explicit write transaction runs `SELECT fence FROM _plt_meta` first and aborts if the stored token is greater than its own. A paused old owner that wakes up after losing its lease therefore cannot commit, even on a shared volume. With replicated storage the same token guards the object-storage writes (conditional puts).

### 7.3 Level 2: thread placement inside a pod

Inside a pod, the host thread for an object is chosen by **rendezvous (highest random weight) hashing** of `objectKey` over the application's live worker keys (`<application>:<index>`). Rendezvous hashing moves only the objects of a worker that disappears or appears, and every thread computes the same answer without coordination.

This needs one runtime change ([§15.1](#151-platformaticruntime)): Watt messaging must be able to send to the worker chosen by an affinity key, instead of round robin:

```js
messaging.send(application, 'plt:lavoratore:do', payload, { affinity: objectKey, transferList })
```

Messaging already keeps the worker list per application (`RoundRobinMap.getKeys`), so the change is small and generic.

**Worker-set changes** (restart, scaling the number of workers):

- A thread that is no longer the rendezvous winner for some of its active objects (because a worker was added) drains them: it stops accepting new calls for them (answering `NotOwner`), lets in-flight calls finish up to a grace period, evicts them and releases their leases.
- The new winner receives the next call, tries to acquire the lease, and waits with jittered backoff (bounded by `leaseTtl`) while the old thread drains.
- If a worker crashes, its leases simply expire after `leaseTtl`; calls arriving earlier wait and retry.

## 8. Request routing and transport

### 8.1 Caller side

`namespace.get(id)` returns a stub backed by a lazy *route*:

```mermaid
sequenceDiagram
    participant W as Worker code (caller thread)
    participant S as Stub
    participant R as Registry (cache + Valkey)
    participant L as Local owner thread
    participant P as Remote pod listener
    participant O as Remote owner thread

    W->>S: stub.post("hi")
    S->>R: resolveDestination(objectKey)
    alt owner pod is this pod
        S->>L: capnweb session over MessagePort (messaging, affinity = objectKey)
        L-->>S: result
    else owner pod is remote
        S->>P: capnweb session over WebSocket (one per caller thread and remote pod)
        P->>O: forward over MessagePort (affinity = objectKey)
        O-->>P: result
        P-->>S: result
    end
    S-->>W: result
```

- **In-pod calls** use the existing RPC machinery: a `MessagePort` session established through messaging, now with affinity routing. One session is kept per object stub and re-established when broken, as service bindings do today.
- **Calls between pods** use Cap'n Web over **WebSocket**. Each caller thread keeps one session per remote member, multiplexing all objects on that pod. Its remote main object is a `DurableObjectGateway` with one method, `connect(namespaceId, id) → stub`. The thread that accepted the WebSocket forwards the call to the owner thread over a `MessagePort` session; Cap'n Web forwards stubs across sessions, so this costs one extra in-memory hop. WebSocket (rather than HTTP batch) is required because returned `RpcTarget` stubs and callbacks must outlive a single batch. The server side uses the `ws` package.
- **`stub.fetch(request)`** is a regular RPC call. Cap'n Web serializes `Request` and `Response` with streaming bodies.

### 8.2 Ownership errors and retries

| Error from the owner side | Caller action |
| --- | --- |
| `NotOwner { owner }` | Invalidate the cache, retry once on `owner` |
| `OwnershipLost` (lease lost mid-call) | Retry once after re-resolving; if the call had already started executing, fail with the error instead (it may have had side effects) |
| Session broken (pod or thread died) | Re-resolve on the next call; the current call fails |
| `Overloaded` (queue limit) | Propagate, as on Cloudflare |

Retries only happen when the call has provably not started executing on an instance. Owners tag rejections that happen before dispatch, so the caller can tell the difference.

### 8.3 Internal listener security

The listener between pods must not be exposed publicly. In addition, every WebSocket upgrade must carry `Authorization: Bearer <HMAC(secret, memberId, timestamp)>`, validated with a short clock window. mTLS can be layered on through the standard `server.https` options.

## 9. Storage

### 9.1 Layout

Each object gets one SQLite database, opened with the built-in `node:sqlite` (`DatabaseSync`):

```
<storage.path>/
  registry.db                       # local mode: leases and alarm index
  <application>/<namespaceKeyId>/<id[0:2]>/<id>.sqlite
```

Pragmas: `journal_mode=WAL`, `synchronous=FULL` (the output gate relies on commits being durable), `foreign_keys=ON`.

Reserved tables, following Cloudflare's reserved `_cf_` prefix:

| Table | Purpose |
| --- | --- |
| `_cf_KV(key TEXT PRIMARY KEY, value BLOB)` | Key-value API |
| `_plt_meta(key TEXT PRIMARY KEY, value)` | Fencing token, alarm time, schema version, migration tag |

User SQL may not touch tables starting with `_cf_` or `_plt_`. `exec` rejects such statements with the same error message Cloudflare uses.

### 9.2 APIs

| API | Implementation |
| --- | --- |
| `ctx.storage.sql.exec(query, ...bindings)` | Prepared-statement cache plus `DatabaseSync`. Returns a cursor with `toArray()`, `one()`, `raw()`, `columnNames`, `rowsRead`, `rowsWritten` and iteration. Synchronous, as on Cloudflare. |
| `ctx.storage.sql.databaseSize` | `page_count * page_size` |
| `ctx.storage.kv.get/put/delete/list` | Synchronous, on `_cf_KV` |
| `ctx.storage.get/put/delete/deleteAll/list` | Asynchronous wrappers around the synchronous implementation, with multi-key forms and `list({ start, startAfter, end, prefix, reverse, limit })` |
| `transactionSync(fn)` | `BEGIN` / `COMMIT`, rolled back on throw |
| `transaction(async txn => …)` | Same, holding the input gate for the duration, with `txn.rollback()` |
| `sync()` | Resolves when everything written so far is durable (immediately with local storage) |
| `getAlarm/setAlarm/deleteAlarm` | [§11](#11-alarms) |

Values in the key-value API are serialized with `v8.serialize` (structured clone), matching Cloudflare's supported value types. Size limits match Cloudflare's SQLite-backed objects (2 MB per value); exceeding one throws.

### 9.3 Write coalescing

Cloudflare groups all writes made without an intervening `await` into one atomic, durable unit. Lavoratore does the same:

- The first write in a turn opens an implicit `BEGIN` (after the fencing check of [§7.2](#72-exclusive-ownership-leases-and-fencing)).
- A microtask scheduled at that point issues `COMMIT`. Writes are atomic per turn, and a turn costs one fsync instead of one per statement.
- An explicit `transactionSync` inside a turn becomes a `SAVEPOINT`.

### 9.4 Input and output gates

Each instance has a context tracked with `AsyncLocalStorage`.

- **Input gate:** the host delivers events (RPC calls, `fetch`, alarms) through a per-instance queue. A new event is not started while a `blockConcurrencyWhile` callback or an explicit `transaction()` is pending, or while an implicit transaction is open. Since storage calls are synchronous, open storage work is limited to the current turn plus explicit transactions, which reproduces Cloudflare's guarantee that storage operations never interleave with other events.
- **Output gate:** RPC results and `fetch` responses produced by an instance are released only after the implicit transaction of the producing turn has committed. Outgoing `fetch()` calls and stub calls made from inside an instance wait for the same commit. A wrapper installed around `globalThis.fetch` checks the `AsyncLocalStorage` context to do this. With local storage, the commit happens in a microtask, so the gate costs almost nothing. With replicated storage ([§9.5](#95-storage-backends)) it waits for replication.

### 9.5 Storage backends

| Backend | Phase | Durability | Survives loss of the pod |
| --- | --- | --- | --- |
| `local` | 1 | fsync on the pod's volume | Only if the volume survives (for example a StatefulSet PVC re-attached to the pod with the same `memberId`) |
| `replicated` | 4 | WAL frames shipped to S3-compatible object storage before the output gate opens; periodic snapshots | Yes. A new owner restores the latest snapshot plus WAL before activating. |

The `replicated` backend follows the same approach as Litestream and Cloudflare's own storage. A thread-local shipper batches WAL frames per object and uploads them with conditional writes keyed by fencing token and sequence number. Restore is part of activation. It is a later phase because it is the largest piece of work, and the other phases are useful without it.

## 10. Lifecycle

### 10.1 Activation

1. A call arrives at the thread chosen by rendezvous hashing.
2. In coordinator mode, the thread checks that this pod is the deterministic owner ([§7.1](#71-level-1-pod-placement-with-the-coordinator)); otherwise it answers `NotOwner`.
3. It acquires the lease. If another owner holds it, it waits and retries (draining case) or answers `NotOwner`.
4. It opens (or restores) the database, verifies the fencing token, writes the new one, applies pending migrations ([§12](#12-migrations)), and registers the destination binding (`Member.addToDestination`) if it was missing.
5. It runs the constructor with the input gate closed, honoring any `blockConcurrencyWhile`.
6. It drains the queued events.

Concurrent first calls for the same object on the same thread share a single activation promise.

### 10.2 Eviction and shutdown

- **Idle eviction:** after `idleTimeout` with an empty queue, no in-flight calls, no pending `waitUntil` and no running alarm handler, the host commits, closes the database and releases the lease. The destination binding is **kept**: it records where the object's data lives (with local storage) and keeps routing warm.
- **Graceful shutdown** (application stop, worker restart, pod termination):
  1. Stop accepting new calls (`NotOwner` with no hint, so callers re-resolve).
  2. Let in-flight calls finish for up to `gracefulShutdown` seconds.
  3. Evict all instances and release their leases.
  4. Pod leader only: `Member.deregister()`. Destination bindings are kept with local storage, so the objects come back to this pod when it returns.
- **Crash:** leases expire after `leaseTtl` and the member record after `ttl`. Calls in between fail and are retried by callers.

### 10.3 Local storage and pod failure

With local storage, an object's data lives on its home pod's volume. Moving it to another pod while the home pod is down would start the object with empty storage, which is silent data loss. `orphanPolicy` makes this explicit:

| Policy | Behavior when every pod in the destination set is dead |
| --- | --- |
| `wait` (default) | `resolveDestination(…, { reassignOrphans: false })`. Calls fail with `Unavailable` until the home pod comes back with the same `memberId` and volume. This is the right choice for StatefulSets with persistent volumes. |
| `reassign` | `reassignOrphans: true`. The object restarts on a new pod with **empty** storage. Only for objects used as caches or coordination points. Logged as a warning on every reassignment. |
| `restore` | Requires the `replicated` backend. Reassigns, and the new owner restores from object storage. |

With `wait`, no object is ever activated without its data, and the lease and fencing token still prevent two pods from running it.

## 11. Alarms

- `setAlarm(time)` writes `_plt_meta.alarm` in the object's database, in the same transaction as the turn's other writes, and upserts the alarm index entry after commit. `deleteAlarm()` removes both. `getAlarm()` reads the database.
- **Index:** a Valkey sorted set (`<prefix>:do:alarms`, member = `objectKey`, score = epoch ms) in coordinator mode, or a table in `registry.db` in local mode.
- **Scheduler:** every pod leader polls the index (at most every second, or earlier when an alarm is due sooner than that). It claims due entries with a Lua script that moves them to a short *claimed* lease, and delivers each through the normal routing path as an internal `alarm` event. Routing makes sure the alarm runs on the owner, activating the object if needed.
- **Execution:** the owner invokes `alarm({ retryCount, isRetry })` with the input gate semantics of a regular event. On success it clears `_plt_meta.alarm` unless the handler set a new one, then removes the index entry. On failure it retries with exponential backoff, starting at 2 s and doubling, up to 6 retries, as on Cloudflare, then gives up and logs.
- **Guarantees:** at least once. An alarm may run twice if an owner crashes after the handler ran but before the index was updated, which matches Cloudflare. Alarms survive restarts because the index is persistent and can be rebuilt from the object databases if it is lost (a maintenance command to be added in phase 1).

## 12. Migrations

Wrangler `migrations` are processed in order and the last applied tag is recorded per namespace in the registry (`registry.db` or `<prefix>:do:migrations`):

| Directive | Handling |
| --- | --- |
| `new_sqlite_classes` | Registers the class. Required for new classes. |
| `new_classes` (key-value-backed) | Accepted. Backed by the same SQLite implementation; `ctx.storage.sql` throws for these classes, as on Cloudflare. |
| `renamed_classes` | The namespace key ID is preserved across the rename, so IDs and data are unchanged. Only the class lookup changes. |
| `deleted_classes` | Deletes the namespace's databases and index entries after a startup confirmation log line. Refuses to run if instances are active on other pods. |
| `transferred_classes` | Not supported (throws at startup). |

Startup fails if a binding references a class that no migration created, mirroring Wrangler's validation.

## 13. Cross-application namespaces

A binding with `script_name` (or `application`) points to a class exported by another Lavoratore application in the same Watt app. The namespace is *hosted* by the target application:

- IDs are derived with the target's application ID, so both sides compute the same IDs.
- Placement uses the target's key prefix, members and workers. In-pod calls go through messaging to the target application with affinity. Calls between pods go to the target's listener on the owner pod.
- The calling application only needs the binding. It never opens the target's storage.

## 14. Observability

Metrics, registered in the application's Prometheus registry:

| Metric | Type |
| --- | --- |
| `lavoratore_do_active_instances{namespace}` | gauge |
| `lavoratore_do_activations_total{namespace}` | counter |
| `lavoratore_do_evictions_total{namespace,reason}` | counter (`idle`, `shutdown`, `lease_lost`, `abort`, `error`) |
| `lavoratore_do_calls_total{namespace,result}` | counter |
| `lavoratore_do_call_duration_seconds{namespace}` | histogram |
| `lavoratore_do_routing_total{result}` | counter (`local`, `remote`, `not_owner_retry`, `unavailable`) |
| `lavoratore_do_lease_acquire_wait_seconds` | histogram |
| `lavoratore_do_storage_bytes{namespace}` | gauge (sampled) |
| `lavoratore_do_alarm_lag_seconds` | histogram |

Logs carry `objectKey`, `ownerId` and the fencing token. OpenTelemetry spans wrap stub calls (client) and instance dispatch (server), and the context propagates through Cap'n Web call metadata.

## 15. Required changes outside Lavoratore

### 15.1 `@platformatic/runtime`

- **Messaging affinity:** `messaging.send(app, name, msg, { affinity })` selects the worker by rendezvous hashing of `affinity` over `getKeys(app)` instead of round robin. Small, generic, and useful for any sharded state.
- **Worker-set notifications:** expose the application's worker-set changes to the application itself (messaging already receives them internally), so threads can drain objects they no longer own ([§7.3](#73-level-2-thread-placement-inside-a-pod)).

### 15.2 `@platformatic/coordinator`

Lavoratore can be built against the current API (`Registry`, `Member`, strategies) plus its own Lua scripts on the same Valkey. These upstream additions would make single ownership first class and are generally useful to stateful tiers:

- **Exclusive destinations:** `resolveDestination(id, { exclusive: true })` claims with an atomic Lua script (set the owner only if the set is empty or all members are dead), so two racing callers can never produce two pods.
- **Leases with fencing on `Member`:** `acquireLease(key, ttl) → token`, `renewLease`, `releaseLease`, built on the existing `lock` key namespace.
- **Sticky-only failover:** an option to never reassign while a dead member is within a grace period, matching `orphanPolicy: 'wait'`.

## 16. Phased plan

| Phase | Content | Exit criteria |
| --- | --- | --- |
| **0. Prerequisites** | Messaging affinity and worker-set notifications in `@platformatic/runtime` | Released in a Watt minor |
| **1. Single node** | Namespaces, IDs, stubs (`fetch` and RPC), `DurableObject`/`ctx`, SQLite storage (SQL plus both key-value APIs), write coalescing, gates, `blockConcurrencyWhile`, local leases and fencing, idle eviction, graceful shutdown, alarms with the local index, migrations, cross-application namespaces, metrics | Conformance tests: uniqueness under concurrency across `workers: 4`, survival across worker restarts, alarm retries, transaction rollback, gate ordering |
| **2. Multiple pods** | Coordinator `Member`/`Registry` integration, Valkey leases, the internal WebSocket listener and gateway, routing retries, `orphanPolicy: wait/reassign`, distributed alarm index | Tests with 3 Watt instances and Valkey: no double activation under racing first touches, pod kill and restart with the same volume, network partition from Valkey (owner self-evicts before lease expiry) |
| **3. Upstream polish** | Exclusive destinations and leases in the coordinator; remove Lavoratore's local workarounds | Same suite on the new primitives |
| **4. Replicated storage** | WAL shipping to object storage, restore on activation, `orphanPolicy: restore`, `sync()` waiting for replication | Pod and volume loss tests with no lost acknowledged writes |
| **5. WebSockets** | WebSocket support in Lavoratore, then the Hibernation API on Durable Objects | Hibernating chat room example |

### Testing strategy

- **Uniqueness torture test:** N callers across threads and pods call `increment()` on the same object while threads and pods are restarted at random. The final value must equal the number of acknowledged calls, and the logs must never show two activations with overlapping lease intervals.
- **Fencing test:** pause an owner thread (`Atomics.wait`) past its lease, let another owner take over and write, resume the old one, and assert its commit is rejected.
- **Gate tests:** port the Cloudflare documentation examples on input and output gates to assert ordering.
- **Compatibility tests:** run unchanged Durable Object samples from Cloudflare's repositories against Lavoratore.

## 17. Failure modes

| Failure | Effect | Recovery |
| --- | --- | --- |
| Owner thread crashes | Calls to its objects fail until the lease expires (≤ `leaseTtl`) | Rendezvous picks another thread, which acquires the lease |
| Owner pod crashes (local storage) | Objects unavailable (`orphanPolicy: wait`) | Pod restarts with the same `memberId` and volume and reclaims its objects |
| Valkey unreachable | No new activations or resolutions; cached routes keep working | Owners self-evict before lease expiry; service resumes when Valkey returns |
| Pod cut off from Valkey but alive | Its leases expire; it self-evicts before expiry and stops writing | Others may take over (`reassign` or `restore` policies); fencing rejects stale writes |
| Racing first touch on two pods | Both pods may be `SADD`ed to the set | The lease admits one owner; the other answers `NotOwner` and leaves the set |
| Worker count changes | Some objects move between threads | The old thread drains, the new thread acquires the lease after release |
| Clock skew between pods | Bounded by the lease safety margin | Fencing token check on every write transaction |
| Disk full | Writes throw inside the turn; the implicit transaction rolls back | Surfaced to the caller as the storage error |

## 18. Open questions

1. **Default `orphanPolicy`.** `wait` is safe but needs stable pod identities and volumes; is that acceptable as the default for Kubernetes deployments using Deployments rather than StatefulSets?
2. **Pod leader.** Should Member registration move into the Watt main thread (a runtime-level coordinator member shared by all applications of the pod) instead of thread 0 of each application?
3. **ID secret.** Should `durableObjects.secret` be mandatory in coordinator mode, so IDs are unforgeable by default in production?
4. **Replicated backend target.** S3-compatible object storage only, or also a Postgres-backed WAL log for deployments that already run Postgres?
5. **Limits.** Should Lavoratore enforce Cloudflare's per-object limits (storage size, value size, request queue length) by default, or only when configured?
