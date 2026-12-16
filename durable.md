# Durable Objects in Lavoratore: Design

Status: phases 0 to 5 implemented. What came after them is in other documents: the Wrangler `exports` and the catalog of the classes in [docs/design/exports-lifecycle.md](docs/design/exports-lifecycle.md), and the moves, the drain, the rebalancer and the deployments ordered by ICC in [docs/design/move-and-rebalance.md](docs/design/move-and-rebalance.md). Where this document says that an object stays on its member, or that a stopping instance keeps its bindings, that holds without a replica only.
Scope: `@platformatic/lavoratore`, plus changes to `@platformatic/runtime`, `@platformatic/coordinator` and `@platformatic/sqlite-js-stream`

Phase 0 shipped in Watt 3.75.0. Phase 1 (single node) is implemented in Lavoratore in #3, and phase 2 (multiple pods) in #4, on top of `@platformatic/coordinator` 0.5. The user documentation is in [`docs/durable-objects.md`](docs/durable-objects.md). This document describes the implementation where it exists, and the proposal for the later phases. Notes marked **Phase 1** or **Phase 2** describe how the implementation differs from the original proposal or narrows it.

## 1. Goals and non-goals

### Goals

- Implement the [Durable Objects](https://developers.cloudflare.com/durable-objects/) programming model for Workers running in Lavoratore, compatible with the Cloudflare API surface used by applications deployed on Cloudflare:
  - namespaces, IDs and stubs
  - `fetch` and RPC
  - the SQLite storage API, `ctx.storage.sql` and the key-value API
  - alarms, `blockConcurrencyWhile` and Wrangler migrations
- Preserve the defining guarantee: **at most one live instance of each object at any time, across all threads and all pods, with storage that only that instance can write.**
- Work on a single node with no external dependencies, and scale to many pods by using [`@platformatic/coordinator`](https://github.com/platformatic/coordinator) for placement.
- Reuse what Lavoratore already has: Cap'n Web RPC over `MessagePort`, `RpcTarget`-based entrypoints, the `cloudflare:workers` stand-in module, and `ctx.exports`.

### Non-goals (for the first phases)

- WebSockets and the WebSocket Hibernation API. They were added in phase 5, see [§8.4](#84-websockets) and [§16](#16-phased-plan).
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

Running several pods in `local` mode gives each pod its own copy of every object.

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
        "path": "{PLT_DO_STORAGE_PATH}",
        "replica": "{PLT_DO_REPLICA_URL}"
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
      "limits": { "maxQueuedEvents": 1000 },
      "secret": "{PLT_DO_SECRET}"
    }
  }
}
```

| Option | Default | Description |
| --- | --- | --- |
| `bindings` | from Wrangler | Binding name → class name, or `{ className, application }`. |
| `storage.path` | `.lavoratore/durable-objects` | Root folder for object databases and the local registry. Must be on a persistent volume in production, unless `storage.replica` is set. |
| `storage.replica` | — | Replicates every object to Postgres (`postgres://…`) or S3-compatible storage (`s3://bucket/prefix`), see [§9.6](#96-replicated-storage). Phase 4. |
| `storage.replication` | `lavoratore-replication` | ID of the Watt application running `@platformatic/lavoratore-replication`. Phase 4. |
| `placement.type` | `local` | `local` or `coordinator`. |
| `placement.redis` | — | Valkey URL (`coordinator` only). |
| `placement.keyPrefix` | `lavoratore` | Prefix for all Valkey keys. The application ID is appended, see [§7.1](#71-level-1-pod-placement-with-the-coordinator). |
| `placement.memberId` | hostname | Stable identity of this pod. Must survive restarts when using local storage (for example a StatefulSet pod name). |
| `placement.address` | `ws://<hostname>:<listen.port>` | Base URL other pods use to reach this pod's Durable Object listener. |
| `placement.listen` | `{ port: 3043 }` | Internal listener for traffic between pods. Bound by every worker thread with `reusePort`. |
| `placement.strategy` | `least-loaded` | Coordinator allocation strategy for first touch and failover. |
| `placement.caposquadra` | `lavoratore-caposquadra` | ID of the Watt application running `@platformatic/lavoratore-caposquadra`, see [§7.4](#74-pod-member-lavoratore-caposquadra). Phase 3. |
| `placement.ttl` | `30` | Member heartbeat TTL in seconds (coordinator `Member`). |
| `placement.leaseTtl` | `10000` | Object lease TTL in milliseconds, see [§7.2](#72-exclusive-ownership-leases-and-fencing). |
| `placement.orphanPolicy` | `wait` | What to do with objects whose pod is dead, see [§10.3](#103-local-storage-and-pod-failure). |
| `idleTimeout` | `70000` | Milliseconds of inactivity, with no requests in flight and no pending alarm handler, before an instance is evicted. |
| `dormantTimeout` | `60000` | Milliseconds for which the thread keeps the lease of an instance it evicted, see [§10.2](#102-eviction-and-shutdown). `0` releases it at the eviction. |
| `maxDormantObjects` | `10000` | Evicted objects each thread keeps the lease of. |
| `limits` | Cloudflare's | Per-object limits, see [§9.7](#97-limits). `false` disables all of them. Phase 3. |
| `secret` | derived | Key used to derive and validate IDs, see [§6](#6-identity). |

**Phase 2:** the schema accepts every option above except `storage.replica` and `limits`. Bindings to local classes that no migration created fail at startup.

None of these options requires registering anything by hand: Lavoratore registers the pod with the coordinator from them ([§7.1](#71-level-1-pod-placement-with-the-coordinator)). On Kubernetes, `memberId` and `address` usually come from the pod name, exposed through the Downward API as an environment variable.

## 5. API surface

Exposed through `env` and the `cloudflare:workers` module, matching Cloudflare's names and signatures.

### `DurableObjectNamespace` (`env.ROOMS`)

| Method | Notes |
| --- | --- |
| `newUniqueId(options?)` | Random ID. `options.jurisdiction` is accepted and ignored. |
| `idFromName(name)` | Deterministic ID, see [§6](#6-identity). |
| `idFromString(id)` | Validates the MAC and throws `TypeError` for malformed IDs or IDs from another application (see [§6](#6-identity)). |
| `get(id, options?)` | Returns a stub synchronously. `options.locationHint` is ignored. |
| `getByName(name, options?)` | `get(idFromName(name))`. |
| `jurisdiction(name)` | Returns the same namespace. |

### `DurableObjectId`

`toString()`, `toJSON()`, `equals(other)`, `name` (set for IDs created via `idFromName` in the current process, as on Cloudflare).

### `DurableObjectStub`

- `id`, `name`
- `fetch(input, init)`: invokes the `fetch` handler
- Any other property: a Cap'n Web RPC call on the instance, with `RpcTarget` stubs and callbacks, exactly like service bindings today. Calling methods on a returned stub is pipelined (`stub.getCounter().increment()`); reading properties of the instance through the stub is not supported.
- `then` is `undefined`, so a stub can be returned from an `async` function without being awaited as a thenable.

The stub is lazy: nothing is resolved until the first call. Connection reuse, retries on owner changes and reconnection are handled by a per-thread router shared by all stubs (see [§8](#8-request-routing-and-transport)).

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
| `blockConcurrencyWhile(fn)` | Holds incoming events until `fn` settles and returns a promise for its result. If `fn` throws, rejects or exceeds 30 seconds, the instance is reset and waiting callers receive an error. |
| `waitUntil(promise)` | Keeps the instance from being evicted until the promise settles. |
| `abort(reason)` | Evicts the instance immediately. In-flight and queued calls fail with `reason`. |
| `exports` | Loopback bindings, as for Workers. |
| `props` | `{}` (Durable Objects have no props). |
| `acceptWebSocket`, `getWebSockets`, … | The WebSocket Hibernation API, phase 5 ([§8.4](#84-websockets)). |

## 6. Identity

- **Application key:** `appKey = HMAC-SHA256(secret, "durable-objects/<application>")`, where `<application>` is the application hosting the classes. `secret` defaults to `"lavoratore:<application>"`, which makes IDs stable without configuration but forgeable by anyone who knows the application ID. Set `durableObjects.secret` to make them unforgeable.
- **ID:** 32 bytes (64 hex characters) = `body (16 bytes) || mac (16 bytes)`, with `mac = HMAC-SHA256(appKey, body)[0:16]`.
  - `idFromName(name)`: `body = HMAC-SHA256(appKey, "name:" + name)[0:16]` with the top bit cleared
  - `newUniqueId()`: `body = 16 random bytes` with the top bit set, so unique IDs and name IDs never collide (Cloudflare also distinguishes the two kinds)
  - `idFromString(s)`: parse, recompute `mac`, compare in constant time
- **Namespace key ID:** `namespaceKeyId = SHA-256("<application>/<originalClassName>")[0:16 hex]`, where `originalClassName` is the name the class had in the migration which created it. It survives renames ([§12](#12-migrations)).
- **Object key:** the internal storage and lease key is `objectKey = "<application>/<namespaceKeyId>/<id>"`.

**Phase 1: IDs are scoped to the application, not to the class.** The proposal derived a key per class (`HMAC(secret, "<application>/<className>")`), as Cloudflare does. The implementation uses one key per hosting application instead, for two reasons:

- A class renamed by a migration keeps its IDs without the key having to be pinned to the original name.
- Another application binding the class (`script_name`) can derive and validate IDs synchronously, without knowing the migrations of the host or which name the class had when it was created.

The consequences, documented for users, are that `idFromName()` returns the same ID for the same name in two namespaces of the same application (they still address two different objects, since the object key includes `namespaceKeyId`), and that `idFromString()` accepts the IDs of the other namespaces of the same application. Thread placement hashes the ID alone, so same-named objects of two namespaces land on the same thread.

## 7. Placement

### 7.1 Level 1: pod placement with the coordinator

Each pod running the Lavoratore application is a coordinator `Member`, registered by Lavoratore from the `placement` options. Users never call the coordinator: the configuration is the whole interface, which is also what an operator or a Helm chart fills in.

```js
const member = new Member({
  redis: client,                    // shared with the lease and alarm scripts
  keyPrefix: `${keyPrefix}:${applicationId}`,
  memberId,                         // stable pod identity
  address,                          // URL of this pod's Durable Object listener
  ttl,
  getLoad: () => activeInstances
})
```

**Phase 2:** every thread of the application runs the same `Member` and heartbeats every `ttl / 3`. The writes are idempotent, so the record stays alive as long as any thread is. The load is estimated by each thread as its active instances times the number of workers. The member is never deregistered: the record expires `ttl` seconds after the last thread stops, so with `orphanPolicy: wait` a pod that restarts within that time keeps routing warm. Phase 3 moves the members to lavoratore-caposquadra, which heartbeats once per application for the whole pod, see [§7.4](#74-pod-member-lavoratore-caposquadra).

A Durable Object is a coordinator **destination**: `destinationId = objectKey`. The host thread resolves it with a `Registry` sharing the same Valkey client:

```js
const owner = await registry.resolveDestination(objectKey, { claimOnMiss: true, reassignOrphans })
```

- **First touch** (empty set): the strategy picks a live pod, and the coordinator binds it with a Lua script that only succeeds if the set is still empty. Racing first touches from different pods therefore agree on one owner (coordinator 0.5, platformatic/coordinator#51). That pod is now the object's *home*.
- **Hot path** (live pod in the set): Lavoratore caches the owner for 5 seconds, so most calls do no Valkey round trip. Activation always resolves the owner again, bypassing the cache.
- **Failover** (all pods in the set dead): depends on `orphanPolicy` and the storage backend; see [§10.3](#103-local-storage-and-pod-failure). Reassignment uses the same atomic script, and reports the dead pods it replaced, which Lavoratore logs.

Each application gets its own key prefix, so members, destinations and load metrics of different applications never mix.

Since claims are atomic and Lavoratore never adds a pod to a destination it doesn't own, a destination never has more than one pod. The lease ([§7.2](#72-exclusive-ownership-leases-and-fencing)) still provides safety: routing decides where an object should run, and only the lease holder can activate it.

**Phase 2:** the coordinator runs the allocation strategy also when a destination already has its single live pod, which advanced `round-robin` on every lookup and could keep new objects away from some pods. Lavoratore wraps the strategy to return a single candidate directly. platformatic/coordinator#55 fixed it in 0.5.2, and phase 3 removed the wrapper (#7).

### 7.2 Exclusive ownership: leases and fencing

Before an instance is created, its host thread must hold the object lease. The holder is identified as `ownerId = "<memberId>#<workerIndex>#<pid>#<threadId>"`. In local mode `memberId` is the hostname. The process and thread IDs make a restarted worker a different owner from its previous incarnation, so it cannot inherit a lease that is still being released.

**Coordinator mode** (Valkey). Keys, in addition to the coordinator's:

| Key | Type | Purpose |
| --- | --- | --- |
| `<prefix>:do:lease:<objectKey>` | hash `{ owner, token }`, PX TTL | Current lease |
| `<prefix>:do:fence:<objectKey>` | integer | Monotonic fencing counter |
| `<prefix>:do:alarms` | sorted set (score = next attempt) | Alarm index, see [§11](#11-alarms) |
| `<prefix>:do:alarm:<objectKey>` | hash `{ namespace, id, time, retry }` | Alarm details |

Acquire, renew and release are Lua scripts, so each is atomic:

- **acquire(objectKey, ownerId, ttl):** if the lease is absent, `token = INCR fence`, `HSET owner token`, `PEXPIRE ttl`, return token. If held by the same owner, extend and return the existing token. Otherwise return the current owner.
- **renew:** extend only if `owner` matches.
- **release:** delete only if `owner` matches.
- **raiseFence:** when an object database holds a token higher than the one just acquired (because the Valkey counters were lost), move the counter past it and retry the activation. **Phase 2.**

**Local mode.** The same three operations run against `registry.db`, a SQLite file in `storage.path`, inside `BEGIN IMMEDIATE` transactions. SQLite's unix VFS serializes connections correctly across threads of the same process, and the file survives restarts. Each thread renews all its leases with a single statement, which returns the set of leases it still holds.

**Rules:**

- The host renews every `leaseTtl / 3`. If a renewal fails or finds another owner, the host *immediately* evicts the instance: queued and in-flight calls fail with a retryable `OwnershipLost` error, and nothing else is written.
- Each instance tracks `leaseValidUntil = renewedAt + leaseTtl - leaseTtl / 5` by its own clock, where `renewedAt` is when the renewal was sent. The instance checks it, with no network call, at three points: when a write transaction starts, right before it commits, and before the results of an event are released (the output gate). Past that point, in coordinator mode, the instance is reset: the transaction is rolled back and the event fails with `OwnershipLost`. Together with the TTL, this bounds the effect of clock drift and of a blocked event loop that starved the renewal timer: an owner that might have lost its lease never commits or acknowledges anything.
- Renewals are always asynchronous in coordinator mode. Expiry is checked every `leaseTtl / 10`, so an instance whose renewals keep failing is evicted before its lease can expire even when the renewal timer runs late. Under load, event-loop stalls of more than two seconds were observed on worker threads; a stall longer than about half of `leaseTtl` (4.7 seconds with the default of 10 seconds, in the worst case) therefore resets the objects of that thread, and their next calls activate them again. This trades a retry after a long stall for not blocking the thread on Valkey.
- In local mode the registry is a SQLite file on the same thread, so a write past `leaseValidUntil` renews the lease synchronously instead, and fails only if the renewal does.
- **Phase 2** first renewed synchronously in coordinator mode too, on a helper thread per host thread with its own Valkey connection, blocking the host with `Atomics.wait`. It was removed: it is not needed for safety, given the checks above and the fencing token, and it cost a thread and a Valkey connection per worker.
- **Fencing:** on activation the token is checked against and written to the object's database (`_plt_meta.fence`) in a `BEGIN IMMEDIATE` transaction. Every implicit or explicit write transaction reads the stored token right after `BEGIN IMMEDIATE` and aborts if it differs from its own. A paused old owner that wakes up after losing its lease therefore cannot commit, even on a shared volume. With replicated storage the same token guards the object-storage writes (conditional puts).

### 7.3 Level 2: thread placement inside a pod

Inside a pod, the host thread for an object is chosen by **rendezvous (highest random weight) hashing** of the object ID over the application's live workers. Rendezvous hashing moves only the objects of a worker that disappears or appears, and every thread computes the same answer without coordination.

This uses the messaging affinity API added to Watt in phase 0 ([§15.1](#151-platformaticruntime)):

```js
const target = messaging.getWorkerForAffinity(application, id) // { id, application, worker, thread }
messaging.send(application, 'plt:lavoratore:do', payload, { affinity: id, transferList })
```

The caller resolves the owner thread with `getWorkerForAffinity`, then sends the session handshake with the same affinity key, so it reaches that thread. The host checks the same function on every call: a thread that is not the rendezvous winner answers `NotOwner`. While the worker list is not available yet, or does not include the current thread, the host accepts the call and relies on the lease alone.

**Worker-set changes** (restart, scaling the number of workers), observed with `messaging.onWorkersChange`:

- A thread that is no longer the rendezvous winner for some of its active objects drains them: it stops accepting new calls for them (answering `NotOwner`), lets in-flight calls finish for up to `leaseTtl`, evicts them and releases their leases.
- The new winner receives the next call, tries to acquire the lease, and waits with jittered backoff (bounded by `leaseTtl` plus one second) while the old thread drains.
- If a worker crashes, its leases simply expire after `leaseTtl`; calls arriving earlier wait and retry.
- A thread that is stopping keeps its sessions open until it exits, so late calls receive a retryable `NotOwner` instead of a broken session.

### 7.4 Pod member: lavoratore-caposquadra

Implemented in phase 3 (#7). Running a `Member` on every thread works, but it has three costs: each thread reports its own load estimate, so the record flips between estimates; a pod with several Lavoratore applications and many workers sends one heartbeat per thread; and the alarm scheduler is elected per application among the workers. Phase 3 moves the pod's members and the alarm scheduler to lavoratore-caposquadra, a Watt application of its own.

- It runs `@platformatic/lavoratore-caposquadra`, a separate package of the Lavoratore repository. Users declare it once per Watt instance, with one worker, no HTTP server and the `management` grant, which gives it a `ManagementClient` over ITC:

  ```json
  { "id": "lavoratore-caposquadra", "path": "./caposquadra", "management": true }
  ```

  Watt starts it, restarts it and routes to it by name, so, as for the replication application ([§9.6](#96-replicated-storage)), no runtime change is needed. Lavoratore applications in coordinator mode declare it as a dependency, so it starts before them and stops after them.
- **Discovery.** Workers of Lavoratore applications join it with a `join` message when they start, carrying their resolved `placement` options, and the first record is written before the application starts. The options come from the workers rather than from `getApplicationConfig()`, which answers only once a worker has started and returns the configuration before Lavoratore applies its defaults. After a restart, lavoratore-caposquadra lists the running Lavoratore applications with `getApplications()` and asks them for their options.
- **Membership.** It runs one `Member` per Lavoratore application, since each application keeps its own key prefix and strategy ([§7.1](#71-level-1-pod-placement-with-the-coordinator)), and the members share one Valkey connection per URL. The pod sends one heartbeat per application every `ttl / 3`, while at least one worker of the application is running according to `getWorkers()`. When the last one stops, heartbeats stop and the record expires after `ttl`. It is not deregistered, for the same reason as in phase 2.
- **Load.** The load of an application is the sum of `lavoratore_do_active_instances` and `lavoratore_do_hibernated_instances` over its live workers, read with `getMetrics()`, so `least-loaded` sees the real number of active instances. A worker that exits drops out of `getWorkers()`, so a crashed thread leaves no stale load behind.
- **Alarm scheduler.** It polls the alarm index of every Lavoratore application of the pod and claims due alarms as described in [§11](#11-alarms). It dispatches each one through messaging, with the object key as the affinity, to the worker that is the rendezvous winner of the object, which delivers it through the normal routing path.
- Threads keep their own Valkey connection for leases and resolution, which are on the hot path, and keep listening with `reusePort`. Node.js cannot transfer an accepted socket to a worker thread, so a listener in another thread would have to proxy every call between pods through it.
- Without lavoratore-caposquadra in the Watt instance, Lavoratore keeps the phase 2 behavior and logs a warning, so single-node setups and tests don't need it.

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
        S->>L: capnweb session over MessagePort (messaging, affinity = id)
        L-->>S: result
    else owner pod is remote
        S->>P: capnweb session over WebSocket (one per caller thread and remote pod)
        P->>O: forward over MessagePort (affinity = id)
        O-->>P: result
        P-->>S: result
    end
    S-->>W: result
```

- **In-pod calls** use the existing RPC machinery: a Cap'n Web session over a `MessagePort` established through messaging, with affinity routing. **Phase 1:** one session is kept per pair of threads (caller thread, host thread), multiplexing all the objects of the host thread, and re-established when broken. Its remote main object is a `HostGateway` with `invoke(className, id, name, method, ...args)` and `alarm(className, id, scheduledTime, retryCount)`. Calls to objects owned by the calling thread go through a loopback `MessageChannel`, so they are serialized exactly like remote calls.
- **Calls between pods** use Cap'n Web over **WebSocket**. Each caller thread keeps one session per remote member, multiplexing all objects on that pod. Its remote main object exposes the same gateway interface as the in-pod one. The thread that accepted the WebSocket forwards the call to the owner thread over a `MessagePort` session; Cap'n Web forwards stubs across sessions, so this costs one extra in-memory hop. WebSocket (rather than HTTP batch) is required because returned `RpcTarget` stubs and callbacks must outlive a single batch. The server side uses the `ws` package.
- **Phase 2:** the caller thread never resolves the owner pod. It always calls the rendezvous winner in its own pod, which resolves the owner and, if another pod owns the object, forwards the call over its WebSocket session to that pod. The receiving thread forwards it in-pod, marked as *forwarded*. This costs one more in-memory hop for remote calls, and in exchange applications that only call objects of another application need no Valkey settings, and the owner cache lives in one place per pod. Every thread listens on `placement.listen` with `reusePort`, which requires Linux.
- **`stub.fetch(request)`** is a regular RPC call. Cap'n Web serializes `Request` and `Response` with streaming bodies.

### 8.2 Ownership errors and retries

| Error from the owner side | Code | Caller action |
| --- | --- | --- |
| `NotOwner { owner }` | `PLT_LAVORATORE_DO_NOT_OWNER` | Re-resolve the owner and retry |
| `Misrouted { owner }` (phase 2: a forwarded call reached a pod that does not own the object) | `PLT_LAVORATORE_DO_MISROUTED` | The forwarding pod invalidates its cached owner and retries; the receiving pod never forwards again, so calls cannot bounce between pods |
| `OwnershipLost` (lease lost mid-call) | `PLT_LAVORATORE_DO_OWNERSHIP_LOST` | Retry after re-resolving if the call had not started; otherwise fail with the error (it may have had side effects) |
| Session cannot be established | — | Retry, unless the target application does not host Durable Objects |
| Session broken (pod or thread died) | — | Re-resolve on the next call; the current call fails |
| Owner unavailable (`orphanPolicy: wait`, or Valkey unreachable) | `PLT_LAVORATORE_DO_UNAVAILABLE` | Propagate |
| Instance aborted | `PLT_LAVORATORE_DO_ABORTED` | Propagate |
| `Overloaded` (queue limit) | — | Propagate, as on Cloudflare (phase 3, see [§9.7](#97-limits)) |

Retries only happen when the call has provably not started executing on an instance: owners set `notStarted: true` on rejections that happen before dispatch, and only those are retried.

**Phase 1:** instead of retrying once, the router retries with jittered exponential backoff (starting at 10 ms) until a deadline of `2 × leaseTtl`, which covers the time an object needs to drain from its previous owner or for a crashed owner's lease to expire.

### 8.3 Internal listener security

The listener between pods must not be exposed publicly. In addition, every WebSocket upgrade must carry `Authorization: Bearer <HMAC(secret, memberId, timestamp)>`, validated with a short clock window. mTLS can be layered on through the standard `server.https` options.

**Phase 2:** the key is derived from `durableObjects.secret` (`HMAC(secret, "cluster/<application>")`), the member ID travels in `x-lavoratore-member`, and tokens are accepted for 60 seconds on either side of the receiver's clock. Sessions send a ping every 5 seconds and are dropped when a pong is missed, so a pod that disappears without closing its connections is detected quickly. Errors that cross a session carry only the message of their cause: Cap'n Web never finishes serializing an error with a cyclic `cause`, which Valkey client errors have.

### 8.4 WebSockets

**Phase 5.** Workers accept WebSockets as in workerd: the upgrade request reaches the `fetch` handler, which returns a 101 `Response` carrying an end of a `WebSocketPair`. The capability handles the `upgrade` event of the HTTP server of the application, and completes the handshake with `ws` once the handler returned such a response.

- **Shim.** `lib/shims/websocket.js` implements `WebSocketPair` and the WebSocket class of its ends, and installs a `Response` constructor in the Worker thread which accepts `{ status: 101, webSocket }`. It is a function sharing the prototype of the original `Response` rather than a subclass, because Cap'n Web recognizes Responses by their exact prototype, and so do `Response.json()` and `fetch()` results: every Response keeps the original prototype, and 101 responses are created with status 200 and an own `status` property.
- **Durable Objects.** Cap'n Web cannot carry a 101 Response. When the `fetch` handler of an object returns one, the owner sends `{ status, statusText, headers, socket }` instead, where `socket` is an `RpcTarget` around the end of the pair, with `send(data)`, `close(code, reason, wasClean)` and `subscribe(listener)`. The stub on the caller passes an `RpcTarget` listener with `message`, `close` and `error`, and returns a 101 Response whose `webSocket` is the end of a local pair wired to the remote one. The network connection stays on the thread which received the upgrade.
- **Broken sessions.** When the session of the caller breaks, Cap'n Web disposes the exports of the session, so the owner sees the socket disposed and closes its end with 1006. The reverse does not propagate through intermediaries: a stub proxied by a thread whose session to the owner broke is not reported as broken to the caller. Every thread which forwards the result (the router of the caller and of a forwarding member, and the cluster node) wraps the socket in a relay, which closes the listener with 1006 when its own session to the next hop breaks.
- **Lifecycle.** Sockets accepted inside an object (`ws.accept()` in the async context of the instance) are tracked by the instance: they keep it from being evicted when idle, and are closed with 1012 when it is evicted or reset. Their listeners run in the async context of `accept()`, so the output gate applies to the messages they send and to their `fetch()` requests. The global `WebSocket` of the Worker thread is a subclass of the client of Node.js whose `send()` and `close()` wait for the output gate of the object running the caller, in order, so the client is gated too.
- **Hibernation.** `ctx.acceptWebSocket()` accepts the server end in a mode where its events go to a `HibernationRecord` kept by the host per object, rather than to listeners. The record outlives the `Instance`: it holds the sockets (attachments are stored on them, serialized with `v8.serialize`), their tags, the automatic response and the event timeout. Automatic responses are answered by the record. Other events are delivered by the host through `Instance.dispatch`, after activating the object if needed; activations are chained per record, so the events start in order. An idle instance whose record has open sockets is evicted as usual, but the host replicates its last writes without releasing the lease, and renews the lease with those of the active instances, so the next event lands on this thread. Any other eviction, the rebalancing of a hibernated object, a lease lost while hibernated and shutdown close the sockets with 1012 and drop the record; a hibernated record whose last socket closes is woken to deliver `webSocketClose`, then evicted normally, which releases the lease. Hibernated objects are counted by `lavoratore_do_hibernated_instances`, which lavoratore-caposquadra adds to the load of the member.
- **Not supported:** upgrades through service bindings, which use the mesh network of Watt, and through dynamic Workers, whose responses also cross Cap'n Web.

## 9. Storage

### 9.1 Layout

Each object gets one SQLite database, opened with the built-in `node:sqlite` (`DatabaseSync`):

```
<storage.path>/
  registry.db                       # local mode: leases and alarm index
  <application>/<namespaceKeyId>/<id[0:2]>/<id>.sqlite
```

Pragmas: `journal_mode=WAL`, `foreign_keys=ON`, and `synchronous=FULL` for local storage (the output gate relies on locally durable commits). With replicated storage, `storage.synchronous` defaults to `NORMAL` and can be set to `FULL`.

Reserved tables, following Cloudflare's reserved `_cf_` prefix:

| Table | Purpose |
| --- | --- |
| `_cf_KV(key TEXT PRIMARY KEY, value BLOB)` | Key-value API |
| `_plt_meta(key TEXT PRIMARY KEY, value)` | Fencing token and alarm time |

User SQL may not touch tables starting with `_cf_` or `_plt_`: `exec` rejects such statements with `not authorized: SQLITE_AUTH`. Transaction statements (`BEGIN`, `COMMIT`, `SAVEPOINT`, …) are rejected with the same message Cloudflare uses, pointing to the transaction APIs.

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

- The first write in a turn opens an implicit `BEGIN IMMEDIATE`, followed by the fencing check of [§7.2](#72-exclusive-ownership-leases-and-fencing).
- A microtask scheduled at that point issues `COMMIT`, unless an explicit transaction is still open. Writes are atomic per turn, and a turn costs one fsync instead of one per statement.
- `transactionSync` uses a `SAVEPOINT` inside the implicit transaction, and rolls back to it when its callback throws.
- If a write or commit fails, the instance is reset: pending writes are discarded, and the next call activates a new instance.

### 9.4 Input and output gates

Each instance has a context tracked with `AsyncLocalStorage`.

- **Input gate:** a new event (RPC call, `fetch`, alarm) is not started while a `blockConcurrencyWhile` callback or an explicit `transaction()` is pending, while an implicit transaction is open, or while an asynchronous storage operation (`ctx.storage.get()` and the like) is in progress. Asynchronous storage operations keep the gate closed until the next `setImmediate`, so the continuation of the `await` runs before any other event. Since storage calls are synchronous underneath, this reproduces Cloudflare's guarantee that storage operations never interleave with other events. Events can still interleave at other `await` points, such as `fetch()`.
  - **Phase 1:** waiting events re-check the gate synchronously right before starting, rather than being resumed by a single promise, so releasing the gate starts exactly one event and the others go back to waiting.
- **Output gate:** RPC results and `fetch` responses produced by an instance are released only after the pending writes have committed. Outgoing `fetch()` calls made from inside an instance wait for the same commit: a wrapper installed around `globalThis.fetch` checks the `AsyncLocalStorage` context to do this. With local storage, the commit happens in a microtask, so the gate costs almost nothing. With replicated storage ([§9.5](#95-storage-backends)) it waits for replication.
  - Calls made from inside an instance to other Durable Objects (RPC and `stub.fetch()`) and through service bindings go through the same gate (`lib/durable/gate.js`), added after phase 5: the stubs of namespaces and service bindings check the `AsyncLocalStorage` context when a call is made. With local storage the pending writes are committed synchronously and the call leaves at once, so service binding calls keep Cap'n Web pipelining; when replication is pending, the call is issued once the writes are replicated, and its result is pipelined by Lavoratore, as for Durable Object stubs. Calls chained on a stub's result (`stub.getCounter().increment()`) are gated too, but calls on a stub the caller already awaited are plain Cap'n Web calls and are not held.

### 9.5 Storage backends

| Backend | Phase | Durability | Survives loss of the pod |
| --- | --- | --- | --- |
| `local` | 1 | fsync on the pod's volume | Only if the volume survives (for example a StatefulSet PVC re-attached to the pod with the same `memberId`) |
| `replicated` | 4 | Each turn's changes are uploaded to Postgres or S3-compatible storage before the output gate opens; periodic snapshots | Yes. A new owner restores the object before activating it. |

The `replicated` backend is enabled by `storage.replica`, a `postgres://` or an `s3://bucket/prefix` URL. With S3, the `endpoint`, `region` and `forcePathStyle` query parameters configure S3-compatible stores (path-style by default with an endpoint), and credentials come from the standard AWS chain: URLs with credentials are rejected. The replication thread keeps one Postgres pool or one S3 client per URL. It builds on [`@platformatic/sqlite-js-stream`](https://github.com/platformatic/sqlite-js-stream), the Node.js port of Litestream, instead of a shipper written for Lavoratore. It is a later phase because it is the largest piece of work, and the other phases are useful without it.

### 9.6 Replicated storage

sqlite-js-stream reads a database's `-wal` file directly, turns the committed pages since its last position into an immutable, checksummed LTX file tagged with the next transaction ID (TXID), and uploads it through a `ReplicaClient`. Restore replays the latest level-9 snapshot plus the later LTX files. It works next to any SQLite driver, through its own read-only connection, which is what Lavoratore needs: the host keeps writing through its `DatabaseSync` connection, and replication never shares it.

**Layout.** Every object has its own replica, under `<application>/<namespaceKeyId>/<id>/` of the replica URL, so objects never share LTX files (sqlite-js-stream requires one prefix per database). The local file becomes a cache of the replica, so `storage.path` can be an `emptyDir`.

**Write path.** For each committed turn ([§9.3](#93-write-coalescing)):

1. The implicit transaction commits to the local WAL. `NORMAL` skips the per-commit WAL sync; `FULL` still performs it.
2. The host asks the replication thread of the pod to `sync()` the object. The replication thread builds the LTX file from the WAL and uploads it as a fenced write (below).
3. The output gate opens when the upload is acknowledged. RPC results, `fetch` responses, outgoing `fetch()` calls and calls to other objects and service bindings made after that turn are released only then, so every acknowledged write is in the replica. `ctx.storage.sync()` resolves at the same point.

At most one `sync()` per object is in flight. Turns that commit meanwhile wait for the next one, which covers all of them (group commit), so a busy object costs one upload per round trip rather than one per turn. Reads and later turns are not blocked: only the release of outputs waits, as on Cloudflare.

**Replication thread.** There is one per pod, shared by all the Lavoratore applications of the pod. It runs the CPU-heavy work (WAL parsing, LZ4 compression, compaction and snapshots) off the threads that run the objects, as sqlite-js-stream recommends, and the uploads, which are asynchronous I/O.

- It is a Watt application with one worker and no HTTP server, running `@platformatic/lavoratore-replication`, a separate package of the Lavoratore repository. Users declare it in the runtime configuration, with the ID `lavoratore-replication` or the one set in `storage.replication`. Watt starts it, restarts it and routes to it by name, so no runtime change is needed.
- Hosts call it through Watt messaging (`activate`, `sync`, `release`, `deleteNamespace`). Requests carry the database path, the replica URL with the object prefix, and the lease token.
- Lavoratore applications with a replica declare it as a dependency, so it starts before them and stops after them, and the last writes of the objects are replicated during shutdown.
- It keeps one replica client per replica URL, shared by all the objects, and one sqlite-js-stream `DB` per active object, closed when the host reports the eviction. The host and the replication thread open the same file; SQLite's locking keeps them consistent, and sqlite-js-stream only reads the database and the WAL.
- Syncs come first. Compaction and snapshots run one object at a time, between syncs, so a turn waits for at most one compaction step besides its own upload.
- A single thread caps the replication CPU of the pod. Group commit keeps the per-turn work small, so this should not matter except on pods with many busy objects; `lavoratore_do_replication_queue_seconds`, registered in the Prometheus registry of the replication application, shows it, and the thread count can become an option later.
- If the thread exits, Watt restarts it. The syncs in flight fail, and so do their turns, with an `Unavailable` error: their uploads might or might not have landed, so the instances are reset and restored from the replica on the next call.

**Checkpoints.** The host disables `wal_autocheckpoint` and checkpoints itself between turns, only after a `sync()` uploaded everything in the WAL and once the WAL is larger than 4 MiB. sqlite-js-stream then continues incrementally from the restarted WAL ([§15.3](#153-platformaticsqlite-js-stream)). The checkpoint is split across the two threads:

1. When the WAL is larger than 4 MiB as a replication starts, the host sends `sync({ path, checkpoint: true })`. The replication thread runs `prepareCheckpoint()` instead of `sync()`: it uploads the WAL and returns a JSON checkpoint token. It does not queue the snapshot this sync makes due, so that the snapshot's read transaction does not keep the checkpoint from completing; the next sync queues it.
2. When the reply arrives, if no commit happened since the replication started and no transaction is open, the host calls `runCheckpoint(db, token, 'TRUNCATE')` synchronously on the object's `DatabaseSync`, its only writer, with `busy_timeout` set to 0. Since at most one replication per object is in flight and the call is synchronous, no `sync()` runs between the two steps.
3. `runCheckpoint` returns false when the checkpoint was busy or a commit landed in between. That is not an error: the next sync resumes in the old WAL, or uploads a snapshot if the WAL was reset. The host never runs `PRAGMA wal_checkpoint` itself.

**Fencing.** The lease token of [§7.2](#72-exclusive-ownership-leases-and-fencing) is also the replica's *generation*:

- On activation, the new owner first registers its token with the replica, which fails if a higher one is already registered. Only then does it restore, so no older owner can upload anything that the restore would miss.
- Every LTX upload carries the token, and the replica rejects it if a higher token is registered. A rejected upload fails the turn with `OwnershipLost` and resets the instance; since its outputs were never released, nothing it did was acknowledged.
- The LTX file of a given TXID can be written only once, which also rejects two uploads racing on the same position.

sqlite-js-stream's own `Leaser` elects a primary with a time-based lease, which is the right model for a standby database but not for this: Lavoratore already has a lease, and needs every write to be fenced. This is the second change listed in [§15.3](#153-platformaticsqlite-js-stream).

**Postgres.** A Postgres `ReplicaClient` makes fencing a transaction instead of a protocol:

```sql
CREATE TABLE plt_ltx_generations (prefix TEXT PRIMARY KEY, generation BIGINT NOT NULL);

CREATE TABLE plt_ltx_files (
  prefix TEXT NOT NULL, level SMALLINT NOT NULL,
  min_txid BIGINT NOT NULL, max_txid BIGINT NOT NULL,
  size BIGINT NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (prefix, level, min_txid, max_txid)
);

CREATE TABLE plt_ltx_chunks (
  prefix TEXT NOT NULL, level SMALLINT NOT NULL,
  min_txid BIGINT NOT NULL, max_txid BIGINT NOT NULL, seq INT NOT NULL,
  data BYTEA NOT NULL,
  PRIMARY KEY (prefix, level, min_txid, max_txid, seq)
);
```

- Registering a generation is an upsert that only raises it: `INSERT … ON CONFLICT (prefix) DO UPDATE SET generation = EXCLUDED.generation WHERE plt_ltx_generations.generation <= EXCLUDED.generation`, failing when no row is affected.
- An upload runs in one transaction: `SELECT generation … FOR SHARE`, compare with the writer's token, insert the file row (the primary key rejects a duplicate TXID) and its chunks. A generation registered by a new owner waits for the uploads in flight, and the following ones fail.
- Files are split into chunks of 1 MiB, so level-9 snapshots of large objects stay within comfortable row sizes and are streamed in both directions.
- Deployments that already run Postgres need no new service, and the database is often closer to the pods than object storage, which keeps the output gate short.
- Deletions (retention, compaction) are fenced in the same way since sqlite-js-stream 0.3.0, so retention is enabled by default.

**S3.** `@platformatic/sqlite-js-stream-s3` 0.3.0 fences with a per-replica `generation.json` updated with `If-Match`, uploads with `If-None-Match: *` that carry their generation as metadata, and a check of the generation right after each upload:

- `registerGeneration(token)` raises the generation, then records a fence `(token, T)` at the replica's latest TXID before it resolves. Lavoratore restores only after that, as with Postgres. Listings ignore the files of lower generations that end above a later fence, so an upload that lands after the takeover is never restored.
- A former owner learns that it was superseded right after its upload, and its turn fails with `OwnershipLost` as with Postgres. Once superseded, the sqlite-js-stream `Replica` fails every later operation without reaching S3.
- Deletions are best effort: the generation is checked right before each `DeleteObjects` request, but a former owner that pauses between the check and the request can still delete files after the takeover, for example level-0 files covered by a compacted file that the new fence hides, which leaves a gap for a later restore. Retention is therefore off by default with S3 (the `retention` option of the replication application): snapshots still run, and restores read the latest snapshot and the files after it, but nothing is deleted, so storage grows with every change. Users who prefer bounded storage can enable it and accept the window, which needs a pause longer than the lease at that exact point.
- Since sqlite-js-stream 0.11.0, the level-0 files, which hold the writes as they are uploaded, are the exception: each is named after the generation of its writer (`<minTXID>-<maxTXID>.g<generation>.ltx`), so it is uploaded with no condition and no metadata, and a small one is stored compressed. S3 answers the upload of an object of 172 bytes or less sooner, and the file of a small write fits. The requests of a write are signed and sent without the request stack of the AWS SDK. A version before this one does not read these files.
- The store must honor conditional writes. AWS S3 and RustFS do. The MinIO release tested (2025-05-24) accepts `If-Match` on a missing object, and MinIO no longer publishes container images, so the CI uses RustFS.

**Restore.** During activation, after acquiring the lease and registering the generation:

- If the local file's replicated position (recorded next to it) equals the replica's latest TXID, it is used as is. This is the common case for objects that stay on their pod.
- Otherwise the object is restored to a temporary file and renamed into place before the database is opened. An object with no replica files starts empty.
- The fencing check of [§7.2](#72-exclusive-ownership-leases-and-fencing) then runs as usual.

**Compaction, snapshots and retention** run in the replication thread for active objects (sqlite-js-stream's compaction levels, a level-9 snapshot every 24 hours or every 1,000 TXIDs, whichever comes first), and once more when an instance is evicted, so idle objects need no background work. Retention keeps the files needed to restore the latest snapshot (by default only with Postgres, see S3 above); point-in-time recovery (`getBookmarkForTime`) can later be built on longer retention.

**Phase 4:** on eviction, `release` uploads the last changes and returns, so the host releases the lease without waiting for the snapshot. If the object changed since its last snapshot, the snapshot and the retention are queued with the other maintenance work, and the replication thread keeps the object's sqlite-js-stream `DB` open until they are done. The snapshot is a fenced upload: if a new owner registered its token in the meantime, it is rejected and the new owner is in charge of the replica. If the object is activated again on the same pod first, the activation closes the `DB` and the snapshot is skipped. The replication application, which stops after the Lavoratore applications, finishes the queued snapshots before stopping, so the snapshots of the objects evicted at shutdown are taken too.

**Failover.** With a replica, the safe `orphanPolicy` is `restore` ([§10.3](#103-local-storage-and-pod-failure)), which becomes the default: objects of a dead pod are reassigned, and the new owner restores them. `wait` and `reassign` keep their meaning.

**Deleted classes.** `deleted_classes` migrations also delete the replica prefixes of the namespace ([§12](#12-migrations)). **Phase 4:** the host sends `deleteNamespace` with the prefix `<application>/<namespaceKeyId>/` and the migration tag. The replication thread inserts `(prefix, tag)` into `<tablePrefix>_deletions` and, in the same Postgres transaction, lists the replicas under the prefix (sqlite-js-stream has no listing API, so it reads `plt_ltx_files` and `plt_ltx_generations`), deletes each one with the client's `deleteAll()`, and deletes their generations. A concurrent deletion waits on the primary key and finds it done, so each deletion happens once for all the pods, and never again for a class created again later with the same name, even by a pod that starts with empty storage and replays every migration.

With S3, the replication thread first checks for a marker object, `<prefix>/.lavoratore/deletions/<application>/<namespaceKeyId>/<tag>`. If it is missing, it lists the replicas under the namespace with `ListObjectsV2` and a `/` delimiter, deletes each one with `deleteAll()` and then its `generation.json`, which `deleteAll()` keeps and which would make a new object with the same ID fail to register a lower lease token, and finally writes the marker with `If-None-Match: *`. Only the writer of the marker reports the deletion. S3 cannot check the marker and delete in one step, so some races remain: pods starting at the same time can all delete (harmless, the deletion is idempotent), and a pod that finds no marker and then pauses until the class was created again and replicated by other pods deletes the new replicas too, which needs the migration creating the class again to be deployed while the one deleting it is still starting.

### 9.7 Limits

Phase 3 (#8), enabled by default. Applications tested on Cloudflare must not start failing only in production after deploying to Lavoratore, and the reverse matters as much: an object that grows past what Cloudflare allows should fail in development too. The defaults are the limits of SQLite-backed Durable Objects:

| Limit | Default | Enforcement | Error |
| --- | --- | --- | --- |
| `maxStorageBytes` | 10 GB | `PRAGMA max_page_count` | `database or disk is full: SQLITE_FULL`; reads and deletes keep working |
| `maxValueBytes` (key-value API, key plus value) | 2 MB | Checked before writing | `RangeError`, as today |
| `maxRowBytes` (row, string or BLOB) | 2 MB | `DatabaseSync.limits.length`, plus a check on bound values | SQLite's `string or blob too big` |
| `maxStatementLength` | 100 KB | `DatabaseSync.limits.sqlLength` | SQLite's error |
| `maxBoundParameters` | 100 | `DatabaseSync.limits.variableNumber` | `too many SQL variables` |
| `maxColumns` | 100 | `DatabaseSync.limits.column` | SQLite's error |
| `maxFunctionArguments` | 32 | `DatabaseSync.limits.functionArg` | SQLite's error |
| `maxLikePatternLength` | 50 bytes | `DatabaseSync.limits.likePatternLength` | SQLite's error |
| `maxQueuedEvents` | 1,000 | Events waiting at the input gate of an instance | `Durable Object is overloaded. Too many requests queued.` |
| `maxQueueTime` | 30 s | Age of the oldest waiting event | `Durable Object is overloaded. Requests queued for too long.` |

- `node:sqlite` exposes SQLite's run-time limits as `DatabaseSync.limits` from Node.js 24.15, so most limits are SQLite's own, with SQLite's messages, exactly as on Cloudflare. Lavoratore requires Node.js 24.15 or later for this reason.
- Overload errors have `overloaded: true` and are never retried by the router, following Cloudflare's guidance that retrying adds load to an overloaded object. The two queue limits are Lavoratore's choice: Cloudflare does not publish its thresholds, only the soft limit of 1,000 requests per second per object.
- `limits: false` disables all of them, and each one can be changed or set to `null` individually, for example to run objects larger than 10 GB.
- CPU time per event (30 s on Cloudflare) is not enforced: a worker thread cannot be preempted without terminating it and every other object on it. Lavoratore reports it instead as the `lavoratore_do_event_cpu_seconds{namespace}` histogram, so outliers are visible. It is the CPU time of the thread (`process.threadCpuUsage()`) during the synchronous part of the handler, up to its first `await`: events interleave at their awaits, so the time spent after one cannot be attributed to an event without async hooks on every promise, and the histogram is a lower bound. Long synchronous runs, which block the thread and which Cloudflare would stop, are measured in full.
- Events rejected by the queue limits are counted by `lavoratore_do_overloaded_total{namespace,reason}`, with the reason `queued_events` (`maxQueuedEvents`) or `queue_time` (`maxQueueTime`).
- Limits per account (total storage) and on outgoing connections are not applicable.

## 10. Lifecycle

### 10.1 Activation

1. A call arrives at the thread chosen by rendezvous hashing. The thread validates the class name (or one of its previous names) and the ID, and answers `NotOwner` if it is not the rendezvous winner or is shutting down.
2. In coordinator mode, the thread resolves the owner pod again, bypassing the cache ([§7.1](#71-level-1-pod-placement-with-the-coordinator)). If another pod owns the object, it forwards the call there, or answers `Misrouted` if the call was already forwarded.
3. It acquires the lease. If another owner holds it, it waits and retries (draining case) for up to `leaseTtl` plus one second, then answers `NotOwner`.
4. It opens (or restores, [§9.6](#96-replicated-storage)) the database, verifies the fencing token and writes the new one. If the database holds a higher token, it raises the fencing counter past it and retries the activation. If the database has an alarm with no entry in the alarm index, the entry is rebuilt.
5. It runs the constructor with the input gate closed, honoring any `blockConcurrencyWhile`.
6. It delivers the waiting events.

Concurrent first calls for the same object on the same thread share a single activation. A call for an instance that is being evicted waits for the eviction to finish and activates a new instance.

**Phase 1:** migrations are applied once per application when the hosts start ([§12](#12-migrations)), not per object at activation.

### 10.2 Eviction and shutdown

- **Idle eviction:** after `idleTimeout` with an empty queue, no in-flight calls, no pending `waitUntil` and no running alarm handler, the host commits and closes the database. It keeps the lease for `dormantTimeout` more, renewing it: the object is dormant, and a call which wakes it on the same thread after a clean release skips the acquisition of the lease and the verification of the replica, see [dormant objects](docs/design/dormant-objects.md). The lease is released when that time is over, when the object is moved, and when the member drains or stops. The destination binding is **kept**: it records where the object's data lives (with local storage) and keeps routing warm.
- **Graceful shutdown** (application stop, worker restart, pod termination):
  1. Stop accepting new calls (`NotOwner` with no hint, so callers re-resolve).
  2. Let in-flight calls finish for up to `leaseTtl` milliseconds (the lease is renewed meanwhile).
  3. Evict all instances and release their leases.
  4. The member record is not deregistered: it expires after `ttl`, and destination bindings are kept, so with local storage the objects come back to this pod when it returns. **Phase 2:** calls between pods follow the same order: the pod stops accepting new sessions, lets the calls it received finish, then closes its own sessions to other pods.
- **Crash:** leases expire after `leaseTtl` and the member record after `ttl`. Calls in between fail and are retried by callers.

### 10.3 Local storage and pod failure

With local storage, an object's data lives on its home pod's volume. Moving it to another pod while the home pod is down would start the object with empty storage, which is silent data loss. `orphanPolicy` makes this explicit:

| Policy | Behavior when every pod in the destination set is dead |
| --- | --- |
| `wait` (default) | `resolveDestination(…, { reassignOrphans: false })`. Calls fail with `Unavailable` until the home pod comes back with the same `memberId` and volume. This is the right choice for StatefulSets with persistent volumes. |
| `reassign` | `reassignOrphans: true`. The object restarts on a new pod with **empty** storage. Only for objects used as caches or coordination points. Logged as a warning on every reassignment. |
| `restore` | Requires the `replicated` backend, where it is the default. Reassigns, and the new owner restores the object from the replica ([§9.6](#96-replicated-storage)). |

With `wait`, no object is ever activated without its data, and the lease and fencing token still prevent two pods from running it.

## 11. Alarms

- `setAlarm(time)` writes `_plt_meta.alarm` in the object's database, in the same transaction as the turn's other writes, and upserts the alarm index entry after commit. `deleteAlarm()` removes both. `getAlarm()` reads the database.
- **Index:** a Valkey sorted set (`<prefix>:do:alarms`, member = `objectKey`, score = time of the next attempt) plus one hash per alarm (`<prefix>:do:alarm:<objectKey>`, with the scheduled time and the retry count) in coordinator mode, or a table in `registry.db` in local mode. **Phase 1:** each local entry stores the scheduled `time`, the time of the next attempt (`due`), the `retry` count and a `claimed_until` timestamp. Keeping `time` and `due` apart lets retries move the next attempt without losing the scheduled time or the retry count. Setting the alarm again resets the retries and the claim.
- **Scheduler:** every pod leader polls the index (at most every second, or earlier when an alarm is due sooner than that). It claims due entries atomically, moving them to a *claimed* state for `max(3 × leaseTtl, 30 s)`, and delivers each through the normal routing path as an internal `alarm` event. Routing makes sure the alarm runs on the owner, activating the object if needed. If the owner crashes, the claim expires and the alarm is delivered again. **Phase 1 and 2:** the pod leader is the worker of the application with the lowest index, as reported by `messaging.getWorkers`; in coordinator mode every pod runs one, and the atomic claims make them share the work. Phase 3 moves the scheduler to lavoratore-caposquadra, one per pod for all the applications ([§7.4](#74-pod-member-lavoratore-caposquadra)).
- **Execution:** the owner invokes `alarm({ retryCount, isRetry })` with the input gate semantics of a regular event. On success it clears `_plt_meta.alarm` unless the handler set a new one, then removes the index entry. On failure it retries with exponential backoff, starting at 2 s and doubling, up to 6 retries, as on Cloudflare, then gives up and logs.
- **Guarantees:** at least once. An alarm may run twice if an owner crashes after the handler ran but before the index was updated, which matches Cloudflare. Alarms survive restarts because the index is persistent. **Phase 1:** a missing index entry is rebuilt from the object database when the object is activated.
- **Rebuild command:** `wattpm <application>:durable-objects:rebuild-alarms` rebuilds the entries of the objects that are never activated, after the index is lost. Lavoratore exports `createCommands()`, which is how Watt capabilities add commands to wattpm (as `@platformatic/db` does with its migrations), so the command resolves the configuration of the application exactly as its threads do, environment variables included. It scans the databases of the hosted classes under `<storage.path>/<application>/<namespaceKeyId>/`, reads `_plt_meta.alarm` with a read-only connection, and adds the missing entries with an insert-if-absent (`ON CONFLICT DO NOTHING` locally, a Lua script checking the alarm hash in Valkey). Since it never overwrites an entry, it is safe while the application runs: the hosts keep the entries of their objects current, and an entry which became stale between the read and the insert (the object deleted or moved its alarm meanwhile) is corrected when it is delivered, since the owner compares it with the alarm of the object first. With the coordinator placement each Watt instance scans its own volume, so the command runs on every instance; with replicated storage, only the objects with a local copy are found.

## 12. Migrations

Wrangler `migrations` are replayed in order at startup to compute the hosted classes, their original names and their previous names. The last applied tag is recorded per application in the registry (`registry.db`, and since the exports work in the catalog of the classes, see [docs/design/exports-lifecycle.md](docs/design/exports-lifecycle.md)), under the registry's write lock, so each migration is applied once even when several threads start together:

| Directive | Handling |
| --- | --- |
| `new_sqlite_classes` | Registers the class. Required for new classes. |
| `new_classes` (key-value-backed) | Accepted. Backed by the same SQLite implementation; `ctx.storage.sql` throws for these classes, as on Cloudflare. |
| `renamed_classes` | The namespace key ID is preserved across the rename, so IDs and data are unchanged. Only the class lookup changes. The previous names stay valid aliases, so bindings in other applications can keep using them. |
| `deleted_classes` | Deletes the namespace's databases (`<storage.path>/<application>/<namespaceKeyId>`) and alarm index entries, logging a warning. With a replica, also deletes the namespace's replica prefixes ([§9.6](#96-replicated-storage)). |
| `transferred_classes` | Not supported (throws at startup). |

**Phase 2:** migrations stay recorded in each pod's `registry.db`, since every pod deletes the data on its own volume; in coordinator mode the alarm entries of deleted namespaces are also removed from Valkey. The proposed refusal while other pods run instances is not needed with local storage: the data of a pod is only reachable through that pod. **Phase 4:** replicas are shared by the pods, so their deletion is recorded in the replica rather than in `registry.db`. At every start, each thread asks the replication application to delete the replicas of the classes deleted by the applied migrations; the replication thread remembers the deletions it saw, so only the first request of a pod reaches Postgres, and the deletion itself happens once per migration across all the pods. A failed deletion fails the start of the application and is retried at the next one, and the pod that deleted the replicas logs a warning.

Startup fails if a binding references a local class that no migration created, if a migration renames or deletes a class that does not exist, or if a class is created twice, mirroring Wrangler's validation. If the last applied tag is no longer in the list, a warning is logged and nothing is applied.

## 13. Cross-application namespaces

A binding with `script_name` (or `application`) points to a class exported by another Lavoratore application in the same Watt app. The namespace is *hosted* by the target application:

- IDs are derived with the target's application key ([§6](#6-identity)), so both sides compute the same IDs. If the target sets a `secret`, the calling application must set the same one.
- The binding can use the class's current name or any name it had before a rename.
- Placement uses the target's key prefix, members and workers. In-pod calls go through messaging to the target application with affinity. Calls between pods go to the target's listener on the owner pod.
- The calling application only needs the binding. It never opens the target's storage.

## 14. Observability

Metrics, registered in the application's Prometheus registry:

| Metric | Type |
| --- | --- |
| `lavoratore_do_active_instances{namespace}` | gauge |
| `lavoratore_do_activations_total{namespace}` | counter |
| `lavoratore_do_evictions_total{namespace,reason}` | counter (`idle`, `shutdown`, `rebalance`, `lease_lost`, `abort`, `error`) |
| `lavoratore_do_calls_total{namespace,result}` | counter |
| `lavoratore_do_call_duration_seconds{namespace}` | histogram |
| `lavoratore_do_routing_total{result}` | counter (`local`, `remote`, `not_owner_retry`, `unavailable`) |
| `lavoratore_do_lease_acquire_wait_seconds` | histogram |
| `lavoratore_do_storage_bytes{namespace}` | gauge (computed on scrape) |
| `lavoratore_do_alarm_lag_seconds` | histogram |
| `lavoratore_do_event_cpu_seconds{namespace}` | histogram (CPU time of the synchronous part of each event, [§9.7](#97-limits)) |
| `lavoratore_do_overloaded_total{namespace,reason}` | counter (`queued_events`, `queue_time`) |

All metrics are implemented; the `remote` routing result was added in phase 2. `active_instances` and `storage_bytes` are computed when the metrics are collected. Phase 3 added `event_cpu_seconds` and `overloaded_total`; phase 4 adds `lavoratore_do_replication_seconds{namespace}` (histogram of the wait at the output gate), `lavoratore_do_replication_queue_seconds` (histogram of the time a sync waits in the replication thread, registered by the replication application) and `lavoratore_do_restores_total{namespace}`.

Logs carry `objectKey`. OpenTelemetry spans wrapping stub calls (client) and instance dispatch (server), with the context propagated through Cap'n Web call metadata, are not implemented yet.

## 15. Required changes outside Lavoratore

### 15.1 `@platformatic/runtime`

Done in Watt 3.75.0 (phase 0):

- **Messaging affinity:** `messaging.send(app, name, msg, { affinity, transferList })` selects the worker by rendezvous hashing of `affinity` over the application's workers instead of round robin. `messaging.getWorkerForAffinity(app, key)` returns the worker the same key selects, as `{ id, application, worker, thread }`.
- **Worker-set notifications:** `messaging.getWorkers(app)` lists the workers of an application and `messaging.onWorkersChange(listener)` reports changes, so threads can drain objects they no longer own ([§7.3](#73-level-2-thread-placement-inside-a-pod)).

Phases 3 and 4 need no runtime change: lavoratore-caposquadra uses the `management` grant ([§7.4](#74-pod-member-lavoratore-caposquadra)), and the replication thread is a regular Watt application ([§9.6](#96-replicated-storage)).

### 15.2 `@platformatic/coordinator`

Done in 0.5 (platformatic/coordinator#51), used by phase 2:

- **Existing clients:** `Member` and `Registry` accept an iovalkey client, which they share and do not close, or a URL with `redisOptions`. Lavoratore needs bounded command timeouts for lease renewals and one connection for placement, leases and alarms.
- **Atomic claims and reassignments:** `resolveDestination` binds a destination with a Lua script that only succeeds while the set is still empty (or entirely dead, when reassigning), so racing callers agree on one pod. Reassignments report the pods they replaced as `previous`.
- **Heartbeats restore expired records:** a member whose record expired during a Valkey outage becomes live again on its next heartbeat.

Done in 0.5.2:

- **Strategies on lookups** (platformatic/coordinator#55): destinations with a single live pod are returned without running the strategy, so lookups do not advance `round-robin`. Phase 3 removed Lavoratore's wrapper (#7).

Leases with fencing on `Member` remain an option, but nothing depends on them: Lavoratore's lease scripts share the coordinator's client and key prefix.

### 15.3 `@platformatic/sqlite-js-stream`

Done in 0.2.0, used by phase 4:

- **Postgres backend:** `@platformatic/sqlite-js-stream-pg` (platformatic/sqlite-js-stream#20) implements `ReplicaClient` on the tables of [§9.6](#96-replicated-storage), with a configurable table prefix (Lavoratore uses `plt_ltx`), and registers the `postgres://` scheme.
- **Fenced writes in Postgres:** `registerGeneration()` raises the generation of a prefix, and uploads from lower generations fail with `ERR_GENERATION_SUPERSEDED`. Deletions (retention) are not fenced yet, and S3 fencing still needs a design: platformatic/sqlite-js-stream#18 stays open for both.

Done in 0.2.1, required by phase 4:

- **Continue replicating after a restore:** restoring a database into its own path left the local position at zero, so the writes made after the restore were numbered with TXIDs the replica already had and were never uploaded; a restore over an existing database could also replay a leftover WAL. Restore now resets the local state and records the restored TXID, and `sync()` fails with `ERR_REPLICA_AHEAD` instead of skipping uploads (platformatic/sqlite-js-stream#24, platformatic/sqlite-js-stream#25).

Done in 0.3.0, used by phase 4:

- **Incremental sync across checkpoints** (platformatic/sqlite-js-stream#28, closes #19): `Replica.prepareCheckpoint()` syncs and returns a JSON token, and `runCheckpoint(conn, token, mode)` checkpoints through the writing connection and records that the next WAL continues from the synced position, so the next `sync()` is incremental. Any other WAL reset still produces a snapshot.
- **Fenced writes for S3 and fenced deletions** (platformatic/sqlite-js-stream#29): `S3ReplicaClient.registerGeneration()`, fenced uploads and listings, deletions fenced in Postgres and best effort in S3, and `Replica.superseded`, which makes a superseded replica fail every later operation. The file backend is not fenced yet (platformatic/sqlite-js-stream#18).

Would be welcome:

- **Listing or deleting the replicas under a prefix:** `ReplicaClient` only works on one prefix, so the deletion of a namespace ([§9.6](#96-replicated-storage)) lists the replicas itself, from the tables of the Postgres client or with `ListObjectsV2` on S3, then deletes each one with `deleteAll()` and its generation. A client method to delete every replica under a prefix, generation included, would keep Lavoratore off the storage layout of the clients.

## 16. Phased plan

| Phase | Content | Exit criteria |
| --- | --- | --- |
| **0. Prerequisites** (done) | Messaging affinity and worker-set notifications in `@platformatic/runtime` | Released in Watt 3.75.0 |
| **1. Single node** (done) | Namespaces, IDs, stubs (`fetch` and RPC), `DurableObject`/`ctx`, SQLite storage (SQL plus both key-value APIs), write coalescing, gates, `blockConcurrencyWhile`, local leases and fencing, idle eviction, graceful shutdown, alarms with the local index, migrations, cross-application namespaces, metrics | Conformance tests: uniqueness under concurrency across `workers: 4`, survival across worker restarts, alarm retries, transaction rollback, gate ordering, objects moving when workers are added or removed |
| **2. Multiple pods** (done) | Coordinator `Member`/`Registry` integration, Valkey leases, the internal WebSocket listener and gateway, routing retries, `orphanPolicy: wait/reassign`, distributed alarm index | Tests with 3 Watt instances and Valkey: no double activation under racing first touches, pod kill and restart with the same volume, network partition from Valkey (owner self-evicts before lease expiry) |
| **3. Pod member and limits** (done, #7, #8, #25) | lavoratore-caposquadra, the pod's coordinator members with summed load and the alarm scheduler ([§7.4](#74-pod-member-lavoratore-caposquadra)), per-object limits on by default ([§9.7](#97-limits)) with the CPU time and overload metrics ([§14](#14-observability)), removal of the round-robin workaround now that platformatic/coordinator#55 is released | The phase 2 suite, plus: one heartbeat per application per pod with the load of all its workers, alarms delivered once with several applications per pod, every limit failing with Cloudflare's error |
| **4. Replicated storage** (done, #6, #28, #29) | The sqlite-js-stream changes of [§15.3](#153-platformaticsqlite-js-stream) (all released in 0.3.0), the replication application of the pod, fenced uploads, group commit at the output gate, restore on activation, `orphanPolicy: restore`, `sync()` waiting for replication, incremental checkpoints, `deleted_classes` on replicas; Postgres and S3 | Pod and volume loss tests with no lost acknowledged writes, and a paused old owner whose uploads are rejected after a new owner restored the object |
| **5. WebSockets** (done, #39, #40) | WebSocket support in Lavoratore, then the Hibernation API on Durable Objects | Hibernating chat room example |

Phase 1 also left a few items for later: OpenTelemetry spans ([§14](#14-observability)) and the fencing test below. The output gate on calls to other objects and service bindings ([§9.4](#94-input-and-output-gates)) and the alarm index rebuild command ([§11](#11-alarms)) were added after phase 5.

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
| Racing first touch on two pods | The atomic claim binds one of them | The other pods route to it |
| Replica unreachable (phase 4) | Turns commit locally but their outputs stay held at the output gate | Released when the upload succeeds; an instance whose upload fails is reset and its outputs fail |
| Worker count changes | Some objects move between threads | The old thread drains, the new thread acquires the lease after release |
| Clock skew between pods | Bounded by the lease safety margin | Fencing token check on every write transaction |
| Disk full | Writes throw inside the turn; the implicit transaction rolls back | Surfaced to the caller as the storage error |

## 18. Open questions

1. **Default `orphanPolicy`.** `wait` is safe but needs stable pod identities and volumes; is that acceptable as the default for Kubernetes deployments using Deployments rather than StatefulSets? With a replica, the default becomes `restore`, which removes the need for stable volumes.
2. **ID secret.** Should `durableObjects.secret` be mandatory in coordinator mode, so IDs are unforgeable by default in production? With application-scoped keys ([§6](#6-identity)), every application binding a class of another application must share its secret, which a runtime-level secret would make easier. The secret also authenticates the connections between pods ([§8.3](#83-internal-listener-security)), which is a reason to require it.

### Decided

- **Pod leader:** lavoratore-caposquadra, a Watt application with the `management` grant, runs the coordinator members and the alarm scheduler of the pod, in phase 3 ([§7.4](#74-pod-member-lavoratore-caposquadra)).
- **Replicated backend target:** Postgres and S3-compatible storage, both through sqlite-js-stream ([§9.6](#96-replicated-storage)). Retention defaults to on with Postgres and off with S3, whose deletions are not fenced.
- **Limits:** Cloudflare's limits are enforced by default, and can be changed or disabled ([§9.7](#97-limits)).
- **Registration:** Lavoratore registers pods with the coordinator from the `placement` options, which lavoratore-caposquadra reads itself from phase 3; no separate registration step is needed ([§7.1](#71-level-1-pod-placement-with-the-coordinator)).
