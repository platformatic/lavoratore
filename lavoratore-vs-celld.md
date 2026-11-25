# Lavoratore (coordinator placement) vs celld

This compares the multi-node architecture of Lavoratore (Durable Objects with `placement.type: "coordinator"`, plus `lavoratore-caposquadra` and `lavoratore-replication`) with [celld](https://github.com/denoland/celld) (Deno, v0.6.3 beta, commit `8702f6d`, 2026-10-21).

Sources: Lavoratore's `docs/durable-objects.md`, `durable.md` and `packages/lavoratore/lib/schema.js`; celld's `README.md`, `docs/README.md`, `docs/guarantees.md`, `docs/limitations.md`, `docs/security.md`, `docs/services/durable-objects.md` and the module headers in `crates/celld`.

## Summary

Both projects run Cloudflare Workers code with Durable Objects on self-hosted machines, and both promise at most one live writer per object. They get there with opposite designs.

- **Lavoratore** is a library that runs inside a general-purpose application server (Watt, on Node.js). It relies on external coordination: Valkey holds placement, leases, fencing counters and the alarm index, and a replica, Postgres or an S3-compatible bucket, can optionally hold the replicated data. Data lives on the pod's volume by default.
- **celld** is a single-purpose Rust daemon that embeds V8. Its only coordination service is the object-store bucket. Every ownership decision is a conditional write to the bucket, the bucket holds all durable state, and peer nodes act as a fast write-ahead quorum ahead of the bucket.

In short, Lavoratore is "Durable Objects as one capability of a Node.js app server, coordinated by Valkey". celld is "a Durable Objects fleet whose source of truth is S3".

## At a glance

| Dimension | Lavoratore (coordinator) | celld |
| --- | --- | --- |
| Form | npm capability inside Watt (Node.js worker threads) | Standalone Rust binary that embeds V8 |
| Tenancy | Many applications per Watt instance, mixed with non-Worker apps | One application per fleet |
| Coordination store | Valkey (via `@platformatic/coordinator`) | The object-store bucket (S3, R2, GCS, Azure, Tigris) |
| Durable data | Local SQLite per object on the pod volume; optionally replicated to Postgres or S3 | LTX segments in the bucket; local disk is a cache plus a follower log |
| Membership | Member records in Valkey with TTL, refreshed by caposquadra | Node leases `nodes/<node>.json` in the bucket |
| Placement | Two levels: pod picked by a coordinator strategy (`least-loaded`, `round-robin`, `random`), then thread picked by rendezvous hashing; with a replica, a background rebalancer spreads the objects evenly and toward the newest deployment | The node that receives the first request claims the cell; it hands off to the least-loaded peer when it is at its cap or under memory pressure; background rebalancing later |
| Exclusive ownership | Valkey lease + monotonic fencing token, checked in every SQLite write transaction | Conditional create/CAS on `cells/<cell>/own.json`; the epoch in the storage prefix fences writers |
| Write acknowledgement | After local fsync (local storage), or after a fenced upload to the replica, Postgres or S3 | After 1–2 follower nodes fsync (fleet mode), or after the bucket upload (bucket mode / single node) |
| RPO on node loss | Local storage: no loss if the volume survives, otherwise data is lost. With a replica: 0, since every confirmed write is already in the replica, Postgres or S3 | 0, assuming a compliant bucket. In fleet mode, a confirmed write may still be only on the owner and its followers |
| Inter-node transport | Cap'n Web over WebSocket, HMAC-authenticated upgrade | Signed peer HTTP tunnel (`/peer/tunnel`), plaintext |
| Intra-node transport | Cap'n Web over `MessagePort` between worker threads | In-process: isolates on a shared tokio pool |
| Alarms | Valkey sorted-set index, claimed atomically, delivered by caposquadra | State stored in SQLite; wake hints under `wake/entries/`; owner fires them; one waker node handles cells whose owner stopped |
| Isolation | Worker threads; no sandbox | V8 isolates; host functions are hidden from app code; not hostile multi-tenant |
| Platform | Coordinator listener needs Linux (`SO_REUSEPORT`) | Linux x86-64/ARM64, Apple Silicon |
| Service coverage | Workers, service bindings + RPC, Dynamic Workers, DOs with hibernatable WebSockets, KV, R2, Queues, Cron | Adds D1, Workflows, static assets, Containers, Python |

## 1. Deployment model

**Lavoratore.** A Lavoratore application is one Watt application. The Watt instance (a Kubernetes pod) can also run other Lavoratore applications, Node.js services, Next.js and so on, all reachable over the Watt mesh. Running several instances needs three sidecar-like pieces: a Valkey server, a stable `memberId` and dialable `address` per pod (typically a StatefulSet with a headless service), and the `lavoratore-caposquadra` application with the `management` grant. `lavoratore-replication` is a fourth, optional piece. Scaling happens on two axes: pods, and `workers` per application inside a pod.

**celld.** One `celld` process per machine. All nodes pointing at the same bucket form a fleet, which runs exactly one deployment (`deploy/current.json`). There is no join step: nodes find each other through their leases in the bucket. A deploy is `celld deploy`, which bundles with esbuild and writes the deployment objects into the bucket. celld scales on one axis, nodes, and it is designed to sit behind an external autoscaler that reads its `/state` and lease load blocks.

**Trade-off.** Lavoratore fits teams that already run Watt or Node.js and want Durable Objects next to their other services. celld fits teams that want a dedicated stateful tier with as little supporting infrastructure as possible, namely a bucket and a supervisor.

## 2. Placement

**Lavoratore: decided by a registry.** Placement has two levels.

1. *Pod.* On first touch, a Lua script binds the object to a pod chosen by `placement.strategy`. The default, `least-loaded`, uses caposquadra's count of active and hibernated objects across the pod's workers. Each new placement or move increments the destination's recorded load until its next heartbeat refreshes the count. Racing first touches agree on the owner, which callers cache for 5 seconds.
2. *Thread.* Inside the pod, rendezvous hashing over the application's workers picks the host thread, using Watt's messaging affinity. It needs no coordination, and only the objects of an added or removed worker move.

A caller never resolves the remote pod itself. It always calls the rendezvous winner in its own pod, which resolves the owner and forwards the call. As a result, applications that only call objects of another application need no Valkey settings.

**celld: decided by whoever gets there first.** The node that receives a request for an inactive cell claims it with a conditional write to the bucket, so ingress locality decides placement. A node at its residency cap (`CELLD_MAX_RESIDENT_CELLS`) or under memory pressure hands the activation to the least-loaded peer. Placement is not sticky by design:

- An idle eviction keeps the ownership record, so the cell wakes on the same node.
- A pressure eviction releases the record (by default), so the cell can move.
- A rebalancer reads a shared fleet sample every 5 seconds. The most loaded node, measured in owned cells per unit of `CELLD_PLACEMENT_WEIGHT` (default: CPU count), hands at most 32 *hibernated* cells to the node furthest below its share. Resident cells never move.

**Differences that matter.**

- Whether Lavoratore moves objects between pods depends on the storage. With local storage an object stays on its home pod, because its data is on that pod's disk, and scaling out only helps new objects. If the pod dies, `orphanPolicy: wait` keeps the object unavailable until the pod comes back, and `reassign` starts it on another pod with empty storage; `restore`, which brings the data back on another pod, needs a replica and is rejected without one. With coordinator placement and a replica (`storage.replica`), a rebalancer, enabled by default, moves existing objects between pods every 30 seconds: away from draining pods and older deployments, and toward under-loaded pods, by number of objects or, with the `load` policy, by the CPU time of their events. A new pod then receives existing objects too. Objects in use can move, which restores them from the replica and closes their WebSockets, unless `placement.rebalance.activeObjects` says otherwise.
- celld treats every node as interchangeable, because the data is in the bucket. Moving a cell costs one record write plus a restore, so the fleet can rebalance continuously and drain nodes cleanly. With a replica, Lavoratore can rebind an object that is out of memory and defer the restore until its next event. Moving a resident object normally restores it on the destination during the handoff.
- Lavoratore has a second, cheap placement level (threads) that celld does not need: celld runs one multi-threaded tokio runtime with isolates that "belong to no thread", so any worker thread can run a turn in any isolate.

## 3. Exclusive ownership and fencing

Both systems make the same safety argument: placement only decides where an object *should* run, and a separate fence ensures that a stale owner can never make a write visible.

**Lavoratore.**

- A Valkey lease (`do:lease:<key>`, PX TTL, default `leaseTtl` 10 s) is held by `<memberId>#<workerIndex>#<pid>#<threadId>` and renewed every `leaseTtl / 3`.
- A monotonic fencing token (`INCR do:fence:<key>`) is written into the object's own database (`_plt_meta.fence`). Every write transaction re-reads it right after `BEGIN IMMEDIATE`, so a paused old owner cannot commit, even on a shared volume.
- Each instance tracks `leaseValidUntil` on its own clock. Past that point, it refuses to start or commit writes and refuses to release outputs. The instance is reset and the call fails with `PLT_LAVORATORE_DO_OWNERSHIP_LOST`.
- With a replica, the same token becomes the *generation* of the replica. With Postgres, uploads from a lower generation are rejected in the same transaction that inserts the LTX file; with S3, by conditional writes.

Safety therefore depends on bounded clock drift (covered by the margin built into `leaseValidUntil`) and on the fencing token. The token covers the cases where the clock assumption fails.

**celld.**

- Each cell has one ownership record, `cells/<cell>/own.json`. It is acquired with a conditional create or compare-and-swap, and every activation advances the epoch.
- The replicator writes into `cells/<cell>/ltx/e<epoch>/`. A stale owner can keep writing, but only into a superseded prefix that no restore will select.
- The acknowledgement rule does not use a clock. After a bucket proof, the node *reads the ownership record* and acknowledges only if the record still names this node at this epoch. A fleet proof needs no such read, because takeover seals the prior owner's node-log session before it restores.
- Node leases (`CELLD_TTL_MS`, default 10 s) drive self-fencing. A node whose lease expires or is replaced stops every cell and exits with code 3, and the supervisor restarts it.

**Differences that matter.**

- celld moves the fence into the storage layout (epoch prefixes) and the acknowledgement check, so a paused process or a skewed clock cannot produce a false acknowledgement. Lavoratore's local-storage mode relies on a clock-based self-eviction margin plus the token stored in SQLite. Both are safe, but Lavoratore's local mode cannot detect a "lost" Valkey state in general: the `raiseFence` path covers only the case where the Valkey counter goes backwards.
- celld makes a correctness requirement of the storage provider: it must support conditional create, conditional overwrite, read-after-write consistency and ranged reads. It refuses to start if a startup probe fails. Lavoratore's equivalent requirement is a single, correctly configured Valkey (persistence and failover semantics are up to the operator) and, for the replica, Postgres transactions or an S3 store which enforces conditional writes, which Lavoratore checks at startup too.
- Lavoratore keeps leases per object, so the Valkey state grows with the number of active objects. Each thread renews all of its leases with one Lua script call every `leaseTtl / 3`. celld keeps one lease per node plus one ownership record per cell, written only on ownership change. The steady-state coordination cost per cell is close to zero.

## 4. Durability and storage

**Lavoratore, local storage (default).** One SQLite file per object on the pod volume, in WAL mode with `synchronous=FULL`. An acknowledged write has been fsynced locally. The pod and its volume are the unit of durability: if the volume is lost, the data is lost, and while a pod is down its objects are unavailable (`orphanPolicy: wait`, the default).

**Lavoratore, replicated storage.** `lavoratore-replication`, one thread per pod, uses sqlite-js-stream to turn WAL frames into LTX files and uploads them to the replica, Postgres or an S3-compatible bucket. With Postgres the upload is a fenced transaction; with S3 it uses conditional writes, which the store is checked to enforce at startup. The output gate waits for the upload, with group commit: at most one `sync()` per object is in flight. The local folder becomes a cache (it can be an `emptyDir`), activation restores from the replica unless the local copy is current, and `orphanPolicy` defaults to `restore`. Snapshots are taken every 1000 TXIDs or 24 h; they bound the replay needed on restore and do not affect durability. A confirmed write is therefore already in the replica, and it is as durable as the replica: the Postgres setup (`synchronous_commit`, synchronous standbys), or the bucket. The WAL is checkpointed once it is larger than 4 MiB, and the next uploads continue from the new WAL, so they only hold the changes.

**celld.** LTX segments are the only format, and the bucket is the source of truth. `CELLD_DURABILITY` chooses how an acknowledgement is proved:

- `fleet` (default): the owner streams each write to one or two followers, its *ensemble*, and acknowledges when one of them has fsynced it or when the bucket upload completes, whichever is first. The bucket upload follows asynchronously, often batched across cells into node bundles under `log/`.
- `bucket`: every acknowledgement waits for the object store.

A single node cannot form an ensemble, so it falls back to bucket latency. Reported numbers: about 90 ms per write to a region-local store, and about 25 ms with a second node.

Because acknowledged data can live on follower disks before it reaches the bucket, celld adds a **takeover recovery gate**. Each node session has a conditional node-log record. Before restoring a cell, the new owner checks the prior owner's record. If the record is open, the new owner fences it, seals the reachable followers, uploads their retained segments, and marks the record sealed. Restores chain epoch prefixes back to a whole-database snapshot, and *paged* restores open a sparse local file and fetch pages from the bucket on demand, so a large cell does not need a full download before it serves. Epoch GC (`CELLD_LTX_RETENTION_SECS`) deletes epoch prefixes that no restore reads; without it, storage grows with each activation.

**Differences that matter.**

- With local storage, Lavoratore acknowledges a write after a local fsync, which is fast. The cost is that the volume becomes a single point of failure. The replicated mode reaches RPO=0, but every turn that writes pays a round trip to the replica, Postgres or S3, and there is no peer quorum to shorten it.
- The replicated mode gives the same guarantee as celld's `bucket` mode, and a stronger one than its `fleet` mode. A Lavoratore write is confirmed once it is committed in the remote store. A celld fleet write is confirmed once it is fsynced on the owner and one or two followers, and it reaches the bucket later: losing the owner and all its followers before the upload loses it. celld's fleet mode wins on latency, not on guarantees.
- celld's peer ensemble is the main architectural feature Lavoratore lacks: it gets RPO=0 at fsync-to-peer latency and still uses a cheap bucket as the long-term store. The price is a large amount of recovery machinery (node logs, sealing, bundle draining, mixed-version caveats) that celld documents at length in `guarantees.md`.
- celld's paged restore makes cold activation of a large cell cheap. Lavoratore uses paged restore when the combined size of the replica files reaches `replication.pagedRestore.minSize` (64 MiB by default). It restores the database in full below that threshold, when paged restore is disabled, or when the native VFS cannot load. See [restoring large objects](docs/durable-objects.md#restoring-large-objects).
- Lavoratore's replication is one thread per pod and shares CPU with nothing else. celld's replication runs inside the daemon's own runtime.

## 5. Request routing and transport

**Lavoratore.**

```
caller thread ──MessagePort/Cap'n Web──▶ rendezvous thread (same pod)
                                         │ owner is local → handles it, or forwards to owner thread
                                         │ owner is remote ↓
                                         └──WebSocket/Cap'n Web──▶ any thread of owner pod (SO_REUSEPORT)
                                                                     └──MessagePort──▶ owner thread
```

- One Cap'n Web session per pair of threads, and one WebSocket session per (thread, remote member), multiplexing all objects. Promise pipelining, `RpcTarget` stubs and callbacks work across pods, because WebSocket sessions outlive a single batch.
- A remote call can take up to three hops (caller → rendezvous thread → remote accepting thread → owner thread). Node.js cannot hand an accepted socket to another thread, so the extra in-memory hop on the receiving side is structural.
- Retries happen only on rejections marked `notStarted` (`NotOwner`, `Misrouted`), with jittered backoff up to `2 × leaseTtl`.

**celld.**

- Any node accepts a public request. A stub call on a remote cell is forwarded to the owner node over a peer tunnel. Only the establishment of `/peer/tunnel` is HMAC-authenticated, and the calls inside are plain HTTP.
- Ingress caches remote routes and checks them against the owner's observed lease deadline. It retries only attempts that provably did not start, and waits up to `CELLD_OPERATION_DEADLINE_MS` (15 s) for an ownership change.
- RPC stubs cannot cross an isolate boundary, and an `AbortSignal` does not cross a node boundary.

**Differences that matter.** Lavoratore's RPC is richer across nodes: Cap'n Web gives it stubs, callbacks and pipelining between pods, where celld stubs stop at the isolate. celld has fewer hops and no per-thread session mesh. Both systems follow the same rule of retrying only work that provably did not start.

## 6. Membership, load and the coordinator role

**Lavoratore.** `lavoratore-caposquadra` is the pod's coordinator agent. It runs one coordinator `Member` per Lavoratore application, refreshes the record every `ttl / 3` (default `ttl` 30 s), reports load from Watt metrics, and runs the alarm scheduler for every application of the pod. Without it, every thread heartbeats with an estimated load and a warning is logged. Members are never deregistered, so a pod that restarts within `ttl` keeps its warm routes.

**celld.** No coordinator process is needed. Each node writes its lease, with a rich load block (owned and resident cells, RSS, CPU, file descriptors, pressure, `restoring`), to the bucket. One node refreshes a shared `fleet/capacity-v1.json` sample so that each lease is read once per refresh. Advisory roles that need one holder (the waker, the drain token) are small leases in the bucket.

**Difference.** Lavoratore's coordinator is an explicit component that a deployment must include and keep healthy. celld spreads the same function across all nodes through the bucket. Valkey answers in sub-milliseconds where the bucket takes tens of milliseconds, which is why Lavoratore can resolve owners on the hot path (with a 5 s cache) while celld avoids reading the bucket per request.

## 7. Alarms

| | Lavoratore | celld |
| --- | --- | --- |
| Source of truth | `_plt_meta.alarm` in the object database | SQLite in the cell (deadline, retries, installation identity) |
| Index | Valkey sorted set + hash per object | `wake/entries/` objects in the bucket, keyed by epoch and sequence |
| Who fires | caposquadra on every pod claims due entries atomically and dispatches to the owner | The owner node fires its own cells; one waker node (advisory lease) wakes cells whose owner stopped |
| Acknowledgement of the call that sets an alarm | Waits for the local commit, the alarm index update and any configured replication | Waits until a durable wake entry covers the alarm |
| Retries | Exponential from 2 s, 6 attempts, at least once | Retry state in SQLite, at least once |
| Rebuild | Missing index entry rebuilt on activation; or with the `durable-objects:rebuild-alarms` command | Migration seeds and retirement records with conditional writes |

If Lavoratore crashes after committing the alarm to SQLite but before updating Valkey, the caller has received no acknowledgement. The next activation rebuilds the missing index entry.

## 8. Failure handling

| Failure | Lavoratore | celld |
| --- | --- | --- |
| Owner process crashes | Leases expire after `leaseTtl`, then rendezvous or coordinator places the object again | Node lease expires, peers acquire cells through the ownership records after the recovery gate |
| Owner machine and disk lost | Local storage: objects unavailable (`wait`) or restarted empty (`reassign`). Replica: restored on another pod (`restore`) | Cells restored from bucket + follower logs; no acknowledged write lost |
| Coordination store unreachable | Valkey down: no new activations; owners self-evict before lease expiry; cached routes keep working briefly | Bucket down: no proof in `bucket` mode, no new ownership; fleet-mode writes can still be acknowledged by followers until leases expire |
| Partitioned owner | Self-evicts before lease expiry; fencing rejects stale commits and uploads | Self-fences on lease expiry; stale writes go to a superseded epoch prefix; acknowledgements need the record check |
| Graceful shutdown | With a replica, moves its objects to the other pods within `placement.drainTimeout` (10 s); then drains in-flight calls up to `leaseTtl` and releases leases; the record expires later | SIGTERM handoff in batches: durable proof, final snapshot, release to a peer; a fleet drain token serializes concurrent stops |
| Rolling upgrade | Without a replica, objects return to the same StatefulSet pod. With a replica, a deployment can start staged and receive objects through the rebalancer after promotion. For normal expiry, ICC waits for the old version to drain. Manual expiry or the `maxVersions` limit can interrupt the handover. | Readiness gate waits for the fleet to settle (no drains, balanced ownership, small restore backlog) |

celld puts much more engineering into operational transitions: handoff pacing, the readiness gate, `handoff=preserve` restarts and recovery windows of at most 512 MiB. Without a replica Lavoratore leaves these to Watt and Kubernetes. That is simpler, but it means a pod restart with local storage makes its objects unavailable for that time. With a replica it has its own transitions: the drain of a member with its statuses, staged deployments and their promotion, ordered by the approvals of ICC (0.6.0 and 0.7.0).

## 9. Execution model and isolation

- **Lavoratore.** Objects run in Node.js worker threads, alongside the Worker's stateless code. A thread hosts many objects, so CPU time per event cannot be limited without stopping every other object on that thread. Input and output gates, write coalescing within a turn, and the Cloudflare SQLite limits (10 GiB, 2 MiB values, 1000 queued events) are implemented. The full Node.js API is available, so there is no sandbox.
- **celld.** V8 isolates run on a shared multi-threaded runtime, with admission permits so that nothing blocks a tokio worker. Each isolate has a V8 heap limit (128 MB by default, the same as Cloudflare) and memory-pressure shedding at 80% of available memory. Per-cell admission is limited to 64 concurrent fetch events, and the overload response is 503 with `Retry-After`. Host functions are not reachable from application code, but celld is still not a hostile multi-tenant boundary.

## 10. Feature scope

celld treats every stateful Cloudflare primitive as a cell. KV namespaces, queues, D1 databases and Workflows reuse the same lease, replication and failover, and R2 writes straight into the fleet bucket. Lavoratore implements Durable Objects, with WebSockets and their hibernation, Workers RPC and Dynamic Workers, and three of these primitives in its own way: [KV](docs/kv.md) bindings hold no state and read a shared store (SQLite, Postgres or Valkey), [R2](docs/r2.md) bindings are backed by a bucket of S3 or of an S3-compatible store, and [Queues](docs/queues.md) are stored by internal Durable Objects. It does not implement D1 or Workflows. For the rest it relies on the surrounding Watt ecosystem, which provides Node.js libraries, other Watt applications, and Kafka or Postgres.

Lavoratore supports `renamed_classes` and `deleted_classes` migrations and scopes IDs to the application, so IDs survive class renames. celld accepts only `new_sqlite_classes`, and its IDs depend on the script name and class name, so renaming the script orphans the objects.

## 11. Security posture

Both rely on a private network for node-to-node traffic. Lavoratore authenticates every WebSocket upgrade with an HMAC derived from `durableObjects.secret` (±60 s window) and can add mTLS through Watt's HTTPS options. celld authenticates tunnel establishment and control routes with a fleet HMAC that has replay protection. Its operator API is unauthenticated, and the bucket credentials are effectively fleet-admin credentials. Neither encrypts peer traffic by default.

## What Lavoratore could take from celld

1. **A peer write quorum ahead of the replica.** Acknowledge a write once one or two other pods have fsynced the LTX frames, and upload to Postgres or S3 asynchronously. This would give the replicated mode local-disk latency while keeping RPO=0. It also brings celld's takeover recovery gate (sealing follower logs before a restore), which is the hard part.
2. **Fencing that does not depend on a clock at acknowledgement time.** celld re-reads the ownership record after a bucket proof. Lavoratore's replica mode already has the equivalent in the generation check of the replica: inside the Postgres transaction, or by the conditional writes of S3. Local mode still depends on the `leaseValidUntil` margin.
3. **Rebalancing idle objects.** Done for the replicated mode: with a replica, objects no longer need a home pod, and the rebalancer moves them toward under-loaded pods, so scale-out is useful for existing objects and not only new ones. See [rebalancing](docs/durable-objects.md#rebalancing).
4. **Paged restore.** Added in 0.5.0. An eligible object can serve requests while the rest of its database is restored.
5. **Durable alarm hints.** Added in 0.5.0. The event that schedules an alarm waits for the index update before acknowledging the caller.
6. **Operational hooks for autoscalers.** celld exposes a per-node load block, a `capacity_waiting` signal, and a readiness gate that waits for the fleet to settle. Lavoratore exposes a per-thread [saturation signal](docs/durable-objects.md#saturation-and-scaling) that ICC can use to scale up when demand for objects exceeds memory capacity. ICC also uses object listings, promotion and drain to manage rollouts and scale-downs. Lavoratore has no fleet-wide readiness gate.

## What celld gives up compared to Lavoratore

1. **Low-latency single-node durability.** A one-node celld fleet waits for the bucket on every write. Lavoratore in local mode acknowledges after a local fsync.
2. **Coexistence.** celld runs one application per fleet. Lavoratore runs many applications per Watt instance and puts Durable Objects beside ordinary Node.js services on the same mesh.
3. **Rich cross-node RPC.** Lavoratore carries Cap'n Web stubs, callbacks and pipelining across pods. In celld, stubs cannot cross an isolate boundary.
4. **Fewer moving parts in its correctness argument.** Lavoratore's safety comes down to a lease plus a fencing token in Valkey (and a generation in the replica). celld's argument covers node logs, epoch chains, sealing, bundle draining and storage-provider qualification. That is more powerful, and also much more to get right and to operate.
5. **Migrations and stable IDs.** Lavoratore supports class renames and deletes, and its IDs survive renames.
