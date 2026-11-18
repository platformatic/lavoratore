# Design: moving Durable Objects between members

Status: implemented and released. In Lavoratore: the moves, the drain, the index and the rebalancer, the staged
deployments and their promotion ordered by the approvals of ICC in 0.6.0 (#78, #79, #85, #86, #88), and the answers
of every application to the commands of ICC in 0.7.0 (#89). In watt-extra, the forwarding of the commands of ICC
(platformatic/watt-extra#311), and in ICC the ordering and the retirement of the versions (platformatic/icc-3#1167;
see `docs/durable-objects.md` of ICC). Added since, and not described below: the `plt:lavoratore:objects` message,
which lists the objects of a member (0.8.0, #92), and the idle timeout of an object activated by a move (0.9.0,
#93). What is left is in [Open work](#open-work). The user documentation is in
[Durable Objects](../durable-objects.md#moving-objects).

## Problem

With `coordinator` placement, an object stays on the member that first activated it until that member dies.
Scale-up therefore leaves existing objects on the old members. Scale-down and deploys make those objects wait for
membership expiry (`placement.ttl`, 30 seconds by default), then restore them on demand. Under skew protection,
old pods can keep owning objects and running their old code throughout the overlap.

We need to move objects between live members without losing data or pending events. ICC handles deployment
approval and retirement automatically through watt-extra; Lavoratore applies the declaration, rebalances objects
and drains retiring pods. No Watt command is required for this workflow. The same move primitive also supports
an optional operator command for manual moves and installations without ICC.

## What exists

- Valkey stores the destination of each object at `<prefix>:destination:<objectKey>`. Members cache owners for
  5 seconds and invalidate the cache on a misrouted or not-started error.
- An active object holds a renewable lease with a fencing token. A new owner waits up to `leaseTtl` plus a second
  for its release. With a replica, eviction uploads the last writes before releasing the lease; the next owner
  restores the database, page by page for large ones. Without a replica, data stays on the member's volume.
- `DurableObjectHost.#rebalance` already moves objects between threads: stop accepting calls, finish in-flight
  events, evict and release the lease. Callers retry on the new owner.
- `ClusterNode` forwards calls and alarms over Cap'n Web sessions. When present, lavoratore-caposquadra runs the
  member record and alarm scheduler from one thread and reads application loads from metrics.

All of this builds on #71 (released in 0.5.0), which adds namespace advertisements and limits placement to members
hosting the object's namespace.

## The move primitive

`move(objectKey, to)` has four idempotent steps:

1. Select `to` under the shared target rule in [application versions](#application-versions).
2. Rebind the destination with a Lua compare-and-swap: replace `{from}` with `{to}` only if it still holds exactly
   `from` and `to` is still eligible. The script checks current membership, namespace, promotion, admission and
   draining state atomically with the destination and owned-set update. New resolutions return `to`; callers
   with a cached owner resolve again after a misrouted error.
3. Call `evict(objectKey, token)` on `from`, with the fencing token of the lease held at the rebind, which the
   rebind script returns. Mark the instance draining, refuse new calls, finish in-flight events within the remaining
   validity of the lease, close hibernatable WebSockets with 1012, upload the last writes and release the lease.
   The eviction only stops the activation holding that token: delivered late, after the object moved back and was
   activated again, it changes nothing. An inactive object has no lease at the rebind and needs no eviction.
4. Call `prepare(objectKey)` on `to`. It acquires the lease and restores the database before the first call. If
   preparation fails or is skipped, the next call, alarm or WebSocket activates the object normally. Prepared
   objects still expire after `idleTimeout` if unused.

Rebind before releasing the lease. Otherwise, a call arriving between those steps could reactivate the object on
`from` and undo the move.

New placements and orphan reassignments use the same atomic eligibility check. Setting `draining=1` therefore
orders against every assignment: an assignment committed first is included in the drain; one arriving afterward
is refused. A delayed mover cannot assign work to a member that has already reported `drained`.

### Recovery and fencing

The rebind commits the move. It must complete even if the mover dies before asking the source to evict.
Both `acquireLeaseScript` and `renewLeasesScript` therefore check the destination atomically: only the destination
member can acquire or renew the lease.

A refused renewal must not delete the lease. The source may still be finishing a read or an outgoing call. The
renewal reports moved leases apart from lost ones: the source sees the refusal within `leaseTtl / 3` and stops the
object as the explicit eviction does, finishing in-flight events within the remaining validity of the lease rather
than resetting the instance at once. An event outliving the lease fails with `PLT_LAVORATORE_DO_OWNERSHIP_LOST`. The
activation to stop is resolved again after the renewal, by its lease token, since a hibernated object can wake up
while the renewal is pending. The target waits for release, or for expiry after `leaseTtl` if the source hangs. Two
members never hold the lease at once. The validity left to a lease when a move starts is between `leaseTtl / 2`
and `4 / 5 leaseTtl`: events longer than that fail during a move, since the source cannot extend a lease it no
longer owns.

The source acknowledges writes only after replication, including writes made after the rebind while its lease is
valid. The target registers a new replica generation on activation, fencing uploads from the old generation.
Writes after lease loss must fail rather than be acknowledged and lost.

If the target dies before activation, the existing orphan policy applies. A failed rebind compare-and-swap means
the object moved meanwhile or was never placed; report the move as not applied and let the caller decide.

Moves require a replica and `orphanPolicy: restore`. Otherwise the target would start with an empty database.
A later version could change eviction to checkpoint and stream the database over the member session before lease
release, fenced by the token. Alarms need no transfer: their index is keyed by object, and the scheduler resolves
the owner. Queues move like other objects.

The implementation belongs in `host.js` (`evict`, `prepare`, instance draining and `moveObject(objectKey, to)`),
`cluster.js` (gateway methods) and `valkey.js` (`rebindDestination` and the lease checks). The command, drain and
rebalancer all call `moveObject`.

## The index of the objects of a member

Draining needs every object bound to a member, including inactive ones. Rebalancing needs counts per namespace.
A reverse index avoids scanning all destinations on every drain or round.

`<prefix>:owned:<memberId>` is a set of object keys, maintained atomically with every destination change:
`coordinatorResolve` binds and reassigns objects, `rebindDestination` moves them, `releaseDestination` releases
placements, and `deleteObjects` deletes namespaces. This requires a `Registry.memberIndex` option in
`@platformatic/coordinator`: its resolve script must `SADD` the new member's entry and `SREM` the old entries.
Updating the index after resolution leaves gaps on crashes, so the coordinator change must ship first.

Keys contain `<application>/<namespace key>/<id>`. One `SMEMBERS`, grouped in memory, gives counts per namespace;
the design assumes at most thousands of objects per member.

### Backfill

The index requires a one-way upgrade of every destination writer, including pods, caposquadra and commands.
Before enabling it, the deployment system must enforce a minimum runtime version whose writers maintain the
index. Delayed starts and rollbacks below that version must be refused. Existing legacy writers must also lose
write access before backfill starts, for example by revoking their Valkey credentials and giving supported
writers new credentials. A feature flag or a check of currently live members cannot fence an older binary.
Application rollbacks remain supported on a runtime that meets this minimum.

Until this prerequisite is enforced, drain scans destinations and the rebalancer stays disabled. Afterward,
existing destinations need a one-time backfill:

- Check that every live member advertises index support in its `features` field. This is an additional readiness
  check; the writer restriction above must remain enforced after the scan too.
- If `<prefix>:owned-index` is absent, one member takes a claim and runs `SCAN` over the application's destination
  keys.
  For each key, a script reads the current destination and updates the owned sets atomically, adding it to the
  current member and removing it from the others. A concurrent move cannot leave a stale entry.
- Write the marker after the scan completes. A crash restarts the scan; the script is idempotent. All destination
  writers maintain the index during the scan, so the marker means the index is complete.

Until the index is ready, the drain scans and the rebalancer does not run. The command
`durable-objects:rebuild-index`, alongside `durable-objects:rebuild-alarms`, runs the same scan manually.

## Optional operator command

ICC uses the promotion and drain messages described below. Operators can use this command to move a particular
object or drain a member manually, including in installations without ICC.

```sh
wattpm <application>:durable-objects:move --class <name> --name <object name> --to <memberId>
wattpm <application>:durable-objects:move --from <memberId> [--to <memberId>] [--limit <n>]
```

The first form moves one object. With `--limit`, the second moves up to that many objects to the specified target
or targets chosen by the strategy. Without `--limit`, it runs the member drain, setting `draining=1` before moving
objects and keeping the member excluded from placement. Only a `drained` result means it is ready for scale-down.

The command uses the application's configuration and environment, connects to Valkey and the member sessions,
and advertises no membership of its own. It reports moved and refused objects and exits non-zero on refusal.
`durable-objects:status` shows each member's load and owned-object count.

## Draining at shutdown

`placement.drainOnStop` defaults to enabled with a replica. On `DurableObjectHost.close()`:

1. Set `draining=1` in the member record, excluding it from placement and move targets.
2. Read the owned set and choose targets using the shared eligibility rule. Move active and hibernated objects
   with bounded concurrency. Rebind idle, evicted objects without `prepare`: their writes are already replicated,
   and their next event can restore them on demand.
3. Stop when the termination grace period runs out, then close the host.

Objects left behind must not wait for membership expiry. During resolution, a destination on a draining member
with no object lease is treated as absent and reassigned atomically to an eligible target. If a lease remains,
the move primitive handles the handover. This rule requires a replica; without one, draining is disabled and the
member never sets the flag.

The default `terminationGracePeriodSeconds` stays at 30 seconds, intended for a few hundred small objects per pod.
Document the cost per object: member round trips, final uploads and target restore. Larger databases or more
objects may need a longer grace period. The target can serve after restoring, without waiting for `placement.ttl`.

The host also accepts `plt:lavoratore:drain` through watt-extra, using the same drain without sending `SIGTERM`.
Its completion statuses and ICC retirement rules are defined under [application versions](#application-versions).

## The rebalancer

The rebalancer runs between members with `coordinator` placement. Thread placement stays on rendezvous hashing;
adding or removing workers already moves the affected objects within a member.

### Policy

`lib/durable/balance/<name>.js` exports a pure function, selected by `placement.rebalance.policy`:

  ```js
  // members: [{ memberId, draining, namespaces, deployment, objects }], where namespaces are the namespace keys the
  // member hosts, deployment is { id, admission } (see below) and objects counts the objects bound to the member by
  // namespace key, from its owned set: { [keyId]: count }
  // Returns the moves to make now: [{ from, to, keyId, count }]
  export function plan (members, options)
  ```

Member records also carry `promoted`, used by the shared eligibility check. The first policy, `even`, plans by
namespace in two passes, sharing `maxMovesPerRound` across all namespaces:

1. Evacuate objects from older or draining members into eligible members of the newest deployment, spreading them
   evenly. This works when the new members start empty and the old ones hold every object.
2. Balance those targets: move from members above `mean * (1 + tolerance)` to those below
   `mean * (1 - tolerance)`, most loaded to least loaded.

Namespaces without another eligible host stay where they are. The policy chooses counts, not individual objects.
A policy based on load needs more than this interface: see [Rebalancing by load](#rebalancing-by-load).

### Scheduler

`lib/durable/balance/rebalancer.js` runs from the alarm scheduler's location: the worker with the lowest index, or
lavoratore-caposquadra. A Valkey claim allows one member per application to rebalance at a time.

On each interval it reads member records and owned sets, calls `plan`, then
asks each source to `moveObjects(keyId, count, to)` over the member session. The source knows which objects are
busy: it chooses the objects which are not active first, since only their placement moves, then the active ones
with no in-flight events or open WebSockets, the least recently used first, then the others, skipping those already
moving or moved within the cooldown. The scheduler logs and counts the results.

Configuration under `placement.rebalance`:

| Option | Default |
| --- | --- |
| `enabled` | `true` with a replica, otherwise `false` |
| `interval` | 30 seconds |
| `tolerance` | 0.2 |
| `maxMovesPerRound` | 20 |
| `maxInactiveMovesPerRound` | 200 |
| `minMembers` | 2 |
| `cooldown` | 5 minutes; skip objects moved within this window |

Scale-up brings new members into the next round. During deploys, evacuation moves objects while both versions run;
the shutdown drain handles the remainder. Later rounds balance any uneven distribution left by draining.

## Application versions

### Shared state and target selection

Under ICC skew protection, versions A and B run as separate Deployments but share one Durable Objects cluster.
They use the same Valkey, `keyPrefix`, Durable Objects application id and replica. Member ids are pod names; member
records publish pod IPs and placement ports. Network access between pods is required, but membership does not
depend on Kubernetes Services, ReplicaSets or labels. Changing the prefix, application id or replica would prevent
the intended shared placement or recovery.

Namespace keys do not include application versions. Each object has one owner, one local database and one replica.
During overlap, some objects run A's code and others B's. A worker on either version forwards calls to the current
owner; stale caches are invalidated on not-owner errors. WebSockets closed with 1012 reconnect through the ingress
and route to that owner. Alarms use the same ownership resolution.

Members advertise `deployment: { id, admission }`. The admission comes from the catalog apply performed on ICC
promotion, or from `durable-objects:apply` in a pipeline without ICC. Placement, rebalancing, draining
and orphan recovery share one target rule: choose the highest admission among members that are live, host the
namespace, are promoted and are not draining. This moves objects toward the newest eligible deployment.
Wrangler `migrations` applications have no admission order: their members count as one deployment, so rollout
moves rely on draining rather than evacuation by version.

### Staging and promotion

`promoted` defaults to true for plain rolling updates. With ICC, watt-extra starts staged hosts with
`placement.promoted: false` and sends `plt:lavoratore:promote` on approval. Unpromoted members cannot receive new
objects, orphans or moves, but their workers can forward calls to eligible owners.
Staged versions have no default production route; preview requests name them with a header or cookie.

Staging must not apply B's declaration: a deletion or rename would affect A before approval. An unapplied staged
pod hosts nothing and resolves classes as a client of the production catalog. A live class with the same name
runs through its owners on A; new objects of that class are also created on A. Classes B creates or renames have
no preview and fail with the existing error naming the apply command. An already applied but unpromoted member
uses its recorded namespaces and remains ineligible as a target.

Promotion carries an approval generation, persisted by ICC and increased for every approval of the application.
All pods and retries for that approval share it. The host applies its configuration using the command's code,
under a compare-and-swap that checks the catalog's recorded generation:

| Incoming generation | Result |
| --- | --- |
| Higher | Apply the declaration and record the generation |
| Equal | Duplicate; make no change |
| Lower | Superseded; make no change and log it |

For example, ICC approves B, then C. If C applies before a delayed promotion reaches B, that promotion cannot
re-admit B above C. Compare-and-swap alone would serialize writes without preserving approval order.

After the check, a pod is promoted only if its identity was admitted, either by itself or a sibling. Otherwise it
stays client-only. A promoted pod advertises its namespaces and admission; the rebalancer can then evacuate the
older deployment. ICC does not run the apply command itself.

Promotion is reconciled state, not just a message sent once at approval. Whenever a pod registers or reconnects,
ICC delivers its version's current state through watt-extra. A replacement or scale-up pod of an approved version
receives the existing approval generation, with retries until acknowledged; this does not create a new approval
or admission. An equal generation skips the catalog write but still lets the pod advertise its recorded
namespaces and become promoted. Staged pods stay unpromoted. Pods of a retiring version receive the drain state
and remain excluded from targets; ICC must include replacement pods in its retirement checks.

### Adopting ICC ordering

A catalog has one ordering authority: commands or ICC approvals. In a one-time adoption, the host records
`ordering: icc` under the catalog's compare-and-swap with the first approval which reaches the catalog: a promotion
with a generation, or the command with `--approval`. Nothing is configured for it. Before the adoption, the command
and the migrations order the deployments as without ICC.

After adoption, `durable-objects:apply`, with or without `--readmit`, requires `--approval <generation>` issued by
ICC for that run and uses the same generation gate as promotion. A racing command either commits before adoption,
or loses the compare-and-swap and is refused on retry. This prevents a command from leaving the generation
unchanged and letting an older, delayed approval overwrite it.

Deploys without ICC never adopt and continue using the command before rollout. Status and `--check` remain
read-only on both kinds of catalog.

### Deploying and retiring a version

With ICC, the whole sequence is automatic:

1. ICC approves B and delivers promotion through watt-extra. B's hosts apply the declaration under the generation
   gate and advertise their namespaces, admission and promotion state. A refreshes the catalog every
   `catalogRefreshInterval` and stops serving deleted classes.
2. Once B is promoted, the rebalancer moves A's objects to B over successive rounds. New and orphaned objects also
   prefer B. A can keep serving pinned HTTP requests and forward object calls to B.
3. ICC sends `plt:lavoratore:drain` to every pod of A. During normal expiry the pods can finish moving their
   objects before shutdown begins, even if the move takes longer than the pod's termination grace period.

The drain returns one of these statuses:

| Status | Meaning |
| --- | --- |
| `drained` | Owned set empty, no held leases, no pending replica uploads or releases, and no moves in flight |
| `blocked` | Objects have no eligible target; return their count and namespaces, keep serving them and retry later |
| `partial` | Other failures, such as refusal, timeout or a lost compare-and-swap; return moved, rebound, failed and remaining counts |
| `draining` | Answer to a poll, i.e. a drain requested with `{ wait: false }`, while a drain runs |
| `waiting` | The drain carries the generation of the approval which replaced this version, and that approval is not applied yet |
| `superseded` | The catalog has already applied an approval newer than the one in the drain request |
| `unsupported` | The drain cannot run: no replica, or an application which places nothing across Watt instances |

An empty owned set alone is insufficient: rebinding removes entries before eviction releases leases and finishes
replication. The drain waits for its evictions; repeated requests join the running drain. A lease left afterward
means `partial`. Retrying drains what remains; after a pod restart it reads the new owned set, which on-demand
resolution may already have reduced. Shutdown logs the same statuses for whatever its grace period allowed.

ICC identifies versions running Lavoratore from the applications their pods report.

- **Normal expiry.** ICC waits for the version's `http-traffic` or `workflow` policy to allow expiry and for every
  pod to report `drained`. If a drain stays incomplete past max-alive, ICC marks the version overdue and alerts.
- **Manual expiry.** An operator can expire a version while it is draining. ICC records `forced` with the last
  drain status.
- **Version limit.** If a rollout takes the number of draining versions above `maxVersions`, ICC expires the oldest
  ones immediately and records `maxVersions` as the reason.

If a pod stops mid-drain, it can still move objects during its shutdown grace period. Any objects left on it
recover from their replicas on demand.

ICC is required for this automatic workflow. Without it, deployments get a shutdown
drain bounded by `placement.drainTimeout` (10 seconds by default, to keep below the termination grace period of the
pod), followed by on-demand recovery. Background evacuation reduces the remaining work but cannot remove that
deadline.

Without ICC, the pipeline applies before rollout and plain rolling updates use the shutdown drain;
`minReadySeconds` gives evacuation more overlap. Applying first avoids moves among old pods while B has no
advertised namespaces. Scale-down also uses the shutdown drain, unless an operator completes a manual drain with
`durable-objects:move --from <memberId>` first.

### Database changes and rollbacks

Lavoratore does not version database contents. The class handles schema changes, usually in its constructor or
`blockConcurrencyWhile`, as on Cloudflare. During overlap the database must remain readable by both versions:
an object can return to A if no eligible B member survives, or during rollback. Ship additive changes first and
wait until older versions have stopped before making destructive changes.

Rollback keeps the image's identity: `PLT_DEPLOYMENT_ID`, or the declaration fingerprint when unset. Changing the
environment alone would leave the image's built `?dpl=` pins and `plt.dev/version` label out of sync. Today, the
command rejects reapplying A after B; A's admitted pods can still serve their recorded namespaces while live,
respecting B's deletions and renames and the target preference above.

The proposed re-admission explicitly applies an old identity as a new deployment with a higher admission. Use
`--readmit` without ICC, or `--readmit --approval <generation>` after adoption. ICC promotes a redeployed version
with a new approval generation. Restarts never re-admit implicitly, and delayed older approvals stay superseded.
Pods read and advertise the new admission at their next catalog refresh. Normal catalog rules still apply:
a class deleted by B and re-declared by A is created empty, as on Cloudflare.

## Metrics and logs

- `lavoratore_do_moves_total{namespace,reason,outcome}`: reasons `command`, `drain`, `rebalance`; outcomes `moved`,
  `refused`, `failed`.
- `lavoratore_do_move_seconds{reason}` measures elapsed time for moves that return `moved`, from the placement lookup until the move returns. It includes moves that skip target activation.
- `lavoratore_do_evictions_total` gains reason `moved`.
- Log each move's object, members and reason at `info`, and each drain's summary.

## Open work

Everything above is implemented and released, in Lavoratore, watt-extra and ICC (see the status at the top). What is
left:

- **Scale-down ordered by ICC.** A scale-down still relies on the shutdown drain of the pods Kubernetes removes,
  bounded by `placement.drainTimeout`. ICC choosing and draining the pods before the replica count changes, then
  steering the ReplicaSet with the deletion cost annotation (or ECS scale-in protection), is future work in the
  scaler and machinist.
- **Automated end-to-end tests against a cluster**: replacement and scale-up after an approval, lost promotion
  messages, and replacement pods during a retirement. So far a new version, scale-up and scale-down were run by
  hand on the local cluster of lavoratore-demo.
- **Database transfer without a replica.**
- **Rebalancing by load**, described below.

### Rebalancing by load

The `even` policy counts the objects bound to each member, per namespace, from its owned set. That is the only
input of the rebalancer today, and it is not the load of the member:

- An object counts as one whatever it does. An object nobody called for days, bound to the member but not in
  memory, weighs as much as one serving a hundred calls a second, and a database of 1 GiB as much as one of 12 KiB.
- An autoscaler such as ICC adds pods because CPU, memory or event loop utilization is high. The new pods then
  receive their share of the objects by count, which may not include the objects causing the load: the busy pods
  can stay busy after the scale-up.
- Placement and rebalancing disagree. `least-loaded` places a new object by the objects in memory of each member,
  active and hibernated, while the rebalancer evens out the objects bound to it. A burst of new objects goes to the
  one member with the fewest in memory, and the rebalancer spreads them afterwards, by count. On the cluster of
  lavoratore-demo, 60 counters created in a row all went to two pods.
- The source chooses which objects to move by activity, inactive first, then idle, then busy. That keeps the moves
  cheap, and it also means the objects which load a member are the last to leave it.

What a policy based on load needs, none of which exists yet:

1. **A measure of the load of a member**, in its record, besides the count of its objects in memory: for example
   the CPU time of its events (`lavoratore_do_event_cpu_seconds`), its call rate (`lavoratore_do_calls_total`), the
   memory of the process or the event loop utilization of its workers, over a window long enough not to chase
   spikes. lavoratore-caposquadra already reads the metrics of the Watt instance for the heartbeat.
2. **A measure of the load of an object**, so that the source moves the objects which matter. The source knows the
   calls in flight, the open WebSockets and the last use of each active object, but keeps no rate, CPU time or
   size per object. Accounting per object has a cost, and should be bounded to the active objects.
3. **A `plan` which uses them.** The policy interface receives the members with their counts and returns
   `{ from, to, keyId, count }`: a policy by load has to say which objects, or how much load, to move, not only how
   many, so the interface and `moveObjects` change with it. It must keep the evacuation of the draining members
   and of the older deployments as its first pass, since that one is about correctness, not balance.
4. **Stability.** Moving a busy object closes its WebSockets and restores it from the replica, so a move by load
   costs more than one by count, and its effect shows only after the window. The cooldown, the tolerance and the
   limit of moves per round apply, and a busy object should move only when the gain is clear.
5. **The same measure for placement**, so that `least-loaded` and the rebalancer aim at the same target.

Database size is a separate concern from traffic: it bounds the disk of a member and the time of a restore, and
can be a second constraint of the same policy rather than its own.
