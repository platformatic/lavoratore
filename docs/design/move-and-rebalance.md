# Design: moving Durable Objects between members

Status: in progress. Tasks 1 (move primitive), 2 (owned index), 3 (operator command), 4 (drain), 5 (policy), 7
(caposquadra) and the scheduler, the deployment advertisements and the promotion flag of task 6 are implemented, as is
the documentation of task 8; the generation-gated promotion, the catalog adoption and the re-admission of task 6, the
demo of task 8, and tasks 9 and 10 are not.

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

All tasks depend on #71 (`fix/durable-objects-review`), which adds namespace advertisements and limits placement to
members hosting the object's namespace. On `main`, member records contain only address and load. Merge #71 first,
or base the work on its branch.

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
A policy based on database size or call rate can use the same interface.

### Scheduler

`lib/durable/balance/rebalancer.js` runs from the alarm scheduler's location: the worker with the lowest index, or
lavoratore-caposquadra. A Valkey claim allows one member per application to rebalance at a time.

On each interval, or sooner when membership changes, it reads member records and owned sets, calls `plan`, then
asks each source to `moveObjects(keyId, count, to)` over the member session. The source knows which objects are
busy: it chooses idle objects first (no in-flight events or open WebSockets), then the least recently used, skipping
those already moving. The scheduler logs and counts the results.

Configuration under `placement.rebalance`:

| Option | Default |
| --- | --- |
| `enabled` | `true` with a replica, otherwise `false` |
| `interval` | 30 seconds |
| `tolerance` | 0.2 |
| `maxMovesPerRound` | 20 |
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
`ordering: icc` under the catalog's compare-and-swap when starting with `placement.ordering: "icc"`. Watt-extra sets this option and
registers the pod with ICC only after the host starts. ICC issues approvals only for registered pods, so adoption
precedes the first approval. A promotion reaching an unadopted catalog is refused and logged.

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
3. ICC requests [drain](#draining-at-shutdown) through `plt:lavoratore:drain` on every pod of A and waits for all to
   answer `drained` before terminating A. Since no pod has received `SIGTERM`, this drain has no termination deadline.

The drain returns one of these statuses:

| Status | Meaning |
| --- | --- |
| `drained` | Owned set empty, no held leases, no pending replica uploads or releases, and no moves in flight |
| `blocked` | Objects have no eligible target; return their count and namespaces, keep serving them and retry later |
| `partial` | Other failures, such as refusal, timeout or a lost compare-and-swap; return moved, rebound, failed and remaining counts |

An empty owned set alone is insufficient: rebinding removes entries before eviction releases leases and finishes
replication. The drain waits for its evictions; repeated requests join the running drain. A lease left afterward
means `partial`. Retrying drains what remains; after a pod restart it reads the new owned set, which on-demand
resolution may already have reduced. Shutdown logs the same statuses for whatever its grace period allowed.

ICC records two retirement outcomes:

- **Retired:** after the skew grace period, drain until every pod answers `drained`. Blocked or partial drains keep
  the version alive and visible with their last counts. Max-alive marks it overdue and alerts; it does not kill it.
- **Forced:** manual expiry is the only path that terminates before completion. Send `SIGTERM`, let shutdown drain
  within its grace period, and recover remaining objects on demand. Replicated data survives, but the remaining
  objects lose the warm handover. Record the outcome and the last drain counts.

Select this expire policy with `plt.dev/durable-objects: "true"`, as the workflow policy uses `plt.dev/workflow`.
A pod killed mid-drain recovers through the lease and on-demand resolution rules.

Task 9 supplies the ICC integration required for this automatic workflow. Until it ships, deployments get a
shutdown drain bounded by `terminationGracePeriodSeconds`, followed by on-demand recovery. Background evacuation
reduces the remaining work but cannot remove that deadline.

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
- `lavoratore_do_move_seconds{reason}` measures rebind to source lease release.
- `lavoratore_do_evictions_total` gains reason `moved`.
- Log each move's object, members and reason at `info`, and each drain's summary.

## Tasks

Implement in order, with tests and documentation for each task. All depend on #71. The optional commands in task 3
do not gate the automatic workflow; task 9 is required to deliver it with ICC.

1. **Move primitive.** Done in this branch: the lease destination checks and `rebindDestination` in `valkey.js`,
   gateway `evict` and `prepare` in `cluster.js` and `router.js`, and `moveObject` with eviction reason `moved` in
   `host.js`, reachable through the `plt:lavoratore:durable-objects:move` message. Cluster tests with Valkey and
   Postgres cover data and immediate target activation, alarms, WebSocket reconnects, ineligible targets, concurrent
   moves, missing replicas, moves during in-flight events, a mover dying after the rebind, evictions delivered after
   the object moved back, and a hibernated object waking up during a refused renewal. The rebind refuses a draining
   target atomically, as the resolve script of `@platformatic/coordinator` 0.6 refuses new placements and orphan
   reassignments to a draining member.
2. **Owned index.** Done in this branch: `memberIndex` of `@platformatic/coordinator` 0.6 on the registry and the
   members, the owned sets maintained by the rebind, release and deletion scripts of `valkey.js`, `listOwned()`,
   `countOwned()`, `ownedCounts()` and `placedOn()`, which the drain, the command and the status read instead of
   scanning the placements once the marker `<prefix>:owned-index` exists. The members advertise the `owned-index`
   feature with their records; the first worker of a member builds the index under a claim when the marker is absent
   and every live member advertises the feature, at startup and with every catalog refresh, and
   `durable-objects:rebuild-index` runs the same idempotent build by hand, which also removes stale entries. The
   minimum writer version and the revocation of the write access of legacy writers are documented as the
   responsibility of the deployment, not enforced: a legacy binary which starts after the build still writes
   placements without indexing them. Tested: every destination mutation, existing placements and stale entries, the
   claim, the feature gate with a legacy record, the build by the members and by the command, and the status line.
3. **Optional commands.** Done in this branch: `durable-objects:move` in `commands.js`, with the single-object and
   the `--from` forms, and the live members with their object counts in `durable-objects:status`. The command runs
   the shared steps of `lib/durable/move.js` from outside the Watt instances, with a `ClusterNode` which advertises
   no membership. Without the owned index, the objects of a member are found by scanning the destinations, and
   `--from` without `--limit` moves the objects found rather than draining the member: the drain, which sets
   `draining=1` first and reports `drained`, comes with task 4. Tested via `loadApplicationsCommands`.
4. **Drain.** Done in this branch: the member flag, the shutdown drain bounded by `placement.drainTimeout`, in
   which each thread moves the objects it holds and rebinds the idle ones, the `plt:lavoratore:drain` message, the
   statuses, the drain form of the command, and `placement.drainOnStop`. `drained` requires no object placed on the
   member and no lease held by any of its threads, both found by scanning Valkey until the owned index exists, so a
   drain served by another thread waits for the evictions of the first. The flag is cleared by the first thread of a
   process of the Watt instance only, told by its PID and start time, and the shutdown drain runs only when the
   runtime reports that the whole instance stops, not when a worker is removed or replaced. `drained` also requires
   that no eviction or move is in flight in any running thread of the member, which the threads report to each
   other and to the command, and that the replication application of the Watt instance has no upload in flight: the
   uploads of a thread which stopped run there, outlive it, and its leases can expire before they complete. A member
   resolving an object placed on a draining member moves it right away. New placements and orphan reassignments
   check the flag atomically in the resolve script of `@platformatic/coordinator` 0.6, whose `Member.setDraining()`
   keeps the flag in a record written again after it expired and whose `listLiveMembers()` reports it. Every writer
   of the record, the threads of the member and the caposquadra, learns at its heartbeat a flag set by another one
   or by the command, for the process it runs in; a new process clears the flag with the same command which records
   it. A draining member still moves an object placed on it before the flag, and not drained yet, before its first
   activation, when another member can receive it. Tested: active and idle handover without membership expiry, a
   member killed while draining, the timeout, `blocked` without targets, concurrent requests waiting for the leases
   and the pending work, failed checks reported as partial, late placements, and the flag cleared by a restart.
5. **Policy.** Done in this branch: `lib/durable/balance/even.js`, with the two passes, the shared move limit and a
   guard against moving an object back and forth (the two members must differ by more than one object). Tested:
   balanced and newly joined members, draining and unpromoted exclusions, namespaces with only one host, evacuation
   into empty members of a newer deployment, tolerance and the shared move limit.
6. **Scheduler and deployment ordering.** Partly done in this branch: `lib/durable/balance/rebalancer.js` runs from
   the alarm scheduler thread, or from lavoratore-caposquadra, under the claim `<prefix>:do:rebalance` which lasts an
   interval, and only once the owned index is built; `DurableObjectHost.moveObjects()` chooses the objects of a
   member (inactive first, then idle by least recent use, then busy, skipping those being moved and those moved within
   the cooldown, marked in Valkey by every move) and `requestMoves()` reaches the source member through its gateway;
   `placement.rebalance` holds the configuration; the members advertise `deployment: { id, admission }` from the
   catalog and `promoted`, and the strategy, the rebind script and the policy apply the shared target rule (promoted,
   not draining, hosting the namespace, newest admission). `placement.promoted` and the `plt:lavoratore:promote`
   message implement the flag of a staged deployment, kept in the record of the member for all its threads and reset
   by a new process from its configuration; the admission is re-read with every catalog refresh, since the command
   can admit a running deployment without changing its classes; every move, by the command too, marks the object for
   the cooldown; the rebalancing claim is renewed before and during each request of a round, and the source checks it before each move, so that both stop when it is lost; the flag of a staged member is written with its first heartbeat, before its record is live, and again after the record expires. The approval generation is done in this branch: `placement.ordering: "icc"` adopts the catalog
   (`adoptCatalog()`, under the compare-and-swap, creating it when there is none), the promote message carries
   `{ generation }` and applies the declaration in the admit mode under the gate of `planCatalog()` (applied, duplicate,
   superseded, unadopted; a declaration invalid against the catalog fails as the command would), the member is promoted
   only once its deployment is admitted, a staged member resolves its unapplied classes through the admitted
   deployments by name and previous names, `durable-objects:apply` takes `--readmit` and `--approval`, the status
   reports the ordering, and the host answers the promote and drain requests through the ITC of the runtime too, for
   watt-extra. The catalog tests below are in `durable-catalog.test.js`, and the promotion with a generation in
   `durable-icc.test.js`. The rebalancer runs on its interval only, not sooner on membership changes.
   Tested: scale-up within a few rounds with the data following, busy-object avoidance, cooldown, the promotion flag
   and the admission advertisement, and the scheduler in isolation. Catalog tests must cover:

   - Two pods applying one approval generation only once.
   - A replacement or scale-up pod receiving the existing approval becomes eligible without changing the admission.
   - B approved before C, but B's delayed promotion arrives after C applies: C remains newest, whether a sibling
     applied B earlier or B never applied.
   - Rollback to B with a new generation re-admits it above C.
   - At generation 10, reject a command without approval. An ICC-issued generation 12 applies C; delayed B at 11
     is superseded.
   - A command committed before adoption stands; the first approval, generation 1, applies above it. A command
     losing the compare-and-swap to adoption is refused on retry.
   - Reject promotion on an unadopted catalog.

7. **Caposquadra.** Done in this branch: the join carries the advertisement (namespaces, deployment, promotion) and
   the rebalance options, lavoratore-caposquadra runs one rebalancer per application, asking the application for the
   moves through `plt:lavoratore:durable-objects:move-objects`, and the application workers run none when it is
   present. Tested with a replicated caposquadra fixture.
8. **Documentation and demo.** Documentation done in this branch: `durable-objects.md` (index, rebalancing,
   deployments and promotion, caposquadra, status, metrics), `configuration.md` (`placement.promoted`,
   `placement.rebalance`) and `deployment.md` (rebalancing during scale-up and rollouts, `minReadySeconds`, schema
   compatibility). The demo of scale-up rebalancing and deployment draining in lavoratore-demo waits for the release
   of these changes.
9. **ICC integration.** The Lavoratore side is done with task 6: adoption, the gated promotion, re-admission, the
   ITC handlers, and the drain message answering at once with `{ wait: false }` for a poller. Implemented in their
   repositories, in branches: watt-extra (`feat/durable-objects`: the `durableObjects.staged` flag of the registration
   patches `placement.promoted` and `placement.ordering` of the Lavoratore applications, the `durable-objects-promote`
   and `durable-objects-drain` commands are forwarded to them through the ITC of the runtime and answered with their
   aggregate result; additive, older ICC and applications unaffected) and ICC (`feat/durable-objects`; see
   `docs/durable-objects.md` of ICC). ICC keeps its two expire policies and declares nothing at deploy time: a version
   whose pods run Lavoratore, known from the application types watt-extra reports, is asked to drain when it is
   demoted to draining and on every check, and is torn down only once its policy agrees and every pod answered
   `drained`; past max-alive an undrained version is marked overdue and reported instead of being expired, and a
   manual expiry is recorded as forced. Every version becoming active takes the next approval generation of its
   application, delivered to the pods running Lavoratore until acknowledged, again when a pod reports running or its
   state, and from the leader on every check. This replaces the "expire policy" and `plt.dev/durable-objects`
   selection of the section above. Scale-down stays on the shutdown drain, bounded by `placement.drainTimeout`: ICC
   choosing and draining the pods before the replica count changes, then steering the ReplicaSet with the deletion
   cost annotation (or ECS scale-in protection), is future work in the scaler and machinist. Left: end-to-end tests of
   replacement and scale-up after approval, lost promotion messages and replacement pods during retirement against a
   cluster, and the demonstration of deployment and retirement without invoking a Watt command.
10. **Later work.** Database transfer without a replica and policies based on size or traffic.
