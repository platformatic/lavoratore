# Design: catalog-driven Durable Object lifecycle

Status: proposal, 2026-11-17. Configuration and protocol additions below are proposed, not implemented.

## Why change

Today ICC sends promotion and drain commands to every pod. It discovers members, tracks acknowledgements,
retries delivery and handles pods added after approval. Lavoratore already stores the deployment decision in
the application's namespace catalog, but each pod still needs a command before it acts on that decision.

Instead, ICC should record an approval once per application catalog. Lavoratore should continuously reconcile
its members against that state. A missed notification, restart or scale-up then follows the same recovery path.
ICC still decides which version is approved and when an old version can be removed.

This replaces the ICC orchestration described in [move-and-rebalance.md](./move-and-rebalance.md). It reuses
the move primitive, leases, replica fencing, owned index and drain implementation. Deployments without ICC
keep their existing command and migration behavior. No CRD or operator command is required for ICC deployments.

## Responsibilities

```mermaid
flowchart LR
    ICC["ICC: approval and retirement policy"] -->|"Apply approval through watt-extra"| Host["One pod of the approved version"]
    Host -->|"Compare-and-swap"| Catalog["Application catalog"]
    Catalog -->|"Periodic reconciliation"| Members["Lavoratore members"]
    Members -->|"Readiness and drain progress"| Registry["Shared member status"]
    Registry -->|"Version status through a pod"| ICC
    style ICC fill:#dbeafe,stroke:#3b82f6,color:#1e3a5f
    style Catalog fill:#dbeafe,stroke:#3b82f6,color:#1e3a5f
    style Members fill:#d1fae5,stroke:#16a34a,color:#14532d
    style Registry fill:#fef3c7,stroke:#d97706,color:#78350f
```

ICC persists approval generations, retries an approval until its application is confirmed, checks version
status and controls teardown. Watt-extra forwards requests and supplies startup identity and management mode.
Lavoratore applies declarations, reconciles local readiness, moves objects and publishes progress.

There is one catalog per Lavoratore application, not one transaction for an entire Watt runtime. A runtime
with several such applications must report each result. A partial application is retried; ICC cannot treat
one successful catalog write as success for all applications.

## Identity and startup

Every ICC-managed deployment needs an immutable identity that distinguishes versions with identical class
declarations. The declaration fingerprint is not sufficient: A and B can export the same classes while running
different code. Replicas and restarts of the same deployment share its identity. A rollback reuses that identity
with a new approval generation. An in-place image change must resolve to a distinct identity even when the
customer reuses a workload name or version label.

Use these sources:

1. Preserve an existing image-baked `PLT_DEPLOYMENT_ID`. It also identifies client assets for skew protection;
   neither ICC nor watt-extra may silently replace it.
2. When no identity is baked in, ICC supplies the canonical identity in the workload template it creates.
3. For customer-managed workloads, watt-extra obtains that same identity from registration before starting
   the application workers. The response must distinguish the deployment revision, not just name the workload.

ICC must resolve these sources consistently and reject conflicting identities. Reusing a baked identity for
different releases is a configuration error. The selected identity stays fixed for the lifetime of the runtime;
a late registration response must not move a running host from a fingerprint identity to an ICC identity.

Add explicit `placement.ordering: "icc"` for coordinator placement. This is a stable management mode, not a
per-version staged flag. It must be available before Lavoratore starts, including during an ICC outage. ICC
sets it for managed workloads; customer-managed workloads must opt in through their Watt packaging. Wrangler
configuration and Worker source remain unchanged.

In this mode:

- A missing identity prevents the Durable Object host from starting. Registration-only installations wait
  for ICC; they never silently start using a fingerprint.
- A missing catalog means the deployment is unapproved. It serves no local classes and applies no migrations.
  Existing live namespaces can be reached as a client once the catalog is available.
- A catalog read failure leaves a new member ineligible. An existing member cannot infer a new role or report
  successful retirement from that failure; object access still obeys the existing lease rules.
- The host adopts ICC ordering under catalog compare-and-swap before registration can make it eligible for
  approval. Promotions require adoption. A command racing adoption either commits before it or retries and
  is refused without an ICC-issued approval. Adoption introduces no second approval counter.

With identity and mode in the template, scale-up does not require ICC to be reachable. Registration fallback
removes per-pod lifecycle commands but retains the startup dependency on ICC.

## Desired role and observed state

The catalog determines the desired role. Member status reports whether the work required by that role is done.

| Catalog state for this deployment | Desired role | Member behavior |
| --- | --- | --- |
| Not admitted | Staged | Forward calls to eligible owners; host no objects and run no migrations |
| Newest admitted | Active | Reconcile classes and migrations, then become eligible for placement |
| Admitted, but not newest | Retiring | Accept no new placements once retirement is established; hand existing objects to ready targets |

Admission does not mean readiness. An active member can still be preparing or blocked. A retiring member can
still own and serve objects while waiting for a target or finishing a handover. Old HTTP versions remain
available under skew protection and forward Durable Object calls to their current owners.

Each member publishes its deployment identity, process incarnation, observed approval generation, desired
role, readiness, drain state and last error. A new incarnation invalidates the old process's readiness and
drain result. Worker readiness must be enforced before that worker can accept objects, even if another worker
of the same member has already completed reconciliation.

## Approval and reconciliation

ICC sends an approval to one reachable pod of the approved version, with the deployment identity and approval
generation. It can retry on another pod of that version. A pod of a different version cannot apply the target's
declaration on its behalf.

The catalog write retains the existing generation gate: a newer approval applies, an identical approval is
idempotent, and an older approval cannot overwrite it. A duplicate must match the deployment and declaration
originally associated with that generation; conflicting reuse is an error. A committed reply means the
declaration was recorded, not that every member is ready.

Each host reconciles at startup and on the catalog refresh interval, currently 10 seconds by default:

1. Read the catalog and derive the desired role and approval generation.
2. Cancel local transitions belonging to an older observed generation.
3. For an active member, stop retirement work, reconcile its namespaces and complete required migration
   cleanup. Only then publish readiness and allow new placements.
4. For a retiring member, exclude it from new placement and run the existing drain toward eligible, ready
   members of the newest deployment. Without a target, retain ownership and report blocked progress.
5. Publish progress for the current generation and process incarnation. Retry incomplete work on later rounds.

The approval write and local preparation are separate steps. If the writer crashes after committing, another
member must finish any shared cleanup and each member must finish its own preparation. Migration cleanup
therefore remains idempotent and retryable independently of the command handler. Superseded cleanup must not
delete a namespace created by a later deployment.

Notifications may shorten the polling delay, but are only hints. Correctness and recovery cannot depend on
their delivery. The 10-second interval is a normal convergence delay, not a bound during outages or slow work.

### Rollback and concurrent work

Reapproving A after B gives A a new generation. A stops its drains and becomes eligible after preparation;
B starts retiring. Readmission still validates A's declaration against the current catalog. Rollback does not
undo data writes or make an incompatible declaration valid.

Removing drain and resume messages does not remove generation fencing. A drain or readiness operation started
under an older generation must not later overwrite newer member state or publish a valid completion result.
Serialize local transitions and condition shared status changes on generation and process incarnation. Once a
newer generation is observed, older work cannot lower it. Generation-checked cancellation must finish before
a resumed member is advertised as ready.

Members can temporarily observe different catalog versions. Object moves must still use the existing atomic
target eligibility checks and lease fencing; an old catalog snapshot is never authority to bypass them. An
already committed move may finish safely while reconciliation changes direction. Catalog and Valkey writes
are separate, so implementation must explicitly handle crashes between them rather than assume a transaction
across both stores.

## Proving that a version drained

ICC asks a reachable pod for status of deployment A at approval generation G. That pod can belong to B, provided
it can read the same application's catalog and shared status. The response includes generation, deployment
identity, member counts, observed readiness, remaining placements, leases, pending work and errors. Missing
observations are reported as unknown, not as zero.

An empty owned set alone does not prove completion. The existing drain also waits for leases, in-flight events,
evictions, moves and replica uploads. Members publish completion only after those checks, while remaining
excluded from new placement.

Maintain a durable record of participating member incarnations for each deployment, separate from membership
heartbeats that expire. Enroll a member before it can host objects. A status query accounts for every enrolled
incarnation, including disconnected members and unresolved work from crashed processes. Expiry of a heartbeat
does not turn an unknown drain into a successful one.

Completion requires all of the following:

- The deployment is still retiring under G, and its members cannot acquire new placements under that state.
- Every participating incarnation has a valid completion result or explicit recovery evidence that its
  placements, leases and replication work have been settled.
- No unresolved destinations or work remain for that deployment. Late-starting retiring members remain
  ineligible and cannot invalidate completion by acquiring new objects.

After every old pod disappears, another version can still answer from these records. If the evidence is
incomplete, the answer stays unknown or blocked. Defining crash-recovery evidence and atomic enrollment/status
checks is part of the implementation, not an optimization that can be postponed.

Before teardown, ICC rechecks under its existing version transition coordination that A is still retiring and
G is still the relevant approval. A rollback invalidates earlier drain results. Normal expiry also requires the
existing traffic/workflow policy; Durable Object completion does not replace HTTP skew protection.

Deployment drains have no fixed duration. Large databases can take longer than a pod's termination grace
period because evacuation happens before termination. Max-alive reports overdue progress; forced retirement
remains an explicit action with its last known status recorded. Any automatic expiry path, including
`maxVersions`, must use the same completion gate. ReplicaSet scale-down still uses shutdown draining and is
outside this deployment-retirement change.

## Example

```mermaid
sequenceDiagram
    participant I as ICC
    participant B as Version B
    participant C as Catalog
    participant A as Version A
    I->>B: Apply approval 2 for B
    B->>C: Record declaration and approval 2
    B-->>I: Approval committed
    B->>C: Reconcile active role
    B->>B: Complete preparation and publish ready
    A->>C: Reconcile retiring role
    A->>B: Move objects using lease handover
    A->>A: Publish verified drain completion
    I->>B: Query A at approval 2
    B-->>I: Shared completion evidence for A
    I->>I: Recheck approval and expiry policy
    I->>A: Retire workload
```

If B's first pod dies after the catalog write, another B pod continues preparation without another approval.
If ICC rolls back to A with generation 3, the query result for generation 2 no longer authorizes teardown.

## Protocol changes

Keep the approval entry point, adding an explicit target identity and a committed result distinct from member
readiness. Add a version-status query carrying the deployment identity and expected approval generation.
Exact wire names and schemas should be finalized alongside the three repositories.

Watt-extra forwards these requests and aggregates application results. It no longer patches
`placement.promoted` or tracks per-pod lifecycle state. It still supplies startup identity and ICC mode.
Lavoratore applications without coordinator placement return explicit `unsupported` responses; a missing
handler or unreachable application is not success.

ICC retains an inventory of participating Lavoratore applications so that removing an application from B
cannot silently exclude A's catalog from retirement checks. Querying through any pod works only when it has
access to every required catalog. A missing application or inaccessible catalog blocks automatic completion.
Application removal and partial multi-application approvals need explicit handling before this replaces the
current protocol.

## Implementation plan

1. **Define startup and identity contracts.** Update `lib/durable/config.js`, `catalog.js`, schema/types and
   deployment documentation. In ICC's deployment builder and registration response, supply consistent immutable
   identity and management mode. Update watt-extra initialization to resolve them before workers start.
2. **Extract reconciliation.** Move preparation out of the command-only path in `lib/durable/host.js` into a
   retryable startup/refresh operation. Keep catalog admission separate from member readiness. Add automatic
   retirement, rollback cancellation and generation-checked status updates in `lib/durable/valkey.js`.
3. **Implement version status.** Add durable member enrollment, incarnation-scoped progress and aggregation.
   Cover crashed members, expired heartbeats, pending replica uploads and late scale-up before relying on it
   for teardown. Expose the query through runtime ITC and watt-extra.
4. **Simplify ICC.** Replace per-pod promotion acknowledgements and drain polling with retried approval per
   application and version-status queries. Preserve application inventory, expiry policy and rollback checks.
   Remove the staged config patch and per-pod commands only after the new path is complete.
5. **Exercise and document the complete flow.** Update the Kubernetes demo, deployment guide and operator
   status output. Keep existing manual tools for installations without ICC.

Required tests cover: identical class declarations with distinct identities; first boot without a catalog;
ICC unavailable with template identity and with registration-only identity; scale-up after approval; writer
crash after catalog commit; retryable migration failure; duplicate and superseded approvals; rollback during
an active drain; stale completion after process restart; lost heartbeat with unfinished uploads; a late old
pod after completion; partial application approval; application removal; and a large-object drain that
outlives the termination grace period without starting pod termination.

## Trade-off

This reduces independently maintained lifecycle state in ICC and makes restart recovery the normal path.
It moves responsibility into Lavoratore's reconciler and shared status model. Identity, readiness and proof of
drain completion are prerequisites: shipping only role derivation would simplify the messages while weakening
the guarantees that those messages currently enforce.
