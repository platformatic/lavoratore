# Design: the Durable Objects lifecycle of the Wrangler exports

Status: implemented, released in 0.4.0 (#64). Since 0.6.0 the deployments can also be ordered by the approvals of ICC instead of the command, and a deployment admitted before can be admitted again with `--readmit`: see [move and rebalance](move-and-rebalance.md). The user documentation is the "Exports" section of [Durable Objects](../durable-objects.md#exports).

## Problem

The `exports` map of the Wrangler configuration declares the state each class should be in, not the steps which led
there. Cloudflare keeps the namespaces it provisioned, so it can drop the history: a rename tombstone can be removed
once applied, and a class can be deleted, created again and deleted again with the same name.

Lavoratore derives the location of the data from the configuration alone: the namespace key is
`namespaceKeyId(application, originalName)`, where the original name comes from replaying the migrations. With the
exports, the original name can leave the configuration, and two deletions of the same name look the same. Supporting
renames and deletions therefore needs Lavoratore to keep its own record of the namespaces: the catalog.

Transfers between Workers stay unsupported.

## The catalog

One document per application, holding every namespace the application ever had:

```json
{
  "revision": 4,
  "namespaces": [
    { "keyId": "3f2a...", "name": "Room", "aliases": ["ChatRoom"], "originalName": "ChatRoom", "storage": "sqlite", "generation": 1, "state": "live" },
    { "keyId": "91bc...", "name": "Counter", "aliases": [], "originalName": "Counter", "storage": "sqlite", "generation": 1, "state": "deleted", "revision": 3 },
    { "keyId": "07de...", "name": "Counter", "aliases": [], "originalName": "Counter", "storage": "sqlite", "generation": 2, "state": "live" }
  ],
  "deployments": [{ "id": "dpl_a", "revision": 1 }, { "id": "dpl_b", "revision": 3 }, { "id": "dpl_c", "revision": 4 }]
}
```

- `keyId` is the namespace identity: the folder of the local databases, the second part of the object keys in Valkey
  (`<application>/<keyId>/<id>`) and the prefix of the replicas. It never changes, and is never reused.
- Generation 1 keeps the current key, `namespaceKeyId(application, originalName)`, so existing data is found. A class
  created again after a deletion gets the next generation, and the key `namespaceKeyId(application,
  "<originalName>#<generation>")`: the cleanup of a deleted generation can never touch the data of a later one.
- `state` is `live`, `deleting` (committed, cleanup pending) or `deleted` (cleanup done).
- `revision` increases with every committed lifecycle change. Writers use compare-and-swap on it, so concurrent pods
  commit each change once.
- Object IDs do not depend on the namespace (they are scoped to the application), so renames keep them.

### Where the catalog lives

It must be as durable as the data and shared by the pods which share the data:

| Setup | Data | Catalog |
| --- | --- | --- |
| with `storage.replica`, any placement | the replica | the replica: a `<tablePrefix>_catalog` table in Postgres (row per application, `UPDATE ... WHERE revision = $expected`), or `.lavoratore/catalog/<application>.json` in S3 (`If-Match` on the ETag, `If-None-Match: *` for the first write), through lavoratore-replication |
| `coordinator` placement without replica | the volumes of the members | Valkey, `<prefix>:do:catalog`, with a Lua compare-and-swap. If Valkey loses its data, the history is lost as it is for the placement today: a warning documents it |
| `local` placement without replica | the local volume | the local registry, `registry.db`, in a `catalog` table |

The catalog interface is the same for all of them: `load()` returns `{ document, version }`, `commit(document,
version)` returns the new version or a conflict.

## Reconciliation

Every worker thread of the application reconciles at startup, before handling calls (`DurableObjectHost.start()`):

1. Load the catalog. When there is none, import it (see below).
2. Compute a plan from the declaration (exports or migrations), the Worker module and the catalog. The plan is pure,
   computed and validated completely before anything is written.
3. When the plan changes the catalog and the deployment is not stale, commit it with compare-and-swap. On conflict,
   reload and plan again.
4. Resolve the class records from the committed catalog: name, aliases and `keyId` of every live namespace. Alarms are
   delivered to the class found from the `keyId` of their object key, so renames and recreations do not misroute them.
5. Run the pending cleanups, and report.

Hosts then refresh the catalog periodically (`catalogRefreshInterval`, 10 seconds by default), to learn about the
changes committed by newer deployments. A call naming a class the host does not know, i.e. renamed by a newer
deployment, refreshes at once (at most once per second).

### Rules

| Declaration | Catalog | Result |
| --- | --- | --- |
| `X` created | `X` live | nothing |
| `X` created | no live `X` | new namespace: generation 1, or the next one when namespaces with the original name `X` existed |
| `A` renamed to `B` | `A` live | `A` becomes `B`, `A` is added to its aliases; same `keyId` |
| `A` renamed to `B` | `B` live with alias `A` | nothing: the tombstone is applied, and reported as removable |
| `A` renamed to `B` | neither | `B` is created with the original name `A`, as the migrations would |
| `X` deleted | `X` live | `X` becomes `deleting`, then `deleted` once cleaned up |
| `X` deleted | no live `X` | nothing: reported as removable |
| no entry | `X` live | error: the namespace must be declared, or deleted |

Validation, before any change:

- `renamed_to` must name a live entry of the same exports; no self-renames; a name is the target of one rename at most.
- `storage` is `sqlite` or `legacy-kv` for live entries; the storage of an existing namespace cannot change.
- A deleted class must not be exported by the Worker module, nor referenced by a binding of any application of the
  Watt instance, as on Cloudflare. Bindings to other applications resolve within the Watt instance, so its
  applications are all the possible callers. The bindings in effect are checked (the application configuration
  overrides Wrangler by name), against every name of the deleted namespace, its previous names included unless a live
  class took them, while planning, before anything is committed.
- A live entry must be exported by the Worker module (as today).
- `exports` and `migrations` in the Wrangler configuration are mutually exclusive (as today).
- Transfers are rejected.

### Stale deployments

During a rolling update, or with skew protection, pods of several deployments run together and can restart. A pod
reconciles when it starts, so it must know whether its deployment is newer or older than the last change: an old pod
declaring `Counter` live must not create it again after a newer deployment deleted it.

A stale deployment commits nothing, and resolves its classes through the class-to-namespace mapping recorded for it
when it was current (mappings are shared by the deployments with the same one, so they grow with the changes, not with
the deployments). It therefore never reaches a namespace created after it: after `Counter` was deleted and created
again, or after `A` was renamed to `B` and a new `A` created, its `Counter` is deleted and its `A` is the namespace
now named `B`. A stale deployment never seen before has no mapping: it resolves by name and previous names, among the
namespaces created by versions not newer than its own.

Pods of different deployments can name classes differently, so calls forwarded between members carry the namespace key
(`invokeNamespace` and `alarmNamespace` of the member gateway), and the receiving pod resolves the class from it. A
pod which does not host the namespace refuses the call. Members running a Lavoratore without these methods get the
calls by class name, detected once per session.

### Ordering deployments

A pod knows when it starts, not when its deployment was made, and a rollout can start late: an older deployment whose
first pod reaches the catalog after a newer one deleted `Counter` looks new. The order cannot come from the pods.

Decision: as Cloudflare does in `wrangler deploy`, the renames, deletions and creations again are applied by one
authoritative step per deployment, before its rollout: `wattpm <application>:durable-objects:apply`.

- The command plans in the `admit` mode: it applies the changes, and records the deployment with the next admission
  number. Before writing, it checks what the pods check at startup: the declaration against the catalog, the exports
  of the Worker module (imported with the same loader hooks as the runner), and the bindings of the other applications
  (read from the runtime configuration of the project). Admitting a deployment older than the last admitted one is
  refused, unless `--readmit` is given (0.6.0), which admits it again above the newer ones, for a rollback.
- Pods plan in the `follow` mode. An admitted deployment older than the last admission is stale. A deployment never
  admitted writes nothing and serves only the mapping recorded for it, i.e. when it ran before the command was in use,
  for the namespaces still live: matching its declaration with the catalog is not enough, since an older deployment can
  declare a class deleted and created again since. Its other classes are unavailable (`unapplied`), with an error naming
  the command. A pod refreshing the catalog replaces its classes whenever the plan changes nothing and differs from what
  it serves, so the command releases the pods already waiting.
- Admissions are checked before the order of the migrations, and a stale plan skips the deletions of the migrations of
  the pod: a new pod of a deployment whose migrations are older or diverge would otherwise apply its own deletions,
  replicas included.
- Members of a Lavoratore without namespace forwarding receive no forwarded call: they resolve classes by name, and no
  name proves the namespace they reach (migrations can rename A to B and C to A, and classes can be created again). A
  rolling upgrade from such a version makes the objects they own unavailable until they are replaced.
- An `exports` map without Durable Objects keeps the application on the exports, at startup and in the commands. A
  Worker whose exports only declare entrypoints hosts nothing, unless it has a catalog to follow.
- Every plan carries `applyMigrations`, the permission to run the migrations of the deployment with their deletions of
  local data, alarms and replicas. It is false for stale plans and for deployments the command did not admit, and the
  host runs migrations only with it.
- Applications using migrations need no command until a deployment uses the exports (`exportsUsed`): migrations order
  themselves. From then on migrations are rejected, and the follow mode applies to them as to the exports.
- `durableObjects.apply` selects `command` (the only value allowed with the `coordinator` placement) or `start` (the default
  with the `local` placement), where the first pod applies the changes and deployments are ordered by first sight: right for a single
  Watt instance and local development, where one deployment runs at a time.
- Migrations need neither: they only grow, so tags which are a prefix of the applied ones are older, and diverging ones
  cannot be ordered and are treated as stale. The catalog records the applied tags (`appliedMigrations`).

Options considered:

| Option | Order | Cost | Decision |
| --- | --- | --- | --- |
| Apply command per deployment, as `wrangler deploy` on Cloudflare | strict: the order of the commands | a step in the pipelines which rename or delete classes | chosen, default with the `coordinator` placement |
| Version of the application (`package.json`), compared as semver | as good as the version bumps | none when releases bump the version | rejected: correctness depends on every deployment bumping it |
| Deployment time baked at build or deploy | as good as the time source | someone must set it in every build or deploy | rejected: no natural owner without a platform |
| First sight only | wrong for late first starts | none | kept as the `start` mode |

### Importing the migrations

When an application has no catalog yet:

- With migrations, the catalog is built by replaying them: every class with its original name, aliases and the
  current key; deleted classes as `deleted`. Applications using migrations keep the catalog current at every start,
  so that they can move to the exports later, including after renames.
- With exports, the catalog is built from the exports as declared, rename tombstones included. A rename whose
  tombstone was already removed cannot be recovered: existing applications must start the new version with their
  tombstones in place, or with their migrations, once.

Moving back from exports to migrations is rejected once the exports changed the catalog (renamed, deleted or created a
second generation), as Cloudflare does.

## Deletion

Deleting a namespace removes data permanently, on every pod, while pods of older deployments may still run it.

1. Commit `deleting`. From this point no pod activates objects of the namespace: hosts check the state on activation,
   and learn it at startup or at the next refresh.
2. Fence the owners which have not refreshed yet, in the replica: the deletion marker (tag `catalog:<keyId>`) is recorded
   first, then every replica of the namespace gets a tombstone generation (2^62, higher than any lease token), then the
   files are deleted. An activation registers its generation before checking the marker: either it sees the marker,
   or the tombstone supersedes the generation it registered. Uploads of the former owners are rejected once the
   tombstone is set (Postgres locks the generation row in the upload transaction, so the tombstone waits for the
   uploads in flight, whose files the next step deletes; S3 fences them, and they are ignored by every read). The
   steps are idempotent and run completely on every retry. Deletions made by migrations keep their previous
   behavior, since migrations can create a deleted class again in the same namespace. The leases are deleted from
   Valkey or the local registry, so owners stop at their next renewal.
3. Invalidate routing: delete the destinations, leases and alarms of the namespace in Valkey, or the alarms in the local
   registry. Alarms are delivered with their object key, and dropped when its `keyId` is not live.
4. Close the local instances, and delete the local folder of the namespace. Every pod does it for its own volume, at
   startup and at refresh, whenever the folder of a non live namespace exists.
5. Delete the replicas, recorded with the deletion marker of the existing replication code, using the `keyId` as the
   identity. Then commit `deleted`. A failed cleanup stays `deleting` and is retried by the next start or refresh of
   any pod.

Every step is idempotent, so an interrupted deployment resumes where it stopped.

## Rename

Only the catalog changes: the name and the aliases. The `keyId`, the data, the alarms and the replicas stay where they
are. Callers using the old name, such as other applications, keep working through the aliases. Once the rename is
applied, its tombstone can be removed from the exports.

## Reporting

At startup, and in the application command `wattpm <application>:durable-objects:status`, which also previews the
changes of a configuration not deployed yet:

- applied changes, with their revision;
- pending cleanups and their last error;
- invalid declarations, as startup errors;
- tombstones which can be removed from the exports: renames and deletions applied and cleaned up.

## Rollback

- A rollback to a deployment older than a lifecycle change runs as a stale deployment: renamed classes keep working
  through their aliases, deleted classes stay deleted.
- A deletion cannot be undone: the data is gone.

## Testing

- Unit: the planner (every row of the rules, validation, staleness), the catalog backends (local, Postgres, S3, Valkey)
  with concurrent commits.
- Runtime: rename then removal of the tombstone; delete, create again, delete again with a replica; moving from
  migrations with renames to exports.
- Failures: two pods reconciling together, a stale deployment restarting, a crash between `deleting` and `deleted`, a
  failed replica cleanup retried.

## Decisions

1. The catalog of the `coordinator` placement without replica lives in Valkey, with a documented warning.
2. Renames, deletions and creations again are applied by `durable-objects:apply`, once per deployment before its
   rollout (`apply: "command"`, the default with the `coordinator` placement), or by the first pod (`apply: "start"`).
   Migrations are ordered by themselves. `PLT_DEPLOYMENT_ID` only identifies deployments.
3. Once a deployment used the exports, migrations are rejected, as on Cloudflare (`exportsUsed`): an older deployment
   extending its migrations could otherwise delete classes the exports keep.
