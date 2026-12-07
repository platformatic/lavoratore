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

- The lease is renewed while the object is active, and for `dormantTimeout` after it is evicted, while it is dormant: it is released after that time, when the object is moved, and when the Watt instance drains or stops.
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
- When Valkey cannot be reached for that long, a thread loses the leases of all its objects together. They all stop at once, and are closed 16 at a time, those with a call waiting first: closing an object and replicating its last writes takes memory, and all of them together took a Watt instance near its limit over it. Until an object is closed it counts among the objects in memory, so the thread activates no more than it may meanwhile. The resets are logged one by one up to 10 per second, and the others in one warning with their count.
- Without a replica, the object databases stay on the volume of their member. When a member dies, its objects are unavailable until it comes back with the same `memberId` and volume. Set `placement.orphanPolicy` to `reassign` to move them to another member instead, with empty storage: only use it for objects whose data can be lost. With a [replica](#replication), the objects of a dead member move to another member, which restores them.
- Alarms are indexed in Valkey and delivered by every member, to the member owning each object.

Every worker of the application listens on `placement.listen` with `SO_REUSEPORT`, which requires Linux. The listener must not be exposed outside the cluster. Set `durableObjects.secret`, since the default one is derived from the application ID.

### Moving objects

Without a replica, an object stays on the member which first activated it until that member dies. With a [replica](#replication) and the `restore` orphan policy, the objects are moved between the live members, without losing data or pending events: by the [rebalancer](#rebalancing), by the [drain](#draining-a-member) of a member, and on request. The other applications of the Watt instance ask for a move with a message to the application:

```js
const result = await globalThis.platformatic.messaging.send('objects', 'plt:lavoratore:durable-objects:move', {
  className: 'Counter',
  id: env.COUNTER.idFromName('lobby').toString(),
  to: 'objects-1'
})
```

The object is given by its class and ID, or by its `objectKey`. `to` is the `memberId` of the new member, which must be live, host the class and not be draining. A move runs three steps, each of which can be repeated:

1. The placement is moved to the new member, atomically with the checks of the new member, and only if the object is still placed on the member the move started from. From then on, the previous member cannot acquire or renew the lease of the object, and callers with a stale placement learn the new one on their next call.
2. The previous member stops the object: new events are refused and retried by the callers on the new member, the events in flight complete within the remaining validity of the lease, which the previous member cannot renew anymore, its WebSockets are closed with code 1012, as on Cloudflare, so that the clients reconnect, its last writes are replicated and its lease is released. The step names the lease it stops: delivered late, after the object moved back and was activated again, it changes nothing.
3. The new member activates the object, restoring it from the replica, so that its next event finds it active. An object activated so which receives no event is evicted after `idleTimeout`, like any other. Unless `prepare` is `false` in the message, in which case the next event activates it. Alarms need no transfer: they are delivered to the member owning the object when they are due.

The result is `{ outcome: "moved", objectKey, from, to, evicted, prepared }`, `{ outcome: "unchanged" }` when the object was on the target already, or `{ outcome: "refused", reason }` when nothing was changed: `unplaced` (the object was never activated, or its member is dead), `moved` (it moved meanwhile), `dead`, `draining`, `unpromoted` or `unhosted` (the target is not live, is draining, is not [promoted](#deployments-and-promotion) or does not host the class). Moves need the `coordinator` placement and the replica, and fail otherwise.

A move interrupted after the first step completes on its own: the previous member sees its lease renewal refused within `placement.leaseTtl / 3`, and stops the object as in the second step; the new member activates the object on its next event. An event which outlives the lease fails with `PLT_LAVORATORE_DO_OWNERSHIP_LOST`: nothing the previous member did after its lease expired is acknowledged. A move is logged at `info`, and counted in `lavoratore_do_moves_total`.

Operators move objects with the command of the application, from the folder of the Watt runtime and with the environment variables of the application, as for [rebuilding the alarm index](#rebuilding-the-alarm-index):

```bash
wattpm <application>:durable-objects:move --class <name> --name <object name> --to <memberId>
wattpm <application>:durable-objects:move --class <name> --id <id> --to <memberId>
wattpm <application>:durable-objects:move --from <memberId> [--to <memberId>] [--limit <n>]
```

The first two forms move one object, by the name it was created with or by its ID. The third moves the objects placed on a member to the given member, or to members chosen by the strategy of the placement among the live members which host their class and are not draining. With `--limit`, up to that many objects are moved, and the member they are moved from keeps receiving new objects. Without it the member is drained: it is marked as draining and receives no new objects until it restarts or is resumed (see [draining a member](#draining-a-member)). With `--no-prepare`, the objects are not activated on their new member until their next event. The command connects to Valkey and to the members, and exits with an error when an object was not moved:

```
Moved the Durable Object "Counter" named "lobby" (objects/8f1c.../a3b2...) from "objects-0" to "objects-1": stopped on its previous member and activated on "objects-1".
```

### Draining a member

When a Watt instance stops, each of its threads moves the objects it holds to the other members, which restore them from the replica and serve them at once, and rebinds its idle objects, whose next event restores them on their new member: the objects do not wait for the record of the instance to expire. A worker removed or replaced while the instance keeps running does not drain the member: its objects move to the other threads of the instance. The instance is marked as draining first, so that it receives no new objects, and stays so until it restarts or is resumed. `placement.drainOnStop` enables it, by default with a replica, and `placement.drainTimeout` bounds it, 10 seconds by default: keep it below the graceful shutdown timeout of the runtime and the termination grace period of the pod. The objects left when it runs out, or which have no other member to go to, stop as without draining, and restart elsewhere on demand once the record expires.

A member is also drained without stopping it: with the `plt:lavoratore:drain` message, sent to the application by another application of the Watt instance, or from outside with `durable-objects:move --from <memberId>` and no `--limit`. Both report `{ status, moved, rebound, failed, blocked, restoring, remaining, held, namespaces }`. The status is `drained` when no object is placed on the member, none of its threads holds a lease, no eviction or move is running in any of them, and the replication application of the Watt instance has no upload in flight, including those of threads which stopped meanwhile; `blocked` when the `remaining` objects, of the classes listed in `namespaces`, have no other live member hosting their class, or, for `restoring` of them, only members which [restore too much already](#limiting-the-restores), in which case the member keeps serving them; and `partial` when some moves failed, work is still `held` after `placement.leaseTtl`, a check could not be completed, or the timeout ran out. A request made while a drain runs joins it, and draining again moves what is left. With `{ wait: false }` the message does not wait, for a poller such as ICC: it answers `{ status: "draining" }` while a drain runs in the thread it reached, otherwise the result of the last drain of the member, and starts a new drain unless that one drained everything; a drain which cannot run answers `unsupported`, and one which fails `partial`, with the error. With `{ force: true }` the objects the other members would not restore at once are rebound all the same, and restored by their next events; it also applies to a drain which is running. When the request includes `{ generation }`, the drain runs only if that generation matches the catalog's latest approval. An earlier catalog generation returns `waiting`. A later one returns `superseded`, whether the newer approval was another rollout or a rollback. Each drain is logged with its counts, and its moves are counted with the reason `drain`.

A draining member is never bound to a new object: the binding checks the flag atomically, so a member which chose it just before it started draining picks another. An object found on a draining member is moved to another member by the first member resolving it, or by the draining member itself before activating it, and by the next drain. The flag is kept by the heartbeats of the member, also in a record written again after it expired, and is cleared when the Watt instance restarts, which its threads tell from the process they run in, not when one of its threads does. It is also cleared without a restart by the `plt:lavoratore:resume` message, which stops the drains of the member in every thread and lets it receive objects again (`{ resumed: true }`), and by the promotion of a member whose deployment is the newest admitted one, i.e. a rollback (see [deployments and promotion](#deployments-and-promotion)).

### The index of the objects of each member

Valkey keeps, next to the placement of each object, the set of the objects placed on each member (`<keyPrefix>:<application>:owned:<memberId>`), maintained atomically with every placement, move, release and deletion. Drains, the rebalancer and `durable-objects:status` read it instead of scanning every placement.

The placements made by the versions of Lavoratore without the index are added to it once: when every live member advertises the index with its record, one member builds it under a claim, then writes a marker; until then, drains scan the placements and the rebalancer does not run. A member of an older version which starts after the build is not stopped from placing objects without indexing them, so finish the rollout of the version with the index before relying on it, and refuse rollbacks below that version. The build is idempotent and can also be run while the application runs, from the folder of the Watt runtime:

```bash
wattpm <application>:durable-objects:rebuild-index
```

It indexes every placement and removes the entries whose object is not placed on the member anymore. `durable-objects:status` says when the index is not built yet.

### Listing the objects of a member

The `plt:lavoratore:objects` message, sent to the application by another application of the Watt instance or by ICC through watt-extra, lists the objects the Watt instance holds, over its threads: `{ status: "ok", memberId, total, truncated, objects }`. Each object has its `className`, its `id`, its `name` when it is known, whether it is `internal`, i.e. of a class Lavoratore registers itself, such as the one of the queues, its `state` (`active`, or `hibernated` when it was evicted while its hibernatable WebSockets stay open), the size of its database as `storageBytes`, its open `webSockets`, its calls `inflight`, `lastUsed`, and its `load`, the CPU time of its events in cores, averaged over a minute; `storageBytes` and `lastUsed` are `null` for a hibernated object, and its `load` is 0. An object evicted with no WebSocket open is on no member, and is not listed. At most `limit` objects are returned, 1000 by default and at most, the most recently used first, and `total` counts them all. The message works with any placement. ICC, which reaches every Lavoratore application of the Watt instance, gets `{ status: "unsupported" }` from one without Durable Objects; such an application does not handle the message of another application.

The list can be narrowed, to show a page of the objects of a Watt instance, or one object: `objects` keeps the given ones, as `{ className, id }`, each once however many times it is given: all of them are looked up, and `limit` applies to those which are found; `className` the objects of a class; `prefix` those whose name starts with it, or whose ID is it. `order` is `lastUsed`, the default, or `name`, and `offset` skips the first objects. `total` then counts the objects which match. Send it to one Watt instance, for what somebody looks at: to list the objects of a class over all the Watt instances, use the index below.

### Listing the classes

The `plt:lavoratore:classes` message, sent to the application of any Watt instance, lists the classes of the application, by name, with how many objects each has. Every class is listed, also one whose objects are all out of memory, or which has none yet: the metrics have a class only once a Watt instance activated one of its objects. No Watt instance is asked for its objects: with the coordinator placement the counts are two counters per class, read from the index in Valkey. The message has no parameters.

```json
{
  "status": "ok",
  "complete": true,
  "classes": [
    { "className": "Counter", "internal": false, "total": 12400, "inMemory": 126 },
    { "className": "Room", "internal": false, "total": 0, "inMemory": 0 }
  ]
}
```

- The classes are those of the application, not of the deployment of the Watt instance which answers: the live namespaces of [the catalog](#the-catalog-of-the-namespaces), which the deployments share. During a rollout, a Watt instance of the older deployment lists a class the newer one added, by the name it has now, and not one it deleted.
- `total` counts the objects of the class which were ever activated, and `inMemory` those which are in memory: the same numbers as [the list of its objects](#listing-the-objects-of-a-class). An object left in memory by a Watt instance which was killed counts in `inMemory` until a page which lists it is read.
- `internal` is true for a class Lavoratore keeps for itself, i.e. the one behind the queues. These are not in the catalog: they are those of the Watt instance which answers.
- `complete` is false while a live Watt instance does not write the index: the objects it activates are missing or late, so the counts are lower bounds.
- When `placement.objectsIndex` is false the classes are listed without their counts: `total` and `inMemory` are null.
- Without the coordinator placement there is no index, and one Watt instance: `inMemory` counts the objects it holds, and `total` is null, since the objects which left memory are counted nowhere. `complete` is false. The count reads no database.

### Listing the objects of a class

With the coordinator placement, the objects of each class are indexed in Valkey: every object which was ever activated, by name, and the objects in memory, by activation. The `plt:lavoratore:objects:index` message, sent to the application of any Watt instance, reads a page of it: no Watt instance is asked for its objects, whatever their number, and the objects which are not in memory are listed too.

```json
{ "className": "Counter", "prefix": "cart-", "inMemory": false, "offset": 0, "limit": 20 }
```

```json
{
  "status": "ok",
  "className": "Counter",
  "total": 12400,
  "inMemory": 126,
  "truncated": false,
  "nextOffset": 20,
  "complete": true,
  "objects": [
    { "id": "5855...b4c0", "name": "cart-42", "memberId": "pod-1", "state": "active", "storageBytes": 12288, "webSockets": 0, "activatedAt": 1794999600000, "evictedAt": null }
  ]
}
```

- Without `inMemory` the objects are read by name, those without a name first: all of them, or those whose name starts with `prefix`. With it, the objects in memory are read by activation, the newest first.
- `name`, or `id`, answers for that object alone.
- `memberId` lists the objects of the class placed on that Watt instance instead, in memory or not, by ID: they are read from the set of the objects of the Watt instance, which has no order and no names, so `prefix` and `inMemory` do not apply. At most 10000 objects of the Watt instance are read, and `truncated` tells that it has more. An object which was placed and never activated, as when its first activation was refused, is listed, and found by its `id`, without a name, a size or an activation. `total` then counts the objects of the class in that set, and is the same on every page. An object which moved to another Watt instance meanwhile, and is still in the set, is counted and not listed: its page can come back short, or empty, and `nextOffset` still leads to the next one.
- `limit` is 100 at most. `nextOffset` is the `offset` of the page after this one, and null after the last page: follow it until it is null, and not `offset + limit` or the number of the objects returned, since a page can come back short, or empty, and still have others after it, see below.
- `total` counts the objects which match, and `inMemory` the objects of the class which are in memory.
- With `inMemory` and a `prefix`, the first 1000 objects with the prefix are read, and the ones in memory are kept: `truncated` tells that more have the prefix.
- The `state` of an object is `active`, `hibernated` (evicted while its hibernatable WebSockets stay open), `dormant` (evicted while its thread keeps its lease, see `dormantTimeout`) or `idle`. A dormant object is not counted among the objects in memory. `memberId` is the Watt instance it is placed on. `activatedAt` is when it was last activated, and `evictedAt` when it left memory: an idle object was last used between the two.
- `complete` is false while a live Watt instance does not write the index: the objects it activates are missing or late.
- The `status` is `unknown_class` for a class the application does not have, `invalid_id` for an ID which is not one of the application, and `unsupported` when `placement.objectsIndex` is false.

The index is written with the leases of the objects, i.e. when an object is activated, when it leaves memory, and every few seconds for the objects in memory whose size or WebSockets changed: no call writes it, and the list is late by a few seconds at most. The size of a database is read from SQLite only after one of its commits, and for a few milliseconds per renewal at most: when many objects wrote at once, their sizes are told over the next renewals, and the leases never wait for them. When an object was last used, its calls in flight and its load are not there: ask the Watt instance of the object, with `plt:lavoratore:objects` and `objects`.

A Watt instance which is killed does not say that its objects left memory. Whoever reads a page finds them without a lease and writes them as idle; until their page is read, they count in `inMemory`. Read by name, they are returned as idle. Read with `inMemory`, they are left out: the page is read again without them, a few times, and can still come back short, or empty, when many of them were ahead. `nextOffset` then points to the first object which was not returned.

The objects placed before the index existed are added by `wattpm <application>:durable-objects:rebuild-index`, without a name: the ID of an object does not tell its name, which is written when the object is activated again by its name. An object reached by its ID alone has no name either.

Without the coordinator placement there is no index, and one Watt instance: the message lists the objects it has in memory.

`wattpm <application>:durable-objects:objects --class <name>` prints the same list, with `--prefix`, `--name` or `--id`, `--in-memory`, `--member`, `--offset` and `--limit`.

See [the design](design/objects-index.md).

### Listing the members

The `plt:lavoratore:members` message, sent to the application of any Watt instance, lists the live Watt instances from Valkey: `{ status: "ok", memberId, members }`, where each member has its `memberId`, its `address`, the objects `placed` on it, the ones it has `inMemory`, whether it is `promoted` and `draining`, the event loop `utilization` of its busiest thread, its `room` (the objects it can still take in memory, null when it has no cap), the objects it is `giving` away for lack of room, and its `saturation`, the one of its fullest thread, null when it does not tell, see [saturation and scaling](#saturation-and-scaling).

With `memberId`, only that Watt instance is returned, with `placedByClass` too: the objects placed on it, counted by class. It reads the set of the objects of the Watt instance, 10000 at most, so ask it for the one somebody looks at, not for all. `placedByClassPartial` is true when the Watt instance has more objects than those read: the counts are then lower bounds.

### Diagnosing a cluster

`wattpm <application>:durable-objects:diagnose` checks that everything reaches what it needs. It reaches Valkey and the replica from where it runs, then asks every live Watt instance what it reaches: Valkey, the replica, and each of the other Watt instances, with the time each took to answer. It prints the members as above, and warns when none of them can take more objects, i.e. each is draining, not promoted, saturated or busy: the application then needs more Watt instances. It exits with an error when a check fails.

```
Valkey answers from here in 0.8 ms.
The replica answers from here in 31 ms.
Live members of the application "objects":
  pod-1: ws://10.0.1.4:3043, 4120 Durable Objects placed, 310 in memory, room for 690 more in memory, utilization 12%
    reaches Valkey (0.6 ms), the replica (24 ms), "pod-2" (1.9 ms)
  pod-2: ws://10.0.2.7:3043, 4098 Durable Objects placed, 295 in memory, room for 705 more in memory, utilization 9%
    reaches Valkey (0.7 ms), the replica (27 ms), "pod-1" (2.1 ms)
Every member reaches Valkey, the replica and the other members.
```

The command runs from a place which reaches Valkey and the Watt instances, i.e. a pod of the application. The `plt:lavoratore:diagnose` message asks one Watt instance what it reaches: `{ status: "ok", memberId, valkey, replica, members }`, where each check is `{ ok: true, ms }` or `{ ok: false, error }`, `replica` is null without one, and `members` has a check per other live Watt instance. A check which gets no answer in 5 seconds failed. When the other Watt instances cannot be listed, `members` is null and `membersError` tells why: the command counts it as a failure.

### Rebalancing

With a [replica](#replication), the objects are moved between the members so that each class is spread evenly, and leaves the members which are draining or belong to an older deployment: a member which joins receives objects within a few rounds, instead of only the new ones, and a new deployment receives the objects of the previous one while both run, so that the shutdown drain of the old pods has less to move. The rebalancer runs from the thread which delivers the alarms, the worker with the lowest index of the application or [lavoratore-caposquadra](#lavoratore-caposquadra), and one member per application rebalances at a time, under a claim in Valkey. It needs the [index](#the-index-of-the-objects-of-each-member).

Every `placement.rebalance.interval` (30 seconds), a round reads the live members, with the number of objects of each class placed on each, and plans the moves with `placement.rebalance.policy`. The `even` policy works by class, in two passes, sharing the moves of the round between the classes, i.e. `placement.rebalance.maxInactiveMovesPerRound` (200) objects in all, of which at most `placement.rebalance.maxMovesPerRound` (20) in memory, since those are restored on their new member while the others only change their placement: first the objects of the members which cannot receive any (draining, not promoted, or of an older deployment than the newest one hosting the class) go to the others, the least loaded first; then the members above the mean by more than `placement.rebalance.tolerance` (20%) give to those below it by as much, the most loaded to the least loaded, as long as the two differ by more than one object. A class hosted by no other member stays where it is. Nothing runs with fewer than `placement.rebalance.minMembers` (2) live members.

The policy chooses how many objects move between two members; the source chooses which. Objects which are not active go first, since only their placement moves; then the active objects with no event in flight and no open WebSocket, the least recently used first; then, in `move` mode, the busy objects. An object moved within `placement.rebalance.cooldown` (5 minutes) is not moved again by the rebalancer. Moving an object in memory restores it from the replica on its new member and closes its WebSockets, so `placement.rebalance.activeObjects` limits what the balance of the members moves: with the default, `idle`, the objects with an event in flight or an open WebSocket stay where they are, and with `keep` every object in memory does, so that only the placement of the objects nobody uses changes. The source checks activity again before each move. An object that becomes busy during handoff can still move. A member can then stay above its share while its objects are in use, and each round logs how many it left in place, as `kept`. Evacuation takes priority across all namespaces. Each round rotates the namespace visited first so that a namespace full of protected objects cannot repeatedly consume the balancing budget. The first pass is not limited: a member which is draining, not promoted or of an older deployment has to be emptied, so its objects move whatever the setting. The claim of a round is renewed while a source moves its objects, and the source checks it before each move: when another member takes the claim, because a round outlived it, both stop and the round is logged as lost. Each round is logged with its counts, and its moves are counted with the reason `rebalance`. `placement.rebalance.enabled` turns it off.

### Rebalancing by load

The `even` policy counts the objects placed on each member: one nobody called for days weighs as much as one serving a hundred calls a second. With `placement.rebalance.policy` set to `load`, the rebalancer also evens out the load of the members, so that a member whose objects are busy gives some of them to the others, whatever their numbers of objects.

The load of an object is the CPU time of its events per unit of time, in cores: 1 is a thread kept busy by that object alone. It is an average over a minute, so a burst does not make an object look busy for long, and it is a lower bound, as `lavoratore_do_event_cpu_seconds` is: the work an event does after its first `await` is not counted. The load of the active objects of each class is reported as the `lavoratore_do_cpu_load` metric, and the load of each object is in the answer of the `plt:lavoratore:objects` message.

Each round, the member which rebalances asks the others for the load of their objects by class, and plans in three passes. The first and the last are those of `even`: the members which are draining, not promoted or of an older deployment are emptied first, and the number of objects is evened out last, which is what spreads the objects nobody uses. With this policy that last pass gives only the objects without load, i.e. those which are not in memory or which nobody calls: an object in use moves for its load only, or it would take that load to a member which is busy with other objects. In between, for each class, the members above the mean load by more than `placement.rebalance.tolerance` give load to those below it by as much, the most loaded to the least loaded. The mean, the tolerance and `minLoad` are those of the class, and a member exchanges load once per class in a round, so a member hosting several classes can take part in several moves of the same round. A member which is idle for a class can be busy with the objects of the others: no move leaves its target with more load, over all the classes, than its own source, by the loads read for the round and whether the moves planned before it are made or not. Members whose loads differ by less than `placement.rebalance.minLoad` (0.05 cores) are left alone: below that the differences are noise, and a move costs a restore.

The moves by load and by count are planned from the same objects, and settled as they are made: the objects a member really gave for its load are taken off what it is asked to give by count, so a member which joins receives its share of the busy objects, not all of them, and a round stops once `placement.rebalance.maxMovesPerRound` objects moved. A member which keeps its busy objects, as `activeObjects` says, leaves the moves of the round to the objects nobody uses.

The source chooses the objects which carry the load it was asked to give, among those which are called, since the others have no load and move by count: the most loaded first, at most four for a move, as long as they fit in the load asked. Objects do not come in that size, so when load is still left to give, one heavier object goes too, never past what leaves the target as busy as the source; once half of what was asked is given, only if moving it gets closer to what was asked than keeping it. So a member whose load comes from one object keeps it, and a member with a few heavy objects gives one to a member which joins. An object at or below 0.001 cores counts as having no load: a member whose load is the sum of very many such objects has none to give, and is not evened out by this policy. A member which receives the objects of an emptied member in a round is given no load in that round, since those objects bring a load which is not measured yet. `placement.rebalance.activeObjects` applies: with `idle`, the default, an object caught during an event or holding a WebSocket stays, and an object which serves calls is idle between two of them, so it can move; with `keep` no object in memory moves, so no load does. The cooldown applies too, which keeps an object which just moved from being moved back. Its load goes with it: on its new member its average starts from the load it had, so that the member does not look idle and receive more.

A member which runs a version of Lavoratore without the load, or which does not report its load within a third of `placement.rebalance.interval`, 5 seconds at most, takes no part in the pass by load, and is neither asked nor waited for again until it answered, as a source or as a target, since it would look idle. The round which first meets such a member waits for it that long before it plans anything, the moves which empty a member included; the rounds after it do not wait. The placement of new objects does not use this load: `least-loaded` still counts the objects in memory.

### Busy Watt instances

The load of the objects, the CPU time of their events, does not see everything a thread does: not the work of an event after its first `await`, nor the requests, service bindings and the rest of the Worker, which run in the same threads. So each thread also keeps an average over a minute of its event loop utilization, the share of the time its event loop was not idle, sampled every 5 seconds. Each member publishes the one of its busiest thread in its record, with every heartbeat: an object sent to a member can land on any of its threads.

A member is busy when that utilization is above `placement.rebalance.busyUtilization`, `0.8` by default, which is also the default threshold of the scaler of ICC. Its utilization is not known while one of its threads has less than 15 seconds of samples, i.e. it just started or Watt just added it, when a thread stopped sampling, i.e. it is blocked, or when the member runs a version of Lavoratore which does not publish it. A member which is busy, or whose utilization is not known, is restricted:

A member which is saturated, i.e. holds as many objects as it may and leaves some out, see [the objects in memory](#the-objects-in-memory), is given room first, with both policies. Each thread tells every 5 seconds what it has no room for, or the room it has: a pass after the evacuation moves the objects a saturated member left out, then the ones in memory nobody uses, to the members with room, until it holds 0.8 of its cap. Most of these moves only change a placement, so they have their own limit, `placement.rebalance.maxReliefMovesPerRound` (`100`), on top of `maxMovesPerRound`. See [the design note](design/saturation-relief.md).

- With the `load` policy it receives no object for its load, whatever the loads of its objects say. It can still give, and among the members which give, the busy ones are served first.
- With the `load` policy it receives by count only the objects which are not in memory, whose move changes their placement and nothing else. An object in memory can have no load and still be work.
- The objects of a member which is emptied, by the `load` policy, by a drain or when it stops, go to the members which are not restricted, and to a restricted one only when there is no other, or when the others would not restore them: they have to go somewhere. Among the restricted ones, the least busy comes first.

The utilization does not size the moves: what a source gives is still counted in CPU time of the events. It is not used for the placement of new objects either: `least-loaded` counts the objects in memory.

With the `load` policy the result of a round, in the logs, has `unplanned`, the moves which were not planned because their target was restricted (`load`) or because their source runs a version which cannot give only the objects which are not in memory (`count`), `inMemory`, the objects the sources did not give to a restricted member for being in memory, and `utilization`, the one of each member. With every member busy and nothing adding others, nothing moves by load, and `unplanned` is how it shows.

### Deployments and promotion

Each member advertises its deployment with its record: the identity of its [deployment](#deployments) and the order the `apply` command admitted it in. New objects, orphans and moves prefer the members of the newest deployment hosting the class, and the rebalancer empties the older ones into it. Members of a version without the advertisement, and deployments the command did not admit, count as the oldest.

A deployment can also be staged: with `placement.staged` set to `true`, its members receive no new, orphaned or moved objects, while their workers forward calls to the members owning the objects. `placement.promoted`, the former name of the option, says the opposite and still works. The `plt:lavoratore:promote` message, sent to the application by another application of the Watt instance, promotes the member, which advertises it at once:

```js
await globalThis.platformatic.messaging.send('objects', 'plt:lavoratore:promote', {})
```

Promotion is state of the member, kept in its record for all its threads, including workers started later, until the Watt instance restarts staged again. A staged member is never live without the flag, which its threads write with their first heartbeat and again when the record expires, and promoting a promoted member changes nothing, so the message can be repeated. Without ICC, the message promotes the member and nothing else: run `durable-objects:apply` as for any deployment. The message answers `{ promoted, status, generation, admission }`.

Under ICC, the approvals of the versions order the deployments instead of the command. The first approval which reaches the catalog, a promote message with a generation or `durable-objects:apply --approval`, adopts it, once: from then on `durable-objects:apply` needs `--approval <generation>`, the generation of an approval issued by ICC, a promote message without a generation is refused, and `--readmit` admits a deployment admitted before again, above the newer ones, for a rollback. The promote message carries the generation, `{ generation }`, and applies the classes of the deployment to the catalog under its gate: a generation above the last one applied applies them and admits the deployment (`applied`), the same generation was applied already, by another thread or Watt instance of the deployment (`duplicate`), and a lower one is superseded by a newer approval and changes nothing (`superseded`). In every case the member is promoted only if its deployment is admitted, by this promotion or an earlier one; otherwise it keeps forwarding calls. A member promoted after it started draining, i.e. a rollback to its deployment, resumes when its deployment is the newest admitted one: its drains stop, in every thread, and it receives objects again; a promotion delayed past a newer approval leaves its retirement alone. Under ICC, deployments using migrations wait for their approval as the exports do: a staged one runs no migration, so none of its deletions, until it is promoted, and a promotion whose migrations cannot complete fails, so that the retry of ICC completes them before promoting the member. A promotion without a generation on an adopted catalog is refused (`generation-required`), and a declaration invalid against the catalog, for example a rollback missing a class created since, fails as the command would. ICC repeats a promotion until it is acknowledged. Until its deployment is applied, a staged member, i.e. one started with `placement.staged`, hosts no class: it reaches the live classes bearing the names of its classes, now or before a rename, through their owners, so a preview of a staged version works on the live classes, while the classes it creates fail with the error naming the apply command.

Whoever runs the deployment can stage it without touching its configuration, with the context of the deployment: a JSON object in the `PLT_DEPLOYMENT_CONTEXT` environment variable of the Watt instance, which says what is known of the deployment when it starts. Lavoratore reads one thing in it:

```json
{ "version": { "staged": true } }
```

A version which is staged there starts staged, whatever `placement.staged` says: a staged version must never receive objects because of its configuration. Anything else in the context, or no context, leaves the configuration to decide, and a context which is not a JSON object is ignored, with a warning. Under ICC, watt-extra sets the variable from what ICC tells about the version; it knows nothing of what the context means.

The context needs both ends: a watt-extra which sets the variable, and this version of Lavoratore, or a later one, which reads it. They ship in the same image, so upgrade them together. An earlier Lavoratore ignores the variable: it was staged by a watt-extra which patched `placement.promoted` in its configuration, and a watt-extra which sets the variable does not patch anymore, so that pair starts a staged version as an active one. ICC is upgraded before the images, since it speaks to both generations of watt-extra.

watt-extra forwards ICC's promotion, drain and object-list requests through the runtime's ITC. Promotion and drain require Durable Objects with `coordinator` placement. Object listing works with both `local` and `coordinator` placement. An application without Durable Objects answers all three requests with `status: "unsupported"`.

An object moved by anyone, a drain, the command or the rebalancer, is marked for `placement.rebalance.cooldown`, so the rebalancer never undoes a move right away.

### lavoratore-caposquadra

Each member keeps a record in Valkey, with its address and its load, which expires unless it is refreshed. Add `@platformatic/lavoratore-caposquadra` to the Watt instance to refresh the records, deliver the alarms and rebalance the objects of all its Lavoratore applications from one thread. It needs the `management` grant, since it reads the workers and the metrics of the Watt instance:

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
{ "$schema": "https://schemas.platformatic.dev/@platformatic/lavoratore-caposquadra/0.15.0.json" }
```

- Lavoratore applications use it when the Watt instance has an application with the ID `lavoratore-caposquadra`, or the one set in `placement.caposquadra`. They declare it as a dependency, so it starts before them and stops after them.
- Their workers join it when they start, with their `placement` options. It refreshes the record of each application every `placement.ttl / 3` seconds while at least one of its workers is running.
- The load of the record is the number of active and hibernated objects of all the workers of the application, read from the `lavoratore_do_active_instances` and `lavoratore_do_hibernated_instances` metrics, so `least-loaded` places new objects on the member with the fewest. The metrics of the Watt instance must be enabled, which is the default.
- The record is written every third of `placement.ttl`. In between, whoever places an object on a member, new or moved, adds it to the load of its record, which every choice reads: a member which just started, with no object, catches up with the others and then shares with them, instead of taking every new object of every thread until its next heartbeat. The heartbeat writes the real load over it.
- It claims the due alarms of each application, and sends each one to the worker owning the object.
- It runs the [rebalancer](#rebalancing) of each application, asking the application for the moves, which asks the member holding the objects.
- If it restarts, it asks the running Lavoratore applications for their options, so their records are kept.

Without it, every thread of the application refreshes the record, with an estimate of the load of the member (its own active and hibernated objects times the number of workers), and the worker with the lowest index delivers the alarms and rebalances. A warning is logged at startup.

## Storage

Each object has its own SQLite database in `<storage.path>/<application>/<namespace>/`, opened with `node:sqlite` in WAL mode. Local-only databases use `synchronous=FULL`; see [replication](#replication) for the replicated setting.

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

## The objects in memory

Each Durable Object uses a few hundred kilobytes before you write any application data. Much of that memory goes to SQLite, outside the JavaScript heap. An idle object normally leaves memory after `idleTimeout`. If requests reach more objects than fit before then, Lavoratore can evict idle objects sooner. See the [memory measurements](design/memory-limits.md).

Each worker thread has its own **object cap**, the maximum number of objects it can admit into memory. You can set a fixed cap with `durableObjects.memory.maxObjects`. Lavoratore can also set a cap when the Watt instance runs low on memory. When both caps apply, the lower one wins.

| Setting under `durableObjects.memory` | Default | Effect |
|---|---|---|
| `maxObjects` | none | Maximum number of objects in memory per thread. |
| `pressure` | `0.8` | Start lowering the cap when memory usage reaches this fraction of the memory limit. |
| `limit` | container limit, or total machine memory | Memory limit in bytes. In a container, the lower of this value and the container limit applies. |
| `checkInterval` | `1000` | Time between memory checks, in milliseconds. |
| `step` | `0.1` | Fraction used to lower or raise the cap at each adjustment. |
| `margin` | `0.02` | Additional fraction of the memory limit that usage must exceed after a cut before the next cut. |
| `minObjects` | `1` | Lowest cap that memory pressure can set. |
| `calmChecks` | `30` | Consecutive checks without a significant rise in memory usage before the cap can increase. |
| `peakChecks` | `150` | Number of checks per window. Lavoratore uses the highest reading in the current and previous windows to decide when to raise or remove the cap. |

### What happens under memory pressure

With the defaults, if memory usage reaches 80% of the limit while a thread has 1,000 objects in memory, the thread sets its cap to 900. It tries to evict the 100 least recently used idle objects. An object can finish its first event before eviction. A running or queued event, a pending `ctx.waitUntil()` promise, or an open non-hibernatable WebSocket also prevents eviction. An object with hibernatable WebSockets can hibernate and leave its sockets open.

Evicted objects keep their state on disk and in the replica, if configured. The next event activates the object again. If the thread is at its cap and every object is busy, an activation fails with a [memory overload error](#limits). The metric `lavoratore_do_overloaded_total{reason="memory"}` counts these failures.

The process can reuse freed memory, so eviction may leave its memory usage unchanged. With the defaults, the thread cuts its cap again if usage rises by more than two percentage points of the memory limit beyond the last cut. A drop in a single reading is also common. To decide when to ease the cap, Lavoratore looks at the recent peak. If that peak is below 85% and the thread is near its cap, the cap can grow by 10% after 30 calm checks. If the peak falls below 78% and the container has room, Lavoratore removes the pressure cap.

On Linux with cgroup v2, Lavoratore reads two values. **Used memory**, reported by `lavoratore_do_memory_utilization` as a fraction of the limit, excludes clean file cache and reclaimable kernel bookkeeping. **Charged memory** also excludes clean file cache, but includes that bookkeeping. At 90% charged memory with the defaults, a thread without a pressure cap sets one at its current object count (at least `minObjects`). An existing pressure cap stays in effect. This explains why you might see 70% utilization and still see a cap.

If cgroup usage is unavailable from the start, Lavoratore uses the resident memory of the Watt process and logs the fallback. If a previously available reading fails, the current cap stays in effect.

### Saturation and scaling

**Saturation** measures how many distinct objects a thread has needed recently relative to its cap. Suppose the cap is 100. If 100 objects are in memory and 20 others were recently evicted or refused activation for lack of space, saturation is 1.2. Repeated requests for the same missing object count once. It drops out of the count when it returns to memory or its last eviction or refusal falls outside the window.

Each capped thread reports `lavoratore_saturation` as a Watt [health signal](https://docs.platformatic.dev/docs/reference/runtime/configuration#health) and exposes the ratio as `lavoratore_do_saturation`. When the cap goes away, a thread that last reported a nonzero value sends zero to Watt. With `@platformatic/watt-extra`, ICC can use the signal to add Watt instances when object demand is high even if JavaScript heap usage is low.

Under `durableObjects.memory.saturation`, `threshold` sets the scaling threshold sent to Watt (default `0.9`). The default `window` is `60000` milliseconds, and `maxObjects` limits how many distinct missing objects each thread tracks (default `10000`).

For example, this configuration allows up to 2,000 objects per worker thread, or 8,000 across four workers. Memory pressure can lower that cap.

```json
{
  "lavoratore": {
    "durableObjects": {
      "memory": { "maxObjects": 2000, "pressure": 0.8 }
    }
  }
}
```

Outside a container with a readable memory limit, Lavoratore compares the resident memory of the process with total machine memory by default. Set `limit` to use a smaller budget, including when a container cannot report its limit. For example, `"memory": { "limit": 536870912 }` sets a 512 MiB budget.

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
- An S3 URL, `s3://bucket/prefix`. Each object is stored under `<prefix>/<application>/<namespace>/<id>/`, and the namespaces deleted by migrations are recorded under `<prefix>/.lavoratore/deletions/`. Credentials come from the standard AWS environment variables (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, …), configuration files and roles: URLs with credentials are rejected. For other S3-compatible stores, set the `endpoint` query parameter; requests then use path-style addressing, unless `forcePathStyle=false`, and the region defaults to `AWS_REGION` or `us-east-1`. For example, `s3://durable-objects/production?endpoint=https://s3.example.com&region=eu-1`. The store must honor `If-None-Match` and `If-Match` on `PutObject` and `CompleteMultipartUpload`, as AWS S3 does: the ownership of the replicas, the catalog and the deletions rely on them, and several S3-compatible stores accept these headers and ignore them. The replication application therefore probes the store when it starts, by creating a temporary key under `<prefix>/.lavoratore/probes/` and attempting both a conditional PUT and a conditional multipart completion against it. It cleans up the key and multipart uploads after the check. It fails with `PLT_LAVORATORE_REPLICA_CONDITIONAL_WRITES_UNSUPPORTED` when the store does not enforce them, since a former owner of an object could then overwrite the data of the new one. The commands which only read the catalog, such as `durable-objects:status`, write nothing.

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
  "$schema": "https://schemas.platformatic.dev/@platformatic/lavoratore-replication/0.15.0.json",
  "replication": { "snapshotTxids": 1000, "snapshotInterval": 86400000, "retention": true }
}
```

All the `replication` options are optional.

- The changes of each turn are uploaded before the output gate opens: results, `fetch()` requests, calls to other objects and service bindings, and `ctx.storage.sync()` wait for them, so every acknowledged write is in the replica. Turns committed while an upload is in progress are uploaded together by the next one.
- `storage.synchronous` defaults to `NORMAL` with a replica. This skips the local WAL sync on each commit; the replica acknowledgment is the durability guarantee. Set it to `FULL` to sync the local WAL on each commit as well. Without a replica, only `FULL` is allowed. During a rolling upgrade the host uses `FULL` until the replication application supports recovery with `NORMAL`.
- When an object is activated, the database is restored unless its local copy is at the replica's position and was last activated by the same replication worker under the last registered generation. After a replication worker restart, the cached position alone cannot tell whether the WAL survived a crash. Large databases are restored page by page: see [restoring large objects](#restoring-large-objects). If downgrading the replication application after using `NORMAL`, discard the local object database cache first so the older version restores from the replica.
- The lease token of the owner is the generation of the replica. A new owner registers it before restoring the object, and the uploads of a former owner fail afterwards: the former owner is reset, and nothing it did after losing the lease is acknowledged. Postgres rejects them; S3 hides them from restores and the former owner learns it right after uploading.
- The WAL is checkpointed once it is larger than 4 MiB, after a replication covering all of it. The next uploads continue from the new WAL, so they only hold the changes.
- `placement.orphanPolicy` defaults to `restore`: the objects of a dead member move to another member, which restores them.
- A snapshot of a database is taken every `replication.snapshotTxids` transactions (`1000` by default) or `replication.snapshotInterval` milliseconds (24 hours) in the configuration of the replication application.
- A database which changed is snapshotted once more when its object leaves the memory, and stays open in the replication application until then. At most `replication.maxReleaseSnapshots` databases (`100` by default) wait for that snapshot: past it a database is closed as soon as its last changes are uploaded, and snapshotted after its next activation. Nothing is lost, its restore reads the transactions since the previous snapshot. This bounds the memory held for the objects evicted when many leave the memory together, e.g. under [memory pressure](#the-objects-in-memory). `lavoratore_do_releasing_databases{state}` and `lavoratore_do_release_snapshots_deferred_total` report it.
- With retention, the replica only keeps the files needed to restore the latest snapshot. Set `replication.retention` in the configuration of the replication application; it defaults to `true` with Postgres and `false` with S3:
  - Postgres checks the lease token in the transaction which deletes files, so a former owner never deletes anything.
  - S3 deletions are best effort: a former owner that pauses between its check of the generation and its `DeleteObjects` request, for longer than the lease, can delete files after the new owner took over, and a later restore could miss them. Without retention this cannot happen, but the replica grows with every change: snapshots are still taken, and restores read the latest one and the files after it, so only storage grows. Enable it if the storage costs matter more than that window.
- When an object is evicted, its last changes are uploaded. Its thread keeps its lease for `dormantTimeout` (one minute by default): the object is dormant, and when its next call wakes it on that thread after a clean eviction, the wake skips the acquisition of the lease and the verification of the replica. With followers configured, the choice of the follower can still read the replica and Valkey. The lease is released after that time, when the object is moved, and when the Watt instance drains or stops. If it changed since its last snapshot, a snapshot follows in the background, so idle objects need no further work. The snapshot is rejected if another owner took over meanwhile. During shutdown, the replication application stops after these snapshots are done.

### Restoring large objects

Restoring a database fully before the object starts takes time proportional to its size. Databases whose replica files add up to `replication.pagedRestore.minSize` bytes (64 MiB by default) are restored page by page instead, with the paged VFS of sqlite-js-stream:

- The object starts as soon as the schema of its database is restored. Its database is opened through the VFS, and a query that reads a page not restored yet waits while the replication application reads it, with the next `replication.pagedRestore.readAhead` pages (32 by default), in one request to the replica.
- The other pages are restored in the background. Writes and their replication go on meanwhile, and the first upload after the restore holds only the changes, as after a full restore. Snapshots and retention wait until every page is restored.
- A query waiting for a page blocks its thread, so the other objects of the thread wait too, for one request to the replica. A query that cannot get a page within `replication.pagedRestore.timeout` milliseconds (30 seconds) fails, which resets the object.
- When the object is evicted before every page is restored, the restore stops, and the next activation restores the database again. So does a crash: an incomplete database is never used or uploaded.
- The paged VFS is a native library, prebuilt for Linux (glibc and musl) and macOS. Where it cannot load, on another platform or with the permission model of Node.js, which forbids SQLite extensions, databases are restored fully, with a warning. Set `replication.pagedRestore.enabled` to `false` to always restore them fully.

### Confirming writes on a follower

Experimental. With a Postgres replica and the `coordinator` placement, a write can be confirmed before it reaches the replica: once another Watt instance, the **follower** of the owner, saved it on its disk. The upload to the replica goes on in the background, and the turn which wrote does not wait for it.

```json
{
  "lavoratore": {
    "durableObjects": {
      "storage": {
        "path": "{PLT_DO_STORAGE_PATH}",
        "replica": "{PLT_DO_REPLICA_URL}",
        "confirmation": "followers"
      }
    }
  }
}
```

`"confirmation": "followers"` makes a Watt instance able to: nothing changes until the switch of the application is on, which is one setting for all its Watt instances, kept in the replica:

```sh
wattpm <application>:durable-objects:followers on
wattpm <application>:durable-objects:followers status
wattpm <application>:durable-objects:followers off
```

`on` is refused while a live Watt instance does not have the setting, or runs a version of Lavoratore without it: such an instance would take an object over without the writes its follower holds. `off` takes effect on every Watt instance within ten seconds, which the command waits for.

How it works:

- A Watt instance has one follower for all its objects, chosen among the other Watt instances which are alive, promoted and not draining. With a single Watt instance, the writes wait for the replica, as without the setting.
- The first write of an object after its activation waits for the replica. Meanwhile its owner asks its follower, and records it in the replica. From then on a write is confirmed when the follower saved it or when it is uploaded, whichever comes first: a follower which is slow, or down, delays nothing.
- The changes of a turn larger than `storage.followers.maxFileSize` (16 MiB) wait for the replica, as do the writes of an object whose follower already holds `storage.followers.maxPending` bytes (64 MiB) which are not uploaded.
- When an object is evicted, moved or drained, its last changes are uploaded first, as always: nothing is left on the follower.
- A Watt instance which takes over an object, because its owner died, first asks the follower of that owner for what it holds, uploads it, and only then restores the object. It can be the follower itself.
- A Watt instance which is drained, or stops, takes no new object to follow, and is not `drained` until it holds nothing: the owners which use it upload what it holds, and the objects whose owner died are activated on another Watt instance. The result of the drain counts what is left as `followed`.

What it trades:

- Without it, a confirmed write is in the replica. With it, a confirmed write is in the replica or on the disk of the follower, until it is uploaded, usually some milliseconds later. **A write which was confirmed and not uploaded is lost when the owner and the disk of its follower are lost together**: two Watt instances on the same node which fails, or every Watt instance stopped at once without the time to drain.
- **An object whose owner died does not start until the follower answered.** It is never started without its last writes on its own: when the follower is gone for good, i.e. a pod deleted with its disk, an operator gives up what it held.

```sh
# The objects whose last writes may be on a follower, with the member and the store which hold them
wattpm <application>:durable-objects:followers pending

# The follower is gone for good: its objects start from the replica, without what it held
wattpm <application>:durable-objects:followers abandon --store <store ID>
wattpm <application>:durable-objects:followers abandon --object <object key>
```

Not supported yet: an S3 replica, for which `on` is refused, and more than one follower. Before rolling back to a version of Lavoratore without followers, turn the switch off and wait until `pending` lists nothing: that version would start the objects it lists without their last writes.

### Limiting the restores

A Watt instance which receives an object in use restores its database at once, and several others can send it objects together: the rebalancer, the drain of a member, a rollout. `replication.maxRestoreBytes`, in the configuration of the replication application, limits the bytes it restores at once for them. It is counted for the whole Watt instance, whatever the number of its Lavoratore applications, and there is no limit by default.

- Before an object in use moves, its member reserves the size of its database on the new one, and the move is made only if the reservation is admitted: otherwise nothing changes, and the object keeps being served where it is. The reservation is released when the restore ends, the one in the background included for a database restored page by page.
- The restores an event starts, i.e. of an object which was not in memory, are counted and never delayed, since a caller waits for them: the limit is on what the moves add, and the total can pass it.
- A database larger than the limit, or whose size is not known, i.e. a hibernated object, is restored alone, when the Watt instance restores nothing else. It waits in line for that: while it does, the Watt instance admits no other reservation.
- The moves of the rebalancer which are refused are reported as `deferred`, and tried again by the next round. A member which is emptied tries its other members first.
- A drain keeps the objects the other members would not restore, and reports `blocked` with their count as `restoring`: draining again moves them as restores end, and `force` rebinds them, to be restored by their next events. A member which stops does that on its own, halfway to `placement.drainTimeout`.
- `lavoratore_do_restore_bytes{kind}` reports what is counted.

The moves of objects which are not in use restore nothing, and are not limited.

## Execution model

- **Input gates**: no other call is delivered to the object while a storage operation, a `blockConcurrencyWhile()` callback or a `transaction()` is in progress. Calls can still interleave at other `await` points, such as `fetch()`.
- **Output gates**: results, `fetch()` requests, calls to other objects (RPC and `stub.fetch()`), calls through service bindings and WebSocket messages sent by the object are released only after the preceding writes are committed, and replicated when the objects are replicated. Calls made on stubs that a call returned, after awaiting it, are not held.
- `ctx.blockConcurrencyWhile(fn)` returns a promise for the callback's result. Call it without `await` in the constructor to finish asynchronous initialization before the first event is delivered.
- An object is evicted after `idleTimeout` milliseconds with no calls in flight, no pending `ctx.blockConcurrencyWhile()` callbacks or `ctx.waitUntil()` promises, no running alarm and no open WebSocket accepted with `ws.accept()`.
- When a `blockConcurrencyWhile()` callback throws, rejects or does not settle within 30 seconds, the instance is reset. Calls queued on that instance fail, uncommitted writes are discarded, and the next call activates a new instance. Keep callbacks short. A reset does not cancel JavaScript already running, but it prevents further storage operations on that instance.
- A write failure or a call to `ctx.abort()` also resets the instance. `ctx.abort()` throws after resetting the instance, as in workerd, where the exception ends the current execution. In Node.js an exception thrown from a timer or any other callback outside of the handler of an event is an uncaught exception of the thread, which stops the application: a callback which calls `ctx.abort()` must catch it.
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
- An object with open WebSockets accepted with `ws.accept()` is not evicted when idle. Those accepted with `ctx.acceptWebSocket()` let it [hibernate](#hibernation).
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
| `ws.serializeAttachment(value)`, `ws.deserializeAttachment()` | A value stored with the WebSocket, which survives hibernation, serialized with the structured clone algorithm. At most 16 KiB serialized. Also reachable as `WebSocket.prototype.serializeAttachment.call(ws, value)` on the global `WebSocket`. |
| `webSocketMessage(ws, message)`, `webSocketClose(ws, code, reason, wasClean)`, `webSocketError(ws, error)` | Called for the events of the WebSockets. They are events of the object, like calls: they go through the input and output gates, count towards the queue limits and are measured by `lavoratore_do_event_cpu_seconds`. `webSocketMessage` is required. |

- An object whose only open WebSockets were accepted with `ctx.acceptWebSocket()` is evicted after `idleTimeout`, like any other: its instance and its storage are closed, and the constructor runs again when it is activated by the next event. `ctx.getWebSockets()` then returns the same WebSockets, with their tags and attachments.
- While an object hibernates, its thread keeps its lease, so the events of its WebSockets, and any call to the object, are delivered to the same thread. Hibernated objects count towards the load of the member, and are reported by the `lavoratore_do_hibernated_instances` metric. The lease is released when the last WebSocket closes and the object is evicted.
- When the thread gives up the object, because the application stops, the workers change, or the lease is lost, the WebSockets are closed with 1012, as when an object is reset.

## Alarms

`ctx.storage.setAlarm()` schedules a call to the `alarm({ retryCount, isRetry })` handler of the object, even if the object is not active at that time. Alarms are indexed in the registry and delivered by the worker of the application with the lowest index, or by [lavoratore-caposquadra](#lavoratore-caposquadra) with the `coordinator` placement.

The call which sets or deletes an alarm is acknowledged once the alarm index is updated, as once its writes are replicated: an alarm stored but not indexed would never fire. The update is retried while the lease lasts; if it still fails, the object is reset and the call fails. The registry applies an update only while the lease of the object is held by the owner which sent it, with the token it knows, so a delayed update of a former owner cannot change the alarm of the new one. An entry of the index lost or left behind by a failed update is rebuilt when the object is activated again.

If the handler throws, the alarm is retried with exponential backoff, starting at 2 seconds, up to 6 times. Delivery is at least once. With the `coordinator` placement, an alarm claimed by a member which does not host the namespace of its object, i.e. a member of an older deployment, is delivered to the member owning the object, found by its key: never by the name stored with the alarm, which can belong to another namespace there.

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
- wattpm lists the commands of the applications whose configuration file it knows: with wattpm 3.79.0 or later, every application found with `autoload` or listed in `applications`; with earlier versions, only the ones listed with their `config` file (for example `{ "id": "objects", "path": "./objects", "config": "watt.json" }`).

## IDs

IDs are 64 hexadecimal characters, signed with a key derived from `durableObjects.secret` and the ID of the application hosting the class. `idFromString()` rejects malformed IDs and IDs of other applications.

`ctx.id.name` is the name the object was first addressed with, on every activation: it is kept with the storage of the object, so an activation by an alarm, by `idFromString()` or by a call forwarded without it sees it too, as in workerd. Objects created with `newUniqueId()` have no name. The name of an object created by an earlier version is kept at its next activation by name.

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

Instead of migrations, the Wrangler configuration file can declare the classes in the [`exports`](https://developers.cloudflare.com/durable-objects/reference/durable-objects-migrations/) map, with the state each class should be in:

```jsonc
{
  "durable_objects": {
    "bindings": [{ "name": "ROOMS", "class_name": "Room" }]
  },
  "exports": {
    "Room": { "type": "durable-object", "storage": "sqlite" },
    "ChatRoom": { "type": "durable-object", "state": "renamed", "renamed_to": "Room" },
    "Counter": { "type": "durable-object", "state": "deleted" }
  }
}
```

| Entry | Behavior |
| --- | --- |
| `storage` `sqlite` or `legacy-kv`, without `state` or with `state: "created"` | A live class. A class which does not exist yet is created. |
| `state: "renamed"` | Renames the class to `renamed_to`, which must be a live entry of the same exports. The data, the IDs, the alarms and the replicas stay where they are, and the previous name still reaches the class. Once applied, the entry can be removed. |
| `state: "deleted"` | Deletes the class and all its data, on every Watt instance and in the replica. The Worker must not export the class anymore, and no binding of any application of the Watt instance can reference it, by its current name or a previous one. The bindings in effect are checked: those of the application configuration file override those of the Wrangler configuration file. Once applied, the entry can be removed. |
| `state: "transferred"`, `"expecting-transfer"` | Not supported. |

Entries of other types, such as `worker` and `workflow`, are ignored. An `exports` map without Durable Objects, i.e. once the last class was deleted and its entry removed, keeps the application on the exports. A live class which already exists must stay in the exports, as a live entry or a deleted one, and its storage cannot change. The exports and the migrations of the Wrangler configuration file are mutually exclusive, while the migrations of the application configuration file take precedence over both.

#### The catalog of the namespaces

The exports can drop their history: Cloudflare lets you remove a rename entry once it is applied, and a class can be deleted, created again and deleted again with the same name. Lavoratore keeps that history in a catalog, which records every namespace the application ever had, with its current name, its previous names and its state. The catalog lives where the data is:

- in the replica, with `storage.replica` (a table of Postgres, or an object of S3, next to the replicas);
- in Valkey, with the `coordinator` placement without replica. If Valkey loses its data, so does the catalog: the classes renamed by entries which were removed afterwards cannot be found anymore;
- in `registry.db`, in the storage folder, otherwise.

Every Watt instance resolves its classes against the catalog before serving. With migrations, every Watt instance runs them when it starts, and the first one to start with new migrations records their changes in the catalog. With the exports, the changes of a new configuration are applied by the `durable-objects:apply` command or, with `apply: start`, by the first Watt instance which starts with it (see [applying the changes](#applying-the-changes)). Writes use compare-and-swap, so Watt instances starting together apply each change once.

A class created again after a deletion is a new namespace (a new generation), whose data never mixes with the deleted one: the deletion cannot reach it, and its objects start empty.

Applications using migrations keep the catalog current too, so they can move to the exports later, including after renames: list the current classes in the exports and remove the migrations. Once a deployment used the exports, migrations are rejected, as on Cloudflare: a deployment extending older migrations could otherwise undo the classes the exports declare.

#### Deployments

During a rolling update, or with skew protection, Watt instances of several deployments run at the same time, and any of them can restart. Each Watt instance resolves its classes against the catalog when it starts, so it must know whether its deployment is newer or older than the last change of the classes: a newer one applies its changes, an older one must not undo the changes made since.

A deployment older than the last change is stale. It applies nothing, and keeps the namespaces it had when it was current: a class renamed since keeps working under its previous name, a class deleted since fails with `PLT_LAVORATORE_DO_CLASS_DELETED`, and a class created again since, with the same name, is never reached, since it is another namespace. Calls forwarded between Watt instances carry the namespace of the object, so a Watt instance which does not host that namespace, i.e. of an older deployment, refuses the call instead of running another class with the same name. While deployments which declare classes differently run together, the objects placed on the Watt instances of the other deployment are unavailable until the rollout completes.

Watt instances running a version of Lavoratore without these forwarded namespaces resolve classes by name, and no name proves which namespace it reaches there, since renames can move a name to another namespace. During a rolling upgrade from such a version, the calls to the objects owned by the Watt instances not upgraded yet fail, until they are replaced.

Watt instances read the catalog every `catalogRefreshInterval` (10 seconds by default) to learn about the changes of newer deployments: they stop serving the deleted classes, close their objects and delete their local data. A call naming a class or a namespace the Watt instance does not know reads the catalog at once.

Members advertise the namespaces they host with their records, and a new object is placed on a member hosting its namespace: a member whose deployment was not applied yet hosts none and receives no object, and a member of an older deployment receives none of the classes it lacks. The records are read before placing, at most once per second, and a member which joined since is not eligible until they are read again. When no live member hosts the namespace, the call fails as unavailable, and can be retried. An object which was placed on a member not hosting its namespace, i.e. by a version of Lavoratore before these checks, is placed again at its next call.

#### Applying the changes

A Watt instance cannot tell by itself which of two deployments is newer: it only knows when it starts, and a rollout can start late. If Watt instances applied the renames and deletions when they start, an older deployment whose first Watt instance starts after a newer one deleted `Counter` would look new, and create it again.

Cloudflare avoids this by applying the changes of the classes in `wrangler deploy`, one deploy at a time, before any instance runs the new code: gradual deployments cannot change classes. Lavoratore does the same with a command, run once per deployment, before its rollout:

```sh
wattpm <application>:durable-objects:apply
```

The command reads the configuration of the new deployment and, before writing anything, checks it as the Watt instances would: the declaration against the catalog, the classes the Worker exports, and the bindings of the other applications of the Watt instance. Then it applies the renames, deletions and creations again, and records the deployment as applied. The order of the commands is the order of the deployments:

- A Watt instance of the last deployment applied runs as usual.
- A Watt instance of a deployment applied earlier is stale: it changes nothing, and keeps the namespaces it had (see [deployments](#deployments)).
- A Watt instance of a deployment never applied changes nothing, and serves none of its classes: they fail with an error naming the command. Matching the current catalog is not enough, since an older deployment can declare a class which was deleted and created again since. When the command runs, the Watt instances already running serve the classes at their next read of the catalog, without restarting. A deployment which ran before the command was in use keeps the classes recorded for it. Applying a deployment older than the last one applied is refused.

Every change goes through the command, the first deployment and the creation of a class included: a deployment creating `Counter` whose Watt instances start late, after a newer deployment declared `Counter` deleted, must not create it.

The command needs what the Watt instances need to reach the catalog: the replica, or Valkey without replica. Run it from the folder of the Watt instance, in the deployment pipeline, with the configuration and the environment of the new deployment, i.e. as a step of the CI job before the rollout, or as a Kubernetes Job such as a Helm `pre-upgrade` hook. An init container does not work: it runs in every Watt instance, which brings back the problem.

wattpm runs the commands of an application only when it can load its configuration. wattpm 3.79.0 or later finds the configuration file of every application and passes it to the commands ([platformatic#5319](https://github.com/platformatic/platformatic/pull/5319)). With earlier versions, set `config` explicitly on the application in the Watt configuration file (`"config": "watt.json"`): without it, wattpm before 3.78.0 does not find the commands, and 3.78.0 finds them but gives them no configuration file. A configuration which fails to load, for example because a variable it interpolates is not set, makes wattpm report the command as unknown.

Deployments are identified by `PLT_DEPLOYMENT_ID` when it is set, i.e. a git commit or an image tag, and by their declaration of the classes otherwise: the command and the Watt instances must see the same one. A declaration identical to an earlier one is that earlier deployment: to create a class again with exactly the configuration it had before its deletion, set `PLT_DEPLOYMENT_ID`.

When `PLT_DEPLOYMENT_ID` is baked into the image, run the command and the Watt instances from the same image: both inherit its ID. There is no need to set it again in Kubernetes. See the [example below](#example-deployment-id-baked-into-the-image).

Who applies the changes is the `durableObjects.apply` option:

| `apply` | Who applies the renames, deletions and creations again | Order of the deployments | Default with |
| --- | --- | --- | --- |
| `command` | `durable-objects:apply`, once per deployment | the order of the commands | the `coordinator` placement, which only allows `command` |
| `start` | the first Watt instance which starts with the configuration | the order in which the catalog first sees them | the `local` placement |

With `start`, nothing has to run, which suits a single Watt instance and local development, where one deployment runs at a time. It is rejected with the `coordinator` placement, where Watt instances of several deployments run at once. With `command`, the first Watt instances of a new application wait for the command too. With several deployments running together, a rollout which reaches the catalog for the first time after a newer deployment changed the classes can undo the changes: use `command` there.

Applications using migrations need no command, with any placement: their migrations only grow, so a deployment whose migrations are a prefix of the applied ones is older, whenever it starts, and its migrations, with their deletions, do not run. This holds until a deployment uses the exports: from then on migrations are rejected, and a deployment with migrations which the command did not apply serves nothing and runs none of its migrations.

Every deployment is recorded in the catalog, in less than 100 bytes, so a Watt instance of a deployment of any age is recognized when it restarts.

**Alternatives considered.** Lavoratore could order deployments by information they carry, such as the version of the application or a time set at build: no step, but the order is only as good as the version bumps or the time source, and nobody owns setting it on every deploy. The command gives the strict order of Cloudflare, at the cost of a step in the pipelines which rename or delete classes.

#### Example: deployment ID baked into the image

Add these instructions to the final runtime stage of the application's Dockerfile, after its `FROM` instruction. `ARG` accepts the build value, and `ENV` makes it available to the command and to Watt when their containers run:

```dockerfile
ARG PLT_DEPLOYMENT_ID
ENV PLT_DEPLOYMENT_ID=${PLT_DEPLOYMENT_ID}
```

For example, build and push a release with ID `release-abc123`:

```sh
docker build --build-arg PLT_DEPLOYMENT_ID=release-abc123 \
  -t registry.example.com/counter:abc123 .
docker push registry.example.com/counter:abc123
```

The following manifests assume the image contains the complete Watt project and its dependencies in `/app`, with an application named `objects` using the `coordinator` placement. The existing `counter-runtime` Secret supplies the configuration variables and credentials needed to reach the shared Valkey and replica storage, if configured. It must not define `PLT_DEPLOYMENT_ID`, since that would override the image's value.

Use the same immutable release image for the Job and the Deployment. Keep these manifests in separate files so the pipeline can wait for the Job before starting the rollout:

```yaml
# apply-job.yaml
apiVersion: batch/v1
kind: Job
metadata:
  name: counter-apply-abc123
spec:
  completions: 1
  parallelism: 1
  backoffLimit: 2
  activeDeadlineSeconds: 300
  template:
    spec:
      restartPolicy: Never
      containers:
        - name: apply
          image: registry.example.com/counter:abc123
          workingDir: /app
          command: ["./node_modules/.bin/wattpm"]
          args: ["objects:durable-objects:apply"]
          envFrom:
            - secretRef:
                name: counter-runtime
```

```yaml
# deployment.yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: counter
spec:
  replicas: 3
  selector:
    matchLabels:
      app: counter
  template:
    metadata:
      labels:
        app: counter
    spec:
      containers:
        - name: counter
          image: registry.example.com/counter:abc123
          workingDir: /app
          command: ["./node_modules/.bin/wattpm"]
          args: ["start"]
          envFrom:
            - secretRef:
                name: counter-runtime
```

Neither manifest sets `PLT_DEPLOYMENT_ID`: the image supplies `release-abc123` to both. Run the following steps from the deployment pipeline, using the same Kubernetes context and namespace throughout:

```sh
set -eu

kubectl apply -f apply-job.yaml
kubectl wait --for=condition=complete job/counter-apply-abc123 --timeout=360s

kubectl apply -f deployment.yaml
kubectl rollout status deployment/counter --timeout=300s
```

If the Job fails or the wait times out, the script stops before updating the Deployment. Serialize releases for the same application and environment, and use a new image tag, deployment ID and Job name for each release; do not reuse the tag for a different image. Retries of the same release keep the same ID.

Later, scaling the Deployment requires no new apply Job:

```sh
kubectl scale deployment/counter --replicas=6
```

The additional pods inherit the same image and deployment ID, and load the namespace mappings already recorded for that release. The ID belongs to the release, not to an individual pod, and stays the same across restarts and scale-ups.

#### Deleting a class

1. The deletion is committed to the catalog: no Watt instance activates the objects of the class anymore.
2. The replica is fenced: a deletion marker is recorded, then every replica of the class gets a generation higher than any owner's, so that the objects still running on a Watt instance which has not read the catalog yet cannot upload anymore, and nobody can restore them.
3. The leases, the alarms and the placement of the objects are deleted from Valkey or from the registry, so that their owners stop at the next lease renewal.
4. The replicas are deleted, and the deletion is marked as done in the catalog.
5. Every Watt instance deletes its local data, when it starts or reads the catalog.

If the cleanup fails or is interrupted, the deletion stays pending, and the next Watt instance which starts or reads the catalog retries it from the start. Without a replica, objects still running on a Watt instance which has not read the catalog yet can write to their local database until they stop: the data is deleted when the Watt instance reads the catalog.

#### Status

`wattpm <application>:durable-objects:status` shows the catalog: the classes with their state, generation and previous names, the deletions still pending, the entries of the exports which are applied and can be removed, and, for a configuration not deployed yet, the changes it would apply or why it is invalid. Before the catalog exists, it shows what creates it, the first command or the first start, and the classes the configuration would create. With the `coordinator` placement, it also lists the live members, with their address, load, the number of objects placed on each and whether they are draining, and says when the [index of the objects of each member](#the-index-of-the-objects-of-each-member) is not built yet.

## Metrics

The following metrics are added to the application metrics:

| Metric | Type |
| --- | --- |
| `lavoratore_do_active_instances{namespace}` | gauge |
| `lavoratore_do_hibernated_instances{namespace}` | gauge: objects evicted while their hibernatable WebSockets are open |
| `lavoratore_do_dormant_instances{namespace}` | gauge: objects evicted without such WebSockets whose lease their thread keeps, see `dormantTimeout` |
| `lavoratore_do_storage_bytes{namespace}` | gauge |
| `lavoratore_do_cpu_load{namespace}` | gauge: CPU time of the events of the active objects per unit of time, in cores, averaged over a minute |
| `lavoratore_do_activations_total{namespace}` | counter |
| `lavoratore_do_evictions_total{namespace,reason}` | counter (`idle`, `capacity`, `pressure`, `shutdown`, `rebalance`, `moved`, `lease_lost`, `abort`, `error`) |
| `lavoratore_do_memory_utilization` | Gauge. Memory used by the Watt instance as a fraction of its limit. See [memory pressure](#what-happens-under-memory-pressure) for how it is measured. |
| `lavoratore_do_saturation` | Gauge. Recent demand for distinct objects divided by the thread's cap. Reported only while a cap applies. See [saturation and scaling](#saturation-and-scaling). |
| `lavoratore_do_objects_cap` | Gauge. Current maximum number of objects the thread can admit into memory. Reported only while a cap applies. |
| `lavoratore_do_moves_total{namespace,reason,outcome}` | counter: moves between Watt instances, by reason (`command`, `drain`, `rebalance`) and outcome (`moved`, `refused`, `failed`) |
| `lavoratore_do_move_seconds{reason}` | Histogram of move duration, from placement lookup until the operation returns `moved`. Includes moves that skip target activation. |
| `lavoratore_do_calls_total{namespace,result}` | counter |
| `lavoratore_do_call_duration_seconds{namespace}` | histogram |
| `lavoratore_do_routing_total{result}` | counter (`local`, `remote`, `not_owner_retry`, `unavailable`) |
| `lavoratore_do_lease_acquire_wait_seconds` | histogram |
| `lavoratore_do_alarm_lag_seconds` | histogram |
| `lavoratore_do_replication_seconds{namespace}` | histogram |
| `lavoratore_do_restores_total{namespace,mode}` | counter (`full`, `paged`) |
| `lavoratore_do_event_cpu_seconds{namespace}` | histogram |
| `lavoratore_do_overloaded_total{namespace,reason}` | counter (`queued_events`, `queue_time`, `memory`) |
| `lavoratore_do_replication_queue_seconds` | histogram, reported by the replication application: time a sync waits in its thread before it starts |
| `lavoratore_do_restore_seconds{mode}` | histogram, reported by the replication application: time until a restored database can be opened (`full`, `paged`) |
| `lavoratore_do_page_miss_seconds` | histogram, reported by the replication application: time a query of an object restored page by page waited for a page |
| `lavoratore_do_paged_fill_seconds` | histogram, reported by the replication application: time to restore every page of a database restored page by page |
| `lavoratore_do_restore_bytes{kind}` | gauge, reported by the replication application: bytes of the databases being restored on the Watt instance (`reserved` for a move which did not start, `move`, `demand`), see [limiting the restores](#limiting-the-restores) |
| `lavoratore_do_releasing_databases{state}` | gauge, reported by the replication application: databases of objects which left the memory, `syncing` their last changes or `awaiting_snapshot`, open until their last snapshot is taken |
| `lavoratore_do_release_snapshots_deferred_total` | counter, reported by the replication application: databases closed without their last snapshot, as `replication.maxReleaseSnapshots` waited for theirs |

`lavoratore_do_event_cpu_seconds` is the CPU time of each call, fetch and alarm, measured on its thread from the start of the handler to its first `await`. Work done after an `await` is not counted, since other events can run in the meantime, so the values are a lower bound; long synchronous runs, which block the thread, are measured in full. Lavoratore does not limit the CPU time of events, as Cloudflare does with 30 seconds, because a worker thread cannot be interrupted.

## Limitations

- Without a replica, the data of an object is stored only on the volume of its member. Losing the volume loses the data.
- The `coordinator` placement requires Linux.
- WebSockets are closed whenever the owner of their object changes, since the connection to the client is not moved.
- Point in time recovery (`getBookmarkForTime()` and related methods) is not supported.
- `jurisdiction()` and `locationHint` are accepted and ignored.
- Stubs support method calls, and calling methods on returned stubs (`stub.getCounter().increment()`), but not reading properties.
- Durable Objects are not a security boundary: they run in the Worker thread with full access to Node.js.
