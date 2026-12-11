# Listing the objects of a namespace

Status: implemented in Lavoratore, see [listing the objects of a class](../durable-objects.md#listing-the-objects-of-a-class). The forwarding of the new messages by watt-extra, and the pages of ICC, are not. The sizes are estimates, to be measured.

## Problem

ICC shows the objects of a namespace in a table, with a search and pages. Its only source is the
`plt:lavoratore:objects` message, see [listing the objects of a member](../durable-objects.md#listing-the-objects-of-a-member),
which was made for the scaler to count the objects of a pod:

- Each member answers with its 1000 most recently used objects, of every class together. A member which holds more
  never shows the others, and a busy class hides the objects of another one.
- It has no filter, no search and no cursor: ICC asks every member for everything, and filters what it got.
- The cost grows with the members and with their objects: with dozens of members of thousands of objects each, every
  open page makes each of them list its objects every few seconds, to show ten rows.
- The slowest member sets the time of the answer, and a member under pressure is the slow one.
- An object which is not in memory is on no member, and is never listed.

Valkey cannot answer either as it is. The set of the objects placed on each member, see
[the index of the objects of each member](../durable-objects.md#the-index-of-the-objects-of-each-member), mixes the
classes and has no order, and nothing in Valkey has the name of an object or the size of its database.

## Decisions

**The table is read from Valkey alone.** Listing the objects asks no member for its objects, whatever their number:
one member reads a page from Valkey and answers. A member is asked about its objects only for one object, the one
whose detail is shown.

**An index of every object of a namespace, by name.** `<keyPrefix>:do:names:<namespace key>` is a sorted set of the
objects which were placed, all with the same score, so that they are read in the order of their names and by prefix.
An entry is `<name>\0<id>`, with an empty name for an object without one. It is written by the owner of the object
with its first lease, i.e. at its first activation, which follows its placement: the placement itself is made by
`@platformatic/coordinator` from the key of the object, without its name. An object which was first reached by its ID
has an empty name: the first lease taken with its name writes the entry again.

Valkey already keeps the placement of every object, its fencing counter and its entry in the set of its member, until
its namespace is deleted: the index adds an entry of the same kind, and is removed with them.

**An index of the objects in memory, by activation.** `<keyPrefix>:do:active:<namespace key>` is a sorted set of the
objects which have a lease, i.e. the active ones and the ones evicted while their hibernatable WebSockets stay open,
with the time of their activation as the score. It gives the objects in memory, the newest first, and their number.
The script which gives a new lease adds the entry, and the one which releases the lease removes it.

**What the table shows of an object is in a hash of the object.** `<keyPrefix>:do:info:<object key>` has:

| Field | Written |
|---|---|
| `name` | With the first lease which has it |
| `activatedAt` | With each new lease |
| `evictedAt` | With the release of the lease; removed with a new lease |
| `state` | `active` with a new lease, `hibernated` when the object is evicted while its WebSockets stay open, `dormant` when it is evicted while its owner keeps the lease without them (it then leaves the index of the objects in memory, and comes back to it with the renewal after it wakes), `idle` with the release of the lease |
| `storageBytes` | With a new lease and with its release, and in between with the renewal of the leases, when it changed |
| `webSockets` | With the renewal of the leases, when it changed, and `0` with the release |

The member of the object is not there: it is its placement. The hash stays when the object leaves memory, so an
object which is idle shows the size its database had and when it was last activated.

**The renewal never waits for the sizes.** The size of a database is two queries of SQLite. It is read only after a
commit of the object, and for a few milliseconds per renewal: after a burst of writes, the sizes are told over the
next renewals, starting each time from the first object the one before left.

**Nothing is written by a call.** Every write above is in a script which already runs: the new lease, the release, and the renewal of the leases, which each thread sends for all its objects together every few seconds.
The renewal carries the size and the WebSockets of the objects whose values changed since the one before, so the
index costs no round trip, and the table is late by one renewal at most.

When an object was last used is not written: it changes with each call. The table shows when the object was
activated instead, and when it was evicted: an idle object was last used between the two. The last use, the calls in flight and the load of an object are asked to its member, for one
object.

**The reader repairs what a dead owner left.** A member which is killed does not release its leases: they expire, and
its objects stay `active` in their hash and in the index of the objects in memory. The reader reads the lease of each
object of the page it returns: an object without a lease is written as `idle`, removed from that index, and returned
as such. The entries of the pages nobody reads stay until someone does, so the number of the objects in memory can
be above the real one after members were killed. A page of the objects in memory leaves them out, and is read again
without them, a bounded number of times: the answer has `nextOffset`, where the page after it starts, so that a
page which comes back short hides no object. `durable-objects:rebuild-index` also repairs them.

**The size.** An entry of the index by name is about 150 to 200 bytes with a name of some tens of characters, and a
hash about 200 to 250: about 400 bytes per object which exists, i.e. 400 MB for a million objects, next to what
Valkey keeps for each already. The index of the objects in memory is bounded by them. None of this is measured.

A setting, `placement.objectsIndex`, turns it off for an application with more objects than its Valkey should hold:
the list then answers `unsupported`.

**One member answers for all.** A new message, `plt:lavoratore:objects:index`, is answered by any member from Valkey:

```json
{ "className": "Counter", "prefix": "cart-", "inMemory": false, "offset": 0, "limit": 20 }
```

```json
{
  "status": "ok",
  "total": 12400,
  "inMemory": 126,
  "complete": true,
  "objects": [
    { "id": "5855...b4c0", "name": "cart-42", "memberId": "...", "state": "active", "storageBytes": 12288, "webSockets": 0, "activatedAt": 1794999600000 }
  ]
}
```

- Without `inMemory`, the objects are read by name, all of them or those whose name starts with `prefix`. With it,
  the objects in memory are read by activation, the newest first; a `prefix` then reads by name and keeps the ones in
  memory, among the first 1000 with the prefix at most: `truncated` tells that more have the prefix.
- An `id`, or a `name`, instead of a `prefix` answers for that object alone.
- A `memberId` answers with the objects of the class placed on that member, in memory or not, by ID: the index is
  by namespace, so they are read from the set of the objects of the member, 10000 at most, and filtered by class.
- `total` is the number of the objects of the namespace, or of those with the prefix, and `inMemory` the number of
  those in memory.
- `limit` is 100 at most. A page is one range of a sorted set, then the hash, the placement and the lease of each of
  its objects, in one pipeline.
- `complete` is false while some live member does not write the index, see the compatibility.

**The detail of one object asks its member.** `plt:lavoratore:objects` accepts `objects`, a list of
`{ className, id }`, and answers with those alone. ICC sends it to the member of the object whose detail is open,
for what Valkey does not have: when it was last used, its calls in flight, its load.

**The objects of one member are listed by that member, in pages.** ICC also shows the objects a pod holds. The index
is by namespace, not by member, and one member can answer for itself: `plt:lavoratore:objects` accepts `className`,
`prefix` (the start of the name, or an ID), `order` (`lastUsed`, the default, or `name`), `offset` and `limit`, and
answers with that page and with `total`, the number of the objects which match. The member filters and orders the
objects it has in memory, which it knows the last use of. Without these parameters the message answers as before,
for the scaler. It is sent to one member, for the page somebody looks at: ICC never sends it to every member to
build a list.

**The members, with what is placed on each.** A new message, `plt:lavoratore:members`, is answered by any member
from Valkey: the live members, each with the objects placed on it (the size of its set), the objects it has in
memory (its load), whether it is promoted and whether it is draining, its utilization, its room and its saturation,
which its threads publish with their room. It is what `durable-objects:status` and `durable-objects:diagnose` print.
Asked for one member, it also counts the objects placed on it by class, from the set of its objects, read up to
10000 entries: the answer tells when the member has more.
The other numbers of a member, by namespace, come from the metrics.

**The classes, with their counts.** A new message, `plt:lavoratore:classes`, is answered by any member: the classes
of the application, i.e. the live namespaces of the catalog, which the deployments share, each with the number of its
objects and of those in memory, i.e. the sizes of the two indexes of its namespace. The classes a member hosts are
not enough: during a rollout a member of the older deployment would miss a class the newer one added. The metrics of a class exist only once a member activated one of its objects,
and count what is in memory: a table of the classes built from them alone misses the classes which are idle, and
shows zeros for an application with thousands of objects out of memory. The counts read no object, so the objects a
dead owner left in memory are counted until a page repairs them.

## Compatibility

- A member advertises the index with its features (`objects-index`). While a live member does not, the objects it
  places and activates are missing or late in the index, and the answer says `complete: false`. Finish the rollout
  before relying on it.
- The objects placed before the index are added by `durable-objects:rebuild-index`, from their placements, without
  a name: the ID of an object does not tell its name. The name is written at their next activation which has it.
- An object which was placed and never activated, i.e. whose first activation failed, is not in the index.
- With a placement which is not `coordinator` there is no Valkey and one member: the message is answered from the
  objects of the member itself, which are those in memory only.
- The deletion of a namespace deletes its two sets and the hashes of its objects, with their placements.

## What ICC does with it

One page of the objects of a namespace, a search or a count is one message to one member. The detail of an object
is one more, to its member. The list of the pods is one message to one member, and a page of the objects of a pod
one message to that pod. watt-extra forwards the two new messages, and the parameters of the existing one. The numbers and the charts
of the page still come from the metrics.

## Not done

- A search by a part of the name which is not its start.
- An order by size, by last use or by load.
- The objects in memory by name without a prefix, past the first 1000.
