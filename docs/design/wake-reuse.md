# Waking an object on the owner which had it

Status: implemented on the branch `perf/wake-reuse`, on top of #137. Measured on EKS on 2026-12-07, three pods of two workers, 200 objects called again after 30
seconds: the p50 of a wake goes from 11.6 to 3.6 ms with Postgres and from 276 to 31 ms on S3 with one wake in
flight, the p99 from 17 to 8 ms and from 337 to 61 ms. With 16 in flight: p50 16 to 7.6 ms and 272 to 30 ms, p99
36 to 30 ms and 392 to 79 ms. Every one of those wakes kept its generation: the figures are what a reuse saves. What
a deployment gains also depends on how often an object comes back to the thread which had it, with followers off,
which was not measured. The p99 are over 200 wakes each, i.e. two or three requests.

## Why

An object which is evicted and called again is activated as if its owner were new: the lease is acquired again, and
its token is claimed and registered as the generation of the replica. On EKS (2026-12-07) the replica is 8 of the
12.4 ms of such a wake with Postgres, and 274 of 281 ms with S3, of which the claim and the registration are 211 ms.
The lease, the placement and the local database are under 2 ms together.

## What changes

The lease and the fence of the database are new at every wake, as before. The generation of the replica is not:
when the owner which released the object is the one which wakes it, and that is verified, the activation keeps the
generation the replica has, and neither claims nor registers one.

So the token of a lease and the generation of its replica are no longer one number. The token of the lease is the
fence of the database and what the registry checks for the alarms. The generation is what fences the uploads, and
is at most the token.

An activation also has a name of its own, a random ID of the instance, which its syncs and its release carry to
the replication application. The token cannot be that name: a registry which lost data gives a token twice.

## Followers

An object which is activated with followers on activates in full, as before this change, and so does the next
wake of an object which was released with a follower. The record of the followers of an object names the
generation and the token as one number, and a follower checks a token against the generation of the replica: with
the two apart, both would have to change. Out of scope here.

## What is verified, before anything is served

All of these, or the activation goes on in full, under the token of the lease:

1. **The release was clean.** `Replicator.release()` remembers it when the last sync succeeded, the database was
   whole (no restore page by page still going on) and no follower held anything. In memory: by this process only.
   It is used by the next activation of the database or by none.
2. **The same owner, in the same process, and nobody in between.** `acquireLease()` returns `resumes`, the token of
   the lease before, when who released it is this owner (member, worker, PID, thread) with the same incarnation,
   a random ID of the host, and the new token is the next one. The lease of the clean release must be that one.
3. **The replica has the generation of the release**, read now.
4. **The namespace is not deleted**, read now.

3 is there because 2 is not a proof. A releases, B acquires and writes, Valkey is restored to a state of before B:
the registry tells A that nobody had the object. B claimed a generation, so the read of 3 tells, A activates in
full, and reads the write of B. A generation claimed after the read refuses the uploads of A, as those of any
former owner.

When 3 or 4 cannot be read, the activation fails and no database is opened: the local copy is not served on the
word of the registry.

## A token given twice

A registry which is restored to a state of before gives again tokens it gave already. Two cases, both through the
database, whose fence is replicated with it and cannot go back:

- **The token is the fence of the database.** The lease was just acquired, so nobody can have written under its
  token: the database was written by another activation with the same token. `ObjectStorage` refuses it when the
  lease is new (`fresh`), as it refuses a lower one. Not when the host kept the lease, for an object which
  hibernated: the same token is then the same lease.

  Whether the lease is new is told by its ID, not by its token. The owner gives `acquireLease()` an ID for the
  lease it would acquire, and gets the ID of the lease it holds now: the one it gave when the call acquired the
  lease, and the one the lease was acquired with when it was only extended. A host which kept the lease 42 of a
  hibernated object, and gets 42 from a registry which lost that lease, sees another ID, and the token is raised.
- **The token is behind the fence.** As before.

In both the host raises the token past the fence, and then activates the replica again under the raised token,
in full, before it opens the database: what the replication application had was the token of before.

So an activation serves under a token which no other activation wrote under, and under a name which no other has.

## What arrives late

The sync, the release and the renewal of an activation can arrive after the owner released the lease and acquired
it again. They carry the token of their lease, and do nothing under another one:

- `Replicator.sync()` and `release()` with another name than the one of the activation: the sync fails as for a
  database which is not replicated, the release closes nothing.
- `releaseLease()` with another token or another ID than those of the lease: nothing is released. The ID is what
  holds between the moment a registry gives a token again and the moment the host raises it: there the owner and
  the token of the release of before are those of the new lease, and without the ID the wake would lose its lease.
- `renewLeases()` with the tokens and the IDs of the leases, and `renewLease()` of the local registry, which the
  host calls when a write finds its lease old: a lease with another token or another ID is not extended.
- The answer to a renewal is about the lease which was sent. The host keeps the token and the ID it sent for each
  object, and drops the answer for an object which has another lease when it comes: a renewal sent while the token
  is being raised is refused by the registry, rightly, and must not stop the object which has the raised token.
  The same for a hibernated object, which is renewed through its record: once the object wakes, the record still
  has the token and the ID of the lease it kept, so the answer is dropped when the record does not hibernate
  anymore. Otherwise a refusal would close the sockets of an object which is waking under a new lease.
- The eviction of a move names the lease the object had when it was rebound, token and ID: `rebindDestination()`
  returns both, and `evictObject()` stops nothing which has another ID, also under the same token. So does the
  eviction a draining member sends when it moves an object instead of activating it.
- The database: its fence is the token of the new lease, so the handle of before cannot write.

Without a token, each of them behaves as before, for the hosts and the replication applications of before.

## Cost of a wake which reuses

One read of the generation and one check of the deletions, together. No claim, no registration, no position (it is
the one of the release), no lookup of the last snapshot (it is the one of the release, or older, which only makes
the next snapshot come sooner).

## Tests

`packages/lavoratore/test/durable-wake-reuse.test.js`, with Postgres and S3:

- the lease goes from 41 to 42 while the generation stays 41; the release, the sync and the renewal of 41 arrive
  late and change nothing; the handle of 41 cannot write; the activation of 42 writes, and another member reads it;
- A releases, B writes, the registry is rolled back, A returns: A reads the write of B and is the one which writes;
- the registry gives 42 twice: the second activation is raised to 43 and named apart before it serves, and what the
  first one sends late does nothing, before the token is raised and after;
- a process restarted under the same name; a release which is not clean, or missing; a replica which cannot be
  read; a namespace which is deleted;
- the leases of the two registries, local and Valkey, their IDs included;
- `websocket-hibernation.test.js`: the local registry loses the lease of a hibernated object and gives its token
  again: the next event of its socket runs under a higher fence;
- the same with Valkey, through a member: the replica is held behind a proxy, so that the wake stops after its
  lease and before it opens the database; the release, the renewal and the eviction of a move of the lease of
  before are delivered there, the lease stays, nothing is evicted, and the event runs under the raised token;
- through a member whose requests to Valkey go through a proxy: the answer to the request which raises the token
  is held until the member sent a renewal under the token of before; the object which was woken goes on;
- the same proxy, for a hibernated object: Valkey loses its lease right before the renewal which it then refuses,
  and the refusal is held until the object is waking; its socket gets the event and the next one;
- through a host with the local registry: a write after the thread was blocked past the validity of the lease
  renews it by its token; when the lease became another one of the same owner meanwhile, the write is refused and
  the lease is not extended;
- through a member: evicted and called again twice, then restored by another process; the registry in Valkey
  rolled back so that the token is the fence of the database, and so that it is three leases behind it: the write
  after the repair is acknowledged and restored by another process.

## Open

- The eviction of a draining member carries the ID of the lease, but no test goes through that caller: it runs
  only when a thread activated the object between the resolution and the rebind.
- Followers, see above.
- The registry remembers who released a lease for one hour in Valkey, one key for each idle object.
- The clean releases are kept in memory, 100,000 at most.
- A wake by another thread of the same member activates in full: the owner is the thread.
