# Dormant objects: the lease is kept after the eviction

Status: implemented on the branch `perf/dormant-objects`, on top of #138. The wake was measured on EKS on 2026-12-08,
see [Measured](#measured).

## Why

After #138 an object which is evicted and called again still asks the registry and the replica before it runs: the
placement (one request to Valkey), a new lease (one), the generation of the replica and the deletions of its
namespace (one to Postgres, two to S3), and its alarm (one to Valkey). On EKS (2026-12-07) that is 4.0 ms at the
median with Postgres and 31 ms on S3, for a call which takes 1.2 ms on an object in memory.

workerd asks nothing. Its source (`src/workerd/server/server/actor.rs` and `src/workerd/server/cluster/leader.rs`,
read on 2026-12-07) says that an object idle for 10 seconds is shut down while its container, its leadership and the
capture of its database stay for 70 seconds without a call: the next request rebuilds the object in place. Past the
70 seconds the object is "dormant": the record of its leader in the bucket still names the instance, its database
file is kept, and the next request reads that record, once, and writes nothing. An instance gives up an object only
when it drains or when its own lease expires. The wake of the benchmark, after 30 seconds, is the first case: 1.1 ms.

## What changes

An idle object which is evicted becomes **dormant**, the word workerd has for it: its instance and its database are closed and its last writes are
uploaded, as before, and the thread keeps its lease, for `dormantTimeout` (60 seconds by default) and renews it with
the leases of the objects in memory. This is what the host did already for an object evicted while its hibernatable
WebSockets stay open: a dormant object has the same record, with no socket in it.

The next call to a dormant object whose lease is still valid, after a clean release, skips the acquisition of the
lease and the verification of the replica:

- **no placement**: the lease is what tells that the object is of this member, as for an object in memory, whose
  calls do not resolve it either;
- **no lease**: the instance takes the token and the ID of the lease which was kept, and goes on renewing it;
- **nothing read from the replica**: the replication application made a clean release of the database (see
  [wake-reuse](wake-reuse.md)) under that same lease, and reopens it at the position of the release. Neither the
  generation nor the deletions of the namespace are read;
- **no alarm lookup**: the entry of the index is the one the instance of before left.

What is left is local: the replication application reopens its handle, and the host opens the database.

With followers configured, a wake still waits for the follower of the member to be chosen, as any activation: the
choice is kept for five seconds, and past them it reads the switch from the replica and the members from Valkey.

An owner which wakes under the generation it claimed claims nothing, so the record of the followers, which is
created with the claim, is created there when the object has a follower to get and the mode was turned on while it
was dormant.

An object which hibernates with its WebSockets wakes as before: it asks the placement, its lease, the replica and
its alarm. A registry which lost its lease gives it a new one there, and its sockets are kept; a dormant object has
no socket to lose, and is activated again by its next call.

When the lease is not valid anymore at the wake, i.e. the renewals did not reach the registry, or when the release
was not clean, the activation goes the way of before: the placement is verified, the lease asked again, the replica
activated in full.

## Why nothing is verified

In #138 the generation is read at the wake because the lease was released: the registry tells that nobody had the
object since, and a registry restored to an earlier state tells the same after another owner wrote.

Here the lease was never released. A dormant object is in the position of an object in memory, which serves
its calls from its local database and asks nothing, and it is stopped by the same things:

- a renewal which the registry refuses, or which tells that the object was moved: the record is dropped and the
  lease released. A wake between the loss and that renewal, a third of `leaseTtl` at most, serves the local copy,
  as an object in memory does in that time. When the object wakes while such a renewal is on its way, its answer
  is for the instance, which went on under the same lease, told by its token and its ID: a refusal stops it. The
  other way too: the answer to a renewal sent for an instance is for the record once the object is dormant, and
  one which comes while the instance is being evicted makes the host not keep the lease;
- renewals which do not reach the registry: the lease is not valid past `leaseValidUntil`, and the wake asks for it
  again;
- an upload under a generation which another owner superseded: refused, as for any former owner;
- the fence of the database: the token is the one the database has, and the lease is the same one by its ID.

## When the lease is released

- `dormantTimeout` after the eviction. The renewals release it, and so does a call which comes first past that
  time: it waits for the release and takes a new lease. The next wake is then the one of #138: a new lease, and the generation kept
  when the registry tells that this owner released it.
- Past `maxDormantObjects` (10,000 by default) on a thread: the one which is dormant since longer.
- When the object is moved: the eviction of the move names the lease, and the renewal tells it otherwise. A dormant
  object is not reported as in memory to the rebalancer, so it is moved as an idle one, by rebinding it.
- When the member drains, by this thread or another: nothing stays dormant on a member which drains, and the threads read
  the flag with their renewals. The drain waits for those leases as for the others.
- When the thread stops, when the workers change and the object is of another thread, when its namespace is retired.

The release of a record is now waited for by the next activation of the object, as the release of an eviction is:
an activation which took the lease while its release was on its way would lose it.

## What it costs

- One more lease in each renewal for each dormant object: the renewal is one script for all of them, with two
  keys and four commands for each. `maxDormantObjects` bounds it.
- The object stays on its thread for `dormantTimeout` more. A call from another member is forwarded as before.
- In the index of the objects a dormant object is `dormant`: it is listed, and it is not among the objects in
  memory, neither in their count nor in their list, by name or by prefix, with Valkey or without. An object which
  woke under the lease which was kept is back among them with its next renewal, a third of `leaseTtl` later at
  most. The renewal which tells that it is dormant takes it out, and
  the one after its wake puts it back, since no acquisition tells that wake. `lavoratore_do_dormant_instances`
  counts them; `lavoratore_do_hibernated_instances`, the counts of the classes and the load of the member do not.
- `dormantTimeout: 0` gives the behavior of before.

## A constructor which writes nothing

A wake under the lease which was kept asks nothing, but the object may. The storage counted every transaction as a
commit, and a commit is replicated before anything leaves the object. The constructor of most objects runs
`CREATE TABLE IF NOT EXISTS`: once the table is there the statement writes nothing, and each wake still waited for a
sync which uploaded nothing. Two changes:

- **A transaction which only creates what is there is not a commit.** When every statement which opened or joined a
  transaction is `CREATE TABLE IF NOT EXISTS` or `CREATE [UNIQUE] INDEX IF NOT EXISTS`, and the version of the schema
  (`PRAGMA schema_version`) is at the commit the one the transaction started from, nothing was created: SQLite changes
  that version with every change of the schema, and those statements write nothing else. The transaction is
  committed, not counted, and nothing waits for it.
- Everything else is a commit, whatever it changed: another statement in the transaction, a write of the key-value
  API, `transactionSync()`, a view, a temporary table, a pragma, a `DELETE` which matches no row. The rule never
  judges what a statement did, so it can only take a transaction which wrote nothing for one which wrote.
- It holds for every call, not only for a wake: a call which only runs such a statement does not wait for the
  replica anymore.
- **A client of a target does not check its replica again.** A replica client asked its replica once before its
  first sync, a `SELECT 1` with Postgres and a `HeadBucket` with S3, and a client is made for each activation. The
  target did that as it started.

## Measured

EKS, 2026-12-08: 3 pods, 200 Counter objects idle for 30 seconds and then woken by a read, the metrics of Watt off.
The build keeps the lease and nothing more: it has neither the fence which is not written again nor the clients of a
target which do not check the replica again. Two passes of 200 wakes for each target, p50 / p99 in ms.

| Wake                                  | One at a time            | 16 in flight               |
| ------------------------------------- | ------------------------ | -------------------------- |
| Postgres, acknowledged by the replica | 2.62 / 5.69, 2.60 / 4.20 | 5.17 / 64.95, 5.68 / 29.39 |
| Postgres, acknowledged by followers   | 3.18 / 7.84, 2.95 / 7.39 | 5.59 / 30.53, 5.29 / 30.70 |
| S3                                    | 2.66 / 4.36, 2.60 / 5.89 | 4.85 / 59.30, 5.93 / 30.77 |
| workerd, same session                 | 1.13 / 2.51, 1.20 / 2.56 | 3.77 / 34.38, 3.78 / 71.38 |

With #138 alone the same wake, one at a time, was 4.0 ms at the median with Postgres and 31 ms with S3. A pass is
200 wakes, so its p99 is set by two or three of them: with 16 in flight it goes from 29 to 71 ms between passes.

The same day, 2,000 sessions: each has a table of 100 KB, a constructor which runs `CREATE TABLE IF NOT EXISTS` and
a read which counts its rows. The head of the branch before and after the transaction which only creates what is
there stopped being a commit; both have the clients which do not check the replica again. Two passes of 2,000 wakes
for each target, p50 / p90 / p99 in ms.

| Wake, 16 in flight                    | Before                       | After                        |
| ------------------------------------- | ---------------------------- | ---------------------------- |
| Postgres, acknowledged by the replica | 8.9 / 28 / 42, 7.4 / 23 / 43 | 6.7 / 14 / 39, 5.5 / 13 / 36 |
| Postgres, acknowledged by followers   | 7.5 / 22 / 57, 8.0 / 21 / 52 | 5.5 / 11 / 35, 5.6 / 11 / 38 |
| S3                                    | 7.0 / 21 / 41, 7.0 / 19 / 38 | 4.9 / 11 / 43, 4.9 / 9.5 / 29 |
| workerd, same session                 | 1.8 / 28 / 42, 1.9 / 29 / 44 | 1.9 / 29 / 43, 1.8 / 29 / 47 |

| Wake, 64 in flight                    | Before                           | After                            |
| ------------------------------------- | -------------------------------- | -------------------------------- |
| Postgres, acknowledged by the replica | 25 / 100 / 184, 29 / 89 / 192    | 17 / 63 / 134, 18 / 59 / 211     |
| Postgres, acknowledged by followers   | 20 / 108 / 156, 25 / 109 / 184   | 18 / 60 / 163, 18 / 63 / 142     |
| S3                                    | 23 / 93 / 143, 25 / 92 / 161     | 11 / 51 / 152, 13 / 45 / 184     |
| workerd, same session                 | 11 / 40 / 144, 6.0 / 35 / 112    | 8.0 / 36 / 152, 8.1 / 38 / 186   |

The median of a session goes from 7 to 9 ms to about 5.5 ms with 16 in flight, and its p90 halves. Before the
clients stopped checking the replica, S3 was at 11 ms where Postgres was at 7 to 8. workerd keeps the lower median,
1.8 ms with 16 in flight; its p90 is 29 ms there, and the p99 are of the same order.

## Open

- The first write after a wake was not measured on EKS.
- The fence which is not written again was not measured by itself on EKS.
- What is left between a session and workerd at the median, 5.5 against 1.8 ms with 16 in flight, is not explained:
  the wake still makes a new replica and reads its local position, and the constructor and the read of the session
  are in it. Whether workerd wakes every session it answers is not known either.
- workerd keeps the object for as long as the instance lives. Here the default is one minute: how long a lease
  should be kept, against the cost of its renewals, was not measured.
- The fairer comparison with workerd is past its 70 seconds, where it reads its record from the bucket: the
  benchmark has no run there.
