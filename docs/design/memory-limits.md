# The objects in memory

Design note for PRD-2218. Status: implemented.

## Problem

Nothing bounds the Durable Objects a Watt instance keeps in memory. Each object stays there until it has been idle
for `idleTimeout`, so an instance which receives events for many objects within that time keeps them all, runs out
of memory, and is stopped with every object it holds.

Measured with [lavoratore-benchmark](https://github.com/platformatic/lavoratore-benchmark), one pod with a memory
limit, objects activated until the pod fails, none leaving memory:

| Object | Memory per object | 2 GB pod | 4 GB pod |
|---|---|---|---|
| One value | about 350 to 400 KB | 3,500 to 4,000 objects | 9,500 to 10,000 |
| 100 KB of SQL data | about 450 to 500 KB | 2,500 to 3,000 | 7,500 to 8,000 |
| 1 MB of SQL data | about 2.2 MB | 600 to 700 | see the benchmark |

Every run ended with the pod killed for memory, or failing its requests. Two facts from those runs shape the design:

- **The memory is not heap.** Of the 350 KB of an object with one value, 20 to 30 KB are heap of JavaScript. About
  190 KB are its SQLite connection, measured with the storage class alone, and the data adds roughly its own size.
  A limit on the heap of a thread, or an isolate per object, would not see it.
- **Memory given back is not returned to the system.** Closing 2,000 object databases does not lower the resident
  set of the process: the allocator keeps the memory, and the next objects use it. So the memory of a Watt instance
  tells that it is full, and does not tell that room was made.

## What is done

**A cap on the objects of each thread**, `memory.maxObjects`, off by default. It is simple and predictable: an
operator who knows the size of the objects sets it from the table above.

**A cap set under memory pressure**, on by default. Each thread reads the memory of the container every second, and
compares it with its limit. Above `memory.pressure`, 0.8 by default, the thread sets its
cap a tenth under the objects it holds. When the memory reaches a new high, more than 2% of the limit above the one
the cap was last lowered at, the cap is lowered by one more tenth: ten times at most between the threshold and the
limit. It is lifted when the memory stayed 2% under the threshold for a few minutes. The cap, and not the memory, is
what the thread steers by, for the second fact above.

**The memory swings, and the cap must not follow it.** With the same objects the memory of the process moves by
about 150 MB in a 2 GB pod, 7% of the limit, over a minute or two: the heap of JavaScript and the allocator give
memory back in large steps, and take it again. Three rules which read the last value of the memory failed, as
measured over 40,000 objects:

- Lowering the cap when the memory grew from its lowest level: every swing up lowered it, and the cap of a pod went
  from 1,668 objects to 779, and from 663 to 228.
- Lifting the cap when the memory came under the threshold: a low of a swing lifted it, the thread took twice the
  objects within seconds, the memory came back higher than before, and the pod was killed.
- Raising the cap whenever the memory was under 0.9 of the limit: a raise at 0.896 took the process to 0.926, where
  the kernel no longer had room, and the pod was killed.

So the cap is lowered only for a new high, and it is raised or lifted on the highest memory of the last 150 to 300
checks, 2.5 to 5 minutes. It is raised only when that is under a quarter of the way from the threshold to the limit,
0.85 by default: one more tenth of objects then stays under the level where the pods were killed.

Two readings are taken from the control group of the process (cgroup v2), both estimates.

What is **charged** is what the kernel counts against the limit and cannot drop at once: the memory of the process
and the one the kernel uses for it, without the cache of the files, which the kernel drops before it kills anything.
The pages of that cache still to be written to the storage stay counted: they cannot be dropped until the storage
takes them.

What is **used** is the part of it which is not given back: what is charged without the entries of the files which
the kernel keeps (`slab_reclaimable`). That cache grows with every database file ever written, whether its object is
in memory or not: 100 MB after 6,000 session objects in a 2 GB pod, 250 MB after 40,000. The kernel shrinks it under
pressure, but not always in time: a pod was killed with 154 MB of it still charged.

Each reading alone fails, as measured:

- The resident set of the process, or what is used: the cap is raised until the process leaves no room for what the
  kernel keeps. Pods which read 0.89 of their limit raised their cap and were killed at 0.99.
- What is charged: the cap is lowered for memory which evicting objects does not free, and never raised, since the
  reading stays above 0.9. Over 40,000 objects the cap of a pod went from 531 objects to 89, and activations were
  refused as overloaded.

So what is used sets, lowers, raises and lifts the cap, and is what `lavoratore_do_memory_utilization` reports; what
is charged decides whether a thread can go without a cap. Without room, i.e. with more than 0.9 of the limit charged
by default, the cap is not lifted, and a thread without a cap gets one at the objects it holds: nothing is evicted
for memory which eviction does not free. What is charged does not decide the raises: the kernel fills the container
with what it keeps whenever the process is near 0.9, so a raise waiting for room there would never come.

The resident set of the process is used for both readings only where the control group was never read, which
is logged once as information, not as a warning: it is the normal case where there is no control group. Once it was read, a reading which fails changes nothing: the cap stays as it is until the next one, since
the resident set is a lower measure and would lift it. The same holds when the limit itself cannot be read, once the
container had one; a limit reported as removed lifts the cap.

Outside a container with a memory limit, as in local development or on macOS, the limit is the total memory of the
machine, and the resident set of the process is compared with it: the same rules apply, and the pressure is on
everywhere by default. The setting `memory.limit`, in bytes, gives another one. It is needed where a container has a
limit which cannot be read: the total memory seen there is the one of the host, far above the limit. In a container
the lower of `memory.limit` and the limit of the container applies, and the memory read is still the one of the
control group. When the limit changes, e.g. the one of the container is removed, the cap is decided again.

The memory read is the one of the whole Watt instance: the heap, the buffers and the other threads grow it too, and
it may never come down. So the cap has a floor, one object, and it is raised again by a tenth after 30 checks in a
row without a new high, when the thread holds about as many objects as it may: the objects added use the memory given
back by the ones evicted. If the memory reaches a new high instead, the cap is lowered again.

This is on by default, and it changes what a Watt instance in a container with a memory limit does when it fills:
it used to be killed, it now evicts idle objects, and answers `overloaded` when it has none to evict. Set
`memory.pressure` to `null` to turn it off.

**The replication gives the memory back too.** The database of an evicted object stays open in the replication
application until its last snapshot is taken, one database at a time: with objects evicted faster than they are
snapshotted, the databases waited open and the memory kept growing under the cap. At most
`replication.maxReleaseSnapshots` of them wait, 100 by default, and the others are closed once their last changes are
uploaded.

**Past the cap the idle objects used least recently are evicted**: those which wait for their idle timeout, so with
no event running or waiting, no promise given to `ctx.waitUntil()` pending, no WebSocket accepted without hibernation
open, and at least one event behind them, or prepared by a move. It is the eviction of `idleTimeout`, sooner: the state is on disk and in the replica, an object
with hibernatable WebSockets hibernates, and the next event activates the object again. An activation which finds the
thread at its cap evicts a few objects more than the one it needs, 2% of the cap, so that the next activations do
not each look through the objects.

**With too few idle objects to evict, the activation fails as overloaded.** The objects in memory are busy, and one more
would take the Watt instance down with all of them. The error is the one of the queue limits, `overloaded: true`,
with the reason `memory` in `lavoratore_do_overloaded_total`: that count is the signal that the application needs
more Watt instances.

**The need for more Watt instances is told to Watt.** The scaler of ICC sees the event loop and the heap of
JavaScript of each worker, and the memory of the objects is in neither: a pod at 0.95 of its limit reports a small
heap. So each thread with a cap sends its saturation as a health signal, `lavoratore_saturation`, which `@platformatic/watt-extra` forwards to
ICC: the objects in memory, plus those left out for lack of room, divided by the cap. An object is left out when it
was evicted to make room, or its activation was refused, in the last minute, and it is not back in memory. Each
object counts once, however many of its events were refused, since ICC sizes the application by this number. The
memory itself would be a poor signal: it stays where it was when the objects leave, so ICC would add instances and
never remove them. The saturation goes down when instances are added, is 0 without a cap, and a thread asked for
three times its cap says 3, which idle threads do not average away.

**Visible in metrics**: `lavoratore_do_memory_utilization`, `lavoratore_do_objects_cap`, `lavoratore_do_saturation`, and the evictions with the
reasons `capacity` and `pressure`.

## Not done

- **The memory of an object.** Nothing limits what one object uses. A limit on the heap of each object needs an
  isolate per object, which Lavoratore does not have.
- **The connection of an idle object.** About 190 KB of each object are its SQLite connection. Closing it while the
  object stays in memory would roughly double the density of small objects, at the cost of opening it again on the
  next event. Evicting the object does the same and more, so this is left for when the numbers ask for it.
- **Sending the object elsewhere.** A thread at its cap does not place the object on another Watt instance: it
  fails the activation. The rebalancer evens the objects out over time.
- **A pod without a memory limit.** The memory of its process is compared with the memory of the node, which the
  other pods share: set `memory.limit`, or a limit on the pod.
- **The threads are not equal.** The memory is the one of the whole Watt instance, and each thread lowers its own
  cap from it: a thread with few large objects and one with many small ones are cut by the same tenth.
