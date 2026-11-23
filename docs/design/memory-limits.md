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

**A cap set under memory pressure**, on by default. Each thread reads the memory charged to the container every
second, and compares it with its limit. Above `memory.pressure`, 0.8 by default, the thread sets its
cap a tenth under the objects it holds. While the memory keeps growing, by more than 2% of the limit since the cap
was last lowered, the cap is lowered by one more tenth. It is lifted when the memory comes down 2% under the
threshold. The cap, and not the memory, is what the thread steers by, for the second fact above.

What is read is an estimate of what the kernel counts against the limit and cannot give back at once, from the
control group of the process (cgroup v2): the memory of the process and the one the kernel uses for it, without the
cache of the files, which the kernel drops before it kills anything. The pages of that cache still to be written to
the storage stay counted: they cannot be dropped until the storage takes them, and a storage which falls behind fills
the container with them. It is an estimate: some of the memory of the kernel can be given back, and some of the cache
cannot.

The resident set of the process is not enough: with thousands of open databases the kernel holds the entries of their
files and the page tables, 180 to 250 MB in a 2 GB pod, a tenth of the limit. Pods which read 0.89 of their limit from
the resident set, and raised their cap, were killed at 0.99. The resident set is used only where the control group
was never read, with a warning in the log. Once it was read, a reading which fails changes nothing: the cap stays as
it is until the next one, since the resident set is a lower measure and would lift it. The same holds when the limit
itself cannot be read, once the container had one; a limit reported as removed lifts the cap.

The memory read is the one of the whole Watt instance: the heap, the buffers and the other threads grow it too, and it may
never come down. So the cap has a floor, one object, and it is raised again by a tenth after 30 checks in a row
without the memory growing, when the thread holds about as many objects as it may: the objects added use the memory
given back by the ones evicted. If the memory grows instead, the cap is lowered again. Each such round may leave the
memory 2% higher, so nothing is raised above half way between the threshold and the limit, 0.9 by default.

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

**Visible in metrics**: `lavoratore_do_memory_utilization`, `lavoratore_do_objects_cap`, and the evictions with the
reasons `capacity` and `pressure`.

## Not done

- **The memory of an object.** Nothing limits what one object uses. A limit on the heap of each object needs an
  isolate per object, which Lavoratore does not have.
- **The connection of an idle object.** About 190 KB of each object are its SQLite connection. Closing it while the
  object stays in memory would roughly double the density of small objects, at the cost of opening it again on the
  next event. Evicting the object does the same and more, so this is left for when the numbers ask for it.
- **Sending the object elsewhere.** A thread at its cap does not place the object on another Watt instance: it
  fails the activation. The rebalancer evens the objects out over time.
- **A pod without a memory limit.** There is nothing to compare the memory with, so only `maxObjects` applies.
- **The threads are not equal.** The memory is the one of the whole Watt instance, and each thread lowers its own
  cap from it: a thread with few large objects and one with many small ones are cut by the same tenth.
