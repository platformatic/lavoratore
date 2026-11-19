# Limiting the bytes restored at once on a member

Design note for PRD-2298. Status: implemented. The differences from the proposal are listed at the end.

## Problem

Every limit on the moves of Durable Objects is a count: `placement.rebalance.maxMovesPerRound`, four objects per move
of the `load` policy, eight moves at once in a drain. A count treats a 10 GiB database as a 10 KiB one. The member
which receives an object restores its database from the replica, and several sources can send objects to the same
member at once: the rebalancer, the evacuation of a draining member or of an older deployment, and the drain of a
stopping member.

## What the code does today

- **A move restores an object only with `prepare`.** `performMove()` rebinds the placement, stops the object on its
  previous member and, with `prepare`, activates it on the new one. Without it the object is rebound and nothing
  else: its database is restored by its next event, whenever that comes.
- **Who asks for `prepare`.** The rebalancer, for the objects in memory on their source. The drains, for the active
  objects, which includes the hibernated ones, kept by their WebSockets with no database open. The move command,
  by default, for any object.
- **The size is known for an open database only.** `instance.databaseSize` is the page count times the page size,
  two pragmas, already reported as `storageBytes` by `plt:lavoratore:objects`. A hibernated object and an object
  which is not in memory have no size without reading their file or their replica.
- **The restore runs in the replication application of the target**, one thread per Watt instance, shared by all
  its Lavoratore applications, when the object is activated. A database whose replica files are below
  `pagedRestore.minSize` (64 MiB) is restored fully before the object starts. A larger one is restored page by
  page: the object starts once its schema is restored, and the other pages are restored in the background. When
  paged restore is disabled, or cannot be used on the platform, every database is restored fully, and the object
  waits for all of it.
- **The replication application sees the end of every restore**: a full restore returns, and a restore page by page
  has a promise which settles when its last page is restored, or when it is cancelled.

So the cost of a large object is the bytes its target reads from the replica and writes to its disk, next to the
restores of the other objects it was sent, and, without paged restore, the time the object waits for them.

## Proposal

**The budget belongs to the member, in its replication application.** The setting is `maxRestoreBytes` of the
replication application, not of a Lavoratore application: two applications with a limit each would admit twice as
much on the same disk. The replication application already runs every restore and sees it end, so it keeps the
count without anything reported back to the hosts, and exports it.

**What is counted.** The bytes of the restores in progress on the member, whoever started them, and the bytes
reserved for restores which did not start yet. A restore started by an event, on demand, is counted from its start
to its end, and never delayed: its caller is waiting. The limit is therefore on the restores the moves ask for:
the total can pass it, and when it does no new move is admitted.

**An activation is counted before its size is known.** Whether an activation restores, and how much, is known only
after the replica was read. So the activation is recorded as a restore of unknown size before its first
asynchronous step, and while it is, no reservation is admitted: a move cannot find the target empty because a
lookup is still pending. Once the size is known the entry takes it, and it is removed at once if the local copy
is current and nothing is restored.

**A move reserves before it changes anything.** For a move with `prepare`, the source asks the target, before the
placement is rebound: `reserve(objectKey, bytes)`, a new call between members, which the host of the target passes
to its replication application. The answer is `{ reservation }`, an ID, or a refusal.

- A reservation is refused when the bytes counted plus its own pass the limit, unless nothing is counted: an object
  larger than the limit on its own can still move, alone.
- A size which is not known, i.e. a hibernated object or one which is not in memory, is admitted only when nothing
  is counted, and then holds the whole budget until its restore ends.
- A move which is refused after its reservation, i.e. the object moved meanwhile, cancels it.

**Another target is tried only when the target was not chosen for a reason.** A target with room for a restore is
not a target which should receive the object.

- A move by load or by count goes where the policy planned it, from the load and the objects of each member, and
  the rebalancer settles its moves by what arrived there. Refused, it is deferred: the next round plans again,
  and can choose another member.
- A move asked with a target, i.e. `--to`, is refused, and says why.
- A drain and an evacuation choose their target among the members which can take the object, with no other
  requirement: refused by one, they try the others before they give up for the round or the pass.

**A move which needs the target empty waits in line.** An object larger than the limit, or of unknown size, needs
nothing else counted, and a target on which small restores keep overlapping never gets there. So its refusal
leaves a waiter on the target, the planned one or, for a drain or an evacuation which every target refused, the
least busy. While a waiter is there the target admits no other reservation, so what it restores for moves runs
out, and the waiter is admitted when its source asks again.

- **The source keeps the waiter alive.** A waiter has a short lifetime, and the member which holds the object
  renews it on a timer of its own, for as long as it still means to move the object. Its life does not depend on
  when the next round or pass comes: a round starts an interval after the one before it ended, and a round which
  moves a large object can last longer than any timeout chosen in advance. A waiter which is not renewed, i.e. its
  source died, expires soon, and the small reservations resume. The renewal has a bound of its own: the source
  stops it when no round or pass asked for the move for several intervals, i.e. the member which rebalances is
  gone, so that a waiter cannot hold a target for a move nobody plans anymore.
- **The source remembers it.** The member which holds the object keeps, by object, the target it waits on and the
  ID of the waiter. It does not leave a second waiter elsewhere.
- **The move is planned again before the waiter is used.** At the next round or pass the target is checked as for
  any move: the policy must plan the move to that member again, and the member must still be able to take the
  object. Then the attempt carries the ID, which turns the waiter into the reservation, or keeps it if the target
  is not empty yet. If the move is not planned there anymore, the waiter is cancelled.
- **The source cancels it** when the object does not have to move anymore: it moved or was evicted, the drain was
  resumed, the policy did not plan the move again, or the member stops. A waiter which is neither renewed nor
  cancelled expires.
- One waiter at a time per target: the others are refused, and come back.

The restores on demand are not held by a waiter, since the design lets them through: a target whose objects keep
being restored on demand can still keep a waiter out. That case is not solved, it is made visible: see the drains
below.

**A reservation is claimed by the restore it was made for.** `prepare` carries the ID. The replication application
claims the reservation when the activation of that object starts, in one step, and from then on it lasts as long
as that restore: it is released when the restore succeeds, fails or is cancelled.

- Only a reservation which was not claimed expires, after a timeout. A `prepare` which arrives with an ID which
  expired is refused, and activates nothing: the object, already rebound, is restored by its next event, counted
  as any restore on demand. So a source which stalls between its reservation and its `prepare` cannot bring a
  restore the target did not make room for.
- An event which activates the object before its `prepare` claims the reservation of that object: the restore is
  counted once, and the `prepare` which follows finds the object active.

**What a refusal means depends on whether the source can keep the object.**

- A move of the rebalancer, by load, by count or to empty a member, is not made: the object stays on its source,
  which still serves it, and the round reports it as deferred. The next round tries again.
- A drain requested while the member keeps running does the same, pass after pass. While objects are left only
  because their targets are restoring, the drain reports `blocked` with that reason and the objects it holds, as
  it does for the other reasons a drain is blocked: a rollout which waits on it shows why. A drain asked with a new
  `force` option moves them without `prepare`: it is the explicit way out, for an operator or for ICC.
- The move command returns `{ outcome: 'refused', reason: 'restoring' }`, and moves the object anyway when asked
  without `prepare`.

**A member which stops gives up the limit before its deadline, not at it.** Its drain is bounded by
`placement.drainTimeout`, after which no move is started and the member closes its connections to the others: a
fallback at the deadline would never run. So the drain of a stopping member has a cutoff, at half of the timeout:

- Until the cutoff it reserves, as any drain, and leaves on the member what its targets refuse.
- At the cutoff a last pass starts on its own, without `prepare` and without reserving: the objects are rebound,
  and restored by their next events. It does not wait for the moves in progress, which can all be waiting on
  their target until the deadline, and has its own workers.
- What it scans is what the registry says is placed on the member at that time, not what the drain believes it
  has in hand. A move which waits for its `prepare` rebound its object already, so the object is not there. A move
  which still waits for the answer to its `reserve()` did not, so its object is there, and the last pass rebinds
  it.
- A move whose `reserve()` is answered after the cutoff does not go on: it cancels the reservation and stops,
  leaving the object to the last pass. A rebind which finds the object moved is refused, as today, so the two
  cannot both move it.
- At the deadline it reports `partial` with what it could not rebind, which the policy for orphans handles once
  the record of the member expires, as today.

A member which stops while a drain requested earlier is running joins it, and that drain had no deadline: joining
gives it the deadline and the cutoff of the stop, counted from the stop.

**Default.** No limit. The size is an estimate, and nothing was measured yet which would justify a value across
disks and replicas.

**Reported.** The bytes counted are a gauge of the replication application, by kind: reserved, restoring for a
move, restoring on demand. The result of a round of the rebalancer, and of a drain, gets the objects deferred.

## Tests to write first

- A `prepare` which arrives after its reservation expired, while another restore took its place: it is refused, and
  the target never restores more than it admitted.
- Two sources which empty their busy objects to the same target, which is full: the objects stay on their sources
  and move as the restores end, and the target stays within the limit.
- A reservation which arrives while the size lookup of an activation on demand is paused: it is refused.
- An object larger than the limit, with small restores which keep overlapping on its target: it moves, once its
  waiter held the others back.
- A member which stops with its targets full: the objects left are rebound from the cutoff, before the deadline,
  and the same when the stop joins a drain which was running.
- A member which stops while eight of its moves wait for their restores past the deadline: a ninth object is
  rebound before the member is gone.
- A waiter whose source is in a round which lasts longer than the lifetime of a waiter, i.e. another move of the
  round takes 45 seconds: it is still there at the next round, and the object moves. And a waiter whose source
  died expires.
- A waiter whose move the policy does not plan to that member anymore is cancelled, not used.
- A member which stops while a move waits for the answer to its `reserve()` past the cutoff: its object is rebound
  by the last pass, and the reservation is cancelled.
- A move by load refused by its target is deferred, not sent to another member, and a move with `--to` is refused.

## Not covered

- **Restores on demand are not delayed.** Many objects used at once on one member, i.e. after it took the objects
  of a member which died, restore together. They are counted, so the moves wait for them, and that is all. A target
  kept busy by them can hold a drain back for as long as they last: the drain says so, and can be forced.
- **The size is an estimate.** It is the one of the open database on the source. The replica files can be larger,
  by the changes since the last snapshot. For a restore on demand the size is what the replica says, read at the
  start of the activation; until then, and if the replica cannot say, the restore counts as one of unknown size.
- **A limit per round.** The limit is on what is in progress, not on what a round moves.

## As implemented

- **The setting** is `replication.maxRestoreBytes`, and `0`, the default, means no limit. The budget is the
  `RestoreBudget` of `@platformatic/lavoratore-replication`, and the gauge `lavoratore_do_restore_bytes{kind}`.
- **Without a limit nothing is reserved.** A move gets no reservation, so its activation has no deadline to meet
  and is counted when it starts: the default behaves as before.
- **A reservation belongs to one attempt of a move.** Each attempt has an ID. The same attempt asking again gets
  its reservation back, with the size it was admitted with; another move of the same object, i.e. a drain and the
  rebalancer at once, gets one of its own, so the one which loses the rebind cancels only its own.
- **A target which does not answer is not moved to.** Only an explicit answer makes the move go on without a
  reservation: no limit, or a member or a replication application which predates the reservations. On any other
  failure nothing changes, and the move is refused as `unreachable`, to be tried again.
- **One waiter per object.** The object waits on the first member which refused it. The other members are only
  asked whether they have room now, without leaving a waiter, and the next attempt goes first to the member the
  object waits on, if it can still take it.
- **The deployment is chosen before the members which refused are left out.** An object refused by every member of
  the newest deployment has no member to go to: it is not sent to an older one.
- **A stop which joins a drain.** The drain joined has no deadline: when it returns with objects left, the member
  which stops rebinds them at once, in a forced drain bounded by its deadline.
- **A size which cannot be told is not zero.** An object being activated is known to its thread before its
  database opens. Its size is then unknown, as the one of a hibernated object, and its move is admitted only by a
  member which restores nothing else.
- **The rebalancer learns where an evacuation really went.** A member which received the objects of an evacuation
  in place of the planned one is reported by the source, and is sent no load in that round either, as the planned
  ones.
- **A drain joined at a stop is stopped at the deadline.** It had no deadline of its own: at the one of the stop it
  is aborted, so it starts no move while the connections to the other members close.
- **A reservation survives the retry of its activation.** When the generation of the replica is ahead, the owner
  raises its token and activates again: the reservation it had claimed is a reservation again until then, so the
  retry is still the restore of a move, admitted, and not one on demand.
- **The lifetimes.** A reservation which is not claimed lasts 30 seconds. A waiter lasts 15 seconds and is renewed
  every 5 by the thread which left it, until no round or pass asked for its move for three intervals of the
  rebalancer, a minute at least.
- **The cutoff** of a member which stops is at half of `placement.drainTimeout`.
- **Other targets.** A drain, and a move of the rebalancer which empties a member, try up to three members.
- **The size of a restore on demand** is known only when the database is restored page by page, once its schema
  is restored: it then counts for its background restore. A database restored fully counts as one of unknown size
  for as long as its restore lasts, so no reservation is admitted meanwhile.
- **Forcing.** The drain message takes `force`. The command has no new option: `--no-prepare` already moves the
  objects without restoring them, and a move or a drain refused for the restores says so.
- **Not tested with real restores in progress on two sources at once.** The tests fill the budget of a member with
  a reservation, as a move does, and check what its sources do: a restore which lasts long enough to overlap
  others needs databases too large for the tests.
