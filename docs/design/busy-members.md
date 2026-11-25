# Telling the busy members by their event loop

Design note for PRD-2299. Status: implemented. The differences from the proposal are listed at the end.

## Problem

The `load` policy of the rebalancer measures the CPU time of the events of each object, see
[Rebalancing by load](rebalance-by-load.md). It is the right measure to choose which objects to move. It is a poor
one to tell how busy a member is:

- Only the first synchronous part of an event is measured: the work an object does after its first `await` is not.
- The work which is not done by Durable Objects is not measured at all: the HTTP requests, the service bindings
  and the rest of the Worker run in the same threads.
- On Windows the CPU time of a thread is read in steps of about 16 milliseconds, so short events read as none.

The policy uses that measure for one more thing: it sums the loads of the objects of a member, over all the
classes, and gives a member no more than leaves it level with the source. A member whose threads are saturated by
work the measure does not see has a low sum, and is sent more.

## What exists

- Each thread of a Lavoratore application can read its own event loop utilization, with
  `performance.eventLoopUtilization()`: the share of the time its event loop was not idle, between 0 and 1. It
  sees all the work of the thread, awaited or not, of the objects or not. Watt reports the same figure as the
  `nodejs_eventloop_utilization` metric, by application and worker.
- The rebalancer already asks every member for the load of its objects by class at each round, with `loads()`,
  within a timeout, and leaves out the members which do not answer.
- The objects of a member are spread over its threads by their ID, so a move chooses the member and not the
  thread: an object sent to a member can land on its busiest thread.

## Proposal

The event loop utilization tells which members are busy. It does not size the moves: what a source gives, what it
may give at most, and the objects it picks stay in CPU time of the events, as today.

**Each thread samples its event loop utilization on a timer**, every 5 seconds, into an average over a minute. It
is not sampled when read: between two rounds of the rebalancer a thread could be idle for nine minutes and
saturated for the last one, and a single delta over the ten would say 0.1. It is read in the thread itself, so it
needs no metrics, and is the same on Kubernetes and on ECS.

**The average covers the history observed, and no more.** The average of the load of the objects starts at zero,
which suits an object: one which just started has used nothing. A thread is the opposite, since the time before
its first sample is not idle time, it is unknown. So the average is seeded with the first sample, and later
samples weigh on it as on any average over a minute. A thread saturated since it started reports 1 from its first
report, not 0.22 after 15 seconds and 0.8 after a minute and a half.

**A member publishes it in its record.** The record of a member, which it refreshes at each heartbeat, gets
`utilization`: the one of its busiest thread, or `null` while any of its threads has less than 15 seconds of
samples, i.e. three of them. The busiest thread is what matters: the objects of a member are spread over its
threads by their ID, so an object sent to a member can land on any of them. The record is where every member
which chooses a target already looks: the rebalancer reads the records to plan a round, and a member which drains
itself reads them to pick where its objects go. A figure given only to the rebalancer would not reach the drains.
It is at most a heartbeat old, a few seconds, for an average over a minute.

**A sample which is late makes the utilization unknown.** A thread which blocks stops sampling, and its last
figure, from before it blocked, would keep saying that it is fine. So each thread gives its average with the time
of its last sample, and whoever writes the record, a thread of the member or lavoratore-caposquadra, publishes
`null` when the sample of any current thread is missing or older than three sampling intervals, 15 seconds: the
member is then restricted, as any member whose utilization is not known. The record itself is refreshed as
before, whatever the threads answer: a thread which does not answer must not let the membership expire, which
would hand its objects to the others as those of a dead member.

**Members of two versions work together, in both directions.**

- `loads()` does not change: the load of the objects by class, a flat map. A member which rebalances with the
  version before this one reads it as it always did, and ignores the new field of the records.
- A member of the version before this one publishes no utilization: it is not known, so the member is restricted,
  see below.
- A source asked to give only the objects which are not in memory must know how. The members advertise it as a
  feature of their record, as they do for the index of their objects. The rebalancer does not plan a move by count
  from a source without it to a restricted member: that source would give objects in use.

**It is not added up, and not compared with the load of the objects.** The sum over the threads of a member is not
a number of cores: a member with threads at 0.95 and 0.05 is busy, one with two threads at 0.55 is not, and their
sums say the opposite. And a thread blocked synchronously reports 1 while it uses next to no CPU. So the rule
which keeps a target no busier than its source stays on the loads of the objects, as it is.

**A member is busy when its utilization is above `placement.rebalance.busyUtilization`**, 0.8 by default. The
scaler of ICC has the same default for its own threshold on the event loop utilization, so a deployment under ICC
starts with one figure for both. The two decisions are not the same one: the scaler of ICC also weighs a score of
its own, and can add pods before or after a member is busy here.

**A member which is busy, or whose utilization is not known, is restricted.** Not known means that one of its
threads has no history yet, i.e. it just started, or was added by Watt, or that the member runs a version without
the utilization: any of its other threads can be saturated. A restricted member:

- **is not a target of a move by load.** It receives no object for its load, whatever the sum of the loads of its
  objects says.
- **receives by count only the objects which are not in memory.** The pass by count spreads the objects without
  load, and an object can have none and still be work: one which does most of it after its first `await`, or
  which is between two of its calls. Moving it to a restricted member activates it there. So a move by count to
  one takes only the objects which are not in memory, whose move changes their placement and nothing else, and
  leaves the others for a round in which the member is not restricted.

It can still give.

**Busy members give first.** Within a class, among the members which qualify to give, the busiest are served
first, so that the moves of a round go to them when there are not enough for all. The tolerance is unchanged, for
those which give and for those which receive: a busy member gives when the policy would have it give anyway, and
only sooner than the others. Giving earlier than that would need a rule for the member which receives as well,
which is left out of this version.

**A member which is emptied avoids the restricted members when it can, for its objects in memory.** Its objects
have to go somewhere, so the restriction cannot be a rule for it. An object which is not in memory is no work for
the member which receives it, as in the pass by count above: a member which drains itself sends it to a member
whose utilization is not known as to any other, avoids only the busy ones, and chooses by the objects placed on each, from the owned sets, since the loads count the
objects in memory only. Without this, a new version which is rolled out received the objects of the old one on the
first of its members whose utilization was known, thousands of them, while the others had none: see "As
implemented". For the objects in memory, the restriction is a preference, and it is applied where the target is
chosen, which is in three places:

- **The policy**, when it plans the evacuation of a member: the objects go to the targets which are not
  restricted, as evenly as today, and to all the targets when every one of them is restricted.
- **A member which drains itself**, on request or when it stops, which picks the target of each object with the
  strategy of the placement.
- **A source whose target refused the restore** of an object, see [the restore limit](restore-limit.md), which
  picks another one the same way.

The last two go through the same choice, in this order. The members of the newest deployment which can take the
object are found first, as today: the preference never sends an object to an older deployment. Among them, those
which already refused the object are left out. Among what is left, the strategy chooses among the members which
are not restricted, and among the restricted ones only when there is no other.

A source tries three members for an object, as today, see [the restore limit](restore-limit.md). Each attempt
goes to a member not tried yet: one which is not restricted while there is one, then the restricted ones, from
the lowest utilization, those whose utilization is not known last. So with only restricted members, the second
one is tried when the first refuses: a member at 0.81 with no room left for a restore does not keep the object
from one at 0.85 which has room.

One more attempt is added in a single case: the three went to members which are not restricted, and all three
refused. The object is then offered once to a restricted member, chosen the same way. So a restricted member is
tried only after the others, is always tried when they all refuse, and an object is offered to four members at
most in a pass.

A drain or a rollout moves many objects in use at once, which is when a busy member is most easily pushed over.
The objects end up less even by number for the preference, and the pass by count evens them out later, with the
objects which are not in use.

**Reported.** The result of a round tells three things apart:

- The moves the policy did not plan: by load, because their target was restricted, and by count, because their
  source cannot give only the objects which are not in memory. With every member busy and nothing adding pods, the
  rebalancer moves nothing by load, and this is where it shows.
- The objects a source did not give. The policy knows how many objects a source holds, and only the source knows
  how many are in memory. Asked for four objects which are not in memory, a source which has one moves one, and
  answers that three stayed for being in memory, as it already answers for the objects it keeps under
  `placement.rebalance.activeObjects`, under a count of their own. The round adds them up.
- The utilization of each member.

## Not covered

- **The placement of new objects.** `least-loaded` still counts the objects in memory of each member, from its
  record. The utilization could replace it, but it is an average over a minute read by the others every few
  seconds: a burst of new objects would still land on one member, which is the problem seen with the count. This
  note leaves placement as it is. The burst itself was fixed later, see "As implemented".
- **Which objects make a member busy.** When the work is after the first `await`, the objects which carry it look
  light, and the source may move others. The utilization tells that a member is busy, not why.
- **The other applications of the Watt instance** run in other threads, and are not counted: moving objects does
  not help them.
- **A threshold per thread.** A member with one saturated thread and idle ones is busy as a whole here. Choosing
  the thread of an object is not something a move can do.
- **Shedding early.** A busy member whose load for a class is within the tolerance gives nothing. With two members
  at 0.55 and 0.45 of a class and a tolerance of 0.2, neither qualifies, however busy the first one is.
- **A member which joins** is restricted for its first 15 seconds, until its threads have a history, and so is a
  member to which Watt just added a thread.

## As implemented

- **Where it is.** `UtilizationSampler` and `memberUtilization()` in `packages/lavoratore/lib/durable/utilization.js`;
  the record field is `utilization`, empty when not known; the setting is `placement.rebalance.busyUtilization`.
- **Who gathers it.** Without lavoratore-caposquadra, each thread asks the others every 5 seconds and writes what
  it last gathered with its heartbeats, unless that is older than 15 seconds. With it, lavoratore-caposquadra asks
  the application with the `plt:lavoratore:durable-objects:member-utilization` message, every 5 seconds on a timer
  of its own, and publishes what it last gathered the same way: with a long `placement.ttl` its heartbeats are
  further apart than what was gathered stays fresh. A thread has 2 seconds to answer the others, and the
  application 5 to answer lavoratore-caposquadra. A heartbeat never waits for any of it: `placement.ttl` can be a
  few seconds, and a thread which blocks would let the record of a live member expire.
- **The feature** which tells that a source can give only the objects which are not in memory is `inactive-moves`,
  and such a move carries `inactive`. The features of a record are those the application gives with what it
  advertises, not those of whoever writes the record: lavoratore-caposquadra can run a newer version of Lavoratore
  than the application. An application which gives none has `owned-index` only.
- **An object which wakes up is not moved.** A source asked for the objects which are not in memory checks each
  one again as its move begins, and counts as in memory those which were activated meanwhile.
- **The command** reads `placement.rebalance.busyUtilization` from the configuration of the application, so its
  drains avoid the members a drain of the application avoids.
- **The planned evacuation applies the preference with the `load` policy only.** The `even` policy plans as before.
  A member which drains itself applies it whatever the policy, since it reads the records.
- **The result of a round** has `unplanned: { load, count }`, `inMemory` and `utilization`, with the `load` policy.
  A round in which nothing was planned because of the restricted members has `unplanned` and `utilization` too.
- **The load of an object moves with it.** A member which joins is restricted until its threads have a history, so
  it receives its first objects later than before, when their loads are higher. That showed a weakness which was
  there already: the average of the load of an object started from nothing on its new member, which then looked
  idle and was sent more, round after round. The source now gives the load of the object with its move, and its
  average starts from it.
- **The objects which are not in memory, and the burst of new objects.** A member which drains itself tells
  `ValkeyRegistry.pickMember()` that an object is not in memory with `inactive`: only the busy members are avoided,
  and the candidates are compared by `SCARD` of their owned sets. The planned evacuation of the `load` policy is unchanged.
  Every placement, i.e. a new object bound by the coordinator or a move rebound, adds one to the `load` of the
  record of its member (`countPlacementScript`, `rebindDestinationScript`), which the next heartbeat overwrites:
  measured with twelve senders and the loads 0, 100 and 100, 1200 new objects went 1200, 0 and 0 before, and about
  467, 366 and 367 with it.
- **Not tested with real members:** a thread which blocks, a thread added by Watt, and an object which wakes up
  between its choice and its move. The first two are covered by the tests of the aggregation, which take the
  reports of the threads as input.
