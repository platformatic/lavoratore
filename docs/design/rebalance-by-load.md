# Rebalancing by load

Status: implemented on the branch `feat/rebalance-by-load`, as the `load` policy of the rebalancer
(`placement.rebalance.policy`). The default policy stays `even`. Tracked as
[PRD-2290](https://linear.app/platformatic/issue/PRD-2290). The user documentation is in
[Durable Objects](../durable-objects.md#rebalancing-by-load).

## Problem

The `even` policy counts the objects bound to each member, per namespace. That is not the load of the member:

- An object counts as one whatever it does: idle or serving a hundred calls a second.
- An autoscaler adds pods because CPU or event loop utilization is high. The new pods then receive their share of
  the objects by count, which may not include the ones causing the load, so the busy pods can stay busy.
- The source moves the objects which are not in memory first, so the objects which load a member are the last to
  leave it.

## Decisions

**The load is the CPU time of the events of an object.** Lavoratore already measures it for each event, for the
`lavoratore_do_event_cpu_seconds` histogram, so the cost is an addition per event. It identifies the busy objects
directly, which a pod-level signal such as event loop utilization cannot, and it weighs a call by what it costs,
which a call rate does not. Its limit is the one of the histogram: only the first synchronous turn of an event is
measured, so the load is a lower bound. That is enough to rank the objects of one application against each other.

**It is an average over a minute, sampled when read.** Each instance accumulates the CPU time of its events, and
`Instance.sampleLoad()` folds it into an exponential moving average whose weight grows with the time the sample
covers, so the readers, i.e. the rebalancer and the metrics, need not be regular. A new instance starts from zero,
including one which just moved.

**Who decides is unchanged.** The rebalancer runs where it did: in lavoratore-caposquadra or in the worker with the
lowest index, one member at a time under the claim in Valkey, every `placement.rebalance.interval`. ICC is not
involved, and neither is the member record: the member which rebalances asks the others for their load each round,
through a new `loads()` method of the member gateway, which sums the load of the objects in memory of each thread by
namespace key. Nothing is written to Valkey for it, and the heartbeat is untouched.

**The policy adds a pass between the two of `even`.** Evacuation first, since it is about correctness; then the
load, per namespace, the most loaded member giving to the least loaded what brings the nearer of the two to the
mean; then the count, with the moves left, which spreads the objects nobody uses. The last pass does not undo the
one before: its source gives the objects which are not in memory first, and they have no load.

**A member busy with other objects is not given more.** The pass ranks the members by the load of the namespace it
is planning, and a member with none of it can be the busiest one with the objects of the other namespaces. So a
move also looks at the load of the two members over all the namespaces, and gives no more than what leaves the
target level with the source. A move planned is not a move made, since a source can keep its objects: so a target
is judged by the most its load can be, with what it is planned to receive and nothing it is planned to give taken
off, and a source by the least. A member asked to give away objects which hold WebSockets is thus not sent the
load of another namespace in the same round.

**The passes by load and by count are settled as the moves are made.** Both are planned from the same objects: when
a member joins one whose objects are all busy, each wants half of them on the new member, and making both would
move them all. The policy cannot know how many objects a move by load will move: the source picks the ones which
carry the load, and none when they are in use. So the moves by load are not taken from the moves of the round, the
rebalancer makes the moves in order, takes the objects a move by load really moved off the moves by count of the
same members which follow, and stops once `maxMovesPerRound` objects moved. A source which keeps a busy object, for
example one holding a WebSocket, then leaves the moves of the round to the objects nobody uses, instead of taking
them every round.

**What is worth a move is judged on what the source may give.** A move is planned when `maxLoad` is at least half
of `minLoad`, not when the share asked is: with many idle members the share is small, and one object within
`maxLoad` still lowers the load of the busiest member.

**What a move may give is a ceiling.** The policy reserves on the target the most the source may give, `maxLoad`,
not the load it asks for, and the source never passes it. The guarantee is per move, on the loads as they were
sampled for the round: a move leaves its target no busier than its own source, whatever the size of the objects
and whether the moves planned before it were made or not. It says nothing of the other sources: a later move from
a busier source can leave the target busier than an earlier source is left. For the same reason a member which
receives the objects of an evacuation in a round is not a target of the pass by load in that round: those objects
bring a load which its figures do not hold yet.

**By count, only the objects without load move.** The pass by count of this policy marks its moves with a load of
zero, and the source then gives the objects which are not in memory or which nobody calls. Otherwise it could give
objects in use, between two of their calls, to a member the pass by load had left alone for being busy with the
objects of another namespace. The objects in use move for their load only. A member whose objects are all in memory
and in use is therefore evened out by load, not by count.

**Reading the loads cannot hold the round.** The rebalancer takes its claim, then asks the members for their load.
It waits for each a third of the interval, 5 seconds at most, renews the claim meanwhile, and treats a member which
did not answer as one whose load is unknown. The request of such a member is kept, and until it settles the next
rounds take its load as unknown at once, without waiting: a member which never answers holds one request. The evacuations need no load, and are made whatever the others answer: they wait for that timeout in the first round which meets a member which does not answer, and not in the ones after it.

**The interface of the policies changes little.** A move of the pass by load carries the load the source should give,
the most it may give and the most objects it can move for it:
`{ from, to, keyId, count, load, maxLoad, evacuation: false }`. The source picks the
objects, in `selectByLoad()`.

**The source does not move an object which would only shift the problem.** It gives the most loaded objects which
fit in the load asked, and stops once a tenth of it or less is left to give. The objects nobody calls have no load
to speak of and are not candidates: they move by count. Objects do not come in that size, so when load is still left to give it also gives one
heavier object, the lightest one, and never past `maxLoad`, what leaves the target as busy as the source. Once half
of what was asked is given, the heavier object goes only if it gets closer to it than stopping there. A member with
three objects of 0.3 cores is asked for 0.225 with three idle members beside it, and for 0.129 with six, and may
give 0.45: it gives one object in both cases. A member whose load comes from one object
keeps it: moving it would make its new member the loaded one.

**`activeObjects` applies.** With `idle`, the default, an object caught during an event or holding a WebSocket
stays. An object which serves calls is idle between two of them, so it can move, and the policy still shifts load.
An object which holds a WebSocket never moves for the load under `idle`, and with `keep` nothing in memory moves, so
the policy has no effect: use `move` to rebalance such objects.

**Stability.** The tolerance and the limit of moves per round apply. Members whose loads differ by less than
`placement.rebalance.minLoad` (0.05 cores) are left alone. Each member exchanges load once per class in a round, so a member hosting
several classes can take part in several moves of the same round, and a move moves at most four objects, since the load the source gives is an estimate until the objects moved. The cooldown
keeps an object which just moved from being moved back while its load builds up again on its new member.

**Versions.** A member which does not answer `loads()` has an unknown load and takes no part in the pass by load. A
source which predates the load ignores it and moves `count` objects as it always did, the ones not in memory first.

## Not done

- **Placement.** `least-loaded` still places a new object by the objects in memory of each member, from the load of
  the member record. A burst of new objects still lands on one member, and is spread afterwards. Using the same
  measure there means publishing it in the member record, which the coordinator reads. It is one of the questions of
  PRD-2299.
- **The size of the databases.** Every limit on the moves is a count, and a move costs the restore of a database on
  its new member, whatever its size. A limit on the bytes being restored at once on a member, for the moves of every
  kind, is PRD-2298, and comes first.
- **How busy a member is.** The CPU time does not see the work after the first `await` of an event, nor the work
  which is not done by Durable Objects: an object which spends its time in awaited work looks lighter than it is,
  and a member can look idle while its workers are saturated. The policy judges a target by the sum of the loads of
  its objects, which has the same blind spots. Keeping the CPU of each object to choose the objects, and using a
  sustained high event loop utilization of the workers to tell the busy members, is PRD-2299.
- **Load made of many small objects.** A member reports the sum of the loads of its objects, and an object at or
  below 0.001 cores is not a candidate of a move by load. A member whose load comes from very many such objects,
  say a thousand of 0.0009 cores, is asked for load every round and has nothing to give, while by count it is even.
  With four objects per move there would be next to nothing to gain from moving them one round at a time: what it
  needs is a move sized in objects for a load, which is not designed.
- **A member whose objects are all in use.** With `idle`, the objects which hold WebSockets stay, and the pass by
  count of this policy moves only the objects without load: such a member is evened out by neither, until
  `activeObjects` is `move`.
- **Load during an evacuation.** The members which receive the objects of an evacuation are given no load in that
  round. When an evacuation spreads its objects over every member, as during a rollout, no load moves until it is
  over.
- **Tuning.** The window of a minute, the four objects per move, the load below which an object counts as having
  none (0.001 cores) and the part of the load asked which can be left ungiven (a tenth) are constants.
