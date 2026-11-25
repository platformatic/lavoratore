# Making room on the saturated members

Status: implemented.

## Problem

A member which holds as many objects as it may, see [memory limits](memory-limits.md), evicts idle objects to
activate the ones its clients call. When more objects are in use than fit, it evicts and restores them in turns: every
eviction replicates the object and every activation restores it. Adding members does not end it. The rebalancer
spreads the objects by their number, or by the CPU time of their events, and neither tells the objects a member has
no room for:

- By number, most moves go to the objects nobody uses, which are the many.
- By load, an object which is called now and then has next to none.

Measured on the demo, three pods which hold 120 objects each and 500 counters called in turn: with six pods, ten
minutes later, the first three were still at a saturation of 1.25 and evicted 12 objects a second each, and the new
ones held 39 objects of 120.

## Decisions

**Each thread tells what it gives and the room it has.** Every 5 seconds a thread writes its pressure in Valkey,
`{ give, room }`, in a hash of its member:

- A thread at or above the saturation threshold (`memory.saturation.threshold`, 0.9) gives the objects it left out,
  i.e. evicted to make room or refused in the last minute, and what it holds above 0.8 of its cap, a tenth under the
  threshold. They are counted by namespace.
- A thread under the threshold has room up to the same 0.8 of its cap. Between 0.8 and 0.9 it neither gives nor
  receives, so two members do not pass the same objects back and forth.
- A thread without a cap has room for any number.

The pressure of a member is what its threads give, summed, or the room of the thread with the least times the
threads: an object sent to a member lands on any of them. A thread which did not write for 20 seconds is not counted,
and a member none of whose threads wrote, as one of a version before this, neither gives nor receives.

Nothing is added to the heartbeat or to the record of the member, and lavoratore-caposquadra needs no change: the
threads write for themselves.

**A pass of the rebalancer moves them, for both policies.** After the evacuation and before any balance, each member
which gives sends its objects to the members which host the namespace and have room, the one with the most first, ten
objects at a time so that they fill together. A member which is busy, or whose event loop utilization is not known,
see [busy members](busy-members.md), receives none: these objects are in use. The balance by number then gives
nothing to a member which is giving.

**The source gives the objects it left out first.** They are the ones its clients wait for, and they are not in
memory: only their placement moves. Then the objects in memory nobody uses, the least recently used first, which
leave their room to the others. The objects in use stay, as `placement.rebalance.activeObjects` says, and the other
objects which are not in memory are not candidates: moving them makes no room. The threads which counted an object
as left out forget it once it moved, so the saturation of the member goes down at once.

**The moves have their own limit.** `placement.rebalance.maxReliefMovesPerRound`, 100 by default, on top of
`maxMovesPerRound`: most of these moves are a write in Valkey, and they are what ends the evictions.

**The objects which are not in memory move ten times faster.** A member which joins received 20 objects a round
whatever they were, and its share of 6,666 idle objects took over half an hour. A round now moves
`placement.rebalance.maxInactiveMovesPerRound` objects in all, 200 by default, of which at most `maxMovesPerRound` in
memory: the rebalancer tells each source how many objects in memory it may still move, and the source reports how
many it did. A source of a version before this is asked for no more objects than may be in memory.

**What a round reports.** `relieved` counts the objects moved to make room, and `unavailable` the objects asked to a
source which had none to give, i.e. the others moved within the cooldown or are being moved: a round which planned a
move and made none showed no reason before.

## Measured

The same test, with ICC adding two pods four minutes in:

| | Before | After |
|---|---|---|
| Saturation of the first pods, two rounds after the new pods joined | 1.25 to 1.3 | 0.8 and 0.8, one at 1.17 |
| Evictions for capacity of a relieved pod | 12 a second | none |
| Objects in memory of the new pods | 39 of 120 | 88 to 93 of 120 |
| p50 and p99 of the calls | 13 ms and 0.5 to 2.5 s | 8 ms and 20 to 50 ms |

The third pod stayed at 1.17: five pods hold 480 objects at 0.8 of their cap, and 500 were in use. It needs one more
pod, which is for the scaler to add.

## Not covered

- **The scaler.** The pass moves the objects to the room there is. Adding the room is for ICC, from the saturation
  signal: an ICC which does not read it scales on the event loop only, and removes pods while others are saturated.
- **Members which do not check their memory.** A thread publishes its pressure with its memory check: with
  `memory.maxObjects` unset and `memory.pressure` null it tells nothing, and takes no part.
- **Objects which hold WebSockets.** With `activeObjects: "idle"` they stay, so a member whose objects all hold one
  gives only the objects it left out.
