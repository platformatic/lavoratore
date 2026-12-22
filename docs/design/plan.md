# Plan

Written 2026-11-18, from the open issues of the Linear project "Lavoratore: workerd/celld in Watt" assigned to
Marco Piraccini: nine issues, all in Backlog. Each was checked against Lavoratore 0.9.0, watt-extra
1.22.0-alpha.2 and ICC (platformatic/icc-3#1167 and #1169). The issues assigned to others, or to nobody, are
listed at the end, since some of them depend on these.

Sizes are relative: S is days, M is a week or two, L is several weeks and needs a design first.

## Summary

| Order | Issue | Priority | Title | State today | Left | Size |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | PRD-2212 | Medium | Replicate only the changes after a WAL checkpoint | Done | Close | - |
| 1 | PRD-2213 | Medium | Move idle Durable Objects between pods to balance load | Done, 0.6.0 | Close; the rest is PRD-2292 | - |
| 1 | PRD-2214 | Medium | Hand objects off to other pods on graceful shutdown | Done, 0.6.0 | Close with a note | - |
| 2 | PRD-2211 | High | Replicate Durable Objects to S3-compatible object storage | Mostly done | The startup check of conditional writes | S |
| 3 | PRD-2291 | Low | Automate the end-to-end tests of Durable Objects deployments | Not started | Everything | M |
| 4 | PRD-2289 | None | Drain the pods chosen by ICC before a scale-down | Not started | Everything | M |
| 5 | PRD-2290 | High | Rebalance Durable Objects by load, not only by count | Not started | Design, then everything | L |
| 6 | PRD-2210 | High | Recover writes from follower pods before a new owner restores an object | Not started | Design, then everything | L |
| 7 | PRD-2209 | High | Confirm Durable Object writes once peer pods have saved them | Not started | Blocked by PRD-2210 | L |

The order is not the one of the priorities: see [Why this order](#why-this-order).

## 1. Close what is done

No code. Each needs a closing comment in Linear saying what shipped and what differs from the issue.

### PRD-2212, replicate only the changes after a WAL checkpoint

The WAL is checkpointed once it is larger than 4 MiB, after a replication covering all of it, and the next
uploads continue from the new WAL, so they only hold the changes (`docs/durable-objects.md`, replication;
`prepareCheckpoint` in `lavoratore-replication`). Checked in the documentation and in the call path, not measured.

- [ ] Optional before closing: measure one upload after a checkpoint on a large database, which is the acceptance
      of the issue.
- [ ] Close.

### PRD-2213, move idle Durable Objects between pods to balance load

The rebalancer, 0.6.0. After a scale-out the existing objects spread over the new pods: on the cluster of
lavoratore-demo two pods added to three received 12 objects in two minutes. It can be turned off
(`placement.rebalance.enabled`).

One acceptance differs: the issue says the rebalancer never moves an active object, and it does, last, when a pod
has nothing else to give. That is PRD-2292, not assigned.

- [ ] Close, with a link to PRD-2292 and to PRD-2290.

### PRD-2214, hand objects off to other pods on graceful shutdown

The shutdown drain, 0.6.0 (`placement.drainOnStop`). Checked on the cluster: a deleted pod's object was served by
another pod 5 seconds later, and a scale-down from 5 to 3 pods moved the 60 objects of the removed pods with
their values, with one call of 60 failing while its pod stopped.

Two acceptances are not implemented as written: the pacing of concurrent stops, and a health check which reports
not ready until the handoffs settled. Under ICC an upgrade is a new version promoted beside the old one, which is
drained while it runs, so neither has much left to protect. Without ICC the pacing is the one of the Kubernetes
rollout.

- [ ] Close, with that note. The scale-down part continues in PRD-2289.
- [ ] Decide whether a readiness gate without ICC is worth an issue. Default: no.

## 2. PRD-2211, finish the S3 replica

Done: `storage.replica` accepts an `s3://bucket/prefix` URL, uploads use conditional writes (`If-None-Match`,
`If-Match`), a former owner is rejected, the catalog is stored in the bucket.

Left: the issue asks that at startup the store is checked to really enforce conditional writes, and that the
application refuses to start if it does not, since several S3-compatible stores accept the headers and ignore
them. No such check was found in `lavoratore-replication` or in `sqlite-js-stream-s3`.

- [ ] Confirm that the check does not exist, in `sqlite-js-stream-s3` too.
- [ ] Add it: at the start of the replication application, write a probe object with `If-None-Match: *` twice and
      require the second write to fail; refuse to start otherwise, with an error naming the store.
- [ ] Test against a store which enforces them and against a mock which ignores them.
- [ ] Document the stores known to work, and close.

## 3. PRD-2291, end-to-end tests against a cluster

Lavoratore, watt-extra and ICC each test their side with the others mocked. Together they were only run by hand
on the cluster of lavoratore-demo. This comes before the next three because they all change how objects move, and
because a lost promotion was already found once by a manual run.

- [ ] Choose where the tests live and how the cluster is created. Proposal: lavoratore-demo with desk and the
      `development` profile, run on demand and nightly, not on every pull request.
- [ ] Turn the manual checks into scripts. The scenarios which exist as commands: a new version with its
      promotion and the drain of the previous one, the state kept, the scale-up and the scale-down
      (`DEMO.md` step 8 and the tests of the README of lavoratore-demo).
- [ ] Add the scenarios never run: a rollback, pods added after an approval, a promotion message lost, a pod
      replaced while its version is retired, a drain blocked or partial, a version past its max-alive time.
- [ ] Assert on what ICC reports (`GET /applications/:id/durable-objects` and `.../objects`) and on the objects
      themselves, not on logs.

## 4. PRD-2289, scale-down ordered by ICC

Today Kubernetes picks the pods and their shutdown drain has 10 seconds. ICC should empty the pods first.

- [ ] watt-extra: forward the resume command (`plt:lavoratore:resume`), to cancel a drain. Additive, as the other
      commands.
- [ ] ICC scaler: before lowering the replica count of a version running Lavoratore, choose the pods to remove,
      those holding the fewest objects and open WebSockets, from the list of the objects of each pod.
- [ ] ICC control-plane: drain the chosen pods with the command used to retire a version, poll until `drained`,
      resume and choose again, or wait, on `blocked` or `partial`.
- [ ] machinist: mark the chosen pods for deletion, with the pod deletion cost annotation on Kubernetes and
      scale-in protection on ECS, then lower the count.
- [ ] Handle the load which rises again during the drain: resume instead of scaling up beside draining pods.
- [ ] Show the pods being drained for a scale-down in the Durable Objects page of ICC.
- [ ] End-to-end test, with PRD-2291: a scale-down with no failed call and no object restored on demand.

Depends on PRD-2291 for its test. Open questions are in `move-and-rebalance.md`, Open work.

## 5. PRD-2290, rebalance by load

The rebalancer counts the objects bound to each pod. The requirements are in `move-and-rebalance.md`,
Rebalancing by load. It needs a design before any code, since it changes the policy interface.

- [ ] Design: choose the measure of the load of a pod (event CPU time, call rate, memory or event loop
      utilization, and the window), and of an object, with its cost.
- [ ] Design: the new policy interface, which says which objects or how much load to move, and what
      `moveObjects` receives.
- [ ] Publish the load of the pod in its member record, from lavoratore-caposquadra.
- [ ] Account the load of the active objects in the host, bounded.
- [ ] Implement the policy beside `even`, keeping the evacuation of the draining pods and of the older versions
      as its first pass, and the cooldown, the tolerance and the limit of moves per round.
- [ ] Use the same measure in `least-loaded`, so that placement and rebalancing aim at the same target: today a
      burst of new objects lands on one pod.
- [ ] Decide with PRD-2292 whether the active objects are moved at all outside the evacuation.
- [ ] Measure before and after with the benchmark of PRD-2231, on a workload with a few busy objects.

Depends on PRD-2291. Better after PRD-2231 exists, to measure it.

## 6 and 7. PRD-2210 and PRD-2209, confirm writes once peer pods saved them

Today a replicated object confirms a write after its upload to the replica, one round trip per turn which
writes. PRD-2209 confirms it once one or two follower pods saved it and uploads in the background; PRD-2210 is
what makes that safe, the recovery of the writes which only exist on followers when the owner dies, and it blocks
PRD-2209. Both are a new durability mode, opt-in, and the largest piece of work of this plan.

- [ ] Measure first, with PRD-2231: what the round trip to Postgres and to S3 costs per write on a realistic
      workload. If it is small, stop here and close both as not worth their risk.
- [ ] Design, as one document for the two issues: the session record of an owner, how followers are chosen and
      what they retain, the takeover gate (fence the session, seal the followers, upload what they hold, mark
      the session sealed) and how it composes with the leases, the fencing counters and the moves which exist.
- [ ] PRD-2210: build the takeover gate and its tests: kill the owner right after a confirmed write which did not
      reach the replica, a stale owner which cannot confirm after it was fenced, a recovery which cannot reach a
      follower and keeps retrying without starting the object.
- [ ] PRD-2209: stream the changes of each turn to the followers and open the output gate when one saved them;
      fall back to the replica with a single pod; keep the default as it is.
- [ ] Document what the mode gives up: a confirmed write which did not reach the replica is lost if the owner
      and all its followers are lost together.

## Why this order

The priorities in Linear put PRD-2209, PRD-2210, PRD-2211 and PRD-2290 first, and PRD-2289 and PRD-2291 last.
This plan orders by dependency and by risk instead:

- The three issues to close and the end of PRD-2211 are a few days, and take four of the nine off the list.
- PRD-2291 is marked low, and is the safety net for everything after it. A manual run already found a lost
  promotion once.
- PRD-2289 has no priority, and is the gap an operator meets first: every scale-down of an autoscaled
  application goes through it.
- PRD-2290 and the peer write quorum are high, large, and both want numbers before they start, which is the
  benchmark, PRD-2231, assigned to nobody.

If the priorities are meant as they are, PRD-2290 can start its design in parallel with steps 3 and 4.

## Issues of the project not assigned to me

| Issue | Priority | Assignee | Title | Relation to this plan |
| --- | --- | --- | --- | --- |
| PRD-2231 | None | - | Benchmark celld against Lavoratore on Watt and ICC | Needed to decide PRD-2209 and PRD-2210, and to measure PRD-2290 |
| PRD-2292 | None | - | Let the rebalancer leave active Durable Objects in place | What is left of PRD-2213; decide with PRD-2290 |
| PRD-2218 | Medium | - | Limit memory per Durable Object and shed idle objects under memory pressure | Partly done: the queue limits per object exist, the cap of the objects in memory and the eviction under memory pressure do not |
| PRD-2219 | Low | - | Add operator commands to diagnose a cluster and list Durable Objects | Partly done: the status command, the list of the objects of a pod and the page of ICC exist; the diagnosis and a scale-out signal do not |
| PRD-2221 | Medium | - | Implement the D1 binding | Independent |
| PRD-2224 | Low | - | Implement the Workflows binding | Independent |
| PRD-2229 | None | Matteo Collina | Make the Lavoratore repository and npm packages public | Independent |
| PRD-2228 | None | Matteo Collina | Write the Lavoratore blog post and announcement | Uses the results of PRD-2231 |
