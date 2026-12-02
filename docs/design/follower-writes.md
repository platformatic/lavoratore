# Confirming writes on follower pods

Design note for PRD-2209 and PRD-2210. Status: implemented in part, see [what is implemented](#what-is-implemented).
It describes the mechanism the two issues name, the one of celld.

## Problem

A replicated object confirms a write only after its changes are uploaded to the replica, Postgres or S3: the output
gate holds the result until then. Every turn which writes pays a round trip to the replica.

- celld measured about 90 ms per write waiting for a bucket, and about 25 ms confirming on other nodes first.
- On one machine, with a Postgres replica next to it, a Lavoratore pod answers 342 writes a second with 16 in flight,
  and 1,880 without the replica (lavoratore-benchmark, `docs/latency.md`, 2026-12-01). OpenOrange, which confirms on
  the disk of its engine and uploads to the bucket afterwards, answers 532.

The two issues ask for the same thing in two parts: confirm a write once it is saved somewhere else than the owner
(PRD-2209), and make the next owner collect what was confirmed that way before it restores the object (PRD-2210).
The second is what makes the first safe, so they are one design.

## What the code does today

- **The output gate waits for the upload.** `instance.js` counts the commits and the commits replicated; a result is
  released when they match, and while the lease is valid. The upload is one call, `replicate`, to the replication
  application, one thread per Watt instance.
- **A sync has two steps already.** `Replica.sync()` of sqlite-js-stream first writes the changes of the WAL to a
  local file, one LTX file per sync, and then uploads the local files the replica does not have, in order, through
  a `ReplicaClient`. Commits made while an upload runs go in the next file.
- **The replica fences former owners.** The lease token of the owner is the generation of the replica. A new owner
  registers its token before it restores, and the uploads of a former owner fail from then on.
- **The leases are in Valkey, changed by scripts.** A lease is the hash `do:lease:<object key>`, with `owner` and
  `token`, which expires. Acquiring it gives a new token. Other writes of an owner, the alarms, are scripts which
  check `owner` and `token` first: a former owner cannot write them.
- **An eviction uploads before it releases.** The last changes of an object are uploaded before its lease is
  released, also when it moves or its member drains.

## Proposal in short

1. The owner of an object picks another member as its **follower**, and records which one, and which store on its
   disk, in the replica.
2. A sync writes its LTX file as today. The file is sent to the follower, which saves it on its disk, and its upload
   to the replica starts at the same time.
3. The output gate opens when the follower saved the file, or when it is uploaded, whichever comes first.
4. The upload goes on in order. The follower drops a file once it is uploaded.
5. A new owner, after it registers its generation on the replica, reads who the follower was, **seals** the object
   on it, gets the files it holds, uploads those the replica does not have, and only then restores the object, as
   today.

An object is still always restored from the replica. The follower holds the tail which is confirmed and not uploaded
yet.

## What is implemented

The first version, with a Postgres replica and one follower: steps 2 to 5 of
[the order of the work](#order-of-the-work), but for the check before a rollback, which is a list to read and not a
gate. The mode is experimental. It is documented in `docs/durable-objects.md`, "Confirming writes on a follower".

In `@platformatic/lavoratore-replication`:

- The store of a follower and the copy of the switch: `lib/follower-store.js`.
- The record of the followers on Postgres, in the target: read, published and cleared by writes which name what they
  expect, created with a generation, ended by the two deletions of a namespace, listed and given up for an operator.
- The owner side, `lib/following.js`: the assignment and its publication, the files sent to the follower while they
  are uploaded, the confirmation by whichever comes first, the uploads tried again, the trims, the follower dropped
  when it fails or asks for it, and the release.
- The step of `activate` which recovers from a follower.
- The calls a follower serves, the ones an owner answers, and the cleanup of the entries, in the capability.

In `@platformatic/lavoratore`:

- `storage.confirmation` and `storage.followers`, and the `followers` feature of a member.
- The call between members, `follower`, and its routing to the replication application on both sides.
- The choice of the follower of a member, and what the activation of an object passes to the replication
  application.
- The second part of the drain: no new assignment and no more files, the cleanup, the live owners asked to release,
  the objects of dead owners activated elsewhere, and `followed` in the result.
- The switch and the command, `durable-objects:followers`: `on`, `off`, `status`, `pending` and `abandon`.

Different from this note:

- **The switch** is a document of its own next to the catalog, not a field of the catalog of the namespaces. Turning
  it off waits the time a copy is good for, and does not ask the members.
- **A draining follower saves no more files**, where the note only stops the new assignments: an owner which gets a
  refusal goes back to the replica and releases its assignment, with no message to wait for.
- **The cleanup runs in a drain only.** Nothing runs it otherwise, so a follower which never drains keeps the entries
  it was not told to forget. They hold no file once their owner uploaded, and cost a small directory each.
- **The check before a rollback** is `pending`, which lists the records which name followers. Nothing holds the
  version back.
- **Giving up a follower** clears the records of a store, or of one object, whatever their generation.

Not yet:

- **The record on S3**: it waits for the replica client to keep the fields of `generation.json` it does not know.
  The S3 target says it does not support followers, and the command refuses to turn the switch on with it.
- **The cleanup outside a drain**, on a timer.
- **The metrics**, and the files a follower holds in the count of the uploads a drain waits for.
- **Two followers**.

## The first version

One follower, no automatic way to give up on a follower, and the replica confirms whenever there is no follower.
That is enough for the acceptance of the two issues and to measure the gain. Two followers, and what changing them
takes, come after: the rules below are written so that they fit.

## Three choices which keep it simple

### Every recorded follower must save, one is enough to recover

The issue says "opens the output gate when one of them has saved them". With two followers that means a confirmed
write can be on either, so a takeover must hear from both, and one follower which is gone blocks the object.

Here a write is confirmed when all the followers recorded for the object saved it. Then any one of them has every
confirmed write:

- A takeover needs one follower, whichever answers.
- Sealing that one follower is enough to stop the previous owner: it can no longer get all its followers to save.
- The cost, with two, is that a write waits for the slower of two pods in the same network, not the faster.

With one follower, the first version, the two rules are the same.

### The record of the followers is part of the generation of the replica

The next owner must know who the followers were, from somewhere which survives the owner and which a former owner
cannot write. The replica has that already, in the record of its generation, so the followers go there, and not in a
record of their own:

- **Postgres**: a row of a table of Lavoratore, one per replica, changed in a transaction which first locks the row
  of the generation and checks it. The generations are in a table of the replica client of sqlite-js-stream, so the
  followers are not columns of it; the lock makes the two change as one.
- **S3**: fields of `generation.json`, the object which holds the generation and its fences, changed by the
  conditional writes which change it today. A separate object could not be fenced: S3 checks the object it writes,
  so a takeover could register its generation between the check of one object and the write of the other.
- **Every writer keeps the fields it does not change.** Registering a generation keeps the followers of the previous
  one: they stay until the recovery clears them. On S3 the object is also written by the replica client of
  sqlite-js-stream, which today writes the generation and the fences only: it has to keep the other fields. That is
  a small change there.
- The record is `{ id, generation, revision, assignment, followers: [{ member, store }] }`: an ID given to the record
  of the generation when it is created and never changed, the generation which used the followers, a number which
  grows with every change of the record, the ID of the assignment, and for each follower its member ID and the ID
  of its store, see below.
- **A write of the record names what it expects to replace: the ID, the generation, the revision and the
  assignment.** Each write raises the revision. On Postgres they are in the `WHERE` of the statement, on S3 they are
  compared in the read which gives the `If-Match` of the write. A write which is sent again, because its answer was lost, names
  the revision it named the first time, so it can only do what the first one would have done:
  - The generation alone is not enough: an owner keeps its token across a hibernation, so the clear of an
    assignment, sent again late, would clear the next one, and a takeover would not ask its follower.
  - The assignment alone is not enough either: "no assignment" is true before one is published and after it was
    cleared, so a publication sent again late would put back an assignment the follower already forgot, and the
    next activation would wait for an entry which is gone.
  - The revision is not enough across a deletion: a migration which deletes a class removes the record, and a class
    created again with the same name gives an object with the same key a new record, which starts from the same
    generation and the same revision. A publication of the old object, sent again late, would name the followers of
    deleted data on the new object. The new record has another ID, random, which the old write does not name. An
    entry records the ID too, and a takeover takes the files of an entry only under the ID of the record it read.
  - A write which finds another ID is dropped. One which finds another revision reads the record: if it holds what the write wanted, the first attempt
    succeeded; otherwise the write is dropped.
- **A deletion of the namespace is the exception**: it clears the followers, see [below](#deleting-a-namespace).
- It is written before the first write of an activation is confirmed by a follower, and cleared when the object is
  released. So an object which only reads never writes it, and the first write of an activation costs what a write
  costs today.
- Valkey keeps what it keeps today: the leases and the placement. Losing it loses no confirmed write, and nothing
  in this design decides anything about the data from what Valkey says.

### The followers are those of the member, not of each object

A member uses the same follower for all its objects, chosen among the other members which are alive, not draining
and able to follow, by a hash of its own ID: few connections, and files of many objects in one message later. Each
object still has its own record, so nothing is shared between objects at takeover.

## How it works

### The store of a follower

A follower keeps a store under its storage path: a directory with a random ID, written once when the directory is
created, and an entry for each assignment it accepted.

**The ID tells a store from an empty one which took its place.** A pod which restarts with the same member ID and a
new disk has a new store, with a new ID. The record names the store, and an answer from another store is not an
answer: without this, an empty store would say "I hold nothing", which is also what a follower says when everything
was uploaded, and a takeover would start the object without its files.

### Assignments

An **assignment** is one period in which an owner uses a follower for an object. It has a random ID, made by the
owner. Everything the follower keeps, and every call but the seal, belongs to one assignment:

1. The owner asks the follower to accept the assignment. The follower writes its entry, with no files, and answers.
2. Only then the owner **publishes** the assignment: it writes the record in the replica, with the ID of the
   assignment. So a record always names an assignment its follower knows: the follower can account for it, also
   before the first file, and after the last was trimmed.
3. Only when the replica answered that the record is written, the files are appended, and confirm writes. A
   publication whose answer did not come is not known to have failed: the owner confirms nothing through the
   follower until it has cleared that assignment, or published it again, both of which name it.
4. The owner releases the object: it clears the record, then tells the follower to forget the assignment. The
   release is done when the record is cleared: it does not wait for the follower.

So no write is ever confirmed by a follower before the record which names that follower is in the replica.

An object which is hibernated and woken, or evicted and activated again by the same owner, has the same lease token
and a **new assignment**. A call of the old one which arrives late, the forget of step 4 after the new assignment
saved a file, names an assignment the follower forgot already, and touches nothing of the new one.

The calls reach a follower over the sessions the members already have between them, and are served by its
replication application, one at a time for each object. Each answer carries the ID of the store.

- `assign(object, token, assignment)` writes the entry. It is refused when the follower is draining, when the mode
  is off, see [below](#turning-the-mode-on-and-off), or when the token is lower than the highest one seen for the
  object. The follower first asks the replica whether that generation is the registered one, and refuses if it is
  not: a former owner cannot start an assignment.
- `append(object, assignment, txid, file)` saves the file in the entry, syncs it to the disk and answers. It is
  refused for an assignment the follower does not have, or which was sealed.
- `trim(object, assignment, txid)` deletes the files of the entry up to `txid`, once they are uploaded. It never
  deletes the entry, and a late one deletes only what was uploaded.
- `forget(object, assignment)` deletes the entry.
- `seal(object, token)` records the token as the highest seen for the object, closes its entries, and returns them:
  for each, the ID of the assignment and its files. An `append` in flight ends before the seal answers.

### When a follower deletes an entry

An entry stays until one of these, and a drain waits for every entry:

- **The owner said so**: `forget`. The owner repeats it in the background until it is answered, for as long as its
  process lives. A follower which never hears it falls under the next rules.
- **A takeover is done**: the replica has a generation above the one of the entry, and a record which does not name
  the assignment.
- **The owner does not use it, and the replica does not name it.** This is for a `forget` which was lost while the
  object kept its lease, e.g. hibernated: no later generation will ever come to tell. All of these must hold:
  - **The replica does not name the assignment.** A record which names it always keeps the entry, whatever anyone
    answers: a confirmed write may be here and nowhere else.
  - **The owner which made the assignment says it does not use it.** An entry records its owner: the process, as
    the `{ pid, started }` a member already has, and the replication worker in it, by an ID the worker draws when it
    starts. The answer carries the one which answers. That owner answers "in use" for an assignment it has, one
    it asked for and has not published, and one whose publication has no answer and is not canceled yet, also after
    it closed the database of the object. Another process of the same member, or another replication worker of the
    same process, knows nothing of the assignment: its "not in use" is true and worth nothing, since the first one
    may have confirmed a write here, or sent a publication which is still on its way. Its answer is not an answer.
  - **The replica still does not name it after the owner answered.** The record is read again: the owner may have
    published the assignment between the first read and its answer, and closed its database since. From its answer
    on it publishes the assignment no more, so this read tells for good.
- **The namespace was deleted**: see [below](#deleting-a-namespace).

When the owner which made the assignment is gone, does not answer, or does not use an assignment the record names,
the entry stays, and a drain has the object activated elsewhere: only a takeover ends it.

A publication whose answer is lost is canceled by its owner before the follower is told to forget: one write clears
the record if it names the assignment, and raises its revision otherwise, so that the publication is refused if it
comes later. The write waits for a lock for a few seconds at most. Until it is done the assignment stays in use,
and the owner sends it again, in the background, for as long as its replication worker lives.

### Confirming a write

For each LTX file a sync writes, in order, two things start together:

- **The upload** is queued, in every case.
- **The append**: the file is sent to every follower of the record, under the assignment of the record, unless there
  is none, the file is above `maxFileSize`, or the pending bytes of the object are above `maxPending`. It counts as
  saved when all of them answered, from the stores the record names.

The sync resolves when every file up to its own is saved by the followers **or** uploaded. A follower which is slow,
or does not answer at all, delays nothing which the replica is ready to confirm.

**What the followers hold is always contiguous**, from the first file the replica does not have. A file which was not
sent, or which a follower did not save, stops the confirmations by followers until the upload has passed it. Until
then the writes wait for the replica, as today.

### Changing the follower

- A follower which does not answer, which answers from another store, or which is draining, is dropped: the object
  goes back to the replica for its confirmations until its pending files are uploaded.
- Only then a new follower is chosen, with a new assignment, and the record is written again. A follower never
  joins while files are pending: it would not have them, and a takeover which asks it would miss them.

### Taking over

The activation gains one step, after registering the generation and before reading the position of the replica:

1. The generation is registered: the uploads of the previous owner, and its writes of the record, fail from now.
   The followers of the record are kept.
2. **New:** if the record names followers, one of them is asked to `seal`. Its answer counts only from the store the
   record names, and only if it has the assignment of the record. The files of that assignment which are above the
   position of the replica are uploaded, in order, under the new generation. Then the record is cleared, and the
   follower is told to forget the assignment.
3. The object is restored, as today.

- The assignment of the record with no files, from the store of the record, means that everything was uploaded: the
  record is cleared. A store which does not have the assignment is not an answer: an entry is written before its
  record, and deleted after, so it means a damaged store.
- If no follower of the record answers from its store, the activation fails and is tried again by the next call,
  for as long as it takes: see below.
- If the new owner dies during step 2, the record is still there and the next owner does it again: the sealed
  follower still has the files.
- If the first file does not follow the position of the replica, the activation fails with an error which says so,
  and is never skipped silently.

### Releasing an object

An eviction, a move and a drain of the owner wait for the last upload, as today, and for the record to be cleared.
Then every write is in the replica and nothing names the follower, so the release is complete, and the follower is
told to forget the assignment in the background. A follower which is gone for good cannot hold an eviction or the
drain of an owner: once the record is cleared nothing depends on it. If it comes back, its entry goes by the rules
above: the replica does not name it, and either the process which made it says so, or a takeover came.

### Draining a follower

A member which drains today moves the objects it owns. As a follower it also has assignments of other owners, and
for an owner which died it holds the only copy of confirmed writes, or it is the store a takeover will wait for. So
a drain has a second part, which counts **assignments, not files**: an entry with no files, because its last file
was uploaded and trimmed before its owner died, still has a record which names this store, and a takeover which
would wait for it forever once the pod is gone.

1. **No new assignment, first.** From the start of the drain the member refuses `assign`, and says in its member
   record that it is draining. Only after that it looks at what it has.
2. **The assignments of live owners.** The owners which use the member see it draining, and do what they do when a
   follower is dropped: their pending files are uploaded, their record names another follower, and they tell this
   one to forget.
3. **The assignments of owners which are gone.** Nobody will end them: the draining member asks another member to
   activate the object, as a move with `prepare` does. That activation is a takeover: it seals the object here,
   uploads the files, if any, clears the record and has the entry forgotten.
4. **Drained** is reported only when the member owns no object **and** its store has no entry.

A member which is killed before its drain ends, with an entry of a dead owner, leaves an object which waits for an
operator: the time given to a drain bounds this as it bounds the moves today.

### Deleting a namespace

A deletion ends the assignments of a namespace. There are two kinds, and they leave different things in the
replica:

- **A deletion through the catalog** raises the generation of each replica to a tombstone, and keeps it: the key of
  the namespace is never used again, and no activation of its objects succeeds. With the rule that every writer
  keeps the followers of the record, the tombstone would keep an assignment which no takeover can ever clear. So
  the write which raises the generation to the tombstone also clears the followers.
- **A deletion by a migration** removes the record of the generation altogether, the row on Postgres and
  `generation.json` on S3, so that the name of the class can be used again, by objects with the same keys and
  tokens which start again from low numbers. The record of the followers goes with it. But a follower which holds
  an entry sees neither a later generation nor a tombstone, and a new object with the same key could meet the entry
  of the old one.

A follower tells that an entry is older than a deletion from a marker in the replica, with the tag of the deletion,
which must be written **before** the deletion changes anything. Today that is true of three of the four paths:

- On Postgres a migration writes its marker and deletes in one transaction, and a deletion through the catalog
  commits its marker first.
- On S3 a deletion through the catalog writes its marker first.
- **On S3 a migration deletes the files and `generation.json` first, and writes its marker last.** The marker means
  "done" there: a retry which finds it does nothing. A crash in between leaves a follower with an entry and nothing
  which says it is old.

So that path gains a second marker, "started", written before anything is deleted. The marker of today stays the
one which means "done", written last, and a retry which finds "started" without "done" deletes again, as it does
today without any marker. Followers read "started" on that path, and the existing marker on the others.

- An entry records the deletions of its namespace which had started when it was accepted.
- `assign`, which reads the replica already, first deletes the entries of the object whose namespace has a deletion
  they do not know, with their files, and forgets the highest token it saw for the object: the new object starts
  clean. It refuses while a deletion of the namespace has started and is not done.
- The cleanup, and a drain, delete such entries the same way.
- A follower refuses `assign` and `append` for a replica whose generation is the tombstone.

The drain and the check before a rollback count no assignment for a deleted namespace: by then the entries are
gone.

## A follower which does not come back

A takeover which finds a record waits for a follower of it, from the store the record names. Nothing gives up on its
own: not a follower which left the membership, since Valkey can lose a heartbeat, or its data, while the follower
and its disk are fine, and the write would be rolled back while a copy of it exists.

- The activation fails, and is retried by every call, until a follower of the record answers from its store. A
  follower which comes back after other members already tried is asked by the next attempt, and the object starts
  with its data.
- When the store is gone for good, a pod deleted with its disk, an **operator** says so, with a command which
  clears the record of an object, or of every object which names a store: the objects are then restored from the
  replica, without what was confirmed and not uploaded. The command logs what it gave up.

A restart of every pod at once, or the loss of a node which runs an owner and its follower, is this case for every
object with pending files, and needs that command. On Kubernetes with the disk of the pod, a store does not survive
its pod.

## Turning the mode on and off

Whether owners may use followers is one switch for the application, kept in the catalog of the namespaces: the
document the members share in the replica, written with a check of its version. It holds `followers`, on or off,
and a number which grows with every change. The configuration of a member only says that it is able to: a member
never decides on its own that the mode is on.

- **The follower enforces it, on every call which can lead to a confirmation.** `assign` and `append` carry the
  number the owner knows. A follower accepts only when its own copy of the switch is on, with the same number.
- **A copy of the switch is good for a limited time, counted from when its read started.** A follower reads the
  switch again before that time ends, and refuses `assign` and `append` when its copy is past its time, by a clock
  which keeps running while the process is stopped.
  - An answer in time with the same number renews the copy: its time is now counted from the start of that read.
    So while the replica answers, a switch which does not change stays good.
  - An answer in time with a higher number replaces the copy. One with a lower number is thrown away.
  - An answer which arrives after its own time is thrown away: a read which was held in the replica, or in a stopped
    process, never starts a new period.
  - The end of the period never moves back: of two reads, the one which started later counts.

  A member which was paused therefore refuses when it continues, until a read it started afterwards has answered,
  whether or not it left the membership meanwhile.
- **Turning it on** is a command, refused unless every member says it can recover from followers.
- **Turning it off** is a command which writes the switch, then waits until every member in the membership answered
  that it applied it, and in any case until the time a copy is good for has passed since the write.

From the end of that command no follower saves a file, whatever a member believes: a writer which was paused and
continues, or a pod which scales up with the configuration of before, asks a follower which refuses. So from then
on every write is confirmed by the replica.

**A record can still appear after the command ended**, and it is harmless. An owner whose `assign` was accepted
while the mode was on, and whose publication was delayed in the replica, may see it commit later. No write was
confirmed through that follower before the publication, see [assignments](#assignments), and none can be after,
since the follower refuses the files. Such a record has nothing behind it. The owner clears it when its first
`append` is refused; if the owner died, it stays, empty.

## Rolling back to a version without followers

A member which does not know the record would take over an object and restore it from the replica without asking
anyone. Turning the mode off is not enough to make that safe: the record of a dead owner stays on an object nobody
calls, and an older version would later activate that object from a replica which misses its last writes.

Before a version which cannot recover is admitted:

1. The mode is turned off, as above. This comes first, and must have ended: the next steps look for the writes
   which were confirmed by a follower and are not in the replica, and are right only if no new one can be confirmed
   that way behind them.
2. The live owners upload their pending files, clear their records and have their assignments forgotten.
3. Every member empties its store, as a draining follower does: it has the objects of dead owners activated
   elsewhere.
4. A command checks that no record is left: it asks the members, then looks in the replica for the records no
   member holds, those of a dead owner whose follower is gone too. With Postgres it is a query; with S3 it reads the
   generation object of every database, slow, and done once.
5. Only when it finds none, or the operator gave up the ones it found, the older version may join.

What the check establishes is that every confirmed write is in the replica, which is what the older version needs.
It is not that no record will ever be seen again: one published late, as above, has no confirmed write behind it.
If the mode is turned on again later, a takeover which finds such a record asks its follower, as for any record.

The older version itself checks nothing, so step 5 is a rule for whoever deploys it. Whether ICC should refuse to
promote such a version until step 4 passes is an open question.

## Failures

| What happens | Outcome |
|---|---|
| The owner dies after confirming, before the upload | The next owner gets the files from the follower and uploads them: nothing is lost |
| The owner is frozen, loses its lease, wakes up | The sealed follower refuses its files and the replica its uploads: it confirms nothing more, and is reset |
| The owner confirmed a write, froze before answering, and was replaced | The write was on the follower before the seal, so the new owner has it |
| The follower is slow or does not answer | The upload confirms the write, as today |
| The follower dies, the owner is alive | The writes wait for the replica until the pending files are uploaded, then another follower is chosen |
| The follower restarts with an empty disk, the owner is dead | Its store has another ID: it does not count, and the object waits |
| A forget of an earlier assignment arrives after a file of the next one was saved | It names an assignment which is gone: the file stays |
| The clear of the record of an earlier assignment is sent again after the next one was published | It expects an assignment which is not the one of the record: nothing is cleared |
| A forget is lost, the object keeps its lease, the follower drains | The replica does not name the assignment and the process which made it does not use it: the entry goes |
| The owner restarts under the same member ID after a confirmed write, before the upload | The replica names the assignment, so the entry stays whatever the new process answers; a takeover uploads the file |
| A publication is sent again after its assignment was cleared and forgotten | It names a revision which is past: nothing is written |
| A publication is sent again after a migration deleted the class and created it again | It names the ID of a record which is gone: nothing is written on the new one |
| The follower is gone for good when an object is evicted | The eviction ends when the upload is done and the record cleared; the forget is retried in the background |
| The read of the switch of a follower is held while the mode is turned off | Its answer comes after its time: it is thrown away, and the follower refuses |
| On S3 a migration deletion stops after deleting, before its last marker | The "started" marker is there: the follower deletes the entry, and the retry completes the deletion |
| The mode is turned off while the publication of a record is delayed in the replica | The record may appear later, with no confirmed write behind it: the follower saves nothing once the mode is off |
| A migration deletes a class and creates it again while a follower holds a file of it | The follower finds a deletion its entry does not know, and deletes the entry before it accepts anything for the new object |
| The owner dies after its last file was uploaded and trimmed, before it cleared the record; the follower drains | The entry is still there: the follower has the object activated elsewhere, which clears the record, before it reports drained |
| The mode was turned off; a writer which was paused continues | Its `assign` is refused: its writes wait for the replica |
| The namespace is deleted through the catalog with files pending | The record is cleared with the tombstone, and the follower deletes its entries |
| The follower leaves the membership for a while, the owner is dead | The object waits, and starts with its data when the follower answers |
| The follower drains, the owner is dead | The follower has the object activated elsewhere before it reports drained |
| The owner and its follower are lost | The object waits, until an operator gives up what was not uploaded |
| Valkey loses its data | No confirmed write is lost: neither the files nor the record are there |
| The replica does not answer | Writes are confirmed by the follower until `maxPending` is reached or the copy of the switch of the follower ends, whichever comes first: it cannot be read again. Then they wait. An activation which must write the record waits too |
| One pod, or no member able to follow | The writes wait for the replica, as today |

## Durability

A confirmed write is in the replica, or on the disk of every follower recorded for the object. Between a
confirmation and its upload, a write survives the loss of the owner. It does not survive the loss of the owner and
of the store of its follower together; the object then stays stopped until an operator accepts that.

## Configuration

```json
{
  "lavoratore": {
    "durableObjects": {
      "storage": {
        "path": "{PLT_DO_STORAGE_PATH}",
        "replica": "{PLT_DO_REPLICA_URL}",
        "confirmation": "followers",
        "followers": { "maxFileSize": 16777216, "maxPending": 67108864 }
      }
    }
  }
}
```

- `confirmation`: `replica` (default) or `followers`. It needs `storage.replica` and the `coordinator` placement.
- `followers.maxFileSize`: the largest file sent to a follower, 16 MiB by default: it is one message between
  members.
- `followers.maxPending`: the bytes of one object its follower holds, 64 MiB by default.

The names are a first proposal. `followers.count`, for two, comes with the second version.

## What changes, and where

- **`@platformatic/lavoratore-replication`**: the store of a follower, its ID, its entries and its calls; around the
  `ReplicaClient` of a database, a client which sends a level 0 file to the followers while its upload is queued;
  the queue and the caps; the followers in the record of the generation, in the Postgres and S3 targets, with its
  ID and its revision, and their clearing by the deletion of a namespace; the "started" marker of a migration deletion on S3;
  the step of `activate`; the cleanup of the entries; metrics.
- **`@platformatic/lavoratore`**: the calls on the sessions between members, routed to the replication application
  on both sides; the choice of the follower from the membership, and what happens when it changes; the second part
  of the drain; the switch in the catalog and its two commands; the configuration; the commands of the operator.
- **sqlite-js-stream**: its S3 replica client keeps the fields of the generation object it does not know.
- **The output gate and `instance.js`**: nothing.

A file crosses two threads on each side, the worker which holds the session and the replication application, and
the network once. A listener of the replication application, with its own port, would remove two of them: not
needed to start.

## Acceptance of the issues

| Issue | Acceptance | Here |
|---|---|---|
| PRD-2209 | No confirmed write is lost when the owner pod and its volume are lost | The follower has it, and the next owner uploads it |
| PRD-2209 | A single pod falls back to waiting for the replica | No follower, no record: the upload confirms |
| PRD-2209 | Opt-in, the default waits for the replica | `confirmation`, `replica` by default |
| PRD-2209 | The gate opens when one of the followers has saved | The same with one follower. With two, when both have: see the first choice |
| PRD-2210 | Kill the owner right after a confirmed write which did not reach the replica: the new owner serves it | Takeover, step 2 |
| PRD-2210 | A stale owner cannot complete another confirmation after it was fenced | The seal closes its assignment, and it cannot start another: `assign` checks its generation |
| PRD-2210 | A recovery which cannot reach a follower keeps retrying, and does not start the object without its data | Always: only an operator gives up |

## Tests

With the cluster fixtures, three members and uploads which a test can hold back:

- The owner is killed after a confirmed write whose upload is held: another member serves the write.
- The owner is stopped with `SIGSTOP` past its lease, another member takes the object, the owner continues: its
  pending write is not confirmed.
- The answer of the follower is held for good: the write is confirmed by its upload.
- The follower is killed: the writes are confirmed by the replica, then by another follower.
- The owner is killed with its upload held, another member tries to activate the object while the follower is out
  of the membership, then the follower rejoins: the write is served.
- The owner is killed with its upload held, the follower restarts with an empty disk under the same member ID: the
  object does not start, and the record is not cleared.
- The owner is killed with its upload held, then its follower is drained: the write is served by another member,
  and the follower reports drained only after that.
- A follower which forgot an assignment refuses its files, and the `assign` of a former owner.
- An object is hibernated and woken under the same token; the forget of its first assignment is delivered after the
  append of the second: the file is still there, and a takeover serves it.
- The upload completes and the follower trims, the owner is killed before it clears the record, the follower is
  drained: it reports drained only after another member activated the object, and that member does not wait.
- A member starts draining while an owner asks it for an assignment: either the assignment is refused, or the drain
  accounts for it.
- The new owner is killed while it uploads the files of the follower: the next one completes.
- Valkey is emptied while writes are pending: nothing confirmed is lost.
- On S3, a takeover registers its generation while the previous owner writes the record: the write of the record
  fails, and the followers of the record are still there after the registration.
- The mode is turned off with the record of a dead owner pending: the check before a rollback finds it.
- A writer is paused, the mode is turned off and the check passes its object, the writer continues: its `assign` is
  refused, and no record appears.
- A member starts with the configuration of before while the mode is off: it follows nobody and is followed by
  nobody.
- A namespace is deleted through the catalog with files pending on a follower: the record is cleared, the follower
  deletes its entries, and its drain completes.
- A migration deletes a class and creates it again while its follower holds a file: the entry is deleted, the new
  object with the same key is followed, and a takeover of it gets none of the old files.
- An object is hibernated and woken under the same token; the clear of the record of its first assignment is
  delivered to the replica after the second was published, on Postgres and on S3: the record still names the
  second, and a takeover serves its write.
- A forget is lost and the object stays hibernated: the drain of the follower completes, after it asked the owner.
- The follower saves a file and the write is confirmed, the owner restarts under the same member ID before the
  upload, the follower runs its cleanup and drains: the file is still there until a takeover uploaded it, and the
  write is served.
- An assignment is accepted and not published, the owner restarts under the same member ID: the entry is not
  deleted on the answer of the new process.
- A publication is delivered to the replica a second time after its assignment was cleared and forgotten, on
  Postgres and on S3: the record names no assignment, and the next activation does not wait.
- The read of the switch of a follower is held in the replica, the follower leaves the membership, the mode is
  turned off and the command ends, then the read answers "on" and a file arrives: the follower refuses.
- The switch stays on, with the same number, for several times the time a copy is good for: the follower keeps
  saving files. Then the replica stops answering: it saves them until its copy ends, and refuses afterwards.
- A publication is held in the replica, a migration deletes the class and creates it again, an object with the same
  key starts with the same token, then the publication is delivered, on Postgres and on S3: the record of the new
  object names no follower, and a takeover of it gets none of the old files and does not wait.
- The follower is stopped for good, the object is evicted and the owner drained: both complete once the upload is
  done and the record cleared.
- On S3, a migration deletion is interrupted after it deleted `generation.json` and before its last marker, with a
  file on a follower: the follower deletes the entry, and the deletion completes when it is run again.
- The follower accepted an assignment, the publication of the record is held in the replica, both members leave the
  membership, the mode is turned off and the check passes, then the publication commits and both continue, on
  Postgres and on S3: no write is confirmed by the follower, and an activation from the replica alone has every
  confirmed write.
- A follower is stopped longer than its copy of the switch is good for, the mode is turned off, the follower
  continues and receives a file before anything else: it refuses.
- One member: the writes wait for the replica.
- An eviction, a move and a drain leave no file on the follower and no record.

## Alternative considered: the confirmed writes in Valkey

The leases which decide who may write an object are in Valkey, changed by scripts. A simpler design keeps the tail of
the confirmed writes there, and no pod follows another:

- A sync writes its file in Valkey, next to the lease of the object, with a script which first checks that the lease
  is held with the same token; the gate opens when the file is there or uploaded.
- A new owner, after it acquires the lease, uploads the files which are still there, then restores as today.

It needs no record of followers, no seal, no store on the pods and no call between them, it works with one pod, and
no object can wait for a pod which is gone. It was not chosen because:

- A confirmed write is then as durable as Valkey until it is uploaded: with the default settings of Valkey, its crash
  alone can lose confirmed writes, where followers do not depend on it for the data.
- The changes go through the memory of Valkey, so only small writes can be confirmed that way.
- It is not the mechanism of the issues.

## Before building: measure

Confirming on a follower removes the round trip to the replica from the confirmation. It does not remove the work of
a sync: reading the WAL and writing the LTX file, in the one thread of the replication application. The benchmark
does not tell how the 45 ms of a write with a replica divide between that thread and Postgres. If most of it is the
thread, followers gain little and the thread is what to fix. This was not measured before the implementation
started: it is still the first thing to do, on the write scenario of the benchmark, with Postgres and with S3.

The uploads still have to be done: a pod which writes faster than the replica takes them reaches `maxPending` and is
back to waiting. If that happens with Postgres, the next gain is uploading several files in one transaction.

## Open questions

1. **Two followers**: all must save, or one, as the issue says. It matters from the second version.
2. **The disk of the follower**: without a volume it protects from the loss of the owner alone, the common case, and
   every loss of both needs an operator. Is that the right default for Kubernetes, or should the mode ask for
   volumes?
3. **The cost of the record**: one more write to the replica on the first write of an activation, one on its
   release. With objects which are activated, write once and leave, it is paid for every write.
4. **The check before a rollback on S3** reads every generation object. An index of the pending records would avoid
   it, and is one more thing to keep right.
5. **ICC**: should it hold the promotion of a version which cannot recover until the check passes?

## Order of the work

1. Measure, see [above](#before-building-measure).
2. The store of a follower, its ID and its calls, used by nothing.
3. The followers in the record of the generation, on Postgres and S3, the switch in the catalog, and the step of
   `activate`, with nothing sending files yet: no behavior changes.
4. Sending the files and confirming on them, with one follower, behind `confirmation: "followers"`.
5. The second part of the drain, the deletion of a namespace, the commands of the operator and the check before a
   rollback: the mode is not documented as usable before this.
6. The runs of the benchmark on EKS.
7. Two followers.
