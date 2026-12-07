import { randomUUID } from 'node:crypto'
import { setTimeout as sleep } from 'node:timers/promises'
import { findStored, kGenerationSuperseded, readUpTo } from './targets.js'

const retryDelay = 200
const maxRetryDelay = 5000
// After a follower failed, or refused, the owner waits this long before it asks one again
const assignmentBackoff = 5000

function noop () {}

// The owner side of the confirmation of the writes on a follower, for one database: see
// docs/design/follower-writes.md.
//
// It stands between the replica of sqlite-js-stream and its client. A sync writes the changes to a local LTX file,
// then uploads it through the client: here the file is sent to the follower while its upload starts, and the sync
// goes on when either has it. The uploads run one at a time, in the order of the files; the one of a file which the
// follower saved is tried again until it is done, since the write was confirmed.
//
// What the follower holds is always contiguous, from the first file the replica does not have: a file which was not
// sent, or which the follower did not save, stops the confirmations by the follower until the upload has passed it.
//
// followers reaches the follower: assign(), append(), trim() and forget(), each with the member to ask.
export class Following {
  #real
  #target
  #prefix
  #generation
  #followers
  #application
  #member
  #switchNumber
  #owner
  #maxFileSize
  #maxPending
  #logger
  #now

  // The assignment which is published, as { id, store, record }, or null
  #assignment
  #starting
  #startingId
  #retryAt
  // The follower failed: its record is cleared once the files it may hold are uploaded
  #dropping
  // No file is sent to the follower until the upload has passed this transaction
  #unsettled
  #cancelLockTimeout
  #onConfirmed
  #onAppended
  #onPending
  #gap
  #uploads
  #appends
  #pendingBytes
  #pendingFiles
  #lastQueued
  #fenced
  #closed

  constructor ({ client, target, prefix, generation, followers, application = null, member, switchNumber, owner, maxFileSize = 16 * 1024 * 1024, maxPending = 64 * 1024 * 1024, cancelLockTimeout = 5000, onConfirmed = noop, onAppended = noop, onPending = noop, logger = null, now = () => Date.now() }) {
    this.#real = client
    this.#target = target
    this.#prefix = prefix
    this.#generation = generation
    this.#followers = followers
    this.#application = application
    this.#member = member
    this.#switchNumber = switchNumber
    this.#owner = owner
    this.#maxFileSize = maxFileSize
    this.#maxPending = maxPending
    this.#cancelLockTimeout = cancelLockTimeout
    this.#onConfirmed = onConfirmed
    this.#onAppended = onAppended
    this.#onPending = onPending
    this.#logger = logger
    this.#now = now

    this.#assignment = null
    this.#starting = null
    this.#startingId = null
    this.#unsettled = new Map()
    this.#retryAt = 0
    this.#dropping = null
    this.#gap = null
    this.#uploads = Promise.resolve()
    this.#appends = Promise.resolve()
    this.#pendingBytes = 0
    this.#pendingFiles = 0
    this.#lastQueued = null
    this.#fenced = null
    this.#closed = false

    // The client the replica uses: the writes of the files go through here, everything else to the real one
    this.client = new Proxy(client, {
      get: (real, property) => {
        if (property === 'writeLtxFile') {
          return (options, body) => this.#write(options, body)
        }

        const value = Reflect.get(real, property, real)
        return typeof value === 'function' ? value.bind(real) : value
      }
    })
  }

  // The files which are confirmed and not uploaded yet
  get pending () {
    return { files: this.#pendingFiles, bytes: this.#pendingBytes }
  }

  // The assignment the record of the replica names, if this owner published one
  get assignment () {
    return this.#assignment?.id ?? null
  }

  // Whether this owner uses an assignment: the one it published, or one it asked its follower for and whose
  // publication is not settled yet. The follower deletes the entry of an assignment its owner does not use.
  uses (assignment) {
    return this.#assignment?.id === assignment || this.#startingId === assignment || this.#unsettled.has(assignment)
  }

  // The assignments whose publication is neither known to be written nor canceled, for the replicator which closes
  // the database: they stay in use until they are settled, which outlives this owner. Each comes with settle(), which
  // tries again and resolves to whether the assignment is settled: canceled, or left to a later generation.
  unsettled () {
    const list = []

    // The one which is being published is not settled either: its publication goes on after the database is closed,
    // and is canceled once it is done, see #start()
    // Until then it is not settled, and settle() says so at once: the publication can wait for long, and whoever
    // settles the assignments of other objects does not wait behind it. `ready` resolves when it is worth asking.
    if (this.#startingId !== null) {
      const id = this.#startingId
      let pending = true
      const ready = this.#starting.then(() => {}, () => {}).then(() => {
        pending = false
      })

      list.push({
        id,
        ready,
        settle: async () => {
          if (pending) {
            return false
          }

          await this.#settle()
          return !this.#unsettled.has(id)
        }
      })
    }

    for (const id of this.#unsettled.keys()) {
      list.push({
        id,
        settle: async () => {
          await this.#settle()
          return !this.#unsettled.has(id)
        }
      })
    }

    return list
  }

  // The follower is draining, or does not want the assignment anymore: it gets no more files, and its record is
  // cleared once what it holds is uploaded
  drop (assignment) {
    if (this.#assignment?.id === assignment) {
      this.#drop()
    }
  }

  // Resolves when every file written so far is uploaded, or when an upload which nobody confirmed failed
  async drain () {
    let uploads

    do {
      uploads = this.#uploads
      await uploads
    } while (uploads !== this.#uploads)

    if (this.#fenced) {
      throw this.#fenced
    }
  }

  // For the owner which releases its object: once its files are uploaded, the record is cleared, and nothing depends
  // on the follower anymore. The follower is told in the background.
  //
  // Resolves to whether nothing is left of this owner in the record: no assignment, and no publication which is
  // neither known to be written nor canceled. Only then can the next activation of the object go without recovering.
  async release () {
    await this.drain()
    await this.#starting
    await this.#dropping
    await this.#clear()
    const settled = await this.#settle()
    return settled && this.#fenced === null && this.#assignment === null && this.#startingId === null && this.#unsettled.size === 0
  }

  close () {
    this.#closed = true
  }

  async #write (options, body) {
    // The snapshots and the compactions read the files of level 0 from the replica: they come after their uploads
    if (options.level !== 0) {
      await this.drain()
      return this.#real.writeLtxFile(options, body)
    }

    if (this.#fenced) {
      throw this.#fenced
    }

    const txid = options.minTXID
    const { file, stream } = await readUpTo(body, this.#maxFileSize)

    // Too large for the follower, e.g. a snapshot of the database after its WAL was reset: it is uploaded as it is
    // read, after the files before it, and the follower gets the files which come after it
    if (stream) {
      if (this.#assignment !== null) {
        this.#gap = txid
      }

      this.#lastQueued = txid
      const uploaded = this.#uploads.then(async () => {
        try {
          return await this.#real.writeLtxFile(options, stream)
        } catch (err) {
          if (err.code === kGenerationSuperseded) {
            this.#fenced = err
          }

          throw err
        }
      })

      this.#uploads = uploaded.then(() => {
        if (this.#gap !== null && txid >= this.#gap) {
          this.#gap = null
        }
      }, () => {})
      this.#start()
      // The file never goes to the follower: the replica confirms it
      uploaded.then(() => this.#onConfirmed('replica'), noop)
      return uploaded
    }

    const entry = { options, file, staged: false }

    this.#pendingBytes += file.byteLength
    this.#pendingFiles++
    this.#lastQueued = txid

    const appended = this.#append(entry, txid)
    const uploaded = this.#uploads.then(() => this.#upload(entry, txid, appended))
    this.#uploads = uploaded.then(() => {}, () => {})

    // The file is held until both are done with it: the upload, and the request to the follower, which waits behind
    // the ones before it. A follower slower than the replica would otherwise hold files which are not counted.
    Promise.allSettled([appended, uploaded]).then(() => {
      this.#pendingBytes -= file.byteLength
      this.#pendingFiles--
    })

    // The first write of an activation is confirmed by the replica, as today: its follower is asked meanwhile
    this.#start()

    // What confirmed the write, the first of the two: onConfirmed is told, for whoever counts how often a follower is
    // the one which answers, see the metric of the replication application
    let by = null

    await new Promise((resolve, reject) => {
      appended.then(saved => {
        if (saved) {
          by ??= 'follower'
          resolve()
        }
      })
      uploaded.then(() => {
        by ??= 'replica'
        resolve()
      }, reject)
    })

    this.#onConfirmed(by)

    return { level: 0, minTXID: options.minTXID, maxTXID: options.maxTXID, size: file.byteLength, createdAt: Date.now() }
  }

  // Sends a file to the follower. Resolves to whether the follower saved it, so that the write is confirmed.
  #append (entry, txid) {
    const assignment = this.#assignment
    const size = entry.file.byteLength

    if (assignment === null || this.#dropping !== null || this.#gap !== null || size > this.#maxFileSize || this.#pendingBytes > this.#maxPending) {
      // The follower misses this file: it gets no other until the replica has this one
      if (assignment !== null) {
        this.#gap = txid
      }

      return Promise.resolve(false)
    }

    // How long the follower took to acknowledge the file, from when the write asked: its wait behind the files before
    // it is part of what a write would wait. Told for every file the follower saved, also when the replica had
    // confirmed the write by then, which is what tells a follower of 10 ms from one of 100.
    // onPending counts the files a follower was asked for and did not answer yet, so that whoever reads the times
    // knows when none is still to come.
    const asked = performance.now()
    this.#onPending(1)

    const appended = this.#appends.then(async () => {
      try {
        const answer = await this.#followers.append({
          application: this.#application,
          member: this.#member,
          objectKey: this.#prefix,
          assignment: assignment.id,
          txid: txid.toString(),
          file: entry.file,
          switchNumber: this.#switchNumber
        })

        if (answer.store !== assignment.store) {
          throw new Error(`The follower answered from the store "${answer.store}", not "${assignment.store}".`)
        }

        entry.staged = true
        this.#onAppended(performance.now() - asked)
        return true
      } catch (err) {
        this.#logger?.debug({ err, prefix: this.#prefix, member: this.#member }, 'The follower of a Durable Object did not save a file: its writes wait for the replica.')
        this.#drop()
        return false
      }
    })

    this.#appends = appended.then(() => {
      this.#onPending(-1)
    })
    return appended
  }

  // Uploads a file. A file the follower saved is uploaded again until it is done: its write was confirmed. One the
  // follower did not save fails as an upload does today, and the replica sends it again with its next sync.
  async #upload (entry, txid, appended) {
    let delay = retryDelay

    for (;;) {
      try {
        await this.#real.writeLtxFile(entry.options, (async function * () { yield entry.file })())
        break
      } catch (err) {
        if (err.code === kGenerationSuperseded) {
          this.#fenced = err
          throw err
        }

        // The file may be stored although the answer was lost: writing it again would then fail for good, as a file
        // which is there already, and the uploads after it would wait forever
        if (await findStored(this.#real, entry.options, entry.file) !== null) {
          break
        }

        if (!(await appended) || this.#closed) {
          throw err
        }

        this.#logger?.warn({ err, prefix: this.#prefix, txid: txid.toString() }, 'Cannot upload a file of a Durable Object which its follower holds: trying again.')
        await sleep(delay)
        delay = Math.min(delay * 2, maxRetryDelay)
      }
    }

    if (this.#gap !== null && txid >= this.#gap) {
      this.#gap = null
    }

    // The follower may answer after the upload is done: the file is trimmed once it is known to be there
    appended.then(saved => {
      const assignment = this.#assignment

      if (saved && assignment !== null && !this.#closed) {
        this.#followers.trim({ application: this.#application, member: this.#member, objectKey: this.#prefix, assignment: assignment.id, txid: txid.toString() })
          .catch(err => this.#logger?.debug({ err, prefix: this.#prefix }, 'The follower of a Durable Object was not told to trim its files.'))
      }
    })
  }

  // Asks the follower for an assignment and publishes it, in the background. The follower accepts before the record
  // is written, so a record never names an assignment its follower does not know; and no file is sent before the
  // replica answered that the record is written.
  #start () {
    if (this.#member === null || this.#assignment !== null || this.#starting !== null || this.#dropping !== null || this.#closed || this.#now() < this.#retryAt) {
      return
    }

    const id = randomUUID()
    this.#startingId = id

    this.#starting = (async () => {
      let accepted = false
      // The record the publication expects
      let expected = null

      try {
        // An earlier publication which is neither known to be written nor canceled comes first: the record may name it
        if (!(await this.#settle())) {
          this.#retryAt = this.#now() + assignmentBackoff
          return
        }

        const record = await this.#target.readFollowers(this.#prefix)
        expected = record

        // No record: the generation was claimed before the mode was on. An assignment: one which was not recovered.
        if (record === null || record.assignment !== null) {
          this.#retryAt = this.#now() + assignmentBackoff
          return
        }

        const { store } = await this.#followers.assign({
          application: this.#application,
          member: this.#member,
          objectKey: this.#prefix,
          token: this.#generation.toString(),
          assignment: id,
          recordId: record.id,
          owner: this.#owner,
          switchNumber: this.#switchNumber
        })
        accepted = true

        const { published, record: current } = await this.#target.publishFollowers(this.#prefix, {
          id: record.id,
          revision: record.revision,
          generation: this.#generation,
          assignment: id,
          followers: [{ member: this.#member, store }]
        })

        if (!published) {
          throw new Error('The record of the followers changed meanwhile.')
        }

        // The database was closed meanwhile: nothing will be written under this assignment, and nobody would clear
        // it. It is canceled as one whose publication has no answer.
        if (this.#closed) {
          await this.#abandon(id, expected)
          return
        }

        // The files which wait for their upload are not on the follower: it gets the ones after them
        if (this.#pendingFiles > 0) {
          this.#gap = this.#lastQueued
        }

        this.#assignment = { id, store, record: current }
      } catch (err) {
        if (err.code === kGenerationSuperseded) {
          this.#fenced = err
        }

        this.#logger?.debug({ err, prefix: this.#prefix, member: this.#member }, 'A Durable Object has no follower: its writes wait for the replica.')
        this.#retryAt = this.#now() + assignmentBackoff

        // The publication may have been written all the same: the assignment is cleared by its name, which does nothing
        // if it was not
        if (accepted && !this.#fenced) {
          await this.#abandon(id, expected)
        }
      } finally {
        this.#starting = null
        this.#startingId = null
      }
    })()
  }

  // An assignment whose publication has no answer. It may be written, or be written later: reading the record does
  // not tell, and a follower which forgot an assignment the record names later would block the next owner. The
  // publication is canceled first, see cancelFollowers(): only then is the assignment forgotten.
  //
  // Until the cancellation is done the assignment is one this owner uses, see uses(): the publication can still be
  // written, and a follower which asked and deleted its entry meanwhile would leave the record naming an entry which
  // is gone. The cancellation is tried again before the next assignment and when the object is released.
  async #abandon (id, record) {
    this.#unsettled.set(id, record)
    await this.#settle()
  }

  // Cancels the publications which have no answer, see #abandon(). Resolves to whether none is left.
  async #settle () {
    for (const [id, record] of this.#unsettled) {
      try {
        await this.#target.cancelFollowers(this.#prefix, { id: record.id, revision: record.revision, generation: this.#generation, assignment: id }, { lockTimeout: this.#cancelLockTimeout })
      } catch (err) {
        if (err.code === kGenerationSuperseded) {
          // Another owner registered: the record and the entry are its to recover or to delete
          this.#fenced = err
          this.#unsettled.clear()
          return true
        }

        // Neither known to be written nor canceled: the follower keeps its entry
        this.#logger?.warn({ err, prefix: this.#prefix }, 'Cannot tell whether the assignment of a Durable Object to its follower was published.')
        return false
      }

      this.#unsettled.delete(id)
      this.#forget(id)
    }

    return true
  }

  // The follower failed: it gets no more files, and its record is cleared once what it may hold is uploaded
  #drop () {
    if (this.#dropping !== null) {
      return
    }

    this.#dropping = (async () => {
      try {
        await this.drain()
        await this.#clear()
      } catch (err) {
        this.#logger?.debug({ err, prefix: this.#prefix }, 'Cannot clear the record of the follower of a Durable Object.')
      } finally {
        this.#retryAt = this.#now() + assignmentBackoff
        this.#dropping = null
      }
    })()
  }

  async #clear () {
    const assignment = this.#assignment

    if (assignment === null) {
      return
    }

    const { cleared } = await this.#target.clearFollowers(this.#prefix, {
      id: assignment.record.id,
      revision: assignment.record.revision,
      generation: this.#generation,
      assignment: assignment.id
    })

    if (!cleared) {
      throw new Error(`The record of the followers of the Durable Object "${this.#prefix}" is not the one its owner published.`)
    }

    this.#assignment = null
    this.#gap = null
    this.#forget(assignment.id)
  }

  // Told in the background, a few times: a follower which never hears it forgets the assignment on its own
  #forget (assignment) {
    const request = { application: this.#application, member: this.#member, objectKey: this.#prefix, assignment }

    ;(async () => {
      let delay = retryDelay

      for (let attempt = 0; attempt < 8; attempt++) {
        try {
          await this.#followers.forget(request)
          return
        } catch (err) {
          this.#logger?.debug({ err, prefix: this.#prefix }, 'The follower of a Durable Object was not told to forget its assignment.')
          await sleep(delay)
          delay = Math.min(delay * 2, maxRetryDelay)
        }
      }
    })()
  }
}
