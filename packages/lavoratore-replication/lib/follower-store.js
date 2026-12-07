import { createHash, randomUUID } from 'node:crypto'
import { mkdir, open, readdir, readFile, rename, rm, stat } from 'node:fs/promises'
import { dirname, join, sep } from 'node:path'

export const kFollowerDraining = 'PLT_LAVORATORE_FOLLOWER_DRAINING'
export const kFollowerModeOff = 'PLT_LAVORATORE_FOLLOWER_MODE_OFF'
export const kFollowerStaleToken = 'PLT_LAVORATORE_FOLLOWER_STALE_TOKEN'
export const kFollowerNotRegistered = 'PLT_LAVORATORE_FOLLOWER_GENERATION_NOT_REGISTERED'
export const kFollowerNamespaceDeleted = 'PLT_LAVORATORE_FOLLOWER_NAMESPACE_DELETED'
export const kFollowerUnknownAssignment = 'PLT_LAVORATORE_FOLLOWER_UNKNOWN_ASSIGNMENT'
export const kFollowerSealed = 'PLT_LAVORATORE_FOLLOWER_SEALED'
export const kFollowerOutOfOrder = 'PLT_LAVORATORE_FOLLOWER_OUT_OF_ORDER'

function refused (code, message) {
  const error = new Error(message)
  error.code = code
  return error
}

// A file is there, whole, after a crash only once it and the entry of its directory are on the disk: it is written
// under another name, synced, renamed, and the directory is synced
async function writeDurable (directory, name, data) {
  const temporary = join(directory, `.${name}.${randomUUID()}.tmp`)
  const file = await open(temporary, 'w')

  try {
    await file.writeFile(data)
    await file.sync()
  } finally {
    await file.close()
  }

  await rename(temporary, join(directory, name))
  await syncDirectory(directory)
}

// Windows has no sync of a directory: the sync of its handle fails with EPERM, so it is skipped there
async function syncDirectory (directory) {
  if (process.platform === 'win32') {
    return
  }

  const handle = await open(directory, 'r')

  try {
    await handle.sync()
  } finally {
    await handle.close()
  }
}

async function readJson (path) {
  try {
    return JSON.parse(await readFile(path, 'utf8'))
  } catch (err) {
    if (err.code === 'ENOENT') {
      return null
    }

    throw err
  }
}

async function list (directory) {
  try {
    return await readdir(directory)
  } catch (err) {
    if (err.code === 'ENOENT') {
      return []
    }

    throw err
  }
}

// The files of an entry are named after their transaction, padded so that their names sort as their numbers
function fileName (txid) {
  return `${BigInt(txid).toString().padStart(20, '0')}.ltx`
}

function txidOf (name) {
  return BigInt(name.slice(0, -'.ltx'.length))
}

// What a member keeps for the owners which use it as their follower: see docs/design/follower-writes.md.
//
// A store is a directory with an ID, written once when the directory is created: a member which restarts with an
// empty disk has another store, and an owner or a takeover which expects this one does not take its answers.
//
// An entry is what the store keeps for one assignment, i.e. one period in which an owner uses this follower for an
// object: the files it was sent, and what the cleanup needs to tell whether the entry is still of use. An object has
// one directory, named after the hash of its key, with the highest token seen for it and a directory per entry.
//
// The calls on the same object run one at a time, so a seal answers after an append which was running, with its file.
//
// The store decides nothing about the replica: what it must know from it, it asks `inspect`, given by its user, which
// resolves to { registered, deleting, tombstone, deletions } for an object and a token: whether the token is the
// generation registered on the replica of the object, whether a deletion of its namespace started and is not done,
// whether the generation is the tombstone of a deleted namespace, and the tags of the deletions of the namespace
// which started. `allows(number)` tells whether owners may use followers, by the switch with that number.
export class FollowerStore {
  #path
  #inspect
  #allows
  #id
  #draining
  #queues
  #sync

  // sync(directory) syncs a directory, for the tests which make it fail
  constructor ({ path, inspect, allows = () => true, sync = syncDirectory }) {
    this.#path = path
    this.#inspect = inspect
    this.#allows = allows
    this.#sync = sync
    this.#id = null
    this.#draining = false
    this.#queues = new Map()
  }

  // Creates the store, or opens the one which is there. Resolves to its ID.
  async open () {
    await this.#mkdir(join(this.#path, 'objects'))
    let id = await readJson(join(this.#path, 'store.json'))

    if (id === null) {
      id = { id: randomUUID() }
      await writeDurable(this.#path, 'store.json', JSON.stringify(id))
    }

    this.#id = id.id
    return this.#id
  }

  get id () {
    return this.#id
  }

  // A draining member accepts no assignment and saves no file: the owners which use it go back to the replica, and
  // release their assignments once what it holds is uploaded
  set draining (draining) {
    this.#draining = draining
  }

  get draining () {
    return this.#draining
  }

  // Accepts an assignment: writes its entry, with no files. The owner publishes the assignment in the replica only
  // after this answered, so a record never names an assignment its follower does not know.
  //
  // recordId is the ID of the record of the generation the owner read, and owner the process which asks, as
  // { member, pid, started }: the cleanup takes "not in use" from that process only.
  assign ({ objectKey, token, assignment, recordId, owner, switchNumber }) {
    return this.#run(objectKey, async directory => {
      if (this.#draining) {
        throw refused(kFollowerDraining, 'This member is draining: it accepts no Durable Object to follow.')
      }

      if (!this.#allows(switchNumber)) {
        throw refused(kFollowerModeOff, 'The confirmation of the writes on followers is off, or its switch could not be read.')
      }

      const state = await this.#inspect({ objectKey, token })

      if (state.tombstone || state.deleting) {
        throw refused(kFollowerNamespaceDeleted, `The namespace of the Durable Object "${objectKey}" is deleted.`)
      }

      // The entries which are older than a deletion of the namespace are those of an object which is gone: one with
      // the same key starts clean, also from a token below the ones of the old one
      await this.#deleteOlderThan(directory, state.deletions)

      const object = await this.#readObject(directory)

      if (BigInt(token) < BigInt(object.token)) {
        throw refused(kFollowerStaleToken, `The Durable Object "${objectKey}" has an owner with a later token.`)
      }

      if (!state.registered) {
        throw refused(kFollowerNotRegistered, `The token of the owner is not the generation of the replica of the Durable Object "${objectKey}".`)
      }

      // The record of the object as it is now. A request which names another one is of an object which was deleted
      // since, and created again with the same key: its generation can be the one registered now, and its entry
      // would be taken for one of the new object by a seal. Not checked when whoever inspects does not tell.
      if (state.record !== undefined && state.record !== recordId) {
        throw refused(kFollowerNotRegistered, `The record of the followers of the Durable Object "${objectKey}" is not the one its owner read.`)
      }

      const entry = join(directory, 'entries', assignment)

      // The same assignment again: the answer to the first request was lost
      if (await readJson(join(entry, 'entry.json')) === null) {
        await this.#mkdir(entry)
        await writeDurable(entry, 'entry.json', JSON.stringify({
          objectKey,
          assignment,
          token: String(token),
          recordId,
          owner,
          deletions: state.deletions,
          sealed: false
        }))
        await syncDirectory(join(directory, 'entries'))
      }

      await this.#writeObject(directory, { objectKey, token: String(token) })
      return { store: this.#id }
    })
  }

  // Saves a file of an assignment, and answers once it is on the disk. The files of an entry come in the order of
  // their transactions; the same one again is the first one, whose answer was lost.
  append ({ objectKey, assignment, txid, file, switchNumber }) {
    return this.#run(objectKey, async directory => {
      if (this.#draining) {
        throw refused(kFollowerDraining, 'This member is draining: it saves no more writes of the Durable Objects it follows.')
      }

      if (!this.#allows(switchNumber)) {
        throw refused(kFollowerModeOff, 'The confirmation of the writes on followers is off, or its switch could not be read.')
      }

      const entry = join(directory, 'entries', assignment)
      const description = await readJson(join(entry, 'entry.json'))

      if (description === null) {
        throw refused(kFollowerUnknownAssignment, `The assignment "${assignment}" of the Durable Object "${objectKey}" is not known to this follower.`)
      }

      if (description.sealed) {
        throw refused(kFollowerSealed, `The Durable Object "${objectKey}" has another owner.`)
      }

      const name = fileName(txid)
      const files = await this.#files(entry)

      if (!files.includes(name)) {
        if (files.length > 0 && txidOf(files.at(-1)) > BigInt(txid)) {
          throw refused(kFollowerOutOfOrder, `The transaction ${txid} of the Durable Object "${objectKey}" comes after a later one.`)
        }

        await writeDurable(entry, name, file)
      }

      return { store: this.#id }
    })
  }

  // Deletes the files of an assignment up to a transaction, which the owner uploaded. It never deletes the entry: a
  // trim which arrives late deletes only what was uploaded.
  trim ({ objectKey, assignment, txid }) {
    return this.#run(objectKey, async directory => {
      const entry = join(directory, 'entries', assignment)

      for (const name of await this.#files(entry)) {
        if (txidOf(name) <= BigInt(txid)) {
          await rm(join(entry, name), { force: true })
        }
      }

      return { store: this.#id }
    })
  }

  // Deletes the entry of an assignment. One which is not there was forgotten already.
  forget ({ objectKey, assignment }) {
    return this.#run(objectKey, async directory => {
      await this.#deleteEntry(directory, assignment)
      return { store: this.#id }
    })
  }

  // For the owner which takes over an object: no assignment of an owner with a lower token is served from now on, and
  // the entries of the object are returned, each with its files. They stay until they are forgotten: an owner which
  // dies while it uploads them leaves them to the next.
  //
  // assignment and record, when given, are the assignment the record of the replica named and the ID of that record:
  // the owner recovers from that entry. It is sealed with the entries of the owners before, those with a lower
  // token, and the others are left alone: a seal which arrives late, after the owner which sent it released the
  // object and woke it under the same generation, must not stop the assignment that owner has now. The record is
  // the one of an object for as long as it lives: a seal which names another record is of an object which was
  // deleted since, and neither its token nor its seal touch what the object created again with the same key has.
  // Without them, as an owner of a version before sends it, every entry is sealed.
  seal ({ objectKey, token, assignment: named = null, record = null }) {
    return this.#run(objectKey, async directory => {
      const entries = []

      // Nothing is written for an object this store has no entry of: there is nothing to keep an owner from, since an
      // append needs an entry and an assignment the generation registered on the replica
      if ((await list(join(directory, 'entries'))).length === 0) {
        return { store: this.#id, entries }
      }

      const descriptions = new Map()

      for (const assignment of await list(join(directory, 'entries'))) {
        // A directory without its description is an assignment which was never accepted
        const description = await readJson(join(directory, 'entries', assignment, 'entry.json'))

        if (description !== null && (named === null || description.recordId === record)) {
          descriptions.set(assignment, description)
        }
      }

      // No entry of the record the seal names: its object is gone
      if (descriptions.size === 0) {
        return { store: this.#id, entries }
      }

      await this.#writeObject(directory, { objectKey, token: String(token) })

      for (const [assignment, description] of descriptions) {
        const entry = join(directory, 'entries', assignment)

        // An entry of the generation of the seal which is not the one it names: it is of the owner as it is now
        if (named !== null && !description.sealed && assignment !== named && BigInt(description.token) >= BigInt(token)) {
          continue
        }

        if (!description.sealed) {
          await writeDurable(entry, 'entry.json', JSON.stringify({ ...description, sealed: true }))
        }

        const files = []

        for (const name of await this.#files(entry)) {
          files.push({ txid: txidOf(name).toString(), file: await readFile(join(entry, name)) })
        }

        entries.push({ assignment, recordId: description.recordId, token: description.token, files })
      }

      return { store: this.#id, entries }
    })
  }

  // Every entry of the store, for a drain and for the cleanup: what it is of, who made it, and what it holds
  async entries () {
    const entries = []

    for (const name of await list(join(this.#path, 'objects'))) {
      const directory = join(this.#path, 'objects', name)

      for (const assignment of await list(join(directory, 'entries'))) {
        const entry = join(directory, 'entries', assignment)
        const description = await readJson(join(entry, 'entry.json'))

        if (description === null) {
          continue
        }

        let bytes = 0
        let files = 0

        for (const file of await this.#files(entry)) {
          try {
            bytes += (await stat(join(entry, file))).size
            files++
          } catch (err) {
            // This runs beside the calls of the objects, not in their queues: a file which was listed can be gone by
            // now, trimmed once it was uploaded, and is not counted
            if (err.code !== 'ENOENT') {
              throw err
            }
          }
        }

        entries.push({ ...description, files, bytes })
      }
    }

    return entries
  }

  // Deletes the entries of an object which do not know one of the deletions of its namespace, for the cleanup
  deleteOlderThan ({ objectKey, deletions }) {
    return this.#run(objectKey, directory => this.#deleteOlderThan(directory, deletions))
  }

  async #deleteOlderThan (directory, deletions) {
    let deleted = 0

    for (const assignment of await list(join(directory, 'entries'))) {
      const description = await readJson(join(directory, 'entries', assignment, 'entry.json'))

      if (description === null) {
        continue
      }

      const known = new Set(description.deletions)
      let older = false

      for (const tag of deletions) {
        older ||= !known.has(tag)
      }

      if (older) {
        await this.#deleteEntry(directory, assignment)
        deleted++
      }
    }

    // The object these entries were of is gone, and its tokens with it
    if (deleted > 0) {
      await rm(join(directory, 'object.json'), { force: true })
    }

    return deleted
  }

  async #deleteEntry (directory, assignment) {
    await rm(join(directory, 'entries', assignment), { recursive: true, force: true })

    if ((await list(join(directory, 'entries'))).length === 0) {
      // Nothing is kept of an object without entries: an owner with an earlier token cannot use this follower all the
      // same, since an assignment is accepted only for the generation registered on the replica
      await rm(directory, { recursive: true, force: true })
    }
  }

  // Creates a directory and the ones above it which are missing, and syncs every directory from the one which holds
  // its name up to the one which holds the store: a directory is on the disk only once the one which holds its name
  // is synced. All of them, each time, and not only the ones which got a new name now: an earlier attempt can have
  // created a directory and failed before syncing its parent, and nothing tells it apart from one which is there for
  // good.
  async #mkdir (directory) {
    const first = await mkdir(directory, { recursive: true })
    const root = dirname(this.#path)
    // The directory which holds the store was created too: the chain goes up to the first one which was there
    const top = first !== undefined && (first === root || root.startsWith(first + sep)) ? dirname(first) : root

    for (let current = dirname(directory); ; current = dirname(current)) {
      await this.#sync(current)

      if (current === top || dirname(current) === current) {
        break
      }
    }
  }

  async #readObject (directory) {
    return (await readJson(join(directory, 'object.json'))) ?? { token: '0' }
  }

  async #writeObject (directory, { objectKey, token }) {
    const current = await this.#readObject(directory)

    if (BigInt(token) > BigInt(current.token) || current.objectKey === undefined) {
      await this.#mkdir(directory)
      const highest = BigInt(token) > BigInt(current.token) ? token : current.token
      await writeDurable(directory, 'object.json', JSON.stringify({ objectKey, token: highest }))
    }
  }

  async #files (entry) {
    const files = []

    for (const name of await list(entry)) {
      if (name.endsWith('.ltx') && !name.startsWith('.')) {
        files.push(name)
      }
    }

    return files.sort()
  }

  // One call at a time for each object
  #run (objectKey, fn) {
    const directory = join(this.#path, 'objects', createHash('sha256').update(objectKey).digest('hex'))
    const previous = this.#queues.get(objectKey) ?? Promise.resolve()
    const result = previous.then(() => fn(directory))
    const settled = result.then(() => {}, () => {})

    this.#queues.set(objectKey, settled)
    settled.then(() => {
      if (this.#queues.get(objectKey) === settled) {
        this.#queues.delete(objectKey)
      }
    })

    return result
  }
}

// The copy a member has of the switch which tells whether owners may use followers. It is good for a limited time,
// counted from when its read started, by a clock which keeps running while the process is stopped: a member which
// was paused refuses until a read it started afterwards answered.
//
// read() resolves to { on, number }, the switch as the catalog has it.
export class FollowerSwitch {
  #read
  #lifetime
  #now
  #copy

  constructor ({ read, lifetime, now = () => performance.now() }) {
    this.#read = read
    this.#lifetime = lifetime
    this.#now = now
    this.#copy = null
  }

  // Reads the switch. An answer which comes after the time a copy is good for is thrown away, as is one with a number
  // below the one of the copy. One with the same number renews the copy, and the end of its time never moves back.
  async refresh () {
    const started = this.#now()
    const { on, number } = await this.#read()

    if (this.#now() - started > this.#lifetime) {
      return false
    }

    if (this.#copy !== null && number < this.#copy.number) {
      return false
    }

    const readAt = this.#copy !== null && this.#copy.number === number ? Math.max(this.#copy.readAt, started) : started
    this.#copy = { on, number, readAt }
    return true
  }

  // Whether an owner which knows the switch with this number may use this member as its follower now
  allows (number) {
    return this.#copy !== null && this.#copy.on && this.#copy.number === number && this.#now() - this.#copy.readAt <= this.#lifetime
  }

  get number () {
    return this.#copy?.number ?? null
  }
}
