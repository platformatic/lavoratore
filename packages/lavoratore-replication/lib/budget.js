import { randomUUID } from 'node:crypto'

export const kReservationExpired = 'PLT_LAVORATORE_RESTORE_RESERVATION_EXPIRED'

// The restores of a Watt instance, counted in bytes, see docs/design/restore-limit.md. The replication application
// runs every restore of the instance, for all its Lavoratore applications, so it is where they are counted: a member
// which sends an object to this one reserves the bytes of its database first, and is refused when the restores in
// progress, with the bytes reserved for those which did not start, would pass the limit.
//
// What is counted:
//
// - The reservations, from reserve() until the activation of their object claims them, or until they expire.
// - The restores in progress, from begin() to the end() of what it returns: those of the moves, which claimed a
//   reservation, and those started by an event, on demand, which are never refused, since a caller waits for them.
//
// A size which is not known is null. A restore on demand has none until the replica was read, and neither has an
// object whose database was not open on its source. While anything of unknown size is counted, nothing is admitted,
// and something of unknown size, or larger than the limit, is admitted only when nothing is counted: it then runs
// alone. Such a move leaves a waiter when it is refused, with wait: the member admits no other reservation while a
// waiter is there, so that it gets to run. A waiter lasts as long as its source renews it.
//
// Without a limit nothing is reserved: a move gets no reservation, which would only give it a deadline, and the
// restores are counted from their start, for the metrics.
export class RestoreBudget {
  #limit
  #reservationTimeout
  #waiterTimeout
  #now
  #entries
  #waiter

  constructor ({ limit = null, reservationTimeout = 30000, waiterTimeout = 15000, now = Date.now } = {}) {
    this.#limit = limit ?? null
    this.#reservationTimeout = reservationTimeout
    this.#waiterTimeout = waiterTimeout
    this.#now = now
    // By ID: { id, objectKey, attempt, bytes, state: 'reserved' | 'restoring', kind: 'move' | 'demand', expiresAt }
    this.#entries = new Map()
    this.#waiter = null
  }

  get limit () {
    return this.#limit
  }

  // Reserves the bytes of the restore of an object which is about to move here. attempt identifies the move which
  // asks, and waiter is the ID of the waiter the source left before, if any. Returns { reservation }, the ID the
  // activation of the object must carry, null without a limit, or { refused: true, waiter }, with the ID of the waiter
  // left for the object, or null.
  reserve ({ objectKey, bytes = null, wait = false, waiter = null, attempt = null }) {
    // Nothing to admit: the activation is counted when it starts, and has no deadline to meet
    if (this.#limit === null) {
      return { reservation: null }
    }

    this.#prune()

    if (!(typeof bytes === 'number' && bytes >= 0)) {
      bytes = null
    }

    // The same move asking again, i.e. its answer was lost, has its reservation already, as it was admitted. Another
    // move of the same object, i.e. a drain and the rebalancer at once, gets one of its own: only one of the two
    // rebinds the object, and the other cancels its reservation, which must not be the one of the first.
    if (attempt !== null) {
      for (const entry of this.#entries.values()) {
        if (entry.attempt === attempt && entry.objectKey === objectKey && entry.state === 'reserved') {
          entry.expiresAt = this.#now() + this.#reservationTimeout
          return { reservation: entry.id }
        }
      }
    }

    const mine = this.#waiter !== null && (this.#waiter.id === waiter || this.#waiter.objectKey === objectKey)

    // Another object waits for this member to be empty
    if (this.#waiter !== null && !mine) {
      return { refused: true, waiter: null }
    }

    if (this.#admits(bytes)) {
      const id = randomUUID()
      this.#entries.set(id, { id, objectKey, attempt, bytes, state: 'reserved', kind: 'move', expiresAt: this.#now() + this.#reservationTimeout })

      if (mine) {
        this.#waiter = null
      }

      return { reservation: id }
    }

    if (mine) {
      this.#waiter.expiresAt = this.#now() + this.#waiterTimeout
      return { refused: true, waiter: this.#waiter.id }
    }

    // Only what needs this member empty waits: the rest fits as soon as something ends
    if (wait && this.#needsEmpty(bytes)) {
      this.#waiter = { id: randomUUID(), objectKey, expiresAt: this.#now() + this.#waiterTimeout }
      return { refused: true, waiter: this.#waiter.id }
    }

    return { refused: true, waiter: null }
  }

  // Keeps a waiter for one more lifetime. Returns whether it was still there.
  renew (id) {
    this.#prune()

    if (this.#waiter?.id !== id) {
      return { renewed: false }
    }

    this.#waiter.expiresAt = this.#now() + this.#waiterTimeout
    return { renewed: true }
  }

  // Gives up a waiter, or a reservation which was not claimed: a restore in progress ends on its own
  cancel (id) {
    if (this.#waiter?.id === id) {
      this.#waiter = null
      return { cancelled: true }
    }

    const entry = this.#entries.get(id)

    if (entry?.state === 'reserved') {
      this.#entries.delete(id)
      return { cancelled: true }
    }

    return { cancelled: false }
  }

  // Starts counting the activation of an object, before anything is read: it is called synchronously by the
  // activation. With the ID of a reservation, the activation is the one of a move, and fails if the reservation is
  // not there anymore: it expired, and its place might have been given to another restore. Without one, the activation
  // claims the reservation made for the object, if any, i.e. an event came before the activation of its move, and is
  // otherwise counted as a restore on demand, of unknown size.
  //
  // Returns { id, setSize(bytes), end(), unclaim() }: the size is set once the replica told it, and end() is called
  // when the restore is over, or when nothing had to be restored. unclaim() is for an activation which failed and is
  // made again at once, i.e. the generation of the replica was ahead: the reservation of a move is a reservation
  // again, for the next activation to claim, instead of being given away meanwhile.
  begin ({ objectKey, reservation = null }) {
    this.#prune()

    let entry = null

    if (reservation !== null) {
      entry = this.#entries.get(reservation)

      if (!entry || entry.state !== 'reserved' || entry.objectKey !== objectKey) {
        const error = new Error(`The reservation of the restore of the Durable Object "${objectKey}" expired.`)
        error.code = kReservationExpired
        throw error
      }
    } else {
      for (const candidate of this.#entries.values()) {
        if (candidate.objectKey === objectKey && candidate.state === 'reserved') {
          entry = candidate
          break
        }
      }
    }

    if (entry) {
      entry.state = 'restoring'
      entry.expiresAt = null
    } else {
      entry = { id: randomUUID(), objectKey, attempt: null, bytes: null, state: 'restoring', kind: 'demand', expiresAt: null }
      this.#entries.set(entry.id, entry)
    }

    return {
      id: entry.id,
      setSize: bytes => {
        if (typeof bytes === 'number' && bytes >= 0 && this.#entries.get(entry.id) === entry) {
          entry.bytes = bytes
        }
      },
      end: () => {
        if (this.#entries.get(entry.id) === entry) {
          this.#entries.delete(entry.id)
        }
      },
      unclaim: () => {
        if (this.#entries.get(entry.id) !== entry) {
          return
        }

        if (entry.kind === 'move') {
          entry.state = 'reserved'
          entry.expiresAt = this.#now() + this.#reservationTimeout
        } else {
          this.#entries.delete(entry.id)
        }
      }
    }
  }

  // The bytes counted, by kind, the entries of unknown size and whether an object waits: for the metrics
  stats () {
    this.#prune()

    const stats = { reserved: 0, move: 0, demand: 0, unknown: 0, waiting: this.#waiter !== null }

    for (const entry of this.#entries.values()) {
      if (entry.bytes === null) {
        stats.unknown++
      } else {
        stats[entry.state === 'reserved' ? 'reserved' : entry.kind] += entry.bytes
      }
    }

    return stats
  }

  #needsEmpty (bytes) {
    return this.#limit !== null && (bytes === null || bytes > this.#limit)
  }

  #admits (bytes) {
    if (this.#limit === null || this.#entries.size === 0) {
      return true
    }

    if (bytes === null || bytes > this.#limit) {
      return false
    }

    let total = bytes

    for (const entry of this.#entries.values()) {
      if (entry.bytes === null) {
        return false
      }

      total += entry.bytes
    }

    return total <= this.#limit
  }

  // The reservations which were not claimed in time, and the waiter which was not renewed, are gone
  #prune () {
    const now = this.#now()

    for (const entry of this.#entries.values()) {
      if (entry.state === 'reserved' && entry.expiresAt <= now) {
        this.#entries.delete(entry.id)
      }
    }

    if (this.#waiter !== null && this.#waiter.expiresAt <= now) {
      this.#waiter = null
    }
  }
}
