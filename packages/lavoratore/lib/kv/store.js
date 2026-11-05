// The interface of the stores of KV namespaces. Every method is async, and every namespace is identified by its ID.
//
// Entries are { value: Uint8Array, expiration: number | null, metadata: string | null }, where expiration is in seconds
// since the epoch and metadata is serialized as JSON. Stores never return expired entries.
//
// - getMany(ns, keys): the entry of each key, or null.
// - put(ns, key, value, expiration, metadata), putMany(ns, entries), delete(ns, key).
// - list(ns, prefix, after, limit, values): { keys: [{ name, expiration?, metadata?, value? }], more }, the keys after
//   the cursor, in UTF-8 byte order.
// - subscribe(listener): calls listener(ns, key) when a key is written or deleted by any thread of any instance,
//   listener(null, false) when notifications might be lost from now on, and listener(null) once they are delivered,
//   which empties the caches and enables them. Returns a function to unsubscribe.
// - sweep(): deletes the expired entries.
// - close()

// The smallest string greater than every string starting with the prefix, in code point (i.e. UTF-8 byte) order, or
// null when there is none. Used as the upper bound of the range scans of list().
export function prefixUpperBound (prefix) {
  const codePoints = Array.from(prefix, char => char.codePointAt(0))

  while (codePoints.length > 0) {
    let last = codePoints.pop() + 1

    // Surrogates are not valid code points
    if (last === 0xd800) {
      last = 0xe000
    }

    if (last <= 0x10ffff) {
      codePoints.push(last)
      return String.fromCodePoint(...codePoints)
    }
  }

  return null
}

export function toBuffer (bytes) {
  return Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength)
}

export function toEntry (row, value) {
  return {
    value: new Uint8Array(value.buffer, value.byteOffset, value.byteLength),
    expiration: row.expiration === null ? null : Number(row.expiration),
    metadata: row.metadata
  }
}

export function toListedKey (row, value) {
  const key = { name: row.key }

  if (row.expiration !== null) {
    key.expiration = Number(row.expiration)
  }

  if (row.metadata !== null) {
    key.metadata = row.metadata
  }

  if (value) {
    key.value = new Uint8Array(value.buffer, value.byteOffset, value.byteLength)
  }

  return key
}

export const nowInSeconds = () => Math.floor(Date.now() / 1000)
