# Workers KV

Lavoratore implements the [Workers KV](https://developers.cloudflare.com/kv/) binding: `get()`, `getWithMetadata()`, `put()`, `delete()` and `list()`, with metadata, expiration and the limits of Cloudflare.

KV bindings hold no state. Every thread of every Watt instance reads and writes the store directly, without routing calls to an owner:

- On a single Watt instance, the store is a SQLite database per namespace, shared by all the threads of the process.
- On several Watt instances, the store is a Postgres table or a Valkey server shared by all of them, optionally with the large values in S3, and each thread caches what it reads.

KV does not use [Durable Objects](durable-objects.md), and needs no `durableObjects` configuration.

## Binding a namespace

Declare the namespaces in the Wrangler configuration file:

```jsonc
{
  "kv_namespaces": [{ "binding": "CACHE", "id": "0f2ac74b498b48028cb68387c421e279" }]
}
```

Or in the application configuration file, which takes precedence:

```json
{
  "lavoratore": {
    "kvNamespaces": {
      "CACHE": "0f2ac74b498b48028cb68387c421e279",
      "SESSIONS": { "id": "sessions" }
    }
  }
}
```

The `id` identifies the data of the namespace: bindings with the same `id` and the same store share it, in every application and every Watt instance. When it is missing, as with namespaces provisioned by Wrangler, the binding name is used. `preview_id` is ignored.

Then use the binding as on Cloudflare:

```js
export default {
  async fetch (request, env) {
    await env.CACHE.put('user:1', JSON.stringify({ name: 'Alice' }), { expirationTtl: 3600, metadata: { version: 1 } })

    const user = await env.CACHE.get('user:1', 'json')
    const { value, metadata } = await env.CACHE.getWithMetadata('user:1')
    const { keys, list_complete, cursor } = await env.CACHE.list({ prefix: 'user:' })

    return Response.json({ user, value, metadata, keys, list_complete, cursor })
  }
}
```

## Stores

The store is configured by `lavoratore.kv`.

### SQLite

The default. Each namespace is a SQLite database in `kv.path` (`.lavoratore/kv` in the application root), in WAL mode with `synchronous=FULL`:

```json
{
  "lavoratore": {
    "kvNamespaces": { "CACHE": "cache" },
    "kv": { "path": "/data/kv" }
  }
}
```

- Every thread opens the databases it uses. Reads run in parallel on every thread, and writes are serialized by SQLite, each in its own short transaction.
- Applications of the same Watt instance share a namespace when they use the same `kv.path`.
- The folder must be on a persistent volume in production. SQLite serves a single Watt instance: use Postgres or Valkey for more.

### Postgres

Set `kv.store` to a Postgres URL to share the namespaces between Watt instances:

```json
{
  "lavoratore": {
    "kvNamespaces": { "CACHE": "cache" },
    "kv": { "store": "{DATABASE_URL}" }
  }
}
```

- All the namespaces are stored in one table, whose primary key is the namespace and the key. A read is a lookup on the primary key, and a `list()` page is one range scan on it, however large the namespace is.
- Keys use the `C` collation, so they are sorted by their UTF-8 bytes, as on Cloudflare. Postgres rejects keys containing the NUL character.
- The table is created on first use, in the schema and with the name set by the `schema` and `tablePrefix` query parameters of the URL (`public` and `plt_kv` by default). The blobs table is `<tablePrefix>_blobs`.
- Each thread opens up to 5 connections, plus one listening for the notifications of the [cache](#caching).
- Throughput, availability and backups are those of the Postgres server: add read replicas, connection pooling or partitioning there as needed.

### Valkey

Set `kv.store` to a Valkey URL (`redis://` or `rediss://`, Valkey or Redis 6 or later) to share the namespaces between Watt instances with the lowest latency, for example the Valkey server of the [`coordinator` placement](durable-objects.md#running-on-multiple-instances):

```json
{
  "lavoratore": {
    "kvNamespaces": { "CACHE": "cache" },
    "kv": { "store": "{PLT_VALKEY_URL}" }
  }
}
```

- Each entry is a hash with its value, metadata and expiration, which Valkey expires with `EXPIREAT`. Each namespace has a sorted set of its keys, which `list()` reads with `ZRANGEBYLEX`, in UTF-8 byte order. Writes update both in a Lua script, atomically.
- Keys start with the `keyPrefix` query parameter of the URL (`plt:kv` by default), followed by the namespace as a hash tag, i.e. `plt:kv:{cache}:e:user:1`.
- Each thread opens three connections: one for reads, with client tracking (see [caching](#caching)), one for writes and lists, and one receiving the invalidations. They are named `<keyPrefix>:reader`, `<keyPrefix>:writer` and `<keyPrefix>:subscriber`.
- Valkey Cluster is not supported.

KV is a store, not a cache: its data must survive restarts and memory pressure. Run Valkey with `maxmemory-policy noeviction`, so that it rejects writes when it is full instead of evicting entries, and with `appendonly yes`. With `appendfsync everysec`, the default, a crash of Valkey can lose the writes of the last second; `appendfsync always` makes every acknowledged write durable, at the cost of most of the write throughput. Lavoratore logs a warning at startup when the eviction policy or the append only file are not set, if `CONFIG GET` is allowed. When the Valkey server of the `coordinator` placement evicts keys, use a different server for KV.

The whole dataset is in memory, and Valkey runs the commands on one thread, so large values delay every other command, including the leases of Durable Objects when the server is shared. Use [S3 for large values](#s3-for-large-values): with Valkey, values larger than 64 KiB are stored there by default.

### S3 for large values

Values are stored in Postgres or Valkey, up to the 25 MiB limit of KV. Optionally, set `kv.blobs` to an S3 URL to store the values larger than `kv.blobThreshold` (1 MiB with Postgres, 64 KiB with Valkey) as S3 objects, keeping only a reference in the store:

```json
{
  "lavoratore": {
    "kv": {
      "store": "{DATABASE_URL}",
      "blobs": "s3://my-bucket/kv",
      "blobThreshold": 262144
    }
  }
}
```

- The URL accepts the `region`, `endpoint` and `forcePathStyle` query parameters, as the [S3 replicas](durable-objects.md#replication) of Durable Objects, and the credentials come from the standard AWS environment variables, files and roles.
- Each write of a large value uploads a new object, under `<prefix>/<namespace>/`, which is never changed. The object is uploaded before the entry is written, so readers never see an entry whose value is missing.
- Objects which no entry references any more, because their entry was overwritten, deleted or expired, are deleted by the [sweep](#expiration) after one hour, so that reads which started before the change can complete.
- Without `kv.blobs`, every value is stored in Postgres or Valkey.

## Caching

With Postgres and Valkey, each thread caches the entries it reads, missing keys included, for the `cacheTtl` of the read (60 seconds by default, at least 30 as on Cloudflare). Hot keys are served from memory on every thread, without a query.

The threads drop the keys written or deleted by any thread of any Watt instance from their caches when they are notified:

- With Valkey, by [client side caching](https://valkey.io/topics/client-side-caching/). The connection reading the entries has `CLIENT TRACKING` enabled, so the server remembers the keys each thread read, missing ones included, and notifies the thread when one of them changes or expires, on its subscriber connection (`REDIRECT`). A thread is only notified of the keys it read, and each key once, until it reads it again.
- With Postgres, every write and delete sends a `NOTIFY` to all the threads.

Then:

- A thread drops the keys it writes before the write returns, so it always reads its own writes.
- A read fills the cache only if no write to its key was notified while it was in progress, so an older value never replaces a newer one.
- Until a thread is listening for notifications, and whenever one of its connections is lost, its cache is emptied and not used, since notifications might have been lost. With Valkey, tracking is enabled again on the new connections before the cache is used.
- `list()` is never cached.

Configure it with `kv.cache`:

```json
{
  "lavoratore": {
    "kv": { "store": "{DATABASE_URL}", "cache": { "ttl": 60, "maxBytes": 67108864 } }
  }
}
```

- `ttl` is the TTL of the reads which do not set `cacheTtl`.
- `maxBytes` bounds the cache of each thread (64 MiB by default). The least recently used entries are evicted first, and entries larger than a sixteenth of it are not cached.
- `false` disables the cache. It is disabled by default with SQLite, whose reads are local, and can be enabled there too: writes are then announced to the other threads with a `BroadcastChannel`.

## Consistency

KV on Cloudflare is eventually consistent: a write can take 60 seconds or more to be visible in other locations. In Lavoratore:

- Without a cache, a read started after a write completed sees it, from every thread and every Watt instance.
- With a cache, a thread reads its own writes at once, and the writes of other threads once their notification arrives, usually within milliseconds. A cached entry is never older than the `cacheTtl` of the read, even if a notification is lost, as on Cloudflare.
- Concurrent writes to the same key are applied in order by the store, and the last one wins, as on Cloudflare.

Applications written for Cloudflare are not affected, since they cannot rely on stale reads.

## Expiration

Keys expire at their `expiration`, in seconds since the epoch:

- Expired keys are never returned: reads and lists skip them as soon as they expire, and the cache drops them.
- Every `kv.sweepInterval` milliseconds (60 seconds by default), the expired entries are deleted in batches. With SQLite each thread sweeps the namespaces it opened. With Postgres, the threads take turns with an advisory lock, so only one of them sweeps at a time, and the same sweep deletes the unreferenced S3 objects. With Valkey, the server deletes the entries when they expire, and the sweep removes them from the sorted sets of the namespaces the thread used, under a lock per namespace, and deletes the unreferenced S3 objects.

Expired keys use storage until they are swept. Set `kv.sweepInterval` to `0` to disable the sweep.

## API

| Method | Notes |
| --- | --- |
| `get(key, type?)`, `get(key, { type, cacheTtl })` | `type` is `text` (the default), `json`, `arrayBuffer` or `stream`. Returns `null` for missing and expired keys. `cacheTtl` (at least 30) is how long the entry may be served from the [cache](#caching), when it is enabled. |
| `get(keys, type?)` | Bulk read of up to 100 keys, as a `Map` from each key to its value or `null`. Only the `text` and `json` types are allowed, and the values can total at most 25 MiB. |
| `getWithMetadata(key, type?)`, `getWithMetadata(keys, type?)` | As `get()`, with `{ value, metadata, cacheStatus }`. For bulk reads, the `Map` holds `{ value, metadata }`, or `null` for missing keys. `cacheStatus` is always `null`. |
| `put(key, value, { expiration, expirationTtl, metadata })` | `value` is a string, an `ArrayBuffer`, an `ArrayBufferView` or a `ReadableStream`. `expiration` is in seconds since the epoch, `expirationTtl` in seconds from now. `metadata` is serialized as JSON. |
| `delete(key)` | Deleting a missing key succeeds. |
| `list({ prefix, limit, cursor })` | Keys in UTF-8 byte order, with their `expiration` and `metadata`, at most `limit` (1000 by default and at most). When `list_complete` is `false`, pass `cursor` to the next call. |

Values, metadata and errors are those of Cloudflare, including the messages, such as `KV PUT failed: 400 Invalid expiration_ttl of 10. Expiration TTL must be at least 60.`:

| Limit | Value |
| --- | --- |
| Key | 512 bytes in UTF-8, neither empty, `.` nor `..` |
| Value | 25 MiB |
| Metadata | 1024 bytes of JSON |
| `expirationTtl` and `expiration` | at least 60 seconds in the future |
| Keys of `list()` | 1000 |
| Keys of a bulk `get()` | 100 |

Unlike on Cloudflare, there is no limit to the writes to the same key per second.

## Importing and exporting

`importKV()` writes the JSON array used by [`wrangler kv bulk put`](https://developers.cloudflare.com/kv/reference/kv-commands/#kv-bulk-put), and `exportKV()` reads a namespace in the same format:

```json
[
  { "key": "plain", "value": "text value" },
  { "key": "binary", "value": "AQID", "base64": true },
  { "key": "expiring", "value": "soon", "expiration_ttl": 3600, "metadata": { "owner": "me" } }
]
```

Both are exported by `@platformatic/lavoratore/kv`, and take the binding, so they run inside the Worker, for example in a route protected by your authentication or in a `scheduled` handler:

```js
import { exportKV, importKV } from '@platformatic/lavoratore/kv'

export default {
  async fetch (request, env) {
    const { pathname } = new URL(request.url)

    if (request.headers.get('authorization') !== `Bearer ${env.ADMIN_TOKEN}`) {
      return new Response('Unauthorized', { status: 401 })
    }

    if (pathname === '/admin/kv/import') {
      // Accepts an array, or its JSON as a string or bytes
      return Response.json(await importKV(env.CACHE, await request.text()))
    }

    if (pathname === '/admin/kv/export') {
      return Response.json(await exportKV(env.CACHE))
    }

    return new Response('Not Found', { status: 404 })
  }
}
```

Then import a file exported from Cloudflare, i.e. built with `wrangler kv key list` and `wrangler kv key get`:

```bash
curl -X POST -H "Authorization: Bearer $ADMIN_TOKEN" --data-binary @cache.json https://example.com/admin/kv/import
```

- `importKV()` validates every entry, with the limits of the API, before writing anything, and returns `{ count }`. Entries whose expiration is less than 60 seconds in the future are rejected, as by the KV API.
- Existing keys are overwritten. The entries are written in batches of up to 1000 entries, or 25 MiB, each in one transaction, so a failed import can leave some of the batches written: import the file again.
- `exportKV()` returns every key which has not expired, in order, with its value in base64 (`"base64": true`), its `expiration` and its `metadata`.

## Limitations

- `cacheStatus` is always `null`.
- Values are buffered in memory: `ReadableStream` values are read completely before they are written, and `stream` reads return a stream over the value.
- With SQLite, a namespace is served by a single Watt instance, and writes to it are serialized by its database.
- With Postgres or Valkey, a namespace is unavailable when the server is.
- With Valkey, the namespaces must fit in memory, and their durability is that of the persistence of the server.
