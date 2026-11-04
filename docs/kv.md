# Workers KV

Lavoratore implements the [Workers KV](https://developers.cloudflare.com/kv/) binding: `get()`, `getWithMetadata()`, `put()`, `delete()` and `list()`, with metadata, expiration and the limits of Cloudflare.

Each namespace is stored in [Durable Objects](durable-objects.md) of an internal class registered by Lavoratore, so it has the same ownership, placement, replication and failover as any other object: on a single Watt instance or across several with the `coordinator` placement, and replicated to Postgres or S3 with `storage.replica`.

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
      "SESSIONS": { "id": "sessions", "shards": 8 }
    }
  }
}
```

The `id` identifies the data of the namespace: bindings with the same `id` in the same application share it. When it is missing, as with namespaces provisioned by Wrangler, the binding name is used. `preview_id` is ignored.

The storage, placement and replication of the objects are configured by the [`durableObjects`](configuration.md) options, even when the application has no Durable Objects of its own:

```json
{
  "lavoratore": {
    "kvNamespaces": { "CACHE": "cache" },
    "durableObjects": {
      "storage": { "path": "/data/durable-objects", "replica": "{DATABASE_URL}" },
      "placement": { "type": "coordinator", "redis": "{PLT_VALKEY_URL}", "memberId": "{PLT_POD_NAME}" }
    }
  }
}
```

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

## API

| Method | Notes |
| --- | --- |
| `get(key, type?)`, `get(key, { type, cacheTtl })` | `type` is `text` (the default), `json`, `arrayBuffer` or `stream`. Returns `null` for missing and expired keys. `cacheTtl` is validated (at least 30) and ignored: reads are never cached. |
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

## Consistency

KV on Cloudflare is eventually consistent: a write can take 60 seconds or more to be visible in other locations. In Lavoratore, each key is owned by a single Durable Object, so KV is **strongly consistent**: a read or list started after a write completed, from any thread and any Watt instance, sees it. Applications written for Cloudflare are not affected, since they cannot rely on stale reads.

Writes are acknowledged once they are committed and, with a replica, replicated, as for any Durable Object.

## Expiration

Keys expire at their `expiration`, in seconds since the epoch:

- Expired keys are never returned: reads and lists skip them as soon as they expire.
- Each object schedules an [alarm](durable-objects.md#alarms) at its earliest expiration, which deletes the expired keys and moves to the next expiration. Expired keys use storage until then.

## Sharding

By default, a namespace is one Durable Object, which serves all its keys from one thread of one Watt instance. Its throughput is the throughput of a single SQLite database: plenty for most namespaces, since every operation is a short query, but every call goes through one thread.

Set `shards` to spread a namespace over several objects, which are placed across the threads and the Watt instances like any other object:

```json
{
  "lavoratore": {
    "kvNamespaces": { "SESSIONS": { "id": "sessions", "shards": 16 } }
  }
}
```

- Each key belongs to one shard, chosen by the FNV-1a hash of the key. `get()`, `put()` and `delete()` reach one shard, and bulk reads one call per shard involved.
- `list()` queries all the shards in parallel and merges their keys, so it costs one call per shard: prefer few shards for namespaces which are mostly listed.
- The number of shards **cannot be changed** once the namespace has data: keys would be looked up in the wrong shard. Calls to a shard written with a different number of shards fail with `The KV namespace was created with N shards, and its number of shards cannot be changed.` To change it, [export](#importing-and-exporting) the namespace, and import it in a namespace with a new `id`.

One object per namespace is the default because it keeps `list()` a single query, and because a namespace which is a bottleneck can be sharded from the start.

## Namespaces of other applications

Set `application` to bind a namespace hosted by another Lavoratore application of the same Watt runtime. The hosting application must declare the namespace too, with the same `id`:

```json
{
  "lavoratore": {
    "kvNamespaces": {
      "CACHE": { "id": "0f2ac74b498b48028cb68387c421e279", "application": "api" }
    }
  }
}
```

The objects are hosted, and their storage owned, by the hosting application. As for [Durable Objects](durable-objects.md#using-classes-of-other-applications), both applications must use the same `durableObjects.secret`, and the same `shards`.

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
- Existing keys are overwritten. The entries are written in batches of up to 1000 entries, or 25 MiB, each atomic in its shard, so a failed import can leave some of the batches written: import the file again.
- `exportKV()` returns every key which has not expired, in order, with its value in base64 (`"base64": true`), its `expiration` and its `metadata`.

## Limitations

- KV is served by Durable Objects, so a namespace, or a shard, is unavailable when its object is, i.e. while its owner changes, and when its member is dead with the `wait` orphan policy.
- `cacheTtl` is ignored, and `cacheStatus` is always `null`.
- Values are buffered in memory: `ReadableStream` values are read completely before they are written, and `stream` reads return a stream over the value.
- The internal class counts towards the `lavoratore_do_*` [metrics](durable-objects.md#metrics) with the namespace label `$lavoratore:kv`. Its objects have the limits of the other objects, except `maxRowBytes`, which is raised to fit 25 MiB values. In particular, a shard with more than `maxQueuedEvents` calls waiting rejects new ones as overloaded: shard busy namespaces.
