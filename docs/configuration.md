# Configuration

Platformatic Lavoratore is configured through a configuration file. It supports environment variables as setting values with [configuration placeholders](https://docs.platformatic.dev/docs/reference/service/configuration#environment-variable-placeholders).

## `application`

Supported object properties:

- **`basePath`**: Service proxy base path when exposing this application in a [gateway](https://docs.platformatic.dev/docs/reference/gateway/configuration) with the `proxy` property. If not specified, the application is exposed on `/$ID` (where `$ID` is the application ID), or on a value specified in application code via `platformatic.setBasePath()`.
- **`outputDirectory`**: Subdirectory Platformatic includes in deployments.
- **`include`**: Paths to include when deploying the application.
- **`commands`**: Object specifying commands to manage the application:
  - **`install`**: Command to install application dependencies. Default: `npm ci --omit-dev`.
  - **`build`**: Command to build the application, for instance to compile a TypeScript Worker.
  - **`development`**: Command to start the application in development mode, instead of running the Worker in Watt.
  - **`production`**: Command to start the application in production mode, instead of running the Worker in Watt.
- **`changeDirectoryBeforeExecution`**: If `true`, change the current working directory to the application root before running any of the commands above. Default: `false`.
- **`preferLocalCommands`**: If `true`, resolve non-absolute commands from the application's `node_modules/.bin` before checking the current working directory. Default: `true`.

## `lavoratore`

Configures the Worker.

Supported object properties:

- **`configFile`**: Path of the Wrangler configuration file, relative to the application root. Defaults to the first of `wrangler.json`, `wrangler.jsonc` and `wrangler.toml` found, if any.
- **`environment`**: The [Wrangler environment](https://developers.cloudflare.com/workers/wrangler/environments/) to use. As in Wrangler, bindings and `vars` are not inherited from the top level configuration.
- **`main`**: The Worker entrypoint, relative to the application root. Overrides `main` from the Wrangler configuration file. When missing in both, it is [autodetected](overview.md#entrypoint).
- **`vars`**: Additional variables exposed via the `env` object. They take precedence over `vars` from the Wrangler configuration file and `.dev.vars`.
- **`services`**: Service bindings, as an object mapping the binding name to the ID of a Watt application, or to an object with the `service` (the application ID) and `entrypoint` (a named entrypoint for [RPC](overview.md#rpc-between-workers)) properties. Merged with `services` from the Wrangler configuration file, taking precedence.
- **`r2Buckets`**: [R2](r2.md) bucket bindings, as an object mapping the binding name to the URL of an S3 or S3-compatible bucket, i.e. `s3://bucket/prefix?endpoint=http://127.0.0.1:9000&region=us-east-1`. Credentials come from the AWS environment variables, files and roles. Merged with `r2_buckets` from the Wrangler configuration file, taking precedence: the bindings declared only there use the S3 bucket named `bucket_name`.
- **`workerLoaders`**: Names of the [Worker Loader](overview.md#dynamic-workers) bindings. Merged with `worker_loaders` from the Wrangler configuration file.
- **`dynamicWorkerIdleTimeout`**: Milliseconds after which an idle [dynamic Worker](overview.md#dynamic-workers) with no requests in flight is stopped. `0` disables it. Default: `60000`.
- **`crons`**: Cron expressions which invoke the `scheduled` handler. Overrides `triggers.crons` from the Wrangler configuration file.
- **`rules`**: [Module rules](overview.md#modules) in the Wrangler format, an array of objects with `type` (`CompiledWasm`, `Text` or `Data`; the other types are accepted and ignored), `globs` and the optional `fallthrough`. Overrides `rules` from the Wrangler configuration file.
- **`kvNamespaces`**: [KV namespace](kv.md) bindings, as an object mapping the binding name to the ID of the namespace, or to an object with the `id` property. Merged with `kv_namespaces` from the Wrangler configuration file, taking precedence. Default ID: the `id` in the Wrangler configuration file, or the binding name.
- **`kv`**: Configures the [store of the KV namespaces](kv.md#stores). Supported object properties:
  - **`store`**: The store of the namespaces of every Watt instance: a Postgres URL, with the `schema` and `tablePrefix` query parameters (`public` and `plt_kv` by default), or a [Valkey](kv.md#valkey) URL (`redis://` or `rediss://`), with the `keyPrefix` query parameter (`plt:kv` by default). When missing or empty, the namespaces are stored in SQLite in `path`.
  - **`path`**: The folder of the SQLite databases, relative to the application root. Default: `.lavoratore/kv`.
  - **`blobs`**: An S3 URL storing the values larger than `blobThreshold`, with the `region`, `endpoint` and `forcePathStyle` query parameters. Requires a Postgres or Valkey `store`. When missing or empty, every value is stored in the store.
  - **`blobThreshold`**: The size in bytes above which values are stored in `blobs`. Default: `1048576` with Postgres, `65536` with Valkey.
  - **`cache`**: `false`, `true` or `{ ttl, maxBytes }`: the [cache](kv.md#caching) of each thread, with the TTL in seconds of the reads which do not set `cacheTtl` (default `60`) and its size in bytes (default `67108864`). Default: enabled with Postgres and Valkey, disabled with SQLite.
  - **`sweepInterval`**: Milliseconds between the deletions of the expired entries, `0` to disable them. Default: `60000`.
- **`durableObjects`**: Configures [Durable Objects](durable-objects.md). Supported object properties:
  - **`bindings`**: Namespace bindings, as an object mapping the binding name to a class name exported by this application, or to an object with the `className` and `application` (the ID of the Watt application exporting the class) properties. Merged with `durable_objects.bindings` from the Wrangler configuration file, taking precedence.
  - **`migrations`**: The migrations creating, renaming and deleting the classes exported by this application, in the [Wrangler format](https://developers.cloudflare.com/durable-objects/reference/durable-objects-migrations/). Overrides `migrations` and the Durable Object `exports` from the Wrangler configuration file (see [exports](durable-objects.md#exports)).
  - **`storage.path`**: The folder storing the object databases and the registry, relative to the application root. Default: `.lavoratore/durable-objects`.
  - **`storage.replica`**: The URL every object is replicated to (see [replication](durable-objects.md#replication)): a Postgres URL, whose `schema` and `tablePrefix` query parameters set where the tables are created, or an S3 URL, `s3://bucket/prefix`.
  - **`storage.replication`**: The ID of the application running `@platformatic/lavoratore-replication`. Default: `lavoratore-replication`.
  - **`storage.confirmation`**: What confirms a write of a replicated object: `replica`, its upload to the replica, or `followers`, another Watt instance which saved it or its upload, whichever comes first (see [confirming writes on a follower](durable-objects.md#confirming-writes-on-a-follower)). Experimental. Requires a Postgres `storage.replica`, the `coordinator` placement, and the switch of the application to be on. Default: `replica`.
  - **`storage.followers`**: The limits of the confirmation on a follower. Supported object properties:
    - **`maxFileSize`**: The largest changes of a turn, in bytes, which are sent to the follower: larger ones wait for the replica. Default: `16777216`.
    - **`maxPending`**: The changes of one object, in bytes, its follower holds while they are not uploaded: past it, the writes wait for the replica. Default: `67108864`.
  - **`placement.type`**: How objects are placed. `local` places them on the workers of the application in the current process. `coordinator` places them across all the Watt instances running the application, using Valkey (see [running on multiple instances](durable-objects.md#running-on-multiple-instances)). Default: `local`.
  - **`placement.leaseTtl`**: Milliseconds after which the lease of an object expires if its owner thread stops renewing it. Default: `10000`.
  - **`placement.redis`**: The URL of the Valkey (or Redis) server. Required by the `coordinator` placement.
  - **`placement.keyPrefix`**: The prefix of the Valkey keys. The application ID is appended to it. Default: `lavoratore`.
  - **`placement.memberId`**: The stable identity of this Watt instance. With local storage it must not change across restarts, i.e. the name of a StatefulSet pod. Default: the hostname.
  - **`placement.address`**: The URL other Watt instances use to reach this one, i.e. `ws://objects-0.objects:3043`. HTTP URLs are accepted. Default: the first external IPv4 address of the host, the pod IP in Kubernetes, and `placement.listen.port`; the hostname when there is no such address. Set it on hosts with several network interfaces or on IPv6-only clusters.
  - **`placement.listen`**: The `host` and `port` of the internal listener for the traffic between Watt instances, which every worker of the application binds. It must not be exposed publicly. Default: `{ "host": "0.0.0.0", "port": 3043 }`.
  - **`placement.connectTimeout`**: Milliseconds to connect to another Watt instance. A call whose connection times out is retried like any call which did not reach the object, so this bounds the calls to an instance which died until its record expires after `placement.ttl`. Default: `2000`.
  - **`placement.strategy`**: How the Watt instance hosting a new object is chosen, among those hosting its class (see [deployments](durable-objects.md#deployments)): `least-loaded`, `round-robin` or `random`. Default: `least-loaded`.
  - **`placement.caposquadra`**: The ID of the application running `@platformatic/lavoratore-caposquadra` (see [lavoratore-caposquadra](durable-objects.md#lavoratore-caposquadra)). When set, the application must exist. Default: `lavoratore-caposquadra`, used when the Watt instance has it.
  - **`placement.ttl`**: Seconds after which a Watt instance which stopped refreshing its record is considered dead. Default: `30`.
  - **`placement.orphanPolicy`**: What happens to the objects of a dead Watt instance. `wait` makes them unavailable until it comes back. `reassign` moves them to another instance, **with empty storage**. `restore` moves them to another instance, which restores them from the replica. Default: `restore` with `storage.replica`, `wait` otherwise.
  - **`placement.drainOnStop`**: Whether a stopping Watt instance moves its objects to the other instances, which restore them from the replica, instead of leaving them until its record expires (see [draining a member](durable-objects.md#draining-a-member)). Requires `storage.replica`. Default: `true`.
  - **`placement.drainTimeout`**: Milliseconds a stopping Watt instance spends moving its objects, after which it stops with the objects left. Keep it below the graceful shutdown timeout of the runtime. Default: `10000`.
  - **`placement.objectsIndex`**: Whether the objects of each class are indexed in Valkey, by name, to be listed and searched without asking every Watt instance (see [listing the objects of a class](durable-objects.md#listing-the-objects-of-a-class)). The index takes some hundreds of bytes of Valkey per object which was ever activated: turn it off for an application with more objects than its Valkey should hold. Default: `true`.
  - **`placement.staged`**: Whether the Watt instance starts staged, i.e. receives no objects until it is promoted. A deployment context which says that the version is staged stages it whatever this says (see [deployments and promotion](durable-objects.md#deployments-and-promotion)). Default: `false`.
  - **`placement.promoted`**: Deprecated, use `placement.staged`, which says the opposite. Whether the Watt instance receives objects. A staged deployment starts with `false`, and is promoted with the `plt:lavoratore:promote` message (see [deployments and promotion](durable-objects.md#deployments-and-promotion)). Default: `true`.
  - **`placement.rebalance`**: How the objects are moved between the Watt instances to spread them evenly, and away from the draining ones and the older deployments (see [rebalancing](durable-objects.md#rebalancing)). Requires `storage.replica`. Supported object properties:
    - **`enabled`**: Whether the objects are rebalanced. Default: `true` with `storage.replica`.
    - **`policy`**: The policy which plans the moves. `even` spreads the objects of each class by their number. `load` also spreads the load of the objects in use, i.e. the CPU time of their events, see [rebalancing by load](durable-objects.md#rebalancing-by-load). Default: `even`.
    - **`interval`**: Milliseconds between two rounds of moves. Default: `30000`.
    - **`tolerance`**: The share of the mean number of objects per instance within which the instances are left alone. It is counted for each class on its own. With the `load` policy it applies to the mean load per instance too, again for each class. Default: `0.2`.
    - **`maxMovesPerRound`**: The objects moved per round, for all the classes together. Default: `20`.
    - **`minMembers`**: The number of live instances below which nothing is rebalanced. Default: `2`.
    - **`cooldown`**: Milliseconds after a move during which the object is not moved again by the rebalancer. Default: `300000`.
    - **`busyUtilization`**: The event loop utilization of its busiest thread above which a Watt instance is busy, see [busy Watt instances](durable-objects.md#busy-watt-instances). A busy instance, or one whose utilization is not known, receives no object in use from the rebalancer, and is avoided by the drains. Default: `0.8`.
    - **`minLoad`**: With the `load` policy, the difference of load between two Watt instances for a class, in cores, below which they are left alone. Default: `0.05`.
    - **`activeObjects`**: What balancing the Watt instances does with the objects in memory, whose move restores them from the replica and closes their WebSockets. `move` moves them after the others, `idle` leaves in place those with an event in flight or an open WebSocket, `keep` leaves them all in place. The source checks activity again before each move. An object that becomes busy during handoff can still move. The objects of the instances which are draining, not promoted or of an older deployment always move. Default: `idle`.
  - **`limits`**: The limits of each object, which are those of SQLite-backed Durable Objects on Cloudflare by default (see [limits](durable-objects.md#limits)). `false` disables them all, and `null` disables one.
    - **`maxStorageBytes`**: Bytes of storage of an object. Default: 10 GiB.
    - **`maxValueBytes`**: Bytes of a key plus its value in the key-value API. Default: 2 MiB.
    - **`maxRowBytes`**: Bytes of a row, string or BLOB in SQL. Default: 2 MiB.
    - **`maxStatementLength`**: Bytes of an SQL statement. Default: 100 KiB.
    - **`maxBoundParameters`**: Bound parameters of an SQL statement. Default: `100`.
    - **`maxColumns`**: Columns of an SQL table, index, view or result. Default: `100`.
    - **`maxFunctionArguments`**: Arguments of an SQL function. Default: `32`.
    - **`maxLikePatternLength`**: Bytes of an SQL `LIKE` or `GLOB` pattern. Default: `50`.
    - **`maxQueuedEvents`**: Events waiting at the input gate of an object, after which new events fail as overloaded. Default: `1000`.
    - **`maxQueueTime`**: Milliseconds after which an object whose oldest waiting event has waited longer rejects new events as overloaded. Default: `30000`.
  - **`apply`**: Who applies the renames, deletions and creations again of the classes declared in the exports: `command` is `wattpm <application>:durable-objects:apply`, run once per deployment before its rollout, `start` is the first Watt instance which starts with the configuration (see [applying the changes](durable-objects.md#applying-the-changes)). Default: `start` with the `local` placement; the `coordinator` placement only allows `command`. Applications using migrations need no command until a deployment uses the exports.
  - **`catalogRefreshInterval`**: Milliseconds between two reads of the catalog of the namespaces, by which Watt instances learn about the classes renamed and deleted by newer deployments (see [exports](durable-objects.md#exports)). Default: `10000`.
  - **`idleTimeout`**: Milliseconds of inactivity, with no calls in flight, after which an object is evicted from memory. Default: `70000`.
  - **`dormantTimeout`**: Milliseconds for which a thread keeps the lease of an object after it evicted it from memory. Until then the object is dormant: a call which wakes it on that thread after a clean eviction skips the acquisition of the lease and the verification of the replica (with followers configured, the choice of the follower can still read both). A move or a drain of the member releases the lease. `0` releases the lease at the eviction. Default: `60000`.
  - **`maxDormantObjects`**: Evicted objects each thread keeps the lease of. Past it, the lease of the one evicted first is released. Default: `10000`.
  - **`memory`**: The objects each thread keeps in memory, see [the objects in memory](durable-objects.md#the-objects-in-memory).
    - **`maxObjects`**: Objects in memory of each thread. Past it the idle objects used least recently are evicted. Default: no cap.
    - **`pressure`**: Fraction of the memory limit of the container above which each thread keeps a tenth fewer objects than it holds, and again while the memory keeps growing; the cap is raised again while the memory does not grow. An activation with no idle object to evict then fails as overloaded. `null` disables it, and so does a container without a memory limit. Default: `0.8`.
    - **`checkInterval`**: Milliseconds between two reads of the memory. Default: `1000`.
  - **`secret`**: The secret used to derive and validate object IDs. When missing, IDs are derived from the application ID, so they can be forged by anyone who knows it. Applications sharing namespaces must use the same secret. With the `coordinator` placement, it also authenticates the connections between Watt instances.

- **`queues`**: Configures [Queues](queues.md). Supported object properties:
  - **`producers`**: Producer bindings, as an object mapping the binding name to the name of a queue, or to an object with the `queue` and `deliveryDelay` (seconds, up to 43200) properties. Merged with `queues.producers` from the Wrangler configuration file, taking precedence.
  - **`consumers`**: The queues consumed by the `queue` handler, as an array of objects with the `queue`, `maxBatchSize` (default `10`, up to `100`), `maxBatchTimeout` (seconds, default `5`, up to `60`), `maxRetries` (default `3`, up to `100`), `retryDelay` (seconds, default `0`, up to `43200`), `maxConcurrency` (up to `250`, the default), `deadLetterQueue` and `paused` properties. Merged with `queues.consumers` from the Wrangler configuration file, whose options they override.
  - **`applications`**: Maps the name of a queue to the ID of the application consuming, and storing, it. Queues which are not listed are stored by this application.
  - **`messageRetentionPeriod`**: Seconds after which the messages of the queues stored by this application are deleted. Default: `345600` (4 days), between `60` and `1209600`.

## `logger`

Configures the `logger`. See [runtime logger](https://docs.platformatic.dev/docs/reference/runtime/configuration#logger).

## `server`

Configures the HTTP server. See [runtime server](https://docs.platformatic.dev/docs/reference/runtime/configuration#server).

`server.http2` is not supported.

## `watch`

Manages watching of the application. See [application watch](https://docs.platformatic.dev/docs/reference/service/configuration#watch). By default the `.wrangler` and `.lavoratore` folders are ignored.
