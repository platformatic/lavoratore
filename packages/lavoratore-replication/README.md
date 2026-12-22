# @platformatic/lavoratore-replication

Replicates the Durable Objects of [`@platformatic/lavoratore`](https://github.com/platformatic/lavoratore/tree/main/packages/lavoratore) applications to Postgres or S3, using [sqlite-js-stream](https://github.com/platformatic/sqlite-js-stream).

It runs as its own Watt application, with no HTTP server, and serves all the Lavoratore applications of the Watt instance from one thread. See [replication](https://github.com/platformatic/lavoratore/blob/main/docs/durable-objects.md#replication).

```json
{
  "module": "@platformatic/lavoratore-replication",
  "replication": { "snapshotTxids": 1000, "snapshotInterval": 86400000, "retention": true }
}
```

- **`replication.snapshotTxids`**: Number of transactions after which a database is snapshotted. Default: `1000`.
- **`replication.snapshotInterval`**: Milliseconds after which a database which changed is snapshotted. Default: `86400000`.
- **`replication.retention`**: Whether to delete the files which are not needed to restore the latest snapshot. Default: `true` with Postgres replicas, `false` with S3 replicas, whose deletions are not fenced. See [replication](https://github.com/platformatic/lavoratore/blob/main/docs/durable-objects.md#replication).
- **`replication.maxReleaseSnapshots`**: Number of databases which may wait open, after their Durable Object left the memory, for the snapshot taken when a database is released. Past it a database is closed as soon as its last changes are uploaded, without that snapshot: nothing is lost, and its restore reads the transactions since its previous snapshot. With `0` no snapshot is taken at the release. Default: `100`.
- **`replication.maxRestoreBytes`**: Bytes of the databases being restored on the Watt instance above which it takes no more Durable Objects which it would have to restore at once, i.e. the objects in use moved by the rebalancer or by a drain: they stay where they are until restores end. The restores an event starts are counted and never delayed. A database larger than the limit, or whose size is not known, is restored alone. Default: `0`, no limit. See [limiting the restores](https://github.com/platformatic/lavoratore/blob/main/docs/durable-objects.md#limiting-the-restores).
- **`replication.pagedRestore`**: How large databases are restored page by page, on demand, with [`@platformatic/sqlite-js-stream-paged-vfs`](https://github.com/platformatic/sqlite-js-stream/tree/main/packages/sqlite-js-stream-paged-vfs). See [restoring large objects](https://github.com/platformatic/lavoratore/blob/main/docs/durable-objects.md#restoring-large-objects).
  - **`enabled`**: Whether to restore large databases page by page. Default: `true`.
  - **`minSize`**: Size of the replica files to read, in bytes, from which a database is restored page by page. Default: `67108864` (64 MiB).
  - **`readAhead`**: Number of pages read with each page a query waits for. Default: `32`.
  - **`timeout`**: Milliseconds a query waits for a page before failing, which resets the object. Default: `30000`.

## License

Apache 2.0
