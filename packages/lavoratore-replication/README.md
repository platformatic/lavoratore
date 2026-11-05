# @platformatic/lavoratore-replication

Replicates the Durable Objects of [`@platformatic/lavoratore`](https://github.com/platformatic/lavoratore/tree/main/packages/lavoratore) applications to Postgres or S3, using [sqlite-js-stream](https://github.com/platformatic/sqlite-js-stream).

It runs as its own Watt application, with no HTTP server, and serves all the Lavoratore applications of the Watt instance from one thread. See [replication](https://github.com/platformatic/lavoratore/blob/main/docs/durable-objects.md#replication).

```json
{
  "$schema": "https://schemas.platformatic.dev/@platformatic/lavoratore-replication/0.3.0.json",
  "replication": { "snapshotTxids": 1000, "snapshotInterval": 86400000, "retention": true }
}
```

- **`replication.snapshotTxids`**: Number of transactions after which a database is snapshotted. Default: `1000`.
- **`replication.snapshotInterval`**: Milliseconds after which a database which changed is snapshotted. Default: `86400000`.
- **`replication.retention`**: Whether to delete the files which are not needed to restore the latest snapshot. Default: `true` with Postgres replicas, `false` with S3 replicas, whose deletions are not fenced. See [replication](https://github.com/platformatic/lavoratore/blob/main/docs/durable-objects.md#replication).

## License

Apache 2.0
