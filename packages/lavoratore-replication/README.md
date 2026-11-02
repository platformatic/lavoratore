# @platformatic/lavoratore-replication

Replicates the Durable Objects of [`@platformatic/lavoratore`](../lavoratore) applications to Postgres, using [sqlite-js-stream](https://github.com/platformatic/sqlite-js-stream).

It runs as its own Watt application, with no HTTP server, and serves all the Lavoratore applications of the Watt instance from one thread. See [replication](../../docs/durable-objects.md#replication).

```json
{
  "$schema": "https://schemas.platformatic.dev/@platformatic/lavoratore-replication/0.1.0.json",
  "replication": { "snapshotTxids": 1000, "snapshotInterval": 86400000 }
}
```

- **`replication.snapshotTxids`**: Number of transactions after which a database is snapshotted. Default: `1000`.
- **`replication.snapshotInterval`**: Milliseconds after which a database which changed is snapshotted. Default: `86400000`.

## License

Apache 2.0
