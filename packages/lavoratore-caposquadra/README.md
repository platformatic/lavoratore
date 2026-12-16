# @platformatic/lavoratore-caposquadra

Runs the coordinator members, the alarm schedulers and the rebalancer of all the [`@platformatic/lavoratore`](https://github.com/platformatic/lavoratore/tree/main/packages/lavoratore) applications of a Watt instance, when their Durable Objects use the `coordinator` placement.

It runs as its own Watt application, with no HTTP server and the `management` grant. See [lavoratore-caposquadra](https://github.com/platformatic/lavoratore/blob/main/docs/durable-objects.md#lavoratore-caposquadra).

```json
{ "id": "lavoratore-caposquadra", "path": "./caposquadra", "management": true }
```

```json
{
  "$schema": "https://schemas.platformatic.dev/@platformatic/lavoratore-caposquadra/0.17.0.json",
  "caposquadra": { "commandTimeout": 2000 }
}
```

- **`caposquadra.commandTimeout`**: Milliseconds after which a Valkey command fails. Default: `2000`.

## License

Apache 2.0
