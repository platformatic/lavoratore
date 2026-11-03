# @platformatic/lavoratore

Platformatic capability for running Workers inside Watt. It is compatible with the handler interface and the Wrangler configuration of [Cloudflare Workers](https://developers.cloudflare.com/workers/).

Workers using the `export default { fetch, scheduled }` interface, or a class extending `WorkerEntrypoint`, run inside the Watt thread on Node.js. The entrypoint, variables, cron triggers and service bindings can be set in the application configuration file or in an optional Wrangler configuration file. Service bindings are mapped to other Watt applications and support [Cap'n Web](https://github.com/cloudflare/capnweb) RPC between Workers. Workers can create dynamic Workers at runtime via the Worker Loader binding.

Durable Objects are supported, with SQLite storage, alarms and migrations, on a single Watt instance or across several with Valkey, and can be replicated to Postgres. The limits of Cloudflare's SQLite-backed Durable Objects are enforced by default. See [Durable Objects](docs/durable-objects.md).

## Install

Lavoratore requires Node.js 24.15 or later.

```bash
npm install @platformatic/lavoratore
```

## Configuration

See the [overview](docs/overview.md), [Durable Objects](docs/durable-objects.md) and the [configuration reference](docs/configuration.md).

## Development

The repository is a pnpm workspace:

- [`packages/lavoratore`](packages/lavoratore): the capability.
- [`packages/lavoratore-replication`](packages/lavoratore-replication): the replication of Durable Objects.
- [`packages/lavoratore-caposquadra`](packages/lavoratore-caposquadra): the coordinator members and alarm schedulers of a Watt instance.

```bash
pnpm install
pnpm test
pnpm lint
```

The multi-instance tests run when `PLT_TESTS_VALKEY_URL` points to a Valkey server, on Linux.

## License

Apache 2.0
