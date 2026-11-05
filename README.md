# @platformatic/lavoratore

Platformatic capability for running Workers inside Watt. It is compatible with the handler interface and the Wrangler configuration of [Cloudflare Workers](https://developers.cloudflare.com/workers/).

Workers using the `export default { fetch, scheduled }` interface, or a class extending `WorkerEntrypoint`, run inside the Watt thread on Node.js. The entrypoint, variables, cron triggers and service bindings can be set in the application configuration file or in an optional Wrangler configuration file. Service bindings are mapped to other Watt applications and support [Cap'n Web](https://github.com/cloudflare/capnweb) RPC between Workers. Workers can create dynamic Workers at runtime via the Worker Loader binding, and accept and open WebSockets.

Durable Objects are supported, with SQLite storage, alarms, migrations and WebSockets with the Hibernation API, on a single Watt instance or across several with Valkey, and can be replicated to Postgres or S3. The limits of Cloudflare's SQLite-backed Durable Objects are enforced by default. See [Durable Objects](docs/durable-objects.md).

R2 bindings are supported, backed by S3 or S3-compatible buckets, with ranges, conditional requests, checksums and multipart uploads. See [R2](docs/r2.md).

## Install

Lavoratore requires Node.js 24.15 or later.

```bash
npm install @platformatic/lavoratore
```

## Configuration

See the [overview](docs/overview.md), [Durable Objects](docs/durable-objects.md), [R2](docs/r2.md) and the [configuration reference](docs/configuration.md).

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

The multi-instance tests run when `PLT_TESTS_VALKEY_URL` points to a Valkey server, on Linux. The S3 replication and R2 tests run when `PLT_TESTS_S3_URL` points to an S3-compatible store, i.e. `s3://lavoratore-tests/replicas?endpoint=http://127.0.0.1:9000`, with the credentials in `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`.

## Release

The packages are published on npm as restricted packages of the `@platformatic` organization, by the
[Publish](.github/workflows/publish.yml) workflow. Run it from the Actions tab with the version bump to apply
(`patch`, `minor` or `major`): it runs the CI, bumps every package to the same version, regenerates the schemas
and the types, commits and tags `v<version>` on `main`, and publishes with `pnpm -r publish`.

The workflow authenticates to npm with [trusted publishing](https://docs.npmjs.com/trusted-publishers), so each
package must have this repository and the `publish.yml` workflow configured as its trusted publisher on npm. The
first version of a package has to be published by hand, since trusted publishers can only be configured on an
existing package: `pnpm -r publish --access restricted` from a checkout of the tag.

## License

Apache 2.0
