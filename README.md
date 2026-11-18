# @platformatic/lavoratore

Platformatic capability for running Workers inside Watt. It is compatible with the handler interface and the Wrangler configuration of [Cloudflare Workers](https://developers.cloudflare.com/workers/).

Workers using the `export default { fetch, scheduled }` interface, or a class extending `WorkerEntrypoint`, run inside the Watt thread on Node.js. The entrypoint, variables, cron triggers and service bindings can be set in the application configuration file or in an optional Wrangler configuration file. Service bindings are mapped to other Watt applications and support [Cap'n Web](https://github.com/cloudflare/capnweb) RPC between Workers. Workers can create dynamic Workers at runtime via the Worker Loader binding, and accept and open WebSockets.

Durable Objects are supported, with SQLite storage, alarms, migrations or the Wrangler `exports`, and WebSockets with the Hibernation API, on a single Watt instance or across several with Valkey, and can be replicated to Postgres or S3. The limits of Cloudflare's SQLite-backed Durable Objects are enforced by default. See [Durable Objects](docs/durable-objects.md).

R2 bindings are supported, backed by S3 or S3-compatible buckets, with ranges, conditional requests, checksums and multipart uploads. See [R2](docs/r2.md).

Workers KV namespaces are supported, stored in SQLite on a single Watt instance, or in Postgres or Valkey (optionally with large values in S3) across several, with a per-thread read cache invalidated on every write, by client side caching with Valkey. See [Workers KV](docs/kv.md).

Queues are supported, with batching, retries, delays and dead letter queues, stored by Durable Objects so they inherit their placement, replication and failover. See [Queues](docs/queues.md).

## Install

Lavoratore requires Node.js 24.15 or later.

```bash
npm install @platformatic/lavoratore
```

The packages are private: installing them needs an npm account, or token, with access to the `@platformatic` organization.

## Configuration

See the [overview](docs/overview.md), [Durable Objects](docs/durable-objects.md), [Workers KV](docs/kv.md), [R2](docs/r2.md), [Queues](docs/queues.md) and the [configuration reference](docs/configuration.md). [Running a Worker project on Kubernetes](docs/deployment.md) shows how to set up a project with Durable Objects on several pods, with and without ICC.

## Development

The repository is a pnpm workspace:

- [`packages/lavoratore`](packages/lavoratore): the capability.
- [`packages/lavoratore-replication`](packages/lavoratore-replication): the replication of Durable Objects.
- [`packages/lavoratore-caposquadra`](packages/lavoratore-caposquadra): the coordinator members, alarm schedulers and rebalancer of a Watt instance.

```bash
pnpm install
pnpm test
pnpm lint
```

The multi-instance tests run when `PLT_TESTS_VALKEY_URL` points to a Valkey server, on Linux. The S3 replication and R2 tests run when `PLT_TESTS_S3_URL` points to an S3-compatible store, i.e. `s3://lavoratore-tests/replicas?endpoint=http://127.0.0.1:9000`, with the credentials in `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`.

## Release

The packages are published on npm as restricted packages of the `@platformatic` organization, all with the same
version, by the [Publish release](.github/workflows/publish.yml) workflow. Run it from the Actions tab on `main`,
with the version to release (a version number, or `patch`, `minor` or `major`) and whether it is a prerelease. It:

1. Checks that the `CI` workflow passed on the commit being released.
2. Runs [`scripts/bump-version.js`](scripts/bump-version.js), which bumps the root `package.json` and every package to
   the new version, updates the `$schema` URLs in the READMEs and the docs, regenerates the schemas and the types, and
   commits `chore: Bumped vX.Y.Z.`. The commit is pushed to the branch.
3. Stages the packages on npm with `pnpm -r stage publish`, with the `latest` tag, or `next` for prereleases. Staged
   versions go live once a maintainer approves them on npm. `workspace:*` dependencies are published as the exact
   version, so `@platformatic/lavoratore-caposquadra` always depends on the `@platformatic/lavoratore` it was released
   with.
4. Drafts the release notes with [`@matteo.collina/release-notes`](https://www.npmjs.com/package/@matteo.collina/release-notes),
   which creates the `vX.Y.Z` tag, and publishes the GitHub release.

The workflow runs in the `main` environment and authenticates to npm with
[trusted publishing](https://docs.npmjs.com/trusted-publishers), so each package must have this repository and the
`publish.yml` workflow configured as its trusted publisher on npm.

## License

Apache 2.0
