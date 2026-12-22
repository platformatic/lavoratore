# Lavoratore

Lavoratore runs [Cloudflare Workers](https://developers.cloudflare.com/workers/) and Durable Objects on Node.js inside [Platformatic Watt](https://docs.platformatic.dev/). It understands the Workers handler interface and can read your existing Wrangler configuration.

> **Run only trusted code.** Workers, including dynamically loaded Workers, have access to Node.js APIs such as the file system and network. Lavoratore does not sandbox them.

## Quick start

With Node.js 24.15 or later, start in an empty directory.

```sh
npm init -y
npm pkg set type=module
npm install wattpm @platformatic/lavoratore
```

Create `worker.js`.

```js
export default {
  fetch () {
    return new Response('Hello from Lavoratore!')
  }
}
```

Add a `watt.json` in the same directory.

```json
{
  "module": "@platformatic/lavoratore",
  "server": { "port": 3042 },
  "lavoratore": { "main": "worker.js" }
}
```

Run `npx wattpm start` and open [http://127.0.0.1:3042](http://127.0.0.1:3042). You should see `Hello from Lavoratore!`.

Already have a Worker? See [how to use your Wrangler configuration](docs/overview.md#wrangler-configuration).

## Supported features

- [Workers](docs/overview.md) can export `fetch` and `scheduled` handlers or extend `WorkerEntrypoint`. Lavoratore supports cron triggers, WebSockets, dynamic Workers and service bindings with [Cap'n Web](https://github.com/cloudflare/capnweb) RPC.
- [Durable Objects](docs/durable-objects.md) use SQLite and support alarms, migrations, Wrangler `exports` and WebSocket hibernation. Run them on one Watt instance or coordinate several instances with Valkey. Replicate their data to Postgres or S3.
- [R2](docs/r2.md) uses S3-compatible buckets and supports ranges, conditional requests, checksums and multipart uploads.
- [Workers KV](docs/kv.md) uses SQLite on a single instance or Postgres or Valkey across instances. Large values can go in S3.
- [Queues](docs/queues.md) use Durable Objects for storage and support batching, retries, delays and dead letter queues.

See the [configuration reference](docs/configuration.md) for all options. The [Kubernetes guide](docs/deployment.md) walks through deploying a Worker with Durable Objects across multiple pods, with or without Platformatic Intelligent Command Center (ICC).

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

To run the integration tests locally, set the variables for the services you have available. Use dedicated test databases and buckets.

- `PLT_TESTS_VALKEY_URL` points to Valkey for the multi-instance tests on Linux.
- `PLT_TESTS_POSTGRES_URL` points to Postgres for the Postgres-backed tests.
- `PLT_TESTS_S3_URL` points to an S3-compatible store for the replication and R2 tests. For example, use `s3://lavoratore-tests/replicas?endpoint=http://127.0.0.1:9000&region=us-east-1` with `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`.

See the [CI workflow](.github/workflows/ci.yml) for the Docker commands. When submitting a pull request, include a test for any new behavior or bug fix and update the relevant documentation.

To report a security issue privately, follow the [security policy](SECURITY.md).

## Release

The three packages are published publicly on npm under `@platformatic`, all with the same
version, by the [Publish release](.github/workflows/publish.yml) workflow. Run it from the Actions tab on `main`,
with the version to release (a version number, or `patch`, `minor` or `major`) and whether it is a prerelease. It:

1. Checks that the `CI` workflow passed on the commit being released.
2. Runs [`scripts/bump-version.js`](scripts/bump-version.js), which bumps the root `package.json` and every package to
   the new version, updates the deployment example, regenerates the schemas and the types, and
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

[Apache 2.0](LICENSE). See [NOTICE](NOTICE) for attribution.
