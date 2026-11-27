# @platformatic/lavoratore

[Platformatic Watt](https://docs.platformatic.dev/) capability for running Workers on Node.js. It is compatible with the handler interface and the Wrangler configuration of [Cloudflare Workers](https://developers.cloudflare.com/workers/).

Workers using the `export default { fetch, scheduled }` interface, or a class extending `WorkerEntrypoint` from `cloudflare:workers`, run inside the Watt thread, with no additional processes or network hops. The entrypoint, variables, cron triggers and service bindings can be set in the application configuration file or in an optional Wrangler configuration file. Service bindings are mapped to other Watt applications and support [Cap'n Web](https://github.com/cloudflare/capnweb) RPC between Workers. Workers can create dynamic Workers at runtime via the Worker Loader binding, and accept and open WebSockets.

Durable Objects are supported, with SQLite storage, alarms, migrations or the Wrangler `exports`, and WebSockets with the Hibernation API, on a single Watt instance or across several with Valkey, and can be replicated to Postgres or S3. R2, Workers KV and Queues bindings are supported. D1 bindings are not supported.

## Install

Lavoratore requires Node.js 24.15 or later.

```bash
npm install @platformatic/lavoratore
```

The packages are private: installing them needs an npm account, or token, with access to the `@platformatic` organization.

## Usage

Write a Worker:

```js
export default {
  async fetch (request, env, ctx) {
    return Response.json({ hello: env.GREETING })
  },

  async scheduled (controller, env, ctx) {
    console.log(`Cron ${controller.cron} fired`)
  }
}
```

and add a `watt.json` to the root folder of the application:

```json
{
  "$schema": "https://schemas.platformatic.dev/@platformatic/lavoratore/0.13.0.json",
  "lavoratore": {
    "main": "src/index.js",
    "vars": { "GREETING": "world" },
    "crons": ["*/5 * * * *"]
  }
}
```

Applications having `wrangler` as a dependency are detected automatically, and their Wrangler configuration file is used. Start the runtime as usual with `wattpm dev` or `wattpm start`.

## Documentation

- [Overview](https://github.com/platformatic/lavoratore/blob/main/docs/overview.md): entrypoint, Wrangler configuration, service bindings, RPC, dynamic Workers, WebSockets and TypeScript.
- [Durable Objects](https://github.com/platformatic/lavoratore/blob/main/docs/durable-objects.md): placement, running on multiple instances, moving, draining and rebalancing the objects, deployments and promotion, storage, limits, replication, WebSockets and hibernation, alarms, migrations and exports.
- [Workers KV](https://github.com/platformatic/lavoratore/blob/main/docs/kv.md), [R2](https://github.com/platformatic/lavoratore/blob/main/docs/r2.md) and [Queues](https://github.com/platformatic/lavoratore/blob/main/docs/queues.md).
- [Running a Worker project on Kubernetes](https://github.com/platformatic/lavoratore/blob/main/docs/deployment.md).
- [Configuration reference](https://github.com/platformatic/lavoratore/blob/main/docs/configuration.md).

Related packages:

- [`@platformatic/lavoratore-replication`](https://github.com/platformatic/lavoratore/tree/main/packages/lavoratore-replication): replicates Durable Objects to Postgres or S3.
- [`@platformatic/lavoratore-caposquadra`](https://github.com/platformatic/lavoratore/tree/main/packages/lavoratore-caposquadra): runs the coordinator members, the alarm schedulers and the rebalancer of Durable Objects placed across several Watt instances.

## License

Apache 2.0
