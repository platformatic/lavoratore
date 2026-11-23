# @platformatic/lavoratore

[Platformatic Watt](https://docs.platformatic.dev/) capability for running Workers on Node.js. It is compatible with the handler interface and the Wrangler configuration of [Cloudflare Workers](https://developers.cloudflare.com/workers/).

Workers using the `export default { fetch, scheduled }` interface, or a class extending `WorkerEntrypoint` from `cloudflare:workers`, run inside the Watt thread, with no additional processes or network hops. The entrypoint, variables, cron triggers and service bindings can be set in the application configuration file or in an optional Wrangler configuration file. Service bindings are mapped to other Watt applications and support [Cap'n Web](https://github.com/cloudflare/capnweb) RPC between Workers. Workers can create dynamic Workers at runtime via the Worker Loader binding, and accept and open WebSockets.

Durable Objects are supported, with SQLite storage, alarms, migrations and WebSockets with the Hibernation API, on a single Watt instance or across several with Valkey, and can be replicated to Postgres or S3. KV, D1, R2 and Queues bindings are not supported.

## Install

Lavoratore requires Node.js 24.15 or later.

```bash
npm install @platformatic/lavoratore
```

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
  "$schema": "https://schemas.platformatic.dev/@platformatic/lavoratore/0.11.0.json",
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
- [Durable Objects](https://github.com/platformatic/lavoratore/blob/main/docs/durable-objects.md): placement, running on multiple instances, storage, limits, replication, alarms and migrations.
- [Configuration reference](https://github.com/platformatic/lavoratore/blob/main/docs/configuration.md).

Related packages:

- [`@platformatic/lavoratore-replication`](https://github.com/platformatic/lavoratore/tree/main/packages/lavoratore-replication): replicates Durable Objects to Postgres or S3.
- [`@platformatic/lavoratore-caposquadra`](https://github.com/platformatic/lavoratore/tree/main/packages/lavoratore-caposquadra): runs the coordinator members and the alarm schedulers of Durable Objects placed across several Watt instances.

## License

Apache 2.0
