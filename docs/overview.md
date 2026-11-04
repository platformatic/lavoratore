# Platformatic Lavoratore

Platformatic Lavoratore runs a Worker, an application exporting `fetch` and `scheduled` handlers, as a Platformatic Runtime application. It is compatible with the ES modules handler interface and the Wrangler configuration of [Cloudflare Workers](https://developers.cloudflare.com/workers/):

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

Class based Workers extending `WorkerEntrypoint` from `cloudflare:workers` are supported too.

The Worker runs inside the Watt worker thread, on Node.js. Incoming requests are converted to Fetch API `Request` objects and handed to the `fetch` handler, with no additional processes or network hops. Node.js APIs and the Platformatic globals are available to the Worker.

[Durable Objects](durable-objects.md) are supported, on a single Watt instance or across several, with optional replication to Postgres or S3. KV, D1, R2 and Queues bindings, WebSockets and the WebSocket Hibernation API are not supported.

## Getting Started

Create or copy a Worker inside the `applications`, `services`, or `web` folder. If you are not using [`autoload`](https://docs.platformatic.dev/docs/reference/runtime/configuration#autoload), you also need to explicitly add the new application.

Applications having `wrangler` as a dependency are automatically detected. Otherwise, set `"module": "@platformatic/lavoratore"` (or the `$schema` below) in the application configuration file.

You are all set: start your runtime as usual via `wattpm dev` or `wattpm start`.

## Install

```bash
npm install @platformatic/lavoratore
```

## Example configuration file

Create a `watt.json` in the root folder of your application with the following contents:

```json
{
  "$schema": "https://schemas.platformatic.dev/@platformatic/lavoratore/3.74.0.json",
  "lavoratore": {
    "environment": "staging"
  }
}
```

## Entrypoint

The Worker entrypoint is, in order of precedence:

1. `lavoratore.main` in the application configuration file.
2. `main` in the Wrangler configuration file.
3. `main` in `package.json`.
4. The first existing file among `src/index`, `src/worker`, `index` and `worker`, with the `.js`, `.mjs`, `.ts` or `.mts` extension.

## Wrangler configuration

A [Wrangler configuration file](https://developers.cloudflare.com/workers/wrangler/configuration/) (`wrangler.json`, `wrangler.jsonc` or `wrangler.toml`) is optional. Everything it provides can also be set in the application configuration file, whose values take precedence. When present, the following properties are supported:

- `main`
- `vars`
- `triggers.crons`
- `services`
- `worker_loaders`
- `durable_objects` and `migrations`, see [Durable Objects](durable-objects.md)
- `env`, selected via `lavoratore.environment`

Other properties, including the KV, D1, R2 and Queues bindings, are ignored.

In development, local secrets are loaded from `.dev.vars` (or `.dev.vars.<environment>`), as in Wrangler.

## Integrating with other Watt applications

Service bindings map a binding name to a Watt application. The following configuration makes `env.API.fetch()` reach the `api` application through the mesh network:

```json
{
  "lavoratore": {
    "services": { "API": "api" }
  }
}
```

Wrangler [service bindings](https://developers.cloudflare.com/workers/runtime-apis/bindings/service-bindings/) are supported too, mapping `service` to the Watt application with the same ID:

```json
{
  "services": [{ "binding": "API", "service": "api" }]
}
```

The Worker can also call other applications directly with `fetch('http://api.plt.local/path')`.

## RPC between Workers

Service bindings pointing to another Lavoratore application support RPC via [Cap'n Web](https://github.com/cloudflare/capnweb), with the same semantics as [Workers RPC](https://developers.cloudflare.com/workers/runtime-apis/rpc/). Expose methods by extending `WorkerEntrypoint`:

```js
// calc application
import { RpcTarget, WorkerEntrypoint } from 'cloudflare:workers'

class Counter extends RpcTarget {
  #value = 0

  increment () {
    return ++this.#value
  }
}

export default class extends WorkerEntrypoint {
  add (a, b) {
    return a + b
  }

  counter () {
    return new Counter()
  }
}
```

and call them through the binding:

```js
// front application, with "services": { "CALC": "calc" }
export default {
  async fetch (request, env) {
    const sum = await env.CALC.add(1, 2)
    const value = await env.CALC.counter().increment()
    return Response.json({ sum, value })
  }
}
```

Everything Cap'n Web supports works across applications: promise pipelining, passing and returning `RpcTarget` instances (as stubs), callbacks in both directions and errors. `env.CALC.fetch()` keeps sending HTTP requests to the `fetch` handler.

RPC calls do not use HTTP: the first call sends a `MessagePort` to one of the workers of the target application via the Watt messaging system, and the RPC session runs over it in memory. The session sticks to that worker. When the target application is restarted, the session is re-established on the next call.

Each session creates a new instance of the entrypoint class with its own `ctx` and the target `env`. To call a named entrypoint, export it as a class and set `entrypoint` in the binding:

```json
{
  "lavoratore": {
    "services": {
      "ADMIN": { "service": "calc", "entrypoint": "Admin" }
    }
  }
}
```

Since bindings are Cap'n Web stubs, methods named like the stub built-in methods (such as `map`) cannot be called.

## Loopback bindings

As in Workers, `ctx.exports` contains a factory for each class entrypoint exported by the Worker. `ctx.exports.Greeter({ props: { name: 'Alice' } })` creates an instance of `Greeter` whose `this.ctx.props` is `{ name: 'Alice' }`. Loopback bindings can be passed to [dynamic Workers](#dynamic-workers) to give them custom APIs.

## Dynamic Workers

A Worker can create other Workers at runtime from code it provides, using the [Worker Loader API](https://developers.cloudflare.com/dynamic-workers/api-reference/). Declare a Worker Loader binding in the application configuration file:

```json
{
  "lavoratore": {
    "workerLoaders": ["LOADER"]
  }
}
```

or in the Wrangler configuration file:

```json
{
  "worker_loaders": [{ "binding": "LOADER" }]
}
```

Then load and invoke Workers:

```js
import { WorkerEntrypoint } from 'cloudflare:workers'

export class Greeter extends WorkerEntrypoint {
  greet () {
    return `Hello, ${this.ctx.props.name}!`
  }
}

export default {
  async fetch (request, env, ctx) {
    const worker = env.LOADER.get('hello-v1', async () => ({
      compatibilityDate: '2026-10-01',
      mainModule: 'index.js',
      modules: {
        'index.js': `
          export default {
            async fetch (request, env) {
              return new Response(await env.GREETER.greet())
            }
          }
        `
      },
      env: { GREETER: ctx.exports.Greeter({ props: { name: 'Alice' } }) },
      globalOutbound: null
    }))

    return worker.getEntrypoint().fetch(request)
  }
}
```

- `env.LOADER.load(code)` creates a new Worker on every call. `env.LOADER.get(id, getCode)` reuses the Worker with the same ID while it is running, and only invokes `getCode` when the Worker has to be created. Both return a `WorkerStub` synchronously; calls wait for the Worker to be loaded and throw if loading failed.
- `worker.getEntrypoint(name, { props })` returns a stub for the default or a named entrypoint. Its `fetch()` method invokes the `fetch` handler, any other method is an [RPC call](#rpc-between-workers). Each call creates a new instance of the entrypoint class.
- `modules` supports JavaScript modules (strings with a `.js` or `.mjs` extension, or `{ js }`), CommonJS modules (`.cjs` or `{ cjs }`), `{ text }`, `{ data }`, `{ json }` and `{ wasm }`. Modules can import each other with relative paths and can import `cloudflare:workers`.
- `env` can contain any value supported by Cap'n Web, loopback bindings from `ctx.exports`, `RpcTarget` instances, functions and the service bindings of the parent Worker.
- `globalOutbound` controls the `fetch()` function of the dynamic Worker. When omitted, requests are performed by the parent Worker, so other Watt applications are reachable via `http://<id>.plt.local`. When `null`, `fetch()` throws. When set to a binding, all requests are sent to it.

Each dynamic Worker runs in its own thread with its own event loop and heap, and is stopped when it has been idle for [`lavoratore.dynamicWorkerIdleTimeout`](configuration.md#lavoratore) milliseconds. The Worker Loader is local to each worker thread of the parent application.

> [!WARNING]
> Dynamic Workers are not a security sandbox. Unlike on Cloudflare, they can use all Node.js APIs, including the file system and the network modules: `globalOutbound: null` only disables `fetch()`. Do not use them to run untrusted code.

The `compatibilityDate`, `compatibilityFlags`, `allowExperimental`, `tails` and `limits` properties are ignored. Python modules and `getDurableObjectClass()` are not supported.

## Durable Objects

See the [Durable Objects](durable-objects.md) page.

## Cron triggers

Cron triggers defined in `triggers.crons` (or `lavoratore.crons`) are registered in the Watt [scheduler](https://docs.platformatic.dev/docs/guides/scheduler.md) and invoke the Worker `scheduled` handler.

## TypeScript

TypeScript entrypoints are executed using Node.js [type stripping](https://nodejs.org/api/typescript.html#type-stripping). If the Worker uses TypeScript features which cannot be stripped, compile it with `application.commands.build` and point `lavoratore.main` to the output.

## Configuration

See the [configuration](configuration.md) page.
