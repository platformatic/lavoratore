# Configuration

Platformatic Lavoratore is configured through a configuration file. It supports environment variables as setting values with [configuration placeholders](https://docs.platformatic.dev/docs/reference/service/configuration#environment-variable-placeholders).

## `application`

Supported object properties:

- **`basePath`**: Service proxy base path when exposing this application in a [gateway](https://docs.platformatic.dev/docs/reference/gateway/configuration) with the `proxy` property. If not specified, the application is exposed on `/$ID` (where `$ID` is the application ID), or on a value specified in application code via `platformatic.setBasePath()`.
- **`outputDirectory`**: Subdirectory Platformatic includes in deployments.
- **`include`**: Paths to include when deploying the application.
- **`commands`**: Object specifying commands to manage the application:
  - **`install`**: Command to install application dependencies. Default: `npm ci --omit-dev`.
  - **`build`**: Command to build the application, for instance to compile a TypeScript Worker.
  - **`development`**: Command to start the application in development mode, instead of running the Worker in Watt.
  - **`production`**: Command to start the application in production mode, instead of running the Worker in Watt.
- **`changeDirectoryBeforeExecution`**: If `true`, change the current working directory to the application root before running any of the commands above. Default: `false`.
- **`preferLocalCommands`**: If `true`, resolve non-absolute commands from the application's `node_modules/.bin` before checking the current working directory. Default: `true`.

## `lavoratore`

Configures the Worker.

Supported object properties:

- **`configFile`**: Path of the Wrangler configuration file, relative to the application root. Defaults to the first of `wrangler.json`, `wrangler.jsonc` and `wrangler.toml` found, if any.
- **`environment`**: The [Wrangler environment](https://developers.cloudflare.com/workers/wrangler/environments/) to use. As in Wrangler, bindings and `vars` are not inherited from the top level configuration.
- **`main`**: The Worker entrypoint, relative to the application root. Overrides `main` from the Wrangler configuration file. When missing in both, it is [autodetected](overview.md#entrypoint).
- **`vars`**: Additional variables exposed via the `env` object. They take precedence over `vars` from the Wrangler configuration file and `.dev.vars`.
- **`services`**: Service bindings, as an object mapping the binding name to the ID of a Watt application, or to an object with the `service` (the application ID) and `entrypoint` (a named entrypoint for [RPC](overview.md#rpc-between-workers)) properties. Merged with `services` from the Wrangler configuration file, taking precedence.
- **`workerLoaders`**: Names of the [Worker Loader](overview.md#dynamic-workers) bindings. Merged with `worker_loaders` from the Wrangler configuration file.
- **`dynamicWorkerIdleTimeout`**: Milliseconds after which an idle [dynamic Worker](overview.md#dynamic-workers) with no requests in flight is stopped. `0` disables it. Default: `60000`.
- **`crons`**: Cron expressions which invoke the `scheduled` handler. Overrides `triggers.crons` from the Wrangler configuration file.
- **`durableObjects`**: Configures [Durable Objects](durable-objects.md). Supported object properties:
  - **`bindings`**: Namespace bindings, as an object mapping the binding name to a class name exported by this application, or to an object with the `className` and `application` (the ID of the Watt application exporting the class) properties. Merged with `durable_objects.bindings` from the Wrangler configuration file, taking precedence.
  - **`migrations`**: The migrations creating, renaming and deleting the classes exported by this application, in the [Wrangler format](https://developers.cloudflare.com/durable-objects/reference/durable-objects-migrations/). Overrides `migrations` from the Wrangler configuration file.
  - **`storage.path`**: The folder storing the object databases and the registry, relative to the application root. Default: `.lavoratore/durable-objects`.
  - **`placement.type`**: How objects are placed. Only `local` is supported: objects are placed on the workers of the application in the current process.
  - **`placement.leaseTtl`**: Milliseconds after which the lease of an object expires if its owner thread stops renewing it. Default: `10000`.
  - **`idleTimeout`**: Milliseconds of inactivity, with no calls in flight, after which an object is evicted from memory. Default: `70000`.
  - **`secret`**: The secret used to derive and validate object IDs. When missing, IDs are derived from the application ID, so they can be forged by anyone who knows it. Applications sharing namespaces must use the same secret.

## `logger`

Configures the `logger`. See [runtime logger](https://docs.platformatic.dev/docs/reference/runtime/configuration#logger).

## `server`

Configures the HTTP server. See [runtime server](https://docs.platformatic.dev/docs/reference/runtime/configuration#server).

`server.http2` is not supported.

## `watch`

Manages watching of the application. See [application watch](https://docs.platformatic.dev/docs/reference/service/configuration#watch). By default the `.wrangler` and `.lavoratore` folders are ignored.
