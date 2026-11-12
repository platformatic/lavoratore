# Running the Cloudflare Agents SDK on lavoratore

Status: 2026-11-12. Gaps 1 to 3 and 5 below are closed on the `feat/codex-harness` branch; gap 4 is a documented
difference from workerd.

## The question

On 2026-11-09 Cloudflare published an experimental example which runs the Codex agent loop inside a Durable Object
([changelog](https://developers.cloudflare.com/changelog/post/2026-11-09-codex-harness/),
[code](https://github.com/cloudflare/agents/tree/main/examples/next/harnesses/codex)). The loop itself is a Rust
crate derived from `openai/codex`, compiled to WebAssembly: a pure transition function over one turn, which takes a
checkpoint and the result of the last effect and returns the next checkpoint, the events to show and the next
action (a model call, a tool call, completed or failed). Everything with state or size lives in the Durable Object
through the capabilities of the Agents SDK:

| Capability | Package | Role |
| --- | --- | --- |
| `Lifecycle` | `agents/lifecycle` | Installs `fetch`, `alarm` and the WebSocket handlers on a plain `DurableObject`, runs the capabilities, owns one alarm and a job queue |
| `Tasks` | `agents/tasks` | Journals every model and tool effect as a step; after a restart, settled steps replay their result and interrupted ones run again |
| `Sessions` | `agents/sessions` | The transcript: prompts, assistant messages and tool outputs, chunked across rows, compacted with the same model |
| `Streams` | `agents/streams` | One ordered event log per operation, replayed then tailed by the browser |
| `WebSockets` | `agents/websockets` | Hibernating WebSockets to the browser, with the transport of the harness |
| `Workspace` | `@cloudflare/computer` | A SQLite-backed filesystem in the object's storage, read in ranges by the `workspace_read` and `workspace_write` tools |

The model is any AI SDK `LanguageModelV4`; the example uses Workers AI through the `AI` binding.

Can a Worker built this way run on lavoratore unchanged? It is a demanding compatibility test of the Durable
Objects implementation, since the SDK uses most of the platform surface at once, and the harness it carries is a
good showcase of placement, replication and failover for an agent whose state is a wasm checkpoint, a step journal,
a transcript and a filesystem.

## What the SDK needs from the Durable Object

From the published builds of `agents` 0.33.0 and `@cloudflare/computer` 0.11.1, and the example source.

| The SDK uses | lavoratore | Notes |
| --- | --- | --- |
| `DurableObject` of `cloudflare:workers`, with `this.ctx` and `this.env` set by `super()` before the class field initializers run | yes | `lib/shims/workers.js` |
| `ctx.storage.sql.exec()` with `toArray()`, the iterator protocol (`[...cursor]`), `rowsWritten` | yes | `lib/durable/sql.js` |
| Tables `cf_agents_*` (jobs, task runs and steps, streams and blocks, session messages, chunks, compactions, attachments), `vfs_*`, `_vfs_*` and `computer_*`; `ALTER TABLE`, `sqlite_master`, `PRAGMA table_info` | yes | Only `_cf_` and `_plt_` tables are reserved |
| `transactionSync()`, `storage.get()` and `put()` for schema versions | yes | |
| `setAlarm()`, `deleteAlarm()`, the `alarm()` handler; `ctx.abort(reason, { retryAlarm: false })` | yes | The option is ignored: lavoratore decides the retry of an alarm interrupted by an abort on its own (open point below) |
| `blockConcurrencyWhile()`, `waitUntil()`, `ctx.id.name` | yes | |
| Handlers installed on the instance by `Lifecycle.install()` with `Object.defineProperty` | yes | `instance.js` looks `alarm`, `fetch` and `webSocket*` up on the instance when the event arrives |
| `WebSocketPair` global, `ctx.acceptWebSocket()`, `ctx.getWebSockets()`, hibernation | yes | |
| `WebSocket.prototype.serializeAttachment()` and `deserializeAttachment()`, called on the global `WebSocket` | gap 1 | closed |
| `import { RpcTarget } from 'cloudflare:workers'` in the capability chunks | yes | |
| `import { exports } from 'cloudflare:workers'` and `cloudflare:email` in the main `agents` entry, which `routeAgentRequest` lives in | gap 2 | closed; `agents/routing` exports `routeAgentRequest` too, without them |
| `import kernel from './codex_worker_kernel.wasm'` giving a `WebAssembly.Module`, the Wrangler `CompiledWasm` rule | gap 3 | closed |
| `env.AI` for `workers-ai-provider` | no, out of scope | Any `@ai-sdk/*` provider of `@ai-sdk/provider` 4 returns a `LanguageModelV4`: `@ai-sdk/anthropic`, `@ai-sdk/openai`, `@ai-sdk/gateway` |
| `node:async_hooks`, `node:crypto`, `node:fs`, `node:events`, `node:zlib`, `nanoid`, `capnweb`, `zod`, `ai`, `@platformatic/vfs`, `just-bash` | yes | Plain Node.js modules. `@cloudflare/dofs`, which the `Workspace` is built on, is bundled in `@cloudflare/computer` |
| Node.js 24 or later | yes | |

The capabilities import nothing else from the Cloudflare runtime: the `agents/lifecycle`, `agents/tasks`,
`agents/streams`, `agents/sessions` and `agents/websockets` chunks depend only on `nanoid`, `node:async_hooks`,
`node:crypto`, `capnweb` and `RpcTarget`.

Verified on 2026-11-12 with Node 26 and a `resolve` hook mapping `cloudflare:workers` to lavoratore's shim:
`agents/lifecycle`, `agents/tasks`, `agents/streams`, `agents/sessions`, `agents/websockets`, `agents/routing`,
`@cloudflare/computer`, `ai` and `@ai-sdk/provider` import and link. `agents` failed with
`The requested module 'cloudflare:workers' does not provide an export named 'exports'` (gap 2, since closed).

### Gap 1: attachments on the global `WebSocket`

The `WebSockets` capability reads and writes the hibernation attachment of a connection with
`WebSocket.prototype.serializeAttachment.call(ws, value)`, where `WebSocket` is the global. In workerd, the global
`WebSocket` is the one class of every socket, client or server. In lavoratore, the global is `GatedWebSocket`, a
subclass of the Node.js client (`lib/shims/websocket.js`), and `serializeAttachment()` existed only on the class of
the ends of a `WebSocketPair`. The call threw on the first connection.

Fixed: `serializeAttachment()` and `deserializeAttachment()` on `GatedWebSocket.prototype`. Called on an end of a
pair, they dispatch to the end's own attachment, so the SDK's `WebSocket.prototype...call(ws)` reaches the value
which survives hibernation; called on a client, they keep the value for the life of the socket, as workerd accepts
them on any socket. The limit of 16 KiB applies to both. Tested in `test/websocket-shim.test.js`.

### Gap 2: `exports` of `cloudflare:workers`

workerd exposes the Worker's own entrypoints as the module-level `exports` of `cloudflare:workers`, next to `env`.
lavoratore had `ctx.exports` but not the module export. The main `agents` entry imports it statically, so
`import { routeAgentRequest } from 'agents'` failed to link; it also imports `EmailMessage` from `cloudflare:email`.

Fixed: the shim exports an `exports` object, which `createExports()` fills with the loopback factories once the
Worker module is loaded, so it is the same object as `ctx.exports`, in the Watt thread and in the threads of
dynamic Workers. `cloudflare:email` is left out: a Worker imports `routeAgentRequest` from `agents/routing`, whose
chunk needs neither, or routes `/agents/<binding>/<name>` to `env.<BINDING>.getByName(name).fetch(request)` itself.
Tested in `test/modules.test.js`.

### Gap 3: static `.wasm` imports

Wrangler's default module rules give `import kernel from './kernel.wasm'` a compiled `WebAssembly.Module`
(`CompiledWasm`), `.txt`, `.html` and `.sql` a string (`Text`) and `.bin` an `ArrayBuffer` (`Data`). lavoratore
imports the Worker entrypoint with Node's loader (`importFile` of `@platformatic/basic`), which refused `.wasm`.
Node's own WebAssembly ESM integration is flagged and has different semantics (the instantiated exports, or a
module only with `import source`).

Fixed: `registerModuleRules()` in `hooks.js` registers a `load` hook which returns, for the files matching the
rules, a module whose default export is the compiled `WebAssembly.Module`, the text or the `ArrayBuffer`, handed
over through a `globalThis` value map as the dynamic loader does for its `{ wasm }` modules. `resolveModuleRules()`
applies the `rules` of the Wrangler configuration file, or `lavoratore.rules`, in order, with Wrangler's
`fallthrough` semantics, then the default rules; globs match relative to the application root. The `ESModule` and
`CommonJS` rules are left to Node.js. The `durable-objects:apply` command, which imports the Worker outside of the
Watt thread to check its classes, registers the same rules. Documented in `docs/overview.md` (Modules) and
`docs/configuration.md`; tested in `test/modules.test.js` with the `modules` fixture.

### Gap 4: `ctx.abort()` outside an event

The example restarts the object from a timer: `setTimeout(() => this.ctx.abort('restart'), 50)`, after the reply to
the client was sent. In workerd `abort()` resets the object and throws an exception which ends the current
execution; an exception in a timer callback stays inside the isolate. In lavoratore `ctx.abort()` resets the
instance and throws too (`DurableObjectState.abort()` in `lib/durable/instance.js`), and a throw from a timer
callback is an uncaught exception of the Watt thread: Watt stops the application worker, with every other object
on it.

Whether an event of the object is in progress does not make the throw safe: a timer firing while another call
awaits a model request still throws outside of any handler, and an `abort()` which returned would let the code
after it run against a reset instance. So lavoratore keeps the semantics of workerd, `abort()` always throws, and a
Worker contains the exception at the callback boundary: a timer or any other callback which aborts outside of a
handler wraps the call in a `try`/`catch`, since the reset has happened by the time it throws. Documented in
`docs/durable-objects.md` as a difference from workerd.

### Gap 5: `ctx.id.name` on alarm activations

`Lifecycle` resolves the name of the object from `ctx.id.name`, with a read-only fallback for objects created by
old releases, and refuses to run without it: workerd exposes the name on every activation of an object addressed
by `idFromName()`, alarms included, since early 2026. lavoratore set the name only on the activations which
carried it, so the first alarm after an eviction or a restart failed with `could not determine its Durable Object
name`, was retried by lavoratore's alarm scheduler, and the calls which followed failed the same way until the
object was evicted again. Found running a turn interrupted by a kill and left to the SDK's alarm.

Fixed: the name is kept in the object's storage (`_plt_meta`), written with the first transaction of the object
rather than in one of its own, so the replicas see no extra transaction; an activation without a name reads it
before the object is constructed, and a call by name reaching an instance activated without one gives it the name
in place, so `ctx.id.name` is the same on every activation. Tested in `test/durable.test.js` with an alarm which
fires after the idle eviction and with an object addressed by ID, then by name, then by ID again after an eviction.
Documented in `docs/durable-objects.md` (IDs).

## Running the Codex harness on lavoratore

What a Worker project needs beyond the gaps above, since the harness is not a package: `agents/harness/codex` is an
RFC marked proposed (`design/rfc-codex-harness-capability.md` of the agents repository), and the runnable code is the
example, about 1,900 lines of TypeScript and 759 lines of Rust.

- **Vendoring.** Copy the example's `src/` server files (`codex-harness.ts`, `language-model-v4.ts`,
  `transport.ts`, `kernel-runtime.ts`, `kernel-types.ts`, `protocol.ts`) at a named commit, with its MIT license and
  the Apache-2.0 notices of the Codex derived kernel. The files use only erasable TypeScript syntax, so Node.js type
  stripping runs them as they are once the relative imports carry their `.ts` extension and the kernel is imported
  from its copied `.wasm`. The published `agents/harness/ai-sdk` is a `streamText` loop on the same capabilities,
  with no kernel, for the cases where the Codex loop itself is not the point.
- **The kernel.** Rust 1.95.0 with the `wasm32-unknown-unknown` target; it depends only on `serde` and
  `serde_json`. Built on 2026-11-12 in 9 seconds: a 184,488-byte `.wasm` with no imports, exporting `memory`,
  `alloc`, `dealloc` and `transition`, which `new WebAssembly.Module()` compiles on Node 26. Commit it next to its
  sources, or build it in the image. The kernel's model request carries the tools it knows, `workspace_write` and
  `workspace_read`; a host tool is offered to the model by appending it in the codec and run by the host when the
  kernel asks for a tool of that name, since the kernel passes unknown tool names through.
- **The model.** `workers-ai-provider` is replaced by an `@ai-sdk/*` provider, whose key comes from the
  environment, or by a `LanguageModelV4` of the application's own, such as the example's synthetic
  `src/stress/model.ts`, which streams like a real provider without a network.
- **The restart path.** Contained as in gap 4.
- **Recovery guarantees.** `Tasks` replays the journaled result of a settled step and runs an interrupted effect
  again: settled steps run once, interrupted effects at least once. A test which claims a tool did not run twice
  needs an effect observable outside the object, since repeating a `writeFile` of the same content leaves no
  trace, and a failure injected between a settled step and the checkpoint which consumes it, made durable with
  `ctx.storage.sync()` and consumed once, so that the recovered incarnation does not inject it again.

## Open points

- **Replication latency.** `Streams` writes a row per kernel event and the output gate holds every WebSocket message
  until Postgres acknowledges the commit. A turn with a streaming model produces many small commits; the cost is to
  be measured on a cluster before choosing between the WebSocket protocol and polling for a client.
- **Alarm retry after `ctx.abort()`.** `Lifecycle` passes `{ retryAlarm: false }`; lavoratore's behaviour when an
  alarm handler aborts is to be checked against what the job driver expects, or a restart may run the alarm twice.
- **Churn.** The `agents` "next" capabilities are experimental and change between minor releases, as pi-durable
  did: pin exact versions, and vendor the example at a named commit.
