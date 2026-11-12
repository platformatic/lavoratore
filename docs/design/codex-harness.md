# Design: the Codex harness on lavoratore Durable Objects

Status: analysis, 2026-11-12. Gaps 1 to 3 below are fixed on the `feat/codex-harness` branch; gap 4 is handled in
the demo and documented; the demo is not started.

## Problem

On 2026-11-09 Cloudflare published an experimental example which runs the Codex agent loop inside a Durable Object
([changelog](https://developers.cloudflare.com/changelog/post/2026-11-09-codex-harness/),
[code](https://github.com/cloudflare/agents/tree/main/examples/next/harnesses/codex)). The loop itself is a Rust
crate derived from `openai/codex`, compiled to WebAssembly: a pure transition function over one turn, which takes a
checkpoint and the result of the last effect and returns the next checkpoint, the events to show and the next
action (a model call, a tool call, completed or failed). Everything with state or size lives in the Durable Object
through the Agents SDK:

| Capability | Package | Role |
| --- | --- | --- |
| `Lifecycle` | `agents/lifecycle` | Installs `fetch`, `alarm` and the WebSocket handlers on a plain `DurableObject`, runs the capabilities, owns one alarm and a job queue |
| `Tasks` | `agents/tasks` | Journals every model and tool effect as a step; after a restart, settled steps replay their result and interrupted ones run again |
| `Sessions` | `agents/sessions` | The transcript: prompts, assistant messages and tool outputs, chunked across rows, compacted with the same model |
| `Streams` | `agents/streams` | One ordered event log per operation, replayed then tailed by the browser |
| `WebSockets` | `agents/websockets` | Hibernating WebSockets to the browser, with the transport of the harness |
| `Workspace` | `@cloudflare/computer` | A SQLite-backed filesystem in the object's storage, read in ranges by the `workspace_read` and `workspace_write` tools |

The model is any AI SDK `LanguageModelV4`; the example uses Workers AI through the `AI` binding.

The lavoratore demo already runs an AI agent inside a Durable Object with pi-durable, the durable harness of pi
(`AgentSession` in lavoratore-demo, see its `docs/pi-durable-agent.md`). The question is whether the same can be done
with the Cloudflare example: the Agents SDK's own durable primitives and the Codex kernel, without pi. As with pi, it
is a compatibility test of lavoratore's Durable Objects against a demanding third party, and a demo of what placement,
replication and failover buy for an agent whose state is a wasm checkpoint, a step journal, a transcript and a
filesystem.

## What the harness needs from the Durable Object

From the published builds of `agents` 0.33.0 and `@cloudflare/computer` 0.11.1, and the example source.

| The harness uses | lavoratore | Notes |
| --- | --- | --- |
| `DurableObject` of `cloudflare:workers`, with `this.ctx` and `this.env` set by `super()` before the class field initializers run | yes | `lib/shims/workers.js` |
| `ctx.storage.sql.exec()` with `toArray()`, the iterator protocol (`[...cursor]`), `rowsWritten` | yes | `lib/durable/sql.js` |
| Tables `cf_agents_*` (jobs, task runs and steps, streams and blocks, session messages, chunks, compactions, attachments), `vfs_*`, `_vfs_*` and `computer_*`; `ALTER TABLE`, `sqlite_master`, `PRAGMA table_info` | yes | Only `_cf_` and `_plt_` tables are reserved. `PRAGMA` is not rejected by `validateStatement`; to confirm with a test. |
| `transactionSync()`, `storage.get()` and `put()` for schema versions | yes | |
| `setAlarm()`, `deleteAlarm()`, the `alarm()` handler; `ctx.abort(reason, { retryAlarm: false })` | yes | The option is ignored: lavoratore decides the retry of an alarm interrupted by an abort on its own. To check against what `Lifecycle` expects. |
| `blockConcurrencyWhile()`, `waitUntil()`, `ctx.id.name` | yes | |
| Handlers installed on the instance by `Lifecycle.install()` with `Object.defineProperty` | yes | `instance.js` looks `alarm`, `fetch` and `webSocket*` up on the instance when the event arrives |
| `WebSocketPair` global, `ctx.acceptWebSocket()`, `ctx.getWebSockets()`, hibernation | yes | |
| `WebSocket.prototype.serializeAttachment()` and `deserializeAttachment()`, called on the global `WebSocket` | **no** | Gap 1 below |
| `import { RpcTarget } from 'cloudflare:workers'` in the capability chunks | yes | |
| `import { exports } from 'cloudflare:workers'` and `cloudflare:email` in the main `agents` entry, which `routeAgentRequest` lives in | **no** | Gap 2. `agents/routing` exports `routeAgentRequest` too, without them |
| `import kernel from './codex_worker_kernel.wasm'` giving a `WebAssembly.Module`, the Wrangler `CompiledWasm` rule | **no** | Gap 3 |
| `env.AI` for `workers-ai-provider` | no, out of scope | Any `@ai-sdk/*` provider of `@ai-sdk/provider` 4 returns a `LanguageModelV4`: `@ai-sdk/anthropic`, `@ai-sdk/openai`, `@ai-sdk/gateway` |
| `node:async_hooks`, `node:crypto`, `node:fs`, `node:events`, `node:zlib`, `nanoid`, `capnweb`, `zod`, `ai`, `@platformatic/vfs`, `just-bash` | yes | Plain Node.js modules. `@cloudflare/dofs`, which the `Workspace` is built on, is bundled in `@cloudflare/computer` |
| Node.js 24 or later | yes | |

The capabilities import nothing else from the Cloudflare runtime: the `agents/lifecycle`, `agents/tasks`,
`agents/streams`, `agents/sessions` and `agents/websockets` chunks depend only on `nanoid`, `node:async_hooks`,
`node:crypto`, `capnweb` and `RpcTarget`.

Verified on 2026-11-12 with Node 26 and a `resolve` hook mapping `cloudflare:workers` to lavoratore's shim:
`agents/lifecycle`, `agents/tasks`, `agents/streams`, `agents/sessions`, `agents/websockets`, `agents/routing`,
`@cloudflare/computer`, `ai` and `@ai-sdk/provider` import and link. `agents` fails with
`The requested module 'cloudflare:workers' does not provide an export named 'exports'` (gap 2).

### Gap 1: attachments on the global `WebSocket`

The `WebSockets` capability reads and writes the hibernation attachment of a connection with
`WebSocket.prototype.serializeAttachment.call(ws, value)`, where `WebSocket` is the global. In workerd, the global
`WebSocket` is the one class of every socket, client or server. In lavoratore, the global is `GatedWebSocket`, a
subclass of the Node.js client (`lib/shims/websocket.js`), and `serializeAttachment()` exists only on the class of
the ends of a `WebSocketPair`. The call throws `Cannot read properties of undefined` on the first connection.

Fixed in lavoratore: `serializeAttachment()` and `deserializeAttachment()` on `GatedWebSocket.prototype`. Called on
an end of a pair, they dispatch to the end's own attachment, so the SDK's `WebSocket.prototype...call(ws)` reaches
the value which survives hibernation; called on a client, they keep the value for the life of the socket, as
workerd accepts them on any socket. The limit of 16 KiB applies to both. Tested in `test/websocket-shim.test.js`.

### Gap 2: `exports` of `cloudflare:workers`

workerd exposes the Worker's own entrypoints as the module-level `exports` of `cloudflare:workers`, next to `env`.
lavoratore has `ctx.exports` but not the module export. The main `agents` entry imports it statically, so
`import { routeAgentRequest } from 'agents'` fails to link; it also imports `EmailMessage` from `cloudflare:email`.
The demo can import `routeAgentRequest` from `agents/routing`, whose chunk imports neither, or route the request
itself: it is `env.CODER.getByName(name).fetch(request)` for the path `/agents/coder/<name>`.

Fixed in lavoratore, worth doing anyway: the shim exports an `exports` object, which `createExports()` fills with
the loopback factories once the Worker module is loaded, so it is the same object as `ctx.exports`, in the Watt
thread and in the threads of dynamic Workers. `cloudflare:email` is left out. Tested in `test/modules.test.js`.

### Gap 3: static `.wasm` imports

Wrangler's default module rules give `import kernel from './kernel.wasm'` a compiled `WebAssembly.Module`
(`CompiledWasm`), `.txt`, `.html` and `.sql` a string (`Text`) and `.bin` an `ArrayBuffer` (`Data`). lavoratore imports the
Worker entrypoint with Node's loader (`importFile` of `@platformatic/basic`), which refuses `.wasm`. Node's own
WebAssembly ESM integration is flagged and has different semantics (the instantiated exports, or a module only with
`import source`). The dynamic Worker loader already handles `{ wasm }` modules by compiling them
(`lib/dynamic-thread.js`), and `registerWorkersModule()` in `lib/hooks.js` already registers a `resolve` hook.

Fixed in lavoratore: `registerModuleRules()` in `hooks.js` registers a `load` hook which returns, for the files
matching the rules, a module whose default export is the compiled `WebAssembly.Module`, the text or the
`ArrayBuffer`, handed over through a `globalThis` value map as the dynamic loader does for its `{ wasm }` modules.
`resolveModuleRules()` applies the `rules` of the Wrangler configuration file, or `lavoratore.rules`, in order, with
Wrangler's `fallthrough` semantics, then the default rules; globs match relative to the application root. The
`ESModule` and `CommonJS` rules are left to Node.js. Documented in `docs/overview.md` (Modules) and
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
after it run against a reset instance. So lavoratore keeps the semantics of workerd, `abort()` always throws, and
the demo contains the exception at the callback boundary: the restart timer wraps the call in a `try`/`catch`,
since the reset has happened by the time it throws, and the same goes for any other callback which aborts outside
of a handler. Documented in `docs/durable-objects.md` as a difference from workerd. The isolation test restarts an
object while another of its calls is pending (a hanging model round) and while a `Counter` on the same worker is
active, and checks that the pending call fails with the reset error, that the `Counter` keeps its activation and
that the worker keeps its `threadId`.

### Not gaps, but work

- **The harness is not a package yet.** `agents/harness/codex` is an RFC marked proposed
  (`design/rfc-codex-harness-capability.md` of the agents repo). The runnable code is the example:
  about 1,900 lines of TypeScript (`codex-harness.ts` 841, the Responses to `LanguageModelV4` codec 576, the
  WebSocket transport 222, kernel runtime and types 180, protocol 94) and 759 lines of Rust. It has to be vendored
  and tracked. The published `agents/harness/ai-sdk` is a generic `streamText` loop on the same capabilities, with
  no kernel: a smaller first step for the compatibility test, but not what the changelog describes.
- **TypeScript.** The example is TypeScript with extensionless relative imports, which Node's type stripping does not
  resolve, and the demo is JavaScript. Port the server side to JavaScript (the browser client is a Vite React app
  and would be replaced by a dashboard panel, as for `AgentSession`).
- **The wasm kernel.** It needs Rust 1.95.0 with the `wasm32-unknown-unknown` target; it depends only on `serde` and
  `serde_json`, imports nothing from the host and exports `memory`, `alloc`, `dealloc` and `transition`. Built on
  2026-11-12 in 9 seconds: a 184,488-byte `.wasm` with no imports, which `new WebAssembly.Module()` compiles on
  Node 26. Build it once and commit it to the demo next to its sources and notices, or build it in the Dockerfile.
- **The model.** `workers-ai-provider` is replaced by an `@ai-sdk/*` provider selected by `PLT_AGENT_PROVIDER`, as
  for pi, and by a scripted `LanguageModelV4` by default, so the demo needs no key and the failover test can hang
  a model round on purpose. The example's `src/stress/model.ts` (131 lines) is such a model.
- **Licenses.** The example is MIT, the kernel is derived from Codex under Apache-2.0: keep
  `THIRD_PARTY_NOTICES.md` and `LICENSE-CODEX-APACHE-2.0` next to the vendored code.

## Design

In lavoratore-demo, next to `AgentSession`:

```js
// services/lavoratore-demo/src/coder/index.js
export class Coder extends DurableObject {
  tasks = new Tasks()
  streams = new Streams()
  sessions = new Sessions()
  workspace = new Workspace({ storage: this.ctx.storage })
  codex = new CodexHarness({ tasks: this.tasks, streams: this.streams, sessions: this.sessions, workspace: this.workspace, model })
  // The timer lets the reply reach the client first. abort() throws after the reset, and in a timer the exception
  // would be uncaught and stop the worker (gap 4), so the callback catches it.
  webSockets = new WebSockets(this.codex.webSockets({ restart: () => setTimeout(() => this.#restart(), 50) }))
  lifecycle = Lifecycle.install(this).use(this.tasks).use(this.streams).use(this.sessions).use(this.webSockets).use(this.codex)

  #restart () {
    try {
      this.ctx.abort('restart requested from the demo')
    } catch {
      // The instance is reset: the next call activates a new one
    }
  }
}
```

- Bound as `CODER`, declared in the `exports` of `wrangler.jsonc` with SQLite storage, replicated to Postgres like
  the other classes.
- The vendored harness in `src/coder/` (harness, codec, transport, kernel runtime, protocol) ported to JavaScript, the
  kernel as `src/coder/codex_worker_kernel.wasm`, with the notices.
- Routes: `/agents/coder/<name>` served by `routeAgentRequest` of `agents/routing`, which upgrades to the harness's
  WebSocket protocol (`snapshot`, `submit`, `subscribe`, `operation`, `message`, `restart`); plus the HTTP helpers of
  the demo style, `GET /coder/<name>/submit?prompt=...&operationId=...` and `GET /coder/<name>/operation/<id>`, which
  call the harness over RPC and return the pod and the activation, so `curl` tests work as for the other objects.
- Dashboard: a "Coder" panel with the prompt, the events of the current operation replayed from Streams, the
  Workspace file `/codex/result.txt` and the owner pod.
- Model: scripted by default, with `script` answers of the form `write:<path>:<text>`, `read:<path>`,
  `count:<counter>`, `hang` and plain text, kept in the object's key-value storage like the pi one; a real provider
  through the environment.
- One tool added to the vendored harness next to `workspace_read` and `workspace_write`: `increment_counter`, which
  calls a `Counter` object as the pi agent does. Its effect is observable and not idempotent, so the counter value
  is the invocation count of the tool across restarts, which a `writeFile` of the same content cannot show.
- A failure injection point for the tests, per operation: `submit` accepts `crashAfter: <tool name>`, stored on the
  operation row. When the settled effect is a tool call with that name (the first effect of a turn is always the
  model round, so effects are selected by what they are, not by their position), the harness checks that the step
  of that effect is settled in `cf_agents_task_steps`, writes a single-use marker for the operation and the effect
  id and clears `crashAfter`, awaits `ctx.storage.sync()` so that the journal and the marker are durable, then
  aborts before the kernel transition records the next checkpoint. On recovery the marker is found and the harness
  does not abort again, so the replayed step reaches the checkpoint. The operation snapshot of the harness is the
  operation row and has none of this, so `Coder` gets a test-only method, `inspect(operationId)`, which reads the
  `cf_agents_task_steps` rows of the operation (effect id, status, whether a result is journaled) and the markers,
  served by `GET /coder/<name>/inspect/<operationId>`. The scripted `hang` interrupts a model round;
  this interrupts the window between a settled step and the checkpoint which consumes it, which is the case `Tasks`
  replay exists for.

## Tests for the README

13. **Coder turn and reactivation**: a prompt makes the model write `/codex/result.txt` and read it back; the
    operation completes with the file content in the answer. Wait for the idle eviction and read the snapshot
    through another pod: the same owner answers, from its local database (eviction releases the instance and the
    lease, the destination and the database stay with the owner), with the same transcript and file.
14. **Recovery from the replica**: delete the owner pod. After the member TTL the next call activates the object on
    a pod which never had its database, with `orphanPolicy: restore`: a different owner, the same snapshot and
    file, restored from Postgres. This is the test that shows what replication buys: the wasm checkpoint, the step
    journal, the transcript and the Workspace move together.
15. **Failover mid-turn, interrupted round**: the model is scripted to call `increment_counter`, then to hang on its
    second round; submit, see the operation running with one tool step journaled and the counter at 1, delete the
    owner pod. The object comes back elsewhere, `Tasks` replays the settled step without running the tool again
    (the counter stays at 1) and reruns the interrupted round, which answers.
16. **Failover mid-turn, settled step**: the same script submitted with `crashAfter: increment_counter`: the object
    aborts after the tool step settled and before the checkpoint consumed it; `inspect` read after the abort shows
    the settled step of the tool effect with its journaled result, the consumed marker, and the operation still at
    the checkpoint before the tool call. On recovery the step replays its journaled result, the
    counter stays at 1 and the turn completes. An effect interrupted before its step settles is run
    again, and the counter shows it: the guarantee is replay of settled steps and at least one run of interrupted
    effects, not exactly-once execution.
17. **Replay**: subscribe to a finished operation from another pod: the whole event log is replayed, in order.
18. **Idempotent submit**: the same `operationId` twice, across a pod loss, is one operation.
19. **Restart and isolation**: the example's own test, `ctx.abort()` from the restart timer after an answer, the
    operation reloaded from storage; then a restart while a call of the object is pending on a hanging model
    round: the pending call fails with the reset error, a `Counter` on the same worker keeps its activation and the
    worker its `threadId` (gap 4).

## Open points

- **Replication latency.** `Streams` writes a row per kernel event and the output gate holds every WebSocket message
  until Postgres acknowledges the commit. A turn with a streaming model produces many small commits; measure the
  cost on the cluster before choosing between the WebSocket protocol and polling for the dashboard.
- **Alarm retry after `ctx.abort()`.** `Lifecycle` passes `{ retryAlarm: false }`; lavoratore's behaviour when an
  alarm handler aborts needs to be checked against what the job driver expects, or the restart test may run the
  alarm twice.
- **Churn.** The `agents` "next" capabilities are experimental and change between minor releases, as pi-durable
  did: pin exact versions, and vendor the example at a named commit.
- **Not needed for the demo**: the `Workspace` execution backends (Code Mode, containers) and the
  `@cloudflare/computer` Vite plugin; only the filesystem is used.

## Plan

1. lavoratore, branch `feat/codex-harness`: gaps 1 to 3 with tests (attachments on the global `WebSocket`,
   `exports`, static `.wasm`, `.txt`, `.html`, `.sql` and `.bin` imports and Wrangler `rules`), docs. Done.
2. The spike, which gates the rest: a `Lifecycle` object with `Tasks`, `Streams`, `Sessions` and `WebSockets` on a
   local member, with the harness ported and the scripted model, run through alarm recovery (a `Tasks` step
   interrupted by a kill, resumed by the alarm after restart) and the restart path contained as in gap 4, with the
   isolation check of test 19. This is where any remaining incompatibility shows.
3. The demo: `Coder` with the `increment_counter` tool and the failure injection point, tests 13 to 16 on two local
   members.
4. Routes, dashboard panel, README tests, deploy and run 13 to 19 on the cluster.
5. A real provider through the environment.
