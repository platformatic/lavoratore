import { DurableObject } from "cloudflare:workers";

interface Env {
  COUNTERS: DurableObjectNamespace<Counter>;
}

// Every unique counter name maps to a separate Durable Object instance.
// Its SQLite storage survives restarts, evictions and deployments.
export class Counter extends DurableObject<Env> {
  constructor(ctx: DurableObjectState, env: Env) {
    super(ctx, env);
    this.ctx.storage.sql.exec(`
      CREATE TABLE IF NOT EXISTS counter (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        value INTEGER NOT NULL
      )
    `);
    this.ctx.storage.sql.exec(
      "INSERT OR IGNORE INTO counter (id, value) VALUES (1, 0)"
    );
  }

  async value(): Promise<number> {
    const row = this.ctx.storage.sql.exec<{ value: number }>(
      "SELECT value FROM counter WHERE id = 1"
    ).one();
    return row.value;
  }

  async increment(): Promise<number> {
    // Atomic statement: concurrent requests cannot lose increments.
    const row = this.ctx.storage.sql.exec<{ value: number }>(
      "UPDATE counter SET value = value + 1 WHERE id = 1 RETURNING value"
    ).one();
    return row.value;
  }

  async reset(): Promise<number> {
    this.ctx.storage.sql.exec("UPDATE counter SET value = 0 WHERE id = 1");
    return 0;
  }
}

function json(data: unknown, status = 200): Response {
  return new Response(JSON.stringify(data), {
    status,
    headers: { "content-type": "application/json; charset=utf-8" },
  });
}

export default {
  async fetch(request: Request, env: Env): Promise<Response> {
    const url = new URL(request.url);
    const match = /^\/counter\/([a-zA-Z0-9_-]{1,64})$/.exec(url.pathname);
    if (!match) {
      return json({
        usage: {
          read: "GET /counter/demo",
          increment: "POST /counter/demo",
          reset: "DELETE /counter/demo",
        },
      });
    }

    const name = match[1];
    const counter = env.COUNTERS.getByName(name);

    switch (request.method) {
      case "GET":
        return json({ name, value: await counter.value() });
      case "POST":
        return json({ name, value: await counter.increment() });
      case "DELETE":
        // Demo only: add authentication before exposing mutations publicly.
        return json({ name, value: await counter.reset() });
      default:
        return json({ error: "Method not allowed" }, 405);
    }
  },
} satisfies ExportedHandler<Env>;
