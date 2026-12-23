import { test } from "node:test";
import assert from "node:assert/strict";
import {
  ConfigError,
  SchemaError,
  SchemaRegistryClient,
  SchemaValidator,
  RegistryUnavailableError,
  RegistryRequestError,
  normalizeSubscribeOptions,
  headersToStrings,
  businessHeaders,
  FAILURE_HEADER,
  rowsOf,
  pgTransactionRunner,
  resolveOutboxTable,
  isOutboxPayload,
  OUTBOX_INDEX_SQL,
  createQueue,
  type LoggerLike,
} from "../../src";
import { truncate } from "../../src/consumer/headers";
import { quoteIdent } from "../../src/db";
import { createMetrics } from "../../src/metrics";
import { defaultLogger } from "../../src/logger";

const silent: LoggerLike = { debug() {}, info() {}, warn() {}, error() {} };

test("subscribe options: defaults and validation", () => {
  const n = normalizeSubscribeOptions({ group: "odoo-sync-expense" });
  assert.deepEqual(n.inPlace, [200, 1000, 2000]);
  assert.deepEqual(n.delayed, ["1m", "10m", "1h"]);
  assert.equal(n.ordered, false);
  assert.equal(n.orderedRetryLimitMs, 300_000);
  assert.equal(n.concurrency, 4);
  assert.equal(n.startFrom, "earliest");

  assert.deepEqual(normalizeSubscribeOptions({ group: "inbox-writer", ordered: true }).delayed, []);
  assert.throws(() => normalizeSubscribeOptions({ group: "bad" }), ConfigError);
  assert.throws(() => normalizeSubscribeOptions({ group: "a-b", retries: { delayed: ["1m", "1m"] } }), /repeat/);
  assert.throws(() => normalizeSubscribeOptions({ group: "a-b", retries: { delayed: ["1d"] } }), ConfigError);
  assert.throws(() => normalizeSubscribeOptions({ group: "a-b", retries: { inPlace: [60_000] } }), /0–10000/);
  assert.throws(() => normalizeSubscribeOptions({ group: "a-b", ordered: true, retries: { delayed: ["1m"] } }), /break order/);
  assert.throws(() => normalizeSubscribeOptions({ group: "a-b", concurrency: 0 }), ConfigError);
});

test("headers: string conversion, SDK headers stripped, truncation", () => {
  const h = headersToStrings({ a: Buffer.from("x"), b: "y", c: [Buffer.from("1"), Buffer.from("2")], d: undefined });
  assert.deepEqual(h, { a: "x", b: "y", c: "2" });
  assert.deepEqual(businessHeaders({ traceparent: "t", [FAILURE_HEADER.attempt]: "2", [FAILURE_HEADER.errorStack]: "s" }), {
    traceparent: "t",
  });
  assert.equal(truncate("short", 10), "short");
  const long = truncate("é".repeat(100), 21);
  assert.ok(Buffer.byteLength(long) <= 21);
  assert.ok(long.endsWith("..."));
});

test("rowsOf normalises TypeORM and pg results", () => {
  assert.deepEqual(rowsOf([{ a: 1 }]), [{ a: 1 }]);
  assert.deepEqual(rowsOf({ rows: [{ a: 1 }] }), [{ a: 1 }]);
  assert.deepEqual(rowsOf([[{ a: 1 }], 1]), [{ a: 1 }]);
  assert.deepEqual(rowsOf(undefined), []);
});

test("quoteIdent quotes each part", () => {
  assert.equal(quoteIdent("outboxEvent"), '"outboxEvent"');
  assert.equal(quoteIdent("public.outboxEvent"), '"public"."outboxEvent"');
  assert.equal(quoteIdent('we"ird'), '"we""ird"');
});

test("pgTransactionRunner commits, rolls back and releases", async () => {
  const log: string[] = [];
  let released: unknown;
  const client = {
    query: async (sql: string) => {
      log.push(sql);
      return { rows: [] };
    },
    release: (err?: unknown) => {
      released = err;
    },
  };
  const runner = pgTransactionRunner({ connect: async () => client });
  assert.equal(await runner.transaction(async (tx) => (await tx.query("SELECT 1"), 42)), 42);
  assert.deepEqual(log, ["BEGIN", "SELECT 1", "COMMIT"]);
  assert.equal(released, false);
  log.length = 0;
  await assert.rejects(runner.transaction(async () => Promise.reject(new Error("boom"))), /boom/);
  assert.deepEqual(log, ["BEGIN", "ROLLBACK"]);
});

test("outbox table defaults match Durbin Setu and use distinct statuses", () => {
  const t = resolveOutboxTable();
  assert.equal(t.table, '"outboxEvent"');
  assert.equal(t.col.processedAt, '"processedAt"');
  assert.equal(t.pending, "KAFKA_PENDING");
  assert.notEqual(t.pending, "PENDING", "must not collide with the existing SQS publisher");
  const custom = resolveOutboxTable({ table: "events.outbox", columns: { eventType: "event_type" }, pendingStatus: "P" });
  assert.equal(custom.table, '"events"."outbox"');
  assert.equal(custom.col.eventType, '"event_type"');
  assert.equal(custom.pending, "P");
  assert.equal(OUTBOX_INDEX_SQL().length, 2);
  assert.match(OUTBOX_INDEX_SQL()[0]!, /WHERE "status" = 'KAFKA_PENDING'/);
});

test("isOutboxPayload recognises SDK payloads only", () => {
  assert.ok(isOutboxPayload({ queue: 1, topic: "a.b.c", key: null, envelope: {} }));
  assert.equal(isOutboxPayload({ legacy: true }), false);
  assert.equal(isOutboxPayload({ queue: 2, topic: "a.b.c", key: null, envelope: {} }), false);
  assert.equal(isOutboxPayload(null), false);
});

function fakeRegistry(handler: (url: string, init: RequestInit) => { status: number; body?: unknown }) {
  const calls: string[] = [];
  const fetchImpl = (async (url: string, init: RequestInit) => {
    calls.push(`${init.method} ${url}`);
    const { status, body } = handler(url, init);
    return new Response(body === undefined ? "" : JSON.stringify(body), { status });
  }) as unknown as typeof fetch;
  return { client: new SchemaRegistryClient({ url: "http://reg/", fetch: fetchImpl, username: "u", password: "p" }), calls };
}

const schemaV1 = { type: "object", properties: { id: { type: "string" } }, required: ["id"] };

test("registry client maps responses and errors", async () => {
  const { client, calls } = fakeRegistry((url) => {
    if (url.endsWith("/versions/latest")) return { status: 200, body: { subject: "t-value", version: 3, id: 7, schemaType: "JSON", schema: JSON.stringify(schemaV1) } };
    if (url.includes("missing")) return { status: 404, body: { error_code: 40401, message: "Subject not found" } };
    if (url.includes("broken")) return { status: 503, body: { message: "unavailable" } };
    return { status: 422, body: { error_code: 42201, message: "Invalid schema" } };
  });
  const latest = await client.getLatest("t-value");
  assert.equal(latest?.version, 3);
  assert.deepEqual(latest?.schema, schemaV1);
  assert.equal(calls[0], "GET http://reg/subjects/t-value/versions/latest");
  assert.equal(await client.getVersion("missing-value", 1), undefined);
  await assert.rejects(client.getVersion("broken-value", 1), RegistryUnavailableError);
  await assert.rejects(client.register("x-value", {}), (e: unknown) => e instanceof RegistryRequestError && e.errorCode === 42201);
});

test("validator: publish needs a schema, consume tolerates a missing one, versions are cached", async () => {
  let latestCalls = 0;
  const { client } = fakeRegistry((url) => {
    if (url.includes("/subjects/a.b.c-value/versions/latest")) {
      latestCalls++;
      return { status: 200, body: { subject: "a.b.c-value", version: 2, id: 1, schemaType: "JSON", schema: JSON.stringify(schemaV1) } };
    }
    if (url.includes("/subjects/a.b.c-value/versions/1")) {
      return { status: 200, body: { subject: "a.b.c-value", version: 1, id: 1, schemaType: "JSON", schema: JSON.stringify({ type: "object" }) } };
    }
    return { status: 404, body: { error_code: 40401 } };
  });
  const v = new SchemaValidator(client, { logger: silent });
  assert.equal(await v.validateForPublish("a.b.c", { id: "x" }), 2);
  await v.validateForPublish("a.b.c", { id: "y" });
  assert.equal(latestCalls, 1, "latest is cached");
  await assert.rejects(v.validateForPublish("a.b.c", {}), (e: unknown) => e instanceof SchemaError && /required/.test(e.message));
  await assert.rejects(v.validateForPublish("x.y.z", {}), /No schema registered/);

  await v.validateForConsume("a.b.c", {}, 1); // v1 accepts anything
  await assert.rejects(v.validateForConsume("a.b.c", {}, 2), SchemaError);
  await assert.rejects(v.validateForConsume("a.b.c", {}, 9), /not in the registry/);
  await v.validateForConsume("x.y.z", { whatever: 1 }); // unregistered topic: warn only
});

test("validator keeps using a cached schema when the registry goes down", async () => {
  let up = true;
  const { client } = fakeRegistry(() =>
    up
      ? { status: 200, body: { subject: "a.b.c-value", version: 1, id: 1, schemaType: "JSON", schema: JSON.stringify(schemaV1) } }
      : { status: 503 },
  );
  const v = new SchemaValidator(client, { logger: silent, latestTtlMs: 0 });
  await v.validateForPublish("a.b.c", { id: "x" });
  up = false;
  assert.equal(await v.validateForPublish("a.b.c", { id: "x" }), 1);
  const cold = new SchemaValidator(client, { logger: silent });
  await assert.rejects(cold.validateForPublish("a.b.c", { id: "x" }), RegistryUnavailableError);
});

test("validator supports draft 2020-12 schemas and rejects non-JSON schema types", async () => {
  const { client } = fakeRegistry((url) =>
    url.includes("avro")
      ? { status: 200, body: { subject: "s", version: 1, id: 1, schemaType: "AVRO", schema: "{}" } }
      : {
          status: 200,
          body: {
            subject: "s",
            version: 1,
            id: 1,
            schemaType: "JSON",
            schema: JSON.stringify({ $schema: "https://json-schema.org/draft/2020-12/schema", type: "object", $defs: { ts: { type: "string", format: "date-time" } }, properties: { at: { $ref: "#/$defs/ts" } } }),
          },
        },
  );
  const v = new SchemaValidator(client, { logger: silent });
  await v.validateForPublish("d.e.f", { at: "2026-12-07T10:00:00Z" });
  await assert.rejects(v.validateForPublish("d.e.f", { at: "yesterday" }), /format/);
  await assert.rejects(v.validateForPublish("avro.x.y", {}), /only JSON Schema/);
});

test("createQueue refuses to run without a registry in production", () => {
  assert.throws(
    () => createQueue({ service: "svc-a", env: { QUEUE_BROKERS: "b:9092", NODE_ENV: "production" }, logger: silent }),
    /QUEUE_SCHEMA_REGISTRY_URL/,
  );
  assert.ok(createQueue({ service: "svc-a", env: { QUEUE_BROKERS: "b:9092", NODE_ENV: "production" }, logger: silent, schemaValidation: false }));
});

test("subscribe rules", () => {
  const q = createQueue({ service: "svc-a", env: { QUEUE_BROKERS: "b:9092" }, logger: silent });
  q.subscribe("a.b.c", { group: "svc-a-work" }, async () => {});
  assert.throws(() => q.subscribe("a.b.c", { group: "svc-a-work" }, async () => {}), /already has a handler/);
  assert.throws(() => q.subscribe("a.b.c.retry", { group: "svc-a-x" }, async () => {}), /Invalid topic/);
  assert.throws(() => q.subscribe([], { group: "svc-a-x" }, async () => {}), /at least one/);
  assert.equal(q.health().ok, false, "not started");
});

test("metrics register once per process and record through obs.metrics", async () => {
  const registered = new Map<string, { calls: Array<[string, Record<string, string>, number?]> }>();
  const make = (kind: string) =>
    class {
      calls: Array<[string, Record<string, string>, number?]> = [];
      collect?: () => void;
      constructor(cfg: { name: string; collect?: () => void }) {
        if (registered.has(cfg.name)) throw new Error(`duplicate ${cfg.name}`);
        registered.set(cfg.name, this);
        this.collect = cfg.collect;
      }
      inc(labels: Record<string, string>, v?: number) {
        this.calls.push([kind, labels, v]);
      }
      observe(labels: Record<string, string>, v: number) {
        this.calls.push([kind, labels, v]);
      }
      set(labels: Record<string, string>, v: number) {
        this.calls.push([kind, labels, v]);
      }
    };
  const obs = {
    metrics: {
      register: { getSingleMetric: (n: string) => registered.get(n) },
      client: { Counter: make("counter"), Histogram: make("histogram"), Gauge: make("gauge") },
    },
  };
  const m = createMetrics(obs as never, "svc-a");
  createMetrics(obs as never, "svc-a"); // second queue in the same process reuses metrics
  m.published("a.b.c", "ok", 0.01, 3);
  m.deadLettered("svc-a-work", "a.b.c", "exhausted");
  m.eventAge("svc-a-work", "a.b.c", 42);
  m.outboxBacklog(5, 12);
  assert.deepEqual(registered.get("queue_published_total")!.calls[0], ["counter", { service: "svc-a", env: "prod", topic: "a.b.c", result: "ok" }, 3]);
  assert.deepEqual(registered.get("queue_dlq_total")!.calls[0]![1], { service: "svc-a", env: "prod", group: "svc-a-work", topic: "a.b.c", reason: "exhausted" });
  const age = registered.get("queue_oldest_message_age_seconds") as unknown as { calls: unknown[][]; collect: () => void };
  assert.deepEqual(age.calls[0], ["gauge", { service: "svc-a", env: "prod", group: "svc-a-work", topic: "a.b.c", queue: "svc-a-work:a.b.c" }, 42]);
  age.collect();
  assert.equal(age.calls.at(-1)![2], 42, "fresh value kept on scrape");
  const realNow = Date.now;
  Date.now = () => realNow() + 61_000;
  try {
    age.collect();
  } finally {
    Date.now = realNow;
  }
  assert.equal(age.calls.at(-1)![2], 0, "idle group reports 0 after a minute");
  assert.equal(registered.get("outbox_oldest_pending_seconds")!.calls[0]![2], 12);
  for (const name of ["queue_consumed_total", "queue_handler_duration_seconds", "queue_retries_total", "queue_ordered_skipped_total", "queue_outbox_pending_rows", "queue_outbox_relay_errors_total"]) {
    assert.ok(registered.has(name), name);
  }
});

test("metrics carry the environment label", () => {
  const calls: Array<Record<string, string>> = [];
  const Metric = class {
    inc(labels: Record<string, string>) {
      calls.push(labels);
    }
    observe() {}
    set() {}
  };
  const obs = {
    metrics: { register: { getSingleMetric: () => undefined }, client: { Counter: Metric, Histogram: Metric, Gauge: Metric } },
  };
  const m = createMetrics(obs as never, "svc-a", "test");
  m.deadLettered("svc-a-work", "a.b.c", "exhausted");
  assert.deepEqual(calls[0], { service: "svc-a", env: "test", group: "svc-a-work", topic: "a.b.c", reason: "exhausted" });
});

test("defaultLogger serializes Error objects on warn and error", () => {
  const lines: string[] = [];
  const orig = process.stderr.write.bind(process.stderr);
  (process.stderr as { write: unknown }).write = (chunk: string) => (lines.push(String(chunk)), true);
  try {
    defaultLogger.warn({ err: new Error("boom-warn") }, "w");
    defaultLogger.error({ err: new Error("boom-error") }, "e");
  } finally {
    (process.stderr as { write: unknown }).write = orig;
  }
  const [w, e] = lines.map((l) => JSON.parse(l));
  assert.equal(w.err.message, "boom-warn");
  assert.ok(w.err.stack);
  assert.equal(e.err.message, "boom-error");
});
