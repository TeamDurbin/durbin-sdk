import "reflect-metadata";
import { test, before, after } from "node:test";
import assert from "node:assert/strict";
import { DataSource } from "typeorm";
import {
  OUTBOX_INDEX_SQL,
  SchemaError,
  parseEnvelope,
  pgTransactionRunner,
  rowsOf,
  type SqlExecutor,
  type TransactionRunner,
} from "../../src";
import {
  testConfig,
  uniq,
  createTopics,
  deleteTopics,
  registerSchema,
  dropSchemas,
  makeQueue,
  collect,
  waitFor,
  db,
  closeDb,
  reportSchema,
  env,
} from "./helpers";

const config = testConfig();
const id = uniq();
const topic = `it.outbox-${id}.submitted`;
const otherTopic = `it.outbox-${id}.approved`;
const table = `outbox_it_${id}`;
const outbox = { table };

// Same shape as Durbin Setu's outboxEvent entity (timestamp without time zone, varchar status).
async function createOutboxTable() {
  await db().query(`CREATE TABLE "${table}" (
    "id" SERIAL PRIMARY KEY,
    "eventType" varchar NOT NULL,
    "payload" jsonb NOT NULL,
    "status" varchar NOT NULL DEFAULT 'PENDING',
    "createdAt" timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP,
    "processedAt" timestamp NULL
  )`);
  for (const sql of OUTBOX_INDEX_SQL(table)) await db().query(sql);
}

/** Event ids the reader saw, limited to `ids` (topics are shared between tests). */
function seenOf(messages: Array<{ value: string }>, ids: string[]): string[] {
  const wanted = new Set(ids);
  return messages.map((m) => parseEnvelope(m.value).eventId).filter((e) => wanted.has(e));
}

async function statuses(): Promise<Record<string, number>> {
  const { rows } = await db().query(`SELECT status, count(*)::int AS n FROM "${table}" GROUP BY status`);
  return Object.fromEntries(rows.map((r: { status: string; n: number }) => [r.status, r.n]));
}

before(async () => {
  await createTopics(config, [topic, otherTopic]);
  await registerSchema(topic, reportSchema);
  await registerSchema(otherTopic, reportSchema);
  await createOutboxTable();
});

after(async () => {
  await db().query(`DROP TABLE IF EXISTS "${table}"`);
  await closeDb();
  await deleteTopics(config, [topic, otherTopic]).catch(() => undefined);
  await dropSchemas([topic, otherTopic]);
});

test("rows are published only after commit, in order, and old-style PENDING rows are left alone", async () => {
  const queue = makeQueue({ outbox });
  const runner = pgTransactionRunner(db());
  const reader = await collect(config, [topic]);
  try {
    // A legacy row for the existing SQS publisher.
    await db().query(`INSERT INTO "${table}" ("eventType", "payload") VALUES ('EXPENSE_SUBMITTED', '{"legacy":true}')`);

    const committed: string[] = [];
    await runner.transaction(async (tx) => {
      for (let seq = 0; seq < 5; seq++) {
        const e = await queue.outbox(tx).add(topic, { key: "rep_1", data: { reportId: "rep_1", seq } });
        committed.push(e.eventId);
      }
    });
    await assert.rejects(
      runner.transaction(async (tx) => {
        await queue.outbox(tx).add(topic, { key: "rep_1", data: { reportId: "rep_1", seq: 99 } });
        throw new Error("business rule failed");
      }),
      /business rule failed/,
    );
    // Invalid data fails the business transaction instead of being stored.
    await assert.rejects(
      runner.transaction((tx) => queue.outbox(tx).add(topic, { key: "rep_1", data: { seq: 1 } })),
      SchemaError,
    );

    const relay = queue.startOutboxRelay({ db: runner, intervalMs: 50 });
    await waitFor(() => reader.messages.length >= 5 || undefined, 30_000, "5 published");
    await new Promise((r) => setTimeout(r, 500)); // nothing more should arrive
    assert.deepEqual(
      reader.messages.map((m) => parseEnvelope(m.value).eventId), // first test: the topic holds only these
      committed,
      "exactly the committed events, in order",
    );
    assert.deepEqual(await statuses(), { PENDING: 1, KAFKA_PUBLISHED: 5 });
    const { rows } = await db().query(`SELECT count(*)::int AS n FROM "${table}" WHERE "processedAt" IS NOT NULL`);
    assert.equal(rows[0].n, 5);

    const backlog = await relay.backlog();
    assert.equal(backlog.rows, 0);
  } finally {
    await reader.stop();
    await queue.stop();
  }
});

test("two relays never publish concurrently, so per-key order holds", async () => {
  await db().query(`DELETE FROM "${table}"`);
  const qa = makeQueue({ outbox });
  const qb = makeQueue({ outbox });
  const runner = pgTransactionRunner(db());
  const reader = await collect(config, [topic]);
  try {
    const expected: string[] = [];
    for (let batch = 0; batch < 10; batch++) {
      await runner.transaction(async (tx) => {
        for (let i = 0; i < 20; i++) {
          const seq = batch * 20 + i;
          expected.push((await qa.outbox(tx).add(topic, { key: "rep_order", data: { reportId: "rep_order", seq } })).eventId);
        }
      });
    }
    qa.startOutboxRelay({ db: runner, intervalMs: 5, batchSize: 7 });
    qb.startOutboxRelay({ db: runner, intervalMs: 5, batchSize: 7 });
    await waitFor(() => seenOf(reader.messages, expected).length >= expected.length || undefined, 60_000, "all published");
    await new Promise((r) => setTimeout(r, 300));
    assert.deepEqual(seenOf(reader.messages, expected), expected);
  } finally {
    await reader.stop();
    await qa.stop();
    await qb.stop();
  }
});

test("a crash between publish and marking rows re-publishes them (never loses them)", async () => {
  await db().query(`DELETE FROM "${table}"`);
  const queue = makeQueue({ outbox });
  const real = pgTransactionRunner(db());
  let failUpdates = 1;
  // Fails the transaction at the UPDATE, after Kafka has acknowledged the batch.
  const flaky: TransactionRunner = {
    transaction: (work) =>
      real.transaction((tx) =>
        work({
          query: async (sql: string, params?: unknown[]) => {
            if (sql.startsWith("UPDATE") && failUpdates > 0) {
              failUpdates--;
              throw new Error("simulated crash before commit");
            }
            return tx.query(sql, params);
          },
        } satisfies SqlExecutor),
      ),
  };
  const reader = await collect(config, [topic]);
  try {
    const ids: string[] = [];
    await real.transaction(async (tx) => {
      for (let seq = 0; seq < 3; seq++) ids.push((await queue.outbox(tx).add(topic, { key: "k", data: { reportId: "r", seq } })).eventId);
    });
    const relay = queue.startOutboxRelay({ db: flaky, intervalMs: 20 });
    await waitFor(() => seenOf(reader.messages, ids).length >= 6 || undefined, 30_000, "re-published batch");
    await new Promise((r) => setTimeout(r, 300));
    assert.deepEqual(seenOf(reader.messages, ids), [...ids, ...ids], "whole batch delivered twice, in order (consumers dedupe on eventId)");
    assert.deepEqual(await statuses(), { KAFKA_PUBLISHED: 3 });
    assert.ok(relay.lastSuccessAt);
  } finally {
    await reader.stop();
    await queue.stop();
  }
});

test("rows that can never be published are marked failed and do not block the rest", async () => {
  await db().query(`DELETE FROM "${table}"`);
  const queue = makeQueue({ outbox });
  const runner = pgTransactionRunner(db());
  const reader = await collect(config, [otherTopic]);
  try {
    // Written while the registry was down (no schemaVersion) with data that fails the schema.
    const bad = {
      queue: 1,
      topic: otherTopic,
      key: "k",
      envelope: {
        eventId: "01JE7R7Q8K4V2YH3N5P6ABCDEF",
        type: otherTopic,
        source: "queue-it",
        occurredAt: new Date().toISOString(),
        tenantId: "durbin",
        traceId: "4bf92f3577b34da6a3ce929d0e0e4736",
        data: { seq: 1 },
      },
    };
    await db().query(`INSERT INTO "${table}" ("eventType","payload","status") VALUES ($1, $2, 'KAFKA_PENDING')`, [otherTopic, JSON.stringify(bad)]);
    await db().query(`INSERT INTO "${table}" ("eventType","payload","status") VALUES ($1, '{"not":"ours"}', 'KAFKA_PENDING')`, [otherTopic]);
    let good = "";
    await runner.transaction(async (tx) => {
      good = (await queue.outbox(tx).add(otherTopic, { key: "k", data: { reportId: "ok" } })).eventId;
    });
    queue.startOutboxRelay({ db: runner, intervalMs: 20 });
    await waitFor(() => seenOf(reader.messages, [good]).length >= 1 || undefined, 30_000, "good row");
    await new Promise((r) => setTimeout(r, 200));
    assert.deepEqual(await statuses(), { KAFKA_FAILED: 2, KAFKA_PUBLISHED: 1 });
  } finally {
    await reader.stop();
    await queue.stop();
  }
});

test("cleanup deletes only old published rows", async () => {
  await db().query(`DELETE FROM "${table}"`);
  const queue = makeQueue({ outbox });
  const runner = pgTransactionRunner(db());
  try {
    await db().query(
      `INSERT INTO "${table}" ("eventType","payload","status","processedAt") VALUES
        ('a.b.c','{}','KAFKA_PUBLISHED', CURRENT_TIMESTAMP - interval '8 days'),
        ('a.b.c','{}','KAFKA_PUBLISHED', CURRENT_TIMESTAMP - interval '1 day'),
        ('a.b.c','{}','SENT',            CURRENT_TIMESTAMP - interval '30 days')`,
    );
    const relay = queue.startOutboxRelay({ db: runner, intervalMs: 60_000 });
    await relay.stop();
    assert.equal(await relay.cleanup(), 0, "first loop iteration already cleaned up");
    assert.deepEqual(await statuses(), { KAFKA_PUBLISHED: 1, SENT: 1 });
  } finally {
    await queue.stop();
  }
});

test("works with a TypeORM DataSource and EntityManager", async () => {
  await db().query(`DELETE FROM "${table}"`);
  const ds = new DataSource({ type: "postgres", url: env.DATABASE_URL, entities: [] });
  await ds.initialize();
  const queue = makeQueue({ outbox });
  const reader = await collect(config, [topic]);
  try {
    let eventId = "";
    await ds.transaction(async (manager) => {
      eventId = (await queue.outbox(manager).add(topic, { key: "rep_t", data: { reportId: "rep_t" } })).eventId;
    });
    queue.startOutboxRelay({ db: ds }); // DataSource is a TransactionRunner as is
    await waitFor(() => reader.messages.find((m) => parseEnvelope(m.value).eventId === eventId), 30_000, "typeorm row");
    const rows = rowsOf(await ds.query(`SELECT status FROM "${table}"`));
    assert.deepEqual(rows, [{ status: "KAFKA_PUBLISHED" }]);
  } finally {
    await reader.stop();
    await queue.stop();
    await ds.destroy();
  }
});
