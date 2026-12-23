import { test, after } from "node:test";
import assert from "node:assert/strict";
import { KafkaJS } from "@confluentinc/kafka-javascript";
import {
  FAILURE_HEADER,
  NonRetryableError,
  PROCESSED_EVENTS_SQL,
  dlqTopic,
  parseEnvelope,
  pgTransactionRunner,
  producerConfig,
  type EventContext,
  type Queue,
} from "../../src";
import {
  testConfig,
  uniq,
  createGroupTopics,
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
} from "./helpers";

const config = testConfig();
const cleanupTopics: string[] = [];
const cleanupSchemas: string[] = [];
const queues: Queue[] = [];

after(async () => {
  await Promise.allSettled(queues.map((q) => q.stop()));
  await closeDb();
  await deleteTopics(config, cleanupTopics).catch(() => undefined);
  await dropSchemas(cleanupSchemas);
});

/** A fresh event topic + group (with its retry/DLQ topics) for one test. */
async function setup(delays: string[] = ["1s", "2s"]) {
  const id = uniq();
  const topic = `it.consume-${id}.submitted`;
  const group = `queue-it-${id}`;
  const all = await createGroupTopics(config, group, delays, [topic]);
  cleanupTopics.push(...all);
  await registerSchema(topic, reportSchema);
  cleanupSchemas.push(topic);
  const producerQueue = makeQueue();
  queues.push(producerQueue);
  return { id, topic, group, producerQueue };
}

function track(queue: Queue): Queue {
  queues.push(queue);
  return queue;
}

test("handles events once per group, skipping duplicates with idempotency", async () => {
  const { topic, group, producerQueue } = await setup();
  for (const sql of PROCESSED_EVENTS_SQL) await db().query(sql);
  const seen: string[] = [];
  let ctxSeen: EventContext | undefined;
  const queue = track(makeQueue()).subscribe(
    topic,
    { group, idempotency: { db: pgTransactionRunner(db()) } },
    async (event, ctx) => {
      await ctx.tx!.query("SELECT 1");
      seen.push(event.eventId);
      ctxSeen = ctx;
    },
  );
  await queue.start();
  const fixedId = "01JE7R7Q8K4V2YH3N5P6" + uniq().slice(0, 6).toUpperCase().replace(/[ILOU]/g, "A");
  await producerQueue.publish(topic, { key: "rep_1", data: { reportId: "rep_1" }, eventId: fixedId });
  await producerQueue.publish(topic, { key: "rep_1", data: { reportId: "rep_1" }, eventId: fixedId }); // re-publish
  const other = await producerQueue.publish(topic, { key: "rep_1", data: { reportId: "rep_1", seq: 2 } });
  await waitFor(() => seen.length >= 2 || undefined, 45_000, "two events");
  await new Promise((r) => setTimeout(r, 500));
  assert.deepEqual(seen, [fixedId, other.eventId]);
  assert.equal(ctxSeen?.topic, topic);
  assert.equal(ctxSeen?.key, "rep_1");
  assert.equal(ctxSeen?.retryStage, 0);
  const { rows } = await db().query("SELECT count(*)::int AS n FROM processed_events WHERE consumer_group = $1", [group]);
  assert.equal(rows[0].n, 2);
  assert.equal(queue.health().ok, true);
});

test("a rolled-back handler is not recorded as processed and runs again", async () => {
  const { topic, group, producerQueue } = await setup();
  for (const sql of PROCESSED_EVENTS_SQL) await db().query(sql);
  let calls = 0;
  const queue = track(makeQueue()).subscribe(
    topic,
    { group, idempotency: { db: pgTransactionRunner(db()) }, retries: { inPlace: [10], delayed: ["1s"] } },
    async () => {
      calls++;
      if (calls === 1) throw new Error("transient");
    },
  );
  await queue.start();
  const { eventId } = await producerQueue.publish(topic, { key: "k", data: { reportId: "r" } });
  await waitFor(() => calls >= 2 || undefined, 45_000, "second call");
  await new Promise((r) => setTimeout(r, 300));
  assert.equal(calls, 2);
  const { rows } = await db().query("SELECT event_id FROM processed_events WHERE consumer_group = $1", [group]);
  assert.deepEqual(rows, [{ event_id: eventId }]);
});

test("delayed retry runs the same handler after the delay, without re-publishing to the event topic", async () => {
  const { topic, group, producerQueue } = await setup(["1s", "2s"]);
  const calls: Array<{ stage: number; at: number }> = [];
  const queue = track(makeQueue()).subscribe(topic, { group, retries: { inPlace: [], delayed: ["1s", "2s"] } }, async (_e, ctx) => {
    calls.push({ stage: ctx.retryStage, at: Date.now() });
    if (ctx.retryStage < 2) throw new Error(`fail at stage ${ctx.retryStage}`);
  });
  const reader = await collect(config, [topic]);
  try {
    await queue.start();
    await producerQueue.publish(topic, { key: "k", data: { reportId: "r" } });
    await waitFor(() => calls.length >= 3 || undefined, 60_000, "3 calls");
    assert.deepEqual(calls.map((c) => c.stage), [0, 1, 2]);
    assert.ok(calls[1]!.at - calls[0]!.at >= 950, `stage 1 waited ${calls[1]!.at - calls[0]!.at} ms`);
    assert.ok(calls[2]!.at - calls[1]!.at >= 1950, `stage 2 waited ${calls[2]!.at - calls[1]!.at} ms`);
    await new Promise((r) => setTimeout(r, 300));
    assert.equal(reader.messages.length, 1, "event topic saw the event once");
  } finally {
    await reader.stop();
  }
});

test("exhausted retries land in the DLQ with error details", async () => {
  const { topic, group, producerQueue } = await setup(["1s"]);
  let calls = 0;
  const queue = track(makeQueue()).subscribe(topic, { group, retries: { inPlace: [10, 10], delayed: ["1s"] } }, async () => {
    calls++;
    throw new Error("odoo is down");
  });
  const dlq = await collect(config, [dlqTopic(group)]);
  try {
    await queue.start();
    const { eventId } = await producerQueue.publish(topic, { key: "rep_9", data: { reportId: "rep_9" } });
    const [msg] = await waitFor(() => (dlq.messages.length ? dlq.messages : undefined), 60_000, "DLQ message");
    assert.equal(calls, 6, "3 in-place attempts on the event topic + 3 on the retry topic");
    assert.equal(parseEnvelope(msg!.value).eventId, eventId, "original bytes preserved");
    assert.equal(msg!.key, "rep_9");
    assert.equal(msg!.headers[FAILURE_HEADER.dlqReason], "exhausted");
    assert.equal(msg!.headers[FAILURE_HEADER.originalTopic], topic);
    assert.equal(msg!.headers[FAILURE_HEADER.group], group);
    assert.equal(msg!.headers[FAILURE_HEADER.attempt], "1");
    assert.equal(msg!.headers[FAILURE_HEADER.errorMessage], "odoo is down");
    assert.match(msg!.headers[FAILURE_HEADER.errorStack] ?? "", /odoo is down/);
    assert.ok(msg!.headers[FAILURE_HEADER.originalOffset] !== undefined);
    assert.ok(msg!.headers["traceparent"], "business headers kept");
  } finally {
    await dlq.stop();
  }
});

test("NonRetryableError and unreadable messages go straight to the DLQ; other events continue", async () => {
  const { topic, group, producerQueue } = await setup(["1s"]);
  const handled: number[] = [];
  const queue = track(makeQueue()).subscribe(topic, { group, retries: { inPlace: [10], delayed: ["1s"] } }, async (e) => {
    const data = e.data as { seq: number };
    if (data.seq === 1) throw new NonRetryableError("report deleted");
    handled.push(data.seq);
  });
  const dlq = await collect(config, [dlqTopic(group)]);
  try {
    await queue.start();
    await producerQueue.publish(topic, { key: "k", data: { reportId: "r", seq: 1 } });
    // Raw garbage and a schema violation, sent around the SDK.
    const raw = new KafkaJS.Kafka({}).producer(producerConfig(config) as never);
    await raw.connect();
    await raw.send({
      topic,
      messages: [
        { key: "k", value: "{not json" },
        { key: "k", value: JSON.stringify({ ...parseEnvelopeLike(topic), data: { seq: "x" } }) },
      ],
    });
    await raw.disconnect();
    await producerQueue.publish(topic, { key: "k", data: { reportId: "r", seq: 2 } });

    await waitFor(() => (dlq.messages.length >= 3 && handled.length >= 1) || undefined, 60_000, "3 DLQ + 1 handled");
    assert.deepEqual(handled, [2]);
    assert.deepEqual(
      dlq.messages.map((m) => m.headers[FAILURE_HEADER.dlqReason]),
      ["non-retryable", "invalid", "invalid"],
    );
    assert.equal(dlq.messages[1]!.value, "{not json");
  } finally {
    await dlq.stop();
  }
});

test("ordered mode keeps per-key order, pausing only the failing partition", async () => {
  const { topic, group, producerQueue } = await setup([]);
  const order: number[] = [];
  let failuresLeft = 4; // 200 ms, 1 s, 2 s inline, then a 5 s paused wait
  const queue = track(makeQueue()).subscribe(topic, { group, ordered: true, orderedRetryLimitMs: 30_000 }, async (e) => {
    const { seq } = e.data as { seq: number };
    if (seq === 1 && failuresLeft > 0) {
      failuresLeft--;
      throw new Error("not yet");
    }
    order.push(seq);
  });
  await queue.start();
  for (let seq = 0; seq < 5; seq++) await producerQueue.publish(topic, { key: "user_1", data: { reportId: "r", seq } });
  const started = Date.now();
  await waitFor(() => order.length >= 5 || undefined, 60_000, "5 in order");
  assert.deepEqual(order, [0, 1, 2, 3, 4]);
  assert.ok(Date.now() - started >= 8000, "waited through the backoff ladder");
});

test("ordered mode gives up after the time limit, dead-letters, and moves on", async () => {
  const { topic, group, producerQueue } = await setup([]);
  const order: number[] = [];
  const queue = track(makeQueue()).subscribe(topic, { group, ordered: true, orderedRetryLimitMs: 1500 }, async (e) => {
    const { seq } = e.data as { seq: number };
    if (seq === 1) throw new Error("always fails");
    order.push(seq);
  });
  const dlq = await collect(config, [dlqTopic(group)]);
  try {
    await queue.start();
    for (let seq = 0; seq < 3; seq++) await producerQueue.publish(topic, { key: "user_2", data: { reportId: "r", seq } });
    await waitFor(() => (order.length >= 2 && dlq.messages.length >= 1) || undefined, 60_000, "skip + DLQ");
    assert.deepEqual(order, [0, 2]);
    assert.equal(dlq.messages[0]!.headers[FAILURE_HEADER.dlqReason], "ordered-timeout");
  } finally {
    await dlq.stop();
  }
});

test("one group can handle several topics; each group gets every event", async () => {
  const a = await setup(["1s"]);
  const id = uniq();
  const topicB = `it.consume-${id}.approved`;
  await createTopics(config, [topicB]);
  cleanupTopics.push(topicB);
  await registerSchema(topicB, reportSchema);
  cleanupSchemas.push(topicB);
  const otherGroup = `queue-it-other-${id}`;
  await createGroupTopics(config, otherGroup, ["1s"], []);
  cleanupTopics.push(`${otherGroup}.retry.1s`, `${otherGroup}.replay`, `${otherGroup}.dlq`);

  const seen: string[] = [];
  const otherSeen: string[] = [];
  const queue = track(makeQueue())
    .subscribe(a.topic, { group: a.group, retries: { delayed: ["1s"] } }, async (_e, ctx) => {
      seen.push(ctx.topic);
    })
    .subscribe(topicB, { group: a.group, retries: { delayed: ["1s"] } }, async (_e, ctx) => {
      seen.push(ctx.topic);
    })
    .subscribe(a.topic, { group: otherGroup, retries: { delayed: ["1s"] } }, async (_e, ctx) => {
      otherSeen.push(ctx.topic);
    });
  assert.throws(() => queue.subscribe(a.topic, { group: a.group, ordered: true }, async () => {}), /different options/);
  await queue.start();
  await a.producerQueue.publish(a.topic, { key: "k", data: { reportId: "r" } });
  await a.producerQueue.publish(topicB, { key: "k", data: { reportId: "r" } });
  await waitFor(() => (seen.length >= 2 && otherSeen.length >= 1) || undefined, 45_000, "both groups");
  assert.deepEqual([...seen].sort(), [a.topic, topicB].sort());
  assert.deepEqual(otherSeen, [a.topic]);
  const health = queue.health();
  assert.equal(health.groups.length, 2);
  assert.ok(health.groups.every((g) => g.status === "running"));
});

function parseEnvelopeLike(topic: string) {
  return {
    eventId: "01JE7R7Q8K4V2YH3N5P6ABCDEF",
    type: topic,
    source: "raw",
    occurredAt: new Date().toISOString(),
    tenantId: "durbin",
    traceId: "4bf92f3577b34da6a3ce929d0e0e4736",
  };
}
