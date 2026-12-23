import { test, before, after } from "node:test";
import assert from "node:assert/strict";
import { SchemaError, parseEnvelope, HEADER } from "../../src";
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
  reportSchema,
} from "./helpers";

const config = testConfig();
const id = uniq();
const topic = `it.publish-${id}.submitted`;
const noSchemaTopic = `it.publish-${id}.unregistered`;
const queue = makeQueue();

before(async () => {
  await createTopics(config, [topic, noSchemaTopic]);
  await registerSchema(topic, reportSchema);
});

after(async () => {
  await queue.stop();
  await deleteTopics(config, [topic, noSchemaTopic]).catch(() => undefined);
  await dropSchemas([topic]);
});

test("publish validates, sends the envelope and the schema version header", async () => {
  const reader = await collect(config, [topic]);
  try {
    const result = await queue.publish(topic, {
      key: "rep_1",
      data: { reportId: "rep_1", seq: 1 },
      actor: { userId: "usr_12" },
      traceparent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
    });
    assert.equal(result.topic, topic);
    assert.ok(result.partition >= 0);

    const [msg] = await waitFor(() => (reader.messages.length ? reader.messages : undefined), 30_000, "message");
    const e = parseEnvelope(msg!.value, topic);
    assert.equal(e.eventId, result.eventId);
    assert.equal(e.source, "queue-it");
    assert.equal(e.tenantId, "durbin");
    assert.equal(e.traceId, "4bf92f3577b34da6a3ce929d0e0e4736");
    assert.deepEqual(e.actor, { userId: "usr_12" });
    assert.equal(msg!.key, "rep_1");
    assert.equal(msg!.headers[HEADER.schemaVersion], "1");
  } finally {
    await reader.stop();
  }
});

test("invalid data is rejected before reaching Kafka", async () => {
  await assert.rejects(queue.publish(topic, { key: "rep_1", data: { seq: "x" } }), (err: unknown) => {
    assert.ok(err instanceof SchemaError);
    assert.ok(err.issues.some((i) => i.includes("reportId")));
    assert.ok(err.issues.some((i) => i.includes("/seq")));
    return true;
  });
});

test("a topic without a registered schema cannot be published to", async () => {
  await assert.rejects(queue.publish(noSchemaTopic, { key: null, data: { a: 1 } }), /No schema registered/);
});

test("invalid topic names are refused", async () => {
  await assert.rejects(queue.publish("Bad Topic", { key: null, data: {} }), /Invalid topic name/);
});
