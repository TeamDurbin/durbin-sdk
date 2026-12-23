import { test, after } from "node:test";
import assert from "node:assert/strict";
import { KafkaJS } from "@confluentinc/kafka-javascript";
import {
  producerConfig,
  consumerConfig,
  buildEnvelope,
  serializeEnvelope,
  envelopeHeaders,
  parseEnvelope,
  parseTraceparent,
  HEADER,
  type EventEnvelope,
} from "../../src";
import { env, testConfig, uniq, createTopics, deleteTopics, waitFor } from "./helpers";

const config = testConfig();
const topic = `it.smoke-${uniq()}.happened`;
const group = `queue-it-smoke-${uniq()}`;

after(async () => {
  await deleteTopics(config, [topic]).catch(() => undefined);
});

test("auto topic creation is disabled, as in production", async () => {
  const kafka = new KafkaJS.Kafka({});
  const producer = kafka.producer({ ...producerConfig(config), "message.timeout.ms": 3000 } as never);
  await producer.connect();
  try {
    await assert.rejects(
      producer.send({ topic: `it.missing-${uniq()}.topic`, messages: [{ value: "x" }] }),
      "publishing to an undeclared topic must fail",
    );
  } finally {
    await producer.disconnect();
  }
});

test("envelope round-trips through Kafka with platform producer/consumer settings", async () => {
  await createTopics(config, [topic]);
  const kafka = new KafkaJS.Kafka({});

  const sent = Array.from({ length: 5 }, (_, i) =>
    buildEnvelope({ type: topic, source: config.service, tenantId: "durbin", data: { seq: i, reportId: "rep_1" } }),
  );

  const producer = kafka.producer(producerConfig(config) as never);
  await producer.connect();
  await producer.send({
    topic,
    messages: sent.map((e) => ({ key: "rep_1", value: serializeEnvelope(e), headers: envelopeHeaders(e, { schemaVersion: 1 }) })),
  });
  await producer.disconnect();

  const received: Array<{ envelope: EventEnvelope; headers: Record<string, string>; partition: number; key: string }> = [];
  const consumer = kafka.consumer(consumerConfig(config, group) as never);
  await consumer.connect();
  await consumer.subscribe({ topics: [topic] });
  await consumer.run({
    eachMessage: async ({ message, partition }) => {
      const headers = Object.fromEntries(
        Object.entries(message.headers ?? {}).map(([k, v]) => [k, Buffer.isBuffer(v) ? v.toString() : String(v)]),
      );
      received.push({ envelope: parseEnvelope(message.value, topic), headers, partition, key: String(message.key) });
    },
  });

  try {
    await waitFor(() => (received.length >= sent.length ? true : undefined), 30_000, "5 messages");
  } finally {
    await consumer.disconnect();
  }

  // Same key → same partition → original order.
  assert.deepEqual(received.map((r) => r.envelope), sent);
  assert.equal(new Set(received.map((r) => r.partition)).size, 1);
  assert.ok(received.every((r) => r.key === "rep_1"));
  for (const r of received) {
    assert.equal(r.headers[HEADER.eventId], r.envelope.eventId);
    assert.equal(r.headers[HEADER.schemaVersion], "1");
    assert.equal(parseTraceparent(r.headers[HEADER.traceparent])?.traceId, r.envelope.traceId);
  }
});

test("schema registry speaks the Confluent-compatible API with JSON Schema", async () => {
  const url = env.QUEUE_SCHEMA_REGISTRY_URL;
  const subject = `it.smoke-${uniq()}.happened-value`;
  const headers = { "content-type": "application/vnd.schemaregistry.v1+json" };
  const v1 = { type: "object", properties: { reportId: { type: "string" } }, required: ["reportId"] };

  const reg = await fetch(`${url}/subjects/${subject}/versions`, {
    method: "POST",
    headers,
    body: JSON.stringify({ schemaType: "JSON", schema: JSON.stringify(v1) }),
  });
  assert.equal(reg.status, 200, await reg.clone().text());
  const { id } = (await reg.json()) as { id: number };
  assert.ok(Number.isInteger(id));

  const latest = await fetch(`${url}/subjects/${subject}/versions/latest`);
  assert.equal(latest.status, 200);
  const body = (await latest.json()) as { version: number; schemaType: string; schema: string };
  assert.equal(body.version, 1);
  assert.equal(body.schemaType, "JSON");
  assert.deepEqual(JSON.parse(body.schema), v1);

  await fetch(`${url}/subjects/${subject}`, { method: "DELETE" });
});
