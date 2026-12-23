import { test, after } from "node:test";
import assert from "node:assert/strict";
import { NonRetryableError, FAILURE_HEADER, type EventContext } from "../../src";
import { collect, createTopics, deleteTopics, env, makeQueue, testConfig, uniq, waitFor } from "./helpers";

// QUEUE_ENV=test: the service uses plain names; Kafka only ever sees test.<name>.
const topic = `it.env-${uniq()}.happened`;
const group = `queue-it-env-${uniq()}`;
const wire = {
  topic: `test.${topic}`,
  retry: [`test.${group}.retry.1m`],
  replay: `test.${group}.replay`,
  dlq: `test.${group}.dlq`,
};
// Admin/reader config without the prefix, to create and read the test.* topics directly.
const raw = testConfig();
const all = [wire.topic, ...wire.retry, wire.replay, wire.dlq];

after(async () => {
  await deleteTopics(raw, all).catch(() => undefined);
});

test("test environment publishes and consumes on test.* topics with plain names in code", async () => {
  await createTopics(raw, all);
  const queue = makeQueue({ env: { ...env, QUEUE_ENV: "test" }, schemaValidation: false });
  assert.equal(queue.config.environment, "test");

  const seen: Array<{ seq: number; ctx: EventContext }> = [];
  queue.subscribe(topic, { group, retries: { inPlace: [], delayed: ["1m"] } }, async (event, ctx) => {
    const { seq } = event.data as { seq: number };
    seen.push({ seq, ctx });
    if (seq === 2) throw new NonRetryableError("bad data");
  });
  const dlq = await collect(raw, [wire.dlq]);
  await queue.start();
  try {
    const result = await queue.publish(topic, { key: "k1", data: { seq: 1 } });
    assert.equal(result.topic, topic, "publish result uses the plain name");
    await queue.publish(topic, { key: "k1", data: { seq: 2 } });

    await waitFor(() => seen.length >= 2 || undefined, 30_000, "both events handled");
    assert.equal(seen[0]!.ctx.topic, topic, "handler sees the plain topic");
    assert.equal(seen[0]!.ctx.group, group, "handler sees the plain group");

    const dead = await waitFor(() => dlq.messages[0], 30_000, "DLQ message on test.<group>.dlq");
    assert.equal(dead.topic, wire.dlq);
    assert.equal(dead.headers[FAILURE_HEADER.originalTopic], topic, "headers carry the plain topic");
    assert.equal(dead.headers[FAILURE_HEADER.group], group);
  } finally {
    await dlq.stop();
    await queue.stop();
  }
});

test("test environment cannot reach a prod topic by mistake: the plain topic does not exist for it", async () => {
  const prodOnly = `it.env-prod-${uniq()}.happened`;
  await createTopics(raw, [prodOnly]);
  const queue = makeQueue({ env: { ...env, QUEUE_ENV: "test" }, schemaValidation: false });
  try {
    // Locally there are no ACLs on the plaintext listener; test.<topic> is missing, so the send fails.
    await assert.rejects(queue.publish(prodOnly, { key: "k", data: {} }));
  } finally {
    await queue.stop();
    await deleteTopics(raw, [prodOnly]).catch(() => undefined);
  }
});
