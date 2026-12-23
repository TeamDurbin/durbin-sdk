import { test } from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
  resolveConfig,
  connectionConfig,
  producerConfig,
  consumerConfig,
  PRODUCER_DEFAULTS,
  ConfigError,
  kafkaName,
  logicalName,
} from "../../src";

const service = "durbin-setu-api";

test("brokers come from options or QUEUE_BROKERS", () => {
  assert.deepEqual(resolveConfig({ service, kafka: { brokers: ["a:9092"] } }, {}).kafka.brokers, ["a:9092"]);
  assert.deepEqual(resolveConfig({ service }, { QUEUE_BROKERS: " a:9092, b:9092 ,," }).kafka.brokers, ["a:9092", "b:9092"]);
  assert.throws(() => resolveConfig({ service }, {}), ConfigError);
});

test("service name is validated", () => {
  assert.throws(() => resolveConfig({ service: "Durbin Setu" }, { QUEUE_BROKERS: "a:9092" }), ConfigError);
  assert.throws(() => resolveConfig({ service: "" }, { QUEUE_BROKERS: "a:9092" }), ConfigError);
});

test("local plaintext when no credentials", () => {
  const config = resolveConfig({ service }, { QUEUE_BROKERS: "localhost:9092" });
  assert.equal(config.kafka.sasl, undefined);
  assert.equal(config.kafka.ssl, undefined);
  assert.equal(config.defaultTenantId, "durbin");
  assert.equal(config.registry, undefined);
  const conn = connectionConfig(config);
  assert.equal(conn["security.protocol"], "plaintext");
  assert.equal(conn["client.id"], service);
  assert.equal(conn["sasl.username"], undefined);
});

test("SASL from env turns TLS on by default", () => {
  const config = resolveConfig({ service }, { QUEUE_BROKERS: "b:9093", QUEUE_USERNAME: "svc", QUEUE_PASSWORD: "pw" });
  assert.deepEqual(config.kafka.sasl, { mechanism: "scram-sha-512", username: "svc", password: "pw" });
  const conn = connectionConfig(config);
  assert.equal(conn["security.protocol"], "sasl_ssl");
  assert.equal(conn["sasl.mechanisms"], "SCRAM-SHA-512");
  assert.equal(conn["sasl.username"], "svc");
});

test("half-configured SASL is rejected", () => {
  assert.throws(() => resolveConfig({ service }, { QUEUE_BROKERS: "b:9093", QUEUE_USERNAME: "svc" }), ConfigError);
});

test("SASL without TLS is refused in production only", () => {
  const env = { QUEUE_BROKERS: "b:9093", QUEUE_USERNAME: "svc", QUEUE_PASSWORD: "pw", QUEUE_SSL: "false" };
  assert.equal(connectionConfig(resolveConfig({ service }, env))["security.protocol"], "sasl_plaintext");
  assert.throws(() => resolveConfig({ service }, { ...env, NODE_ENV: "production" }), ConfigError);
});

test("QUEUE_SSL must be a boolean", () => {
  assert.throws(() => resolveConfig({ service }, { QUEUE_BROKERS: "b:9093", QUEUE_SSL: "maybe" }), ConfigError);
});

test("CA bundle is read from QUEUE_SSL_CA_PATH", () => {
  const dir = mkdtempSync(join(tmpdir(), "queue-ca-"));
  const path = join(dir, "ca.pem");
  writeFileSync(path, "-----BEGIN CERTIFICATE-----\nx\n-----END CERTIFICATE-----\n");
  const config = resolveConfig({ service }, { QUEUE_BROKERS: "b:9093", QUEUE_SSL: "true", QUEUE_SSL_CA_PATH: path });
  const conn = connectionConfig(config);
  assert.equal(conn["security.protocol"], "ssl");
  assert.match(String(conn["ssl.ca.pem"]), /BEGIN CERTIFICATE/);
  assert.throws(
    () => resolveConfig({ service }, { QUEUE_BROKERS: "b:9093", QUEUE_SSL: "true", QUEUE_SSL_CA_PATH: join(dir, "missing.pem") }),
    ConfigError,
  );
});

test("explicit sasl:false ignores env credentials", () => {
  const config = resolveConfig(
    { service, kafka: { sasl: false } },
    { QUEUE_BROKERS: "b:9092", QUEUE_USERNAME: "svc", QUEUE_PASSWORD: "pw" },
  );
  assert.equal(config.kafka.sasl, undefined);
});

test("registry URL is trimmed and optional credentials kept", () => {
  const config = resolveConfig(
    { service },
    { QUEUE_BROKERS: "b:9092", QUEUE_SCHEMA_REGISTRY_URL: "http://reg:8081/", QUEUE_SCHEMA_REGISTRY_USERNAME: "u" },
  );
  assert.deepEqual(config.registry, { url: "http://reg:8081", username: "u", password: undefined });
});

test("producer config enforces the platform defaults", () => {
  const p = producerConfig(resolveConfig({ service }, { QUEUE_BROKERS: "b:9092" }));
  for (const [k, v] of Object.entries(PRODUCER_DEFAULTS)) assert.equal(p[k], v, k);
  assert.equal(p["client.id"], `${service}-producer`);
  assert.ok(Object.isFrozen(PRODUCER_DEFAULTS));
});

test("consumer config commits only stored offsets and never creates topics", () => {
  const c = consumerConfig(resolveConfig({ service }, { QUEUE_BROKERS: "b:9092" }), "notification-orchestrator");
  assert.equal(c["group.id"], "notification-orchestrator");
  assert.equal(c["enable.auto.commit"], true);
  assert.equal(c["enable.auto.offset.store"], undefined, "the promisified client manages offset storage itself");
  assert.equal(c["allow.auto.create.topics"], false);
  assert.equal(c["auto.offset.reset"], "earliest");
  assert.equal(
    consumerConfig(resolveConfig({ service }, { QUEUE_BROKERS: "b:9092" }), "x-y", { startFrom: "latest" })["auto.offset.reset"],
    "latest",
  );
});

test("environment comes from options or QUEUE_ENV and defaults to prod", () => {
  const base = { QUEUE_BROKERS: "a:9092" };
  assert.equal(resolveConfig({ service }, base).environment, "prod");
  assert.equal(resolveConfig({ service }, { ...base, QUEUE_ENV: "production" }).environment, "prod");
  assert.equal(resolveConfig({ service }, { ...base, QUEUE_ENV: " Test " }).environment, "test");
  assert.equal(resolveConfig({ service, environment: "prod" }, { ...base, QUEUE_ENV: "test" }).environment, "prod");
  assert.throws(() => resolveConfig({ service }, { ...base, QUEUE_ENV: "staging" }), ConfigError);
});

test("test environment prefixes topics and groups on the wire only", () => {
  const test = resolveConfig({ service }, { QUEUE_BROKERS: "a:9092", QUEUE_ENV: "test" });
  const prod = resolveConfig({ service }, { QUEUE_BROKERS: "a:9092" });
  assert.equal(kafkaName(test, "expense.report.submitted"), "test.expense.report.submitted");
  assert.equal(kafkaName(test, "odoo-sync-expense.retry.1m"), "test.odoo-sync-expense.retry.1m");
  assert.equal(logicalName(test, "test.odoo-sync-expense.dlq"), "odoo-sync-expense.dlq");
  assert.throws(() => logicalName(test, "expense.report.submitted"), ConfigError);
  assert.equal(kafkaName(prod, "expense.report.submitted"), "expense.report.submitted");
  assert.equal(logicalName(prod, "expense.report.submitted"), "expense.report.submitted");
  assert.equal(consumerConfig(test, "odoo-sync-expense")["group.id"], "test.odoo-sync-expense");
  assert.equal(consumerConfig(prod, "odoo-sync-expense")["group.id"], "odoo-sync-expense");
});
