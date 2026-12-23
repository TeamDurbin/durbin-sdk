import { randomBytes } from "node:crypto";
import { KafkaJS } from "@confluentinc/kafka-javascript";
import pg from "pg";
import {
  resolveConfig,
  connectionConfig,
  consumerConfig,
  headersToStrings,
  SchemaRegistryClient,
  subjectFor,
  createQueue,
  dlqTopic,
  retryTopic,
  replayTopic,
  type CreateQueueOptions,
  type LoggerLike,
  type Queue,
  type ResolvedConfig,
} from "../../src";

/** Integration tests run against infra/local/docker-compose.yml (npm run infra:up). */
export const env = {
  QUEUE_BROKERS: process.env.QUEUE_BROKERS ?? "localhost:9092",
  QUEUE_SCHEMA_REGISTRY_URL: process.env.QUEUE_SCHEMA_REGISTRY_URL ?? "http://localhost:8081",
  DATABASE_URL: process.env.QUEUE_TEST_DATABASE_URL ?? "postgres://queue:queue@localhost:5434/queue",
};

export function testConfig(service = "queue-it"): ResolvedConfig {
  return resolveConfig({ service }, { ...process.env, ...env });
}

/** Unique, valid name fragment so test runs never collide. */
export function uniq(): string {
  return randomBytes(4).toString("hex");
}

export const quietLogger: LoggerLike & { errors: unknown[]; warnings: unknown[] } = {
  errors: [],
  warnings: [],
  debug() {},
  info() {},
  warn(obj, msg) {
    this.warnings.push({ ...obj, msg });
    if (process.env.QUEUE_TEST_VERBOSE) console.warn(msg, obj);
  },
  error(obj, msg) {
    this.errors.push({ ...obj, msg });
    if (process.env.QUEUE_TEST_VERBOSE) console.error(msg, obj);
  },
};

export function makeQueue(overrides: Partial<CreateQueueOptions> = {}): Queue {
  return createQueue({
    service: "queue-it",
    env: { ...env },
    logger: quietLogger,
    ...overrides,
  });
}

export function kafkaClient(config: ResolvedConfig): KafkaJS.Kafka {
  return new KafkaJS.Kafka({ ...connectionConfig(config, "test"), kafkaJS: { logLevel: KafkaJS.logLevel.NOTHING } } as never);
}

export async function createTopics(config: ResolvedConfig, topics: string[], numPartitions = 3): Promise<void> {
  const admin = kafkaClient(config).admin();
  await admin.connect();
  try {
    await admin.createTopics({ topics: topics.map((topic) => ({ topic, numPartitions, replicationFactor: 1 })) });
  } finally {
    await admin.disconnect();
  }
}

/** Event topic(s) plus the group's retry and DLQ topics. */
export async function createGroupTopics(
  config: ResolvedConfig,
  group: string,
  delays: string[],
  eventTopics: string[],
  partitions = 3,
): Promise<string[]> {
  const all = [...eventTopics, ...delays.map((d) => retryTopic(group, d)), replayTopic(group), dlqTopic(group)];
  await createTopics(config, all, partitions);
  return all;
}

export async function deleteTopics(config: ResolvedConfig, topics: string[]): Promise<void> {
  if (topics.length === 0) return;
  const admin = kafkaClient(config).admin();
  await admin.connect();
  try {
    await admin.deleteTopics({ topics });
  } finally {
    await admin.disconnect();
  }
}

export const registry = new SchemaRegistryClient({ url: env.QUEUE_SCHEMA_REGISTRY_URL });

export async function registerSchema(topic: string, schema: object): Promise<void> {
  await registry.register(subjectFor(topic), schema);
}

export async function dropSchemas(topics: string[]): Promise<void> {
  for (const t of topics) {
    await registry.deleteSubject(subjectFor(t)).catch(() => undefined);
    await fetch(`${env.QUEUE_SCHEMA_REGISTRY_URL}/subjects/${encodeURIComponent(subjectFor(t))}?permanent=true`, {
      method: "DELETE",
    }).catch(() => undefined);
  }
}

export interface Collected {
  topic: string;
  partition: number;
  key: string | undefined;
  value: string;
  headers: Record<string, string>;
}

/** Reads everything on `topics` with a throwaway group into an array (for assertions). */
export async function collect(config: ResolvedConfig, topics: string[]): Promise<{ messages: Collected[]; stop: () => Promise<void> }> {
  const messages: Collected[] = [];
  const consumer = kafkaClient(config).consumer({
    ...consumerConfig(config, `queue-it-reader-${uniq()}`),
    kafkaJS: { logLevel: KafkaJS.logLevel.NOTHING },
  } as never);
  await consumer.connect();
  await consumer.subscribe({ topics });
  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      messages.push({
        topic,
        partition,
        key: message.key == null ? undefined : message.key.toString(),
        value: message.value?.toString() ?? "",
        headers: headersToStrings(message.headers as never),
      });
    },
  });
  return { messages, stop: () => consumer.disconnect() };
}

export async function waitFor<T>(fn: () => T | undefined | false, timeoutMs = 30_000, label = "condition"): Promise<T> {
  const start = Date.now();
  for (;;) {
    const value = fn();
    if (value !== undefined && value !== false) return value;
    if (Date.now() - start > timeoutMs) throw new Error(`Timed out after ${timeoutMs} ms waiting for ${label}`);
    await new Promise((r) => setTimeout(r, 50));
  }
}

let pool: pg.Pool | undefined;
export function db(): pg.Pool {
  pool ??= new pg.Pool({ connectionString: env.DATABASE_URL, max: 10 });
  return pool;
}
export async function closeDb(): Promise<void> {
  await pool?.end();
  pool = undefined;
}

export const reportSchema = {
  $schema: "http://json-schema.org/draft-07/schema#",
  type: "object",
  additionalProperties: false,
  properties: { reportId: { type: "string", minLength: 1 }, seq: { type: "integer" }, fail: { type: "string" } },
  required: ["reportId"],
};
