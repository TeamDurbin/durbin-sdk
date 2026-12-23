// @teamdurbin/queue — public API.

export { createQueue, Queue, normalizeSubscribeOptions, type CreateQueueOptions, type QueueHealth } from "./queue";
export type { PublishInput, PublishResult } from "./publish-input";

export type {
  EventHandler,
  EventContext,
  SubscribeOptions,
  RetryOptions,
} from "./consumer/types";
export type { IdempotencyOptions } from "./consumer/idempotency";
export { FAILURE_HEADER, headersToStrings, businessHeaders } from "./consumer/headers";
export { ORDERED_BACKOFF_MS } from "./consumer/group-runner";

export { OutboxRelay, type OutboxRelayOptions } from "./outbox/relay";
export { OutboxWriter } from "./outbox/writer";
export { resolveOutboxTable, isOutboxPayload, type OutboxTableOptions, type OutboxPayload } from "./outbox/table";
export { PROCESSED_EVENTS_SQL, OUTBOX_TABLE_SQL, OUTBOX_INDEX_SQL } from "./migrations";

export {
  SchemaRegistryClient,
  RegistryUnavailableError,
  RegistryRequestError,
  subjectFor,
  type RegisteredSchema,
  type SchemaRegistryOptions,
  type CompatibilityLevel,
} from "./schema/registry";
export { SchemaValidator } from "./schema/validator";

export { pgTransactionRunner, rowsOf } from "./db";
export type { SqlExecutor, TransactionRunner, LoggerLike, ObservabilityLike } from "./types";

export { QueueError, ConfigError, NonRetryableError, SchemaError } from "./errors";

export {
  resolveConfig,
  connectionConfig,
  producerConfig,
  consumerConfig,
  PRODUCER_DEFAULTS,
  TEST_PREFIX,
  kafkaName,
  logicalName,
  type QueueEnvironment,
  type QueueConfigOptions,
  type ResolvedConfig,
  type KafkaOptions,
  type SaslOptions,
  type SslOptions,
  type RegistryOptions,
  type RdKafkaConfig,
  type ConsumerTuning,
} from "./config";

export {
  buildEnvelope,
  parseEnvelope,
  serializeEnvelope,
  envelopeHeaders,
  envelopeIssues,
  assertEnvelope,
  parseTraceparent,
  childTraceparent,
  newTraceId,
  HEADER,
  CONTENT_TYPE_JSON,
  type EventEnvelope,
  type EventActor,
  type BuildEnvelopeInput,
  type TraceContext,
} from "./envelope";

export {
  isValidTopicName,
  isFailureTopicName,
  assertTopicName,
  isValidGroupName,
  assertGroupName,
  isValidServiceName,
  parseDelay,
  retryTopic,
  dlqTopic,
  replayTopic,
  groupFailureTopics,
} from "./naming";
