import { resolveConfig, type QueueConfigOptions, type ResolvedConfig } from "./config";
import { GroupRunner } from "./consumer/group-runner";
import type { EventHandler, NormalizedSubscribeOptions, SubscribeOptions } from "./consumer/types";
import { buildEnvelope, envelopeHeaders, serializeEnvelope } from "./envelope";
import { ConfigError, QueueError } from "./errors";
import { defaultLogger } from "./logger";
import { createMetrics, type QueueMetrics } from "./metrics";
import { assertGroupName, assertTopicName, parseDelay } from "./naming";
import { OutboxRelay, type OutboxRelayOptions } from "./outbox/relay";
import { resolveOutboxTable, type OutboxTableOptions, type ResolvedOutboxTable } from "./outbox/table";
import { OutboxWriter } from "./outbox/writer";
import { QueueProducer } from "./producer";
import type { PublishInput, PublishResult } from "./publish-input";
import { SchemaRegistryClient } from "./schema/registry";
import { SchemaValidator } from "./schema/validator";
import type { LoggerLike, ObservabilityLike, SqlExecutor } from "./types";

export interface CreateQueueOptions extends QueueConfigOptions {
  /** @durbin/observability instance: its logger and Prometheus registry are used. */
  obs?: ObservabilityLike;
  /** Overrides obs.logger. */
  logger?: LoggerLike;
  /**
   * Validate event data against the schema registry. Default true. Without a registry URL validation is
   * skipped with a warning, except in production where it is an error.
   */
  schemaValidation?: boolean;
  /** Outbox table and status values. Defaults match Durbin Setu's outboxEvent table. */
  outbox?: OutboxTableOptions;
  /** Environment to read QUEUE_* variables from. Default process.env. */
  env?: Record<string, string | undefined>;
}

export interface QueueHealth {
  ok: boolean;
  producer: { connected: boolean };
  relay?: { running: boolean; lastSuccessAt?: string; lastError?: string };
  groups: Array<{ group: string; status: string; topics: string[]; error?: string }>;
}

const DEFAULT_IN_PLACE = [200, 1000, 2000];
const DEFAULT_DELAYED = ["1m", "10m", "1h"];

export class Queue {
  readonly config: ResolvedConfig;
  readonly logger: LoggerLike;
  readonly registry: SchemaRegistryClient | undefined;
  private readonly metrics: QueueMetrics;
  private readonly validator: SchemaValidator;
  private readonly producer: QueueProducer;
  private readonly outboxTable: ResolvedOutboxTable;
  private readonly groups = new Map<string, GroupRunner>();
  private relay: OutboxRelay | undefined;
  private state: "created" | "started" | "stopped" = "created";

  constructor(options: CreateQueueOptions) {
    const env = options.env ?? process.env;
    this.config = resolveConfig(options, env);
    this.logger = options.logger ?? options.obs?.logger ?? defaultLogger;
    this.metrics = createMetrics(options.obs, this.config.service, this.config.environment);

    const validate = options.schemaValidation ?? true;
    if (validate && this.config.registry) {
      this.registry = new SchemaRegistryClient(this.config.registry);
    } else if (validate) {
      if ((env.NODE_ENV ?? "") === "production") {
        throw new ConfigError("Schema validation needs QUEUE_SCHEMA_REGISTRY_URL in production (or schemaValidation: false)");
      }
      this.logger.warn({}, "No schema registry configured: event data is not validated (development only)");
    }
    this.validator = new SchemaValidator(this.registry, { logger: this.logger });
    this.producer = new QueueProducer(this.config, this.logger);
    this.outboxTable = resolveOutboxTable(options.outbox);
  }

  /**
   * Publishes one event directly and resolves once the brokers have it.
   * Prefer `outbox(tx).add()` when the event describes a database change.
   */
  async publish<T>(topic: string, input: PublishInput<T>): Promise<PublishResult> {
    assertTopicName(topic);
    const envelope = buildEnvelope({
      type: topic,
      source: this.config.service,
      tenantId: input.tenantId ?? this.config.defaultTenantId,
      data: input.data,
      actor: input.actor,
      traceparent: input.traceparent,
      eventId: input.eventId,
      occurredAt: input.occurredAt,
    });
    const schemaVersion = await this.validator.validateForPublish(topic, input.data);
    const started = performance.now();
    try {
      const [report] = await this.producer.send(topic, [
        { key: input.key, value: serializeEnvelope(envelope), headers: envelopeHeaders(envelope, { schemaVersion }) },
      ]);
      this.metrics.published(topic, "ok", (performance.now() - started) / 1000);
      return { eventId: envelope.eventId, topic, partition: report?.partition ?? -1, offset: report?.offset };
    } catch (err) {
      this.metrics.published(topic, "error", 0);
      throw err;
    }
  }

  /** The outbox bound to a transaction: `await queue.outbox(tx).add(topic, { key, data })`. `tx` is a TypeORM EntityManager or pg client. */
  outbox(tx: SqlExecutor): OutboxWriter {
    return new OutboxWriter(tx, {
      service: this.config.service,
      defaultTenantId: this.config.defaultTenantId,
      validator: this.validator,
      table: this.outboxTable,
      logger: this.logger,
    });
  }

  /** Starts publishing outbox rows in the background. Safe to run in every instance (one publishes at a time). */
  startOutboxRelay(options: OutboxRelayOptions): OutboxRelay {
    if (this.state === "stopped") throw new QueueError("Queue is stopped");
    if (this.relay) throw new QueueError("Outbox relay already started");
    this.relay = new OutboxRelay(options, {
      producer: this.producer,
      validator: this.validator,
      metrics: this.metrics,
      logger: this.logger,
      table: this.outboxTable,
    });
    this.relay.start();
    return this.relay;
  }

  /**
   * Registers a handler for one or more topics in a consumer group. Consumption begins at `start()`.
   * Several subscribe() calls may share a group (same options); each topic has one handler per group.
   */
  subscribe<T = any>(topics: string | string[], options: SubscribeOptions, handler: EventHandler<T>): this {
    if (this.state !== "created") throw new QueueError("subscribe() must be called before start()");
    const list = Array.isArray(topics) ? topics : [topics];
    if (list.length === 0) throw new ConfigError("subscribe() needs at least one topic");
    list.forEach(assertTopicName);
    const normalized = normalizeSubscribeOptions(options);

    let runner = this.groups.get(normalized.group);
    if (runner) {
      if (!sameOptions(runner.options, normalized)) {
        throw new ConfigError(`Consumer group "${normalized.group}" is already subscribed with different options`);
      }
    } else {
      runner = new GroupRunner(
        { config: this.config, producer: this.producer, validator: this.validator, metrics: this.metrics, logger: this.logger },
        normalized,
        new Map(),
      );
      this.groups.set(normalized.group, runner);
    }
    for (const topic of list) {
      if (runner.handlers.has(topic)) throw new ConfigError(`Topic "${topic}" already has a handler in group "${normalized.group}"`);
      runner.handlers.set(topic, handler as EventHandler);
    }
    return this;
  }

  /** Connects the producer and starts every subscribed consumer group. */
  async start(): Promise<void> {
    if (this.state !== "created") throw new QueueError(`start() called twice or after stop()`);
    this.state = "started";
    await this.producer.connect();
    await Promise.all([...this.groups.values()].map((g) => g.start()));
    this.logger.info(
      { environment: this.config.environment, groups: [...this.groups.keys()], relay: Boolean(this.relay) },
      "Queue started",
    );
  }

  /** Stops the relay and consumers (finishing in-flight events and committing offsets), then flushes the producer. */
  async stop(): Promise<void> {
    if (this.state === "stopped") return;
    this.state = "stopped";
    const results = await Promise.allSettled([
      this.relay?.stop(),
      ...[...this.groups.values()].map((g) => g.stop()),
    ]);
    await this.producer.disconnect();
    for (const r of results) if (r.status === "rejected") this.logger.warn({ err: r.reason }, "Error while stopping queue");
  }

  health(): QueueHealth {
    const groups = [...this.groups.values()].map((g) => ({
      group: g.group,
      status: g.status,
      topics: g.topics(),
      ...(g.error ? { error: String((g.error as Error).message ?? g.error) } : {}),
    }));
    const relay = this.relay && {
      running: this.relay.isRunning,
      lastSuccessAt: this.relay.lastSuccessAt?.toISOString(),
      ...(this.relay.lastError ? { lastError: String((this.relay.lastError as Error).message ?? this.relay.lastError) } : {}),
    };
    const ok =
      this.state === "started" &&
      this.producer.connected &&
      groups.every((g) => g.status === "running") &&
      (!this.relay || this.relay.isRunning);
    return { ok, producer: { connected: this.producer.connected }, ...(relay ? { relay } : {}), groups };
  }

  /** For @durbin/observability: initObservability(app, { readiness: { queue: queue.readinessCheck() } }). */
  readinessCheck(): { check: () => Promise<void>; critical: boolean } {
    return {
      critical: true,
      check: async () => {
        const h = this.health();
        if (!h.ok) throw new QueueError(`Queue not ready: ${JSON.stringify(h)}`);
      },
    };
  }
}

export function createQueue(options: CreateQueueOptions): Queue {
  return new Queue(options);
}

export function normalizeSubscribeOptions(options: SubscribeOptions): NormalizedSubscribeOptions {
  assertGroupName(options.group);
  const inPlace = options.retries?.inPlace ?? DEFAULT_IN_PLACE;
  for (const ms of inPlace) {
    if (!Number.isFinite(ms) || ms < 0 || ms > 10_000) throw new ConfigError(`retries.inPlace values must be 0–10000 ms, got ${ms}`);
  }
  const delayed = options.retries?.delayed ?? DEFAULT_DELAYED;
  delayed.forEach(parseDelay);
  if (new Set(delayed).size !== delayed.length) throw new ConfigError("retries.delayed must not repeat a delay");
  if (options.ordered && options.retries?.delayed?.length) {
    throw new ConfigError("Ordered consumers cannot use delayed retries (they would break order); remove retries.delayed");
  }
  const concurrency = options.concurrency ?? 4;
  if (!Number.isInteger(concurrency) || concurrency < 1) throw new ConfigError("concurrency must be a positive integer");
  return {
    group: options.group,
    ordered: options.ordered ?? false,
    orderedRetryLimitMs: options.orderedRetryLimitMs ?? 5 * 60_000,
    idempotency: options.idempotency,
    inPlace: [...inPlace],
    delayed: options.ordered ? [] : [...delayed],
    concurrency,
    startFrom: options.startFrom ?? "earliest",
  };
}

function sameOptions(a: NormalizedSubscribeOptions, b: NormalizedSubscribeOptions): boolean {
  return (
    a.ordered === b.ordered &&
    a.orderedRetryLimitMs === b.orderedRetryLimitMs &&
    a.idempotency?.db === b.idempotency?.db &&
    a.idempotency?.table === b.idempotency?.table &&
    a.idempotency?.retentionDays === b.idempotency?.retentionDays &&
    a.concurrency === b.concurrency &&
    a.startFrom === b.startFrom &&
    a.inPlace.join() === b.inPlace.join() &&
    a.delayed.join() === b.delayed.join()
  );
}
