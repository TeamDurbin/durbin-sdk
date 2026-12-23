import { setTimeout as sleep } from "node:timers/promises";
import { KafkaJS } from "@confluentinc/kafka-javascript";
import { consumerConfig, kafkaName, logicalName, type ResolvedConfig } from "../config";
import { parseEnvelope, HEADER, type EventEnvelope } from "../envelope";
import { NonRetryableError, QueueError, SchemaError } from "../errors";
import { EXPECTED_SEEK_MARKER, kafkaLogger } from "../logger";
import type { DlqReason, QueueMetrics } from "../metrics";
import { dlqTopic, parseDelay, replayTopic, retryTopic } from "../naming";
import type { QueueProducer } from "../producer";
import type { SchemaValidator } from "../schema/validator";
import type { LoggerLike } from "../types";
import { FAILURE_HEADER, businessHeaders, headersToStrings, intHeader, truncate } from "./headers";
import { IdempotencyStore } from "./idempotency";
import type { EventContext, EventHandler, NormalizedSubscribeOptions } from "./types";

/** Thrown inside eachMessage so the client seeks back to the message instead of storing its offset. */
class ExpectedSeek extends QueueError {
  constructor(reason: string) {
    super(`${EXPECTED_SEEK_MARKER} ${reason}`);
  }
}

/** Waits between in-place attempts in ordered mode; waits ≥ 5 s pause the partition instead of sleeping. */
export const ORDERED_BACKOFF_MS = [200, 1000, 2000, 5000, 15_000, 30_000, 60_000];
/** A paused partition is re-checked at least this often (survives rebalances and clock jumps). */
const MAX_PAUSE_MS = 30_000;
/** Longest sleep allowed inside a handler call. */
const MAX_INLINE_WAIT_MS = 2_000;
/** Back-off before redelivering a message whose processing failed unexpectedly (e.g. DLQ publish failed). */
const REDELIVERY_BACKOFF_MS = 1_000;
const IDEMPOTENCY_CLEANUP_MS = 60 * 60_000;

export interface GroupRunnerDeps {
  config: ResolvedConfig;
  producer: QueueProducer;
  validator: SchemaValidator;
  metrics: QueueMetrics;
  logger: LoggerLike;
}

type RawMessage = KafkaJS.EachMessagePayload["message"];

interface Outcome {
  ok: boolean;
  error?: unknown;
}

export type GroupStatus = "idle" | "starting" | "running" | "stopping" | "stopped" | "failed";

/** One Kafka consumer for one consumer group: its event topics plus its own retry topics. */
export class GroupRunner {
  readonly retryTopics: string[];
  readonly replayTopic: string;
  private readonly stageOfRetryTopic = new Map<string, number>();
  private readonly idempotency: IdempotencyStore | undefined;
  private readonly timers = new Map<string, NodeJS.Timeout>();
  private readonly orderedFailures = new Map<string, { attempts: number; firstAt: number }>();
  private readonly logger: LoggerLike;
  private consumer: KafkaJS.Consumer | undefined;
  private cleanupTimer: NodeJS.Timeout | undefined;
  private _status: GroupStatus = "idle";
  private _error: unknown;

  constructor(
    private readonly deps: GroupRunnerDeps,
    readonly options: NormalizedSubscribeOptions,
    readonly handlers: Map<string, EventHandler>,
  ) {
    const { group, ordered, delayed } = options;
    this.retryTopics = ordered ? [] : delayed.map((d) => retryTopic(group, d));
    this.retryTopics.forEach((t, i) => this.stageOfRetryTopic.set(t, i + 1));
    this.replayTopic = replayTopic(group);
    this.idempotency = options.idempotency ? new IdempotencyStore(options.idempotency, group) : undefined;
    this.logger = deps.logger;
  }

  get group(): string {
    return this.options.group;
  }

  get status(): GroupStatus {
    return this._status;
  }

  get error(): unknown {
    return this._error;
  }

  get dlqTopic(): string {
    return dlqTopic(this.group);
  }

  /** Every topic this group reads. */
  topics(): string[] {
    return [...this.handlers.keys(), ...this.retryTopics, this.replayTopic];
  }

  async start(): Promise<void> {
    this._status = "starting";
    try {
      const kafka = new KafkaJS.Kafka({});
      const consumer = kafka.consumer({
        ...consumerConfig(this.deps.config, this.group, { startFrom: this.options.startFrom }),
        kafkaJS: { logger: kafkaLogger(this.logger, `consumer:${this.group}`) },
      } as KafkaJS.ConsumerConstructorConfig);
      this.consumer = consumer;
      await consumer.connect();
      await consumer.subscribe({ topics: this.topics().map((t) => kafkaName(this.deps.config, t)) });
      await consumer.run({
        partitionsConsumedConcurrently: this.options.concurrency,
        eachMessage: (payload) => this.onMessage(payload),
      });
      this._status = "running";
    } catch (err) {
      this._status = "failed";
      this._error = err;
      throw err;
    }
    if (this.idempotency) {
      const store = this.idempotency;
      this.cleanupTimer = setInterval(() => {
        store.cleanup().catch((err) => this.logger.warn({ err, group: this.group }, "processed_events cleanup failed"));
      }, IDEMPOTENCY_CLEANUP_MS);
      this.cleanupTimer.unref();
    }
  }

  async stop(): Promise<void> {
    if (this._status === "stopped") return;
    this._status = "stopping";
    clearInterval(this.cleanupTimer);
    for (const t of this.timers.values()) clearTimeout(t);
    this.timers.clear();
    try {
      await this.consumer?.disconnect();
    } finally {
      this._status = "stopped";
    }
  }

  // ---------------------------------------------------------------- dispatch

  private async onMessage({ topic: wireTopic, partition, message }: KafkaJS.EachMessagePayload): Promise<void> {
    // Everything below works with plain names; only the Kafka client sees the test. prefix.
    const topic = logicalName(this.deps.config, wireTopic);
    try {
      const headers = headersToStrings(message.headers as never);
      const stage = this.stageOfRetryTopic.get(topic);
      if (stage !== undefined) await this.onRetryMessage(topic, stage, partition, message, headers);
      else if (topic === this.replayTopic) await this.onReplayMessage(partition, message, headers);
      else {
        const ts = Number(message.timestamp);
        if (Number.isFinite(ts) && ts > 0) this.deps.metrics.eventAge(this.group, topic, (Date.now() - ts) / 1000);
        await this.onEventMessage(topic, partition, message, headers, topic);
      }
    } catch (err) {
      if (err instanceof ExpectedSeek) throw err;
      this.logger.error(
        { err, group: this.group, topic, partition, offset: message.offset },
        "Message processing failed unexpectedly; it will be redelivered",
      );
      await sleep(REDELIVERY_BACKOFF_MS);
      throw new ExpectedSeek("redeliver after unexpected failure");
    }
  }

  /**
   * A new event (or a replayed one): `topic` is the event's topic, `fromTopic` the topic the message
   * was read from (the replay topic for replays).
   */
  private async onEventMessage(
    topic: string,
    partition: number,
    message: RawMessage,
    headers: Record<string, string>,
    fromTopic: string,
  ) {
    const handler = this.handlers.get(topic)!;
    const event = await this.decode(topic, partition, message, headers, fromTopic, 0);
    if (!event) return;
    const ctx = this.context(topic, partition, message, headers, 0);

    if (this.options.ordered) {
      await this.runOrdered(handler, event, ctx, message);
      return;
    }
    const outcome = await this.runWithInPlaceRetries(handler, event, ctx);
    if (!outcome.ok) await this.handleFailure(outcome.error, topic, 0, partition, message, headers);
  }

  /** DLQ replays: handled as if new (full retry ladder, or ordered mode), but seen by this group only. */
  private async onReplayMessage(partition: number, message: RawMessage, headers: Record<string, string>) {
    const sourceTopic = headers[FAILURE_HEADER.originalTopic];
    if (!sourceTopic || !this.handlers.has(sourceTopic)) {
      await this.deadLetter("unknown-topic", sourceTopic ?? this.replayTopic, partition, message, headers, 0, (
        new NonRetryableError(`No handler in group "${this.group}" for replayed topic "${sourceTopic ?? "(missing header)"}"`)
      ));
      return;
    }
    await this.onEventMessage(sourceTopic, partition, message, headers, this.replayTopic);
  }

  private async onRetryMessage(
    retryTopicName: string,
    stage: number,
    partition: number,
    message: RawMessage,
    headers: Record<string, string>,
  ) {
    const retryAt = intHeader(headers, FAILURE_HEADER.retryAt) ?? 0;
    const wait = retryAt - Date.now();
    if (wait > 0) {
      // Retry topics are FIFO by retryAt (one delay per topic), so nothing behind this message is due either.
      this.pauseFor(retryTopicName, partition, wait);
      throw new ExpectedSeek(`retry not due for ${wait} ms`);
    }

    const sourceTopic = headers[FAILURE_HEADER.originalTopic];
    const handler = sourceTopic ? this.handlers.get(sourceTopic) : undefined;
    if (!sourceTopic || !handler) {
      await this.deadLetter("unknown-topic", sourceTopic ?? retryTopicName, partition, message, headers, stage, (
        new NonRetryableError(`No handler in group "${this.group}" for original topic "${sourceTopic ?? "(missing header)"}"`)
      ));
      return;
    }
    const event = await this.decode(sourceTopic, partition, message, headers, retryTopicName, stage);
    if (!event) return;
    const ctx = this.context(sourceTopic, partition, message, headers, stage);
    const outcome = await this.runWithInPlaceRetries(handler, event, ctx);
    if (!outcome.ok) await this.handleFailure(outcome.error, sourceTopic, stage, partition, message, headers);
  }

  /** Parses and validates; invalid messages are dead-lettered and undefined is returned. */
  private async decode(
    sourceTopic: string,
    partition: number,
    message: RawMessage,
    headers: Record<string, string>,
    fromTopic: string,
    stage: number,
  ): Promise<EventEnvelope | undefined> {
    try {
      const event = parseEnvelope(message.value, sourceTopic);
      await this.deps.validator.validateForConsume(sourceTopic, event.data, intHeader(headers, HEADER.schemaVersion));
      return event;
    } catch (err) {
      if (!(err instanceof SchemaError)) throw err; // registry unavailable → redeliver later
      this.logger.warn({ err, group: this.group, topic: fromTopic, partition, offset: message.offset }, "Invalid message sent to DLQ");
      await this.deadLetter("invalid", sourceTopic, partition, message, headers, stage, err);
      return undefined;
    }
  }

  private context(
    topic: string,
    partition: number,
    message: RawMessage,
    headers: Record<string, string>,
    retryStage: number,
  ): EventContext {
    return {
      topic,
      key: message.key == null ? undefined : message.key.toString(),
      partition,
      offset: message.offset,
      headers,
      retryStage,
      group: this.group,
      logger: this.logger,
    };
  }

  // ---------------------------------------------------------------- running handlers

  /** Runs the handler once, inside the idempotency transaction when configured. */
  private async invoke(handler: EventHandler, event: EventEnvelope, ctx: EventContext): Promise<void> {
    const started = performance.now();
    try {
      if (this.idempotency) {
        const ran = await this.idempotency.runOnce(event.eventId, (tx) => Promise.resolve(handler(event, { ...ctx, tx })));
        if (!ran) {
          this.deps.metrics.consumed(this.group, ctx.topic, "duplicate");
          return;
        }
      } else {
        await handler(event, ctx);
      }
      this.deps.metrics.consumed(this.group, ctx.topic, "ok", (performance.now() - started) / 1000);
    } catch (err) {
      this.deps.metrics.consumed(this.group, ctx.topic, "error", (performance.now() - started) / 1000);
      throw err;
    }
  }

  private async runWithInPlaceRetries(handler: EventHandler, event: EventEnvelope, ctx: EventContext): Promise<Outcome> {
    const waits = this.options.inPlace;
    let lastError: unknown;
    for (let attempt = 0; attempt <= waits.length; attempt++) {
      if (attempt > 0) {
        if (this._status === "stopping") throw new ExpectedSeek("stopping during in-place retries");
        await sleep(waits[attempt - 1]!);
      }
      try {
        await this.invoke(handler, event, ctx);
        return { ok: true };
      } catch (err) {
        lastError = err;
        if (err instanceof NonRetryableError) break;
        this.logger.debug({ err, group: this.group, topic: ctx.topic, eventId: event.eventId, attempt }, "Handler failed");
      }
    }
    return { ok: false, error: lastError };
  }

  private async runOrdered(handler: EventHandler, event: EventEnvelope, ctx: EventContext, message: RawMessage) {
    const key = `${ctx.topic}:${ctx.partition}:${message.offset}`;
    const state = this.orderedFailures.get(key) ?? { attempts: 0, firstAt: Date.now() };
    for (;;) {
      try {
        await this.invoke(handler, event, ctx);
        this.orderedFailures.delete(key);
        return;
      } catch (err) {
        const giveUp = (reason: DlqReason) => {
          this.orderedFailures.delete(key);
          this.deps.metrics.orderedSkipped(this.group, ctx.topic);
          this.logger.error(
            { err, group: this.group, topic: ctx.topic, key: ctx.key, eventId: event.eventId, attempts: state.attempts + 1 },
            "Ordered consumer gave up on an event and moved on; later events for this key may run before it is fixed",
          );
          return this.deadLetter(reason, ctx.topic, ctx.partition, message, ctx.headers, 0, err);
        };
        if (err instanceof NonRetryableError) return giveUp("non-retryable");
        state.attempts++;
        if (Date.now() - state.firstAt >= this.options.orderedRetryLimitMs) return giveUp("ordered-timeout");
        this.orderedFailures.set(key, state);

        const wait = ORDERED_BACKOFF_MS[Math.min(state.attempts - 1, ORDERED_BACKOFF_MS.length - 1)]!;
        const remaining = this.options.orderedRetryLimitMs - (Date.now() - state.firstAt);
        const delay = Math.max(0, Math.min(wait, remaining));
        if (delay <= MAX_INLINE_WAIT_MS) {
          if (this._status === "stopping") throw new ExpectedSeek("stopping during ordered retries");
          await sleep(delay);
          continue;
        }
        // Long wait: release the handler slot, pause only this partition and come back to the same message.
        this.pauseFor(ctx.topic, ctx.partition, delay);
        throw new ExpectedSeek(`ordered retry in ${delay} ms`);
      }
    }
  }

  // ---------------------------------------------------------------- failure paths

  private async handleFailure(
    error: unknown,
    sourceTopic: string,
    stage: number,
    partition: number,
    message: RawMessage,
    headers: Record<string, string>,
  ) {
    if (error instanceof NonRetryableError) {
      await this.deadLetter("non-retryable", sourceTopic, partition, message, headers, stage, error);
    } else if (stage < this.retryTopics.length) {
      await this.sendToRetry(stage, sourceTopic, partition, message, headers, error);
    } else {
      await this.deadLetter("exhausted", sourceTopic, partition, message, headers, stage, error);
    }
  }

  /** Hands the message to retry stage `stage + 1`. The original topic is never re-published, so other groups see no duplicates. */
  private async sendToRetry(
    stage: number,
    sourceTopic: string,
    partition: number,
    message: RawMessage,
    headers: Record<string, string>,
    error: unknown,
  ) {
    const delay = this.options.delayed[stage]!;
    const topic = this.retryTopics[stage]!;
    const now = Date.now();
    const out: Record<string, string> = {
      ...businessHeaders(headers),
      ...this.originHeaders(sourceTopic, partition, message, headers),
      [FAILURE_HEADER.attempt]: String(stage + 1),
      [FAILURE_HEADER.retryAt]: String(now + parseDelay(delay)),
      [FAILURE_HEADER.firstFailedAt]: headers[FAILURE_HEADER.firstFailedAt] ?? String(now),
      [FAILURE_HEADER.group]: this.group,
      ...errorHeaders(error, false),
    };
    await this.deps.producer.send(topic, [{ key: message.key ?? null, value: message.value ?? Buffer.alloc(0), headers: out }]);
    this.deps.metrics.retried(this.group, sourceTopic, delay);
    this.deps.metrics.consumed(this.group, sourceTopic, "retry");
  }

  private async deadLetter(
    reason: DlqReason,
    sourceTopic: string,
    partition: number,
    message: RawMessage,
    headers: Record<string, string>,
    stage: number,
    error: unknown,
  ) {
    const out: Record<string, string> = {
      ...businessHeaders(headers),
      ...this.originHeaders(sourceTopic, partition, message, headers),
      [FAILURE_HEADER.attempt]: String(stage),
      [FAILURE_HEADER.firstFailedAt]: headers[FAILURE_HEADER.firstFailedAt] ?? String(Date.now()),
      [FAILURE_HEADER.failedAt]: String(Date.now()),
      [FAILURE_HEADER.group]: this.group,
      [FAILURE_HEADER.dlqReason]: reason,
      ...errorHeaders(error, true),
    };
    await this.deps.producer.send(this.dlqTopic, [
      { key: message.key ?? null, value: message.value ?? Buffer.alloc(0), headers: out },
    ]);
    this.deps.metrics.deadLettered(this.group, sourceTopic, reason);
    this.deps.metrics.consumed(this.group, sourceTopic, "dlq");
    this.logger.warn(
      { group: this.group, topic: sourceTopic, reason, eventId: headers[HEADER.eventId], err: error },
      "Event sent to dead-letter topic",
    );
  }

  /** Where the message first came from: kept from earlier hops, or this message's own position. */
  private originHeaders(sourceTopic: string, partition: number, message: RawMessage, headers: Record<string, string>) {
    const fromRetry = headers[FAILURE_HEADER.originalTopic] !== undefined;
    return {
      [FAILURE_HEADER.originalTopic]: sourceTopic,
      [FAILURE_HEADER.originalPartition]: fromRetry ? headers[FAILURE_HEADER.originalPartition]! : String(partition),
      [FAILURE_HEADER.originalOffset]: fromRetry ? headers[FAILURE_HEADER.originalOffset]! : message.offset,
    };
  }

  // ---------------------------------------------------------------- pausing

  private pauseFor(plainTopic: string, partition: number, ms: number): void {
    const consumer = this.consumer!;
    const topic = kafkaName(this.deps.config, plainTopic);
    const key = `${topic}:${partition}`;
    clearTimeout(this.timers.get(key));
    consumer.pause([{ topic, partitions: [partition] }]);
    const wait = Math.min(Math.max(ms, 20), MAX_PAUSE_MS);
    const timer = setTimeout(() => {
      this.timers.delete(key);
      if (this._status !== "running") return;
      try {
        consumer.resume([{ topic, partitions: [partition] }]);
      } catch (err) {
        // Partition may have been revoked meanwhile; its new owner picks it up from the committed offset.
        this.logger.debug({ err, topic, partition }, "Resume after pause failed");
      }
    }, wait);
    this.timers.set(key, timer);
  }
}

function errorHeaders(error: unknown, withStack: boolean): Record<string, string> {
  const err = error instanceof Error ? error : new Error(String(error));
  const out: Record<string, string> = {
    [FAILURE_HEADER.errorClass]: truncate(err.name || "Error", 200),
    [FAILURE_HEADER.errorMessage]: truncate(err.message || "(no message)", 1000),
  };
  if (withStack && err.stack) out[FAILURE_HEADER.errorStack] = truncate(err.stack, 4000);
  return out;
}
