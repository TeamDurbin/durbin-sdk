import type { EventEnvelope } from "../envelope";
import type { LoggerLike, SqlExecutor } from "../types";
import type { IdempotencyOptions } from "./idempotency";

export interface EventContext {
  /** The event's topic (also when the message is being retried from a retry topic). */
  topic: string;
  /** Kafka key of the message. */
  key: string | undefined;
  /** Partition and offset of the message being processed (on the retry topic during retries). */
  partition: number;
  offset: string;
  /** All message headers as strings. */
  headers: Record<string, string>;
  /** 0 on first delivery; n while being handled from the n-th delayed retry topic. */
  retryStage: number;
  group: string;
  /** The open transaction, when the subscription uses `idempotency`. Write the handler's changes through it. */
  tx?: SqlExecutor;
  logger: LoggerLike;
}

/** Throw to retry; throw NonRetryableError to dead-letter immediately. */
export type EventHandler<T = any> = (event: EventEnvelope<T>, ctx: EventContext) => Promise<void> | void;

export interface RetryOptions {
  /** Waits between quick in-place attempts, in ms. Default [200, 1000, 2000]. Each must be ≤ 10 s. */
  inPlace?: number[];
  /** Delayed retry stages, each its own topic <group>.retry.<delay>. Default ["1m", "10m", "1h"]. [] = straight to DLQ. */
  delayed?: string[];
}

export interface SubscribeOptions {
  /** Consumer group, "<service>-<purpose>". */
  group: string;
  /**
   * Keep per-key order: failures are retried in place (partition paused between attempts, never blocking
   * other partitions) for up to `orderedRetryLimitMs`, then dead-lettered and an alert metric is raised.
   */
  ordered?: boolean;
  /** Default 5 minutes. */
  orderedRetryLimitMs?: number;
  /** Skip events this group already handled, using a table in the consumer's database. */
  idempotency?: IdempotencyOptions;
  retries?: RetryOptions;
  /** Partitions processed in parallel by this instance (one partition is always sequential). Default 4. */
  concurrency?: number;
  /** Where a new group starts. Default "earliest". */
  startFrom?: "earliest" | "latest";
}

export interface NormalizedSubscribeOptions {
  group: string;
  ordered: boolean;
  orderedRetryLimitMs: number;
  idempotency: IdempotencyOptions | undefined;
  inPlace: number[];
  delayed: string[];
  concurrency: number;
  startFrom: "earliest" | "latest";
}
