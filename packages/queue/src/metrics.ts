import type { ObservabilityLike } from "./types";

type Labels = Record<string, string>;

/** All SDK metrics. Without an observability instance every method is a no-op. */
export interface QueueMetrics {
  published(topic: string, result: "ok" | "error", seconds: number, count?: number): void;
  consumed(group: string, topic: string, result: ConsumeResult, seconds?: number): void;
  /** Age of an event (now − Kafka timestamp) when its group picks it up from the event topic: time-based lag. */
  eventAge(group: string, topic: string, seconds: number): void;
  retried(group: string, topic: string, stage: string): void;
  deadLettered(group: string, topic: string, reason: DlqReason): void;
  orderedSkipped(group: string, topic: string): void;
  outboxPublished(count: number): void;
  outboxFailed(count: number): void;
  outboxBacklog(rows: number, oldestAgeSeconds: number): void;
  relayError(): void;
}

export type ConsumeResult = "ok" | "duplicate" | "retry" | "dlq" | "error";
export type DlqReason = "invalid" | "non-retryable" | "exhausted" | "ordered-timeout" | "unknown-topic";

const noop: QueueMetrics = {
  published() {},
  consumed() {},
  eventAge() {},
  retried() {},
  deadLettered() {},
  orderedSkipped() {},
  outboxPublished() {},
  outboxFailed() {},
  outboxBacklog() {},
  relayError() {},
};

const EVENT_AGE_FRESH_MS = 60_000;

const DURATION_BUCKETS = [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30];

export function createMetrics(obs: ObservabilityLike | undefined, service: string, env: string = "prod"): QueueMetrics {
  const m = obs?.metrics;
  if (!m) return noop;
  const { client, register } = m;

  // Reuse a metric if another createQueue() in the same process already registered it.
  function get<T>(name: string, make: () => T): T {
    return (register.getSingleMetric(name) as T | undefined) ?? make();
  }
  const registers = [register];
  const counter = (name: string, help: string, labelNames: string[]) =>
    get(name, () => new client.Counter({ name, help, labelNames, registers }));
  const histogram = (name: string, help: string, labelNames: string[]) =>
    get(name, () => new client.Histogram({ name, help, labelNames, buckets: DURATION_BUCKETS, registers }));
  const gauge = (name: string, help: string, labelNames: string[], collect?: () => void) =>
    get(name, () => new client.Gauge({ name, help, labelNames, registers, ...(collect ? { collect } : {}) }));

  const publishedTotal = counter("queue_published_total", "Events published to Kafka", ["service", "env", "topic", "result"]);
  const publishSeconds = histogram("queue_publish_duration_seconds", "Time to get a broker acknowledgement", ["service", "env", "topic"]);
  const consumedTotal = counter("queue_consumed_total", "Events handled by consumers, by outcome", ["service", "env", "group", "topic", "result"]);
  const handleSeconds = histogram("queue_handler_duration_seconds", "Handler run time", ["service", "env", "group", "topic"]);
  // Time-based lag, named for the observability platform's QueueMessagesTooOld alert. An age is
  // reported for EVENT_AGE_FRESH_MS after the event was picked up, then 0: a group that caught up and
  // went idle must not keep its last (late) value forever. A consumer that is stuck while alive is
  // caught by KafkaConsumerLagGrowing (message lag) instead.
  const ages = new Map<string, { labels: Labels; age: number; at: number }>();
  const eventAge = gauge(
    "queue_oldest_message_age_seconds",
    "Age of the events a consumer group is picking up now (how far behind it is, in time)",
    ["service", "env", "group", "topic", "queue"],
    () => {
      const now = Date.now();
      for (const { labels, age, at } of ages.values()) eventAge.set(labels, now - at > EVENT_AGE_FRESH_MS ? 0 : age);
    },
  );
  const retriesTotal = counter("queue_retries_total", "Events handed to a delayed retry topic", ["service", "env", "group", "topic", "stage"]);
  const dlqTotal = counter("queue_dlq_total", "Events sent to a dead-letter topic", ["service", "env", "group", "topic", "reason"]);
  const orderedSkipsTotal = counter(
    "queue_ordered_skipped_total",
    "Ordered consumers that gave up on an event and moved on (later events for the key may run first)",
    ["service", "env", "group", "topic"],
  );
  const outboxPublishedTotal = counter("queue_outbox_published_total", "Outbox rows published", ["service", "env"]);
  const outboxFailedTotal = counter("queue_outbox_failed_total", "Outbox rows that could not be published (invalid)", ["service", "env"]);
  const outboxRows = gauge("queue_outbox_pending_rows", "Unpublished outbox rows", ["service", "env"]);
  // Same name as the observability platform's QueueMessagesTooOld alert expects.
  const outboxAge = gauge("outbox_oldest_pending_seconds", "Age of the oldest unpublished outbox row", ["service", "env"]);
  const relayErrorsTotal = counter("queue_outbox_relay_errors_total", "Outbox relay iterations that failed", ["service", "env"]);

  const s = (labels: Labels) => ({ service, env, ...labels });

  return {
    published(topic, result, seconds, count = 1) {
      publishedTotal.inc(s({ topic, result }), count);
      if (result === "ok") publishSeconds.observe(s({ topic }), seconds);
    },
    consumed(group, topic, result, seconds) {
      consumedTotal.inc(s({ group, topic, result }));
      if (seconds !== undefined) handleSeconds.observe(s({ group, topic }), seconds);
    },
    eventAge(group, topic, seconds) {
      const labels = s({ group, topic, queue: `${group}:${topic}` });
      const age = Math.max(0, seconds);
      ages.set(`${group}|${topic}`, { labels, age, at: Date.now() });
      eventAge.set(labels, age);
    },
    retried(group, topic, stage) {
      retriesTotal.inc(s({ group, topic, stage }));
    },
    deadLettered(group, topic, reason) {
      dlqTotal.inc(s({ group, topic, reason }));
    },
    orderedSkipped(group, topic) {
      orderedSkipsTotal.inc(s({ group, topic }));
    },
    outboxPublished(count) {
      if (count) outboxPublishedTotal.inc(s({}), count);
    },
    outboxFailed(count) {
      if (count) outboxFailedTotal.inc(s({}), count);
    },
    outboxBacklog(rows, oldestAgeSeconds) {
      outboxRows.set(s({}), rows);
      outboxAge.set(s({}), oldestAgeSeconds);
    },
    relayError() {
      relayErrorsTotal.inc(s({}));
    },
  };
}
