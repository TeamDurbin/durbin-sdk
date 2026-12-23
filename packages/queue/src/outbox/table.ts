import { quoteIdent } from "../db";
import type { EventEnvelope } from "../envelope";

/**
 * Which table and columns the outbox uses. Defaults match Durbin Setu's existing `outboxEvent` entity:
 *   id serial, eventType varchar, payload jsonb, status varchar, createdAt timestamp, processedAt timestamp null.
 *
 * The SDK uses its own status values so rows written for Kafka are never picked up by an older
 * publisher that looks for status = 'PENDING' (and vice versa).
 */
export interface OutboxTableOptions {
  /** Default "outboxEvent". May include a schema: "public.outboxEvent". */
  table?: string;
  columns?: Partial<Record<"id" | "eventType" | "payload" | "status" | "createdAt" | "processedAt", string>>;
  /** Default "KAFKA_PENDING". */
  pendingStatus?: string;
  /** Default "KAFKA_PUBLISHED". */
  publishedStatus?: string;
  /** Rows whose event can never be published (fails its schema). Default "KAFKA_FAILED". */
  failedStatus?: string;
}

export interface ResolvedOutboxTable {
  table: string;
  rawTable: string;
  col: Record<"id" | "eventType" | "payload" | "status" | "createdAt" | "processedAt", string>;
  pending: string;
  published: string;
  failed: string;
}

export function resolveOutboxTable(options: OutboxTableOptions = {}): ResolvedOutboxTable {
  const c = options.columns ?? {};
  const rawTable = options.table ?? "outboxEvent";
  return {
    table: quoteIdent(rawTable),
    rawTable,
    col: {
      id: quoteIdent(c.id ?? "id"),
      eventType: quoteIdent(c.eventType ?? "eventType"),
      payload: quoteIdent(c.payload ?? "payload"),
      status: quoteIdent(c.status ?? "status"),
      createdAt: quoteIdent(c.createdAt ?? "createdAt"),
      processedAt: quoteIdent(c.processedAt ?? "processedAt"),
    },
    pending: options.pendingStatus ?? "KAFKA_PENDING",
    published: options.publishedStatus ?? "KAFKA_PUBLISHED",
    failed: options.failedStatus ?? "KAFKA_FAILED",
  };
}

/** What the SDK stores in the payload column. */
export interface OutboxPayload {
  /** Format marker/version of this payload. */
  queue: 1;
  topic: string;
  key: string | null;
  envelope: EventEnvelope;
  /** Schema version the data was validated against at write time; absent if the registry was unreachable then. */
  schemaVersion?: number;
}

export function isOutboxPayload(value: unknown): value is OutboxPayload {
  if (typeof value !== "object" || value === null) return false;
  const p = value as Record<string, unknown>;
  return (
    p.queue === 1 &&
    typeof p.topic === "string" &&
    (typeof p.key === "string" || p.key === null) &&
    typeof p.envelope === "object" &&
    p.envelope !== null
  );
}
