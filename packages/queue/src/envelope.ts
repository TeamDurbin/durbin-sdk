import { randomBytes } from "node:crypto";
import { monotonicFactory } from "ulid";
import { SchemaError } from "./errors";

/** Monotonic: ids made in the same millisecond by this process still sort in creation order. */
const ulid = monotonicFactory();

/** The outer shape of every message on every topic (see design: "Event envelope and schemas"). */
export interface EventEnvelope<T = unknown> {
  /** ULID; consumers deduplicate on it. */
  eventId: string;
  /** Same as the topic name. */
  type: string;
  /** Producing service. */
  source: string;
  /** ISO-8601 UTC timestamp of the business change. */
  occurredAt: string;
  tenantId: string;
  /** W3C trace id (32 lowercase hex). */
  traceId: string;
  actor?: EventActor;
  data: T;
}

export interface EventActor {
  userId?: string;
  serviceId?: string;
}

export interface BuildEnvelopeInput<T> {
  type: string;
  source: string;
  tenantId: string;
  data: T;
  actor?: EventActor;
  /** Incoming W3C traceparent; its trace id is kept so the event joins the caller's trace. */
  traceparent?: string;
  eventId?: string;
  occurredAt?: Date;
}

/** Kafka headers written with every message (values are strings). */
export const HEADER = {
  traceparent: "traceparent",
  schemaVersion: "schema-version",
  contentType: "content-type",
  eventId: "event-id",
  eventType: "event-type",
} as const;

export const CONTENT_TYPE_JSON = "application/json";

const TRACEPARENT_RE = /^([0-9a-f]{2})-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})$/;
const TRACE_ID_RE = /^[0-9a-f]{32}$/;
const ULID_RE = /^[0-9A-HJKMNP-TV-Z]{26}$/;
const ZERO_TRACE = "0".repeat(32);
const ZERO_SPAN = "0".repeat(16);

export interface TraceContext {
  traceId: string;
  spanId: string;
  flags: string;
}

/** Parses a W3C traceparent header; returns undefined if absent or invalid. */
export function parseTraceparent(value: string | undefined): TraceContext | undefined {
  if (!value) return undefined;
  const m = TRACEPARENT_RE.exec(value.trim().toLowerCase());
  if (!m || m[1] === "ff" || m[2] === ZERO_TRACE || m[3] === ZERO_SPAN) return undefined;
  return { traceId: m[2]!, spanId: m[3]!, flags: m[4]! };
}

export function newTraceId(): string {
  return randomBytes(16).toString("hex");
}

export function newSpanId(): string {
  return randomBytes(8).toString("hex");
}

/** A traceparent for a new span (the publish) inside the given trace. */
export function childTraceparent(traceId: string, flags = "01"): string {
  return `00-${traceId}-${newSpanId()}-${flags}`;
}

export function buildEnvelope<T>(input: BuildEnvelopeInput<T>): EventEnvelope<T> {
  const parent = parseTraceparent(input.traceparent);
  const envelope: EventEnvelope<T> = {
    eventId: input.eventId ?? ulid(),
    type: input.type,
    source: input.source,
    occurredAt: (input.occurredAt ?? new Date()).toISOString(),
    tenantId: input.tenantId,
    traceId: parent?.traceId ?? newTraceId(),
    ...(input.actor ? { actor: input.actor } : {}),
    data: input.data,
  };
  assertEnvelope(envelope);
  return envelope;
}

/** Headers for a message carrying this envelope. The traceparent starts a new span in the envelope's trace. */
export function envelopeHeaders(
  envelope: EventEnvelope,
  options: { schemaVersion?: number; traceFlags?: string } = {},
): Record<string, string> {
  const headers: Record<string, string> = {
    [HEADER.traceparent]: childTraceparent(envelope.traceId, options.traceFlags),
    [HEADER.contentType]: CONTENT_TYPE_JSON,
    [HEADER.eventId]: envelope.eventId,
    [HEADER.eventType]: envelope.type,
  };
  if (options.schemaVersion !== undefined) headers[HEADER.schemaVersion] = String(options.schemaVersion);
  return headers;
}

export function serializeEnvelope(envelope: EventEnvelope): Buffer {
  return Buffer.from(JSON.stringify(envelope), "utf8");
}

/** Lists everything wrong with an envelope's outer shape; empty when valid. Does not check `data` (that is the schema's job). */
export function envelopeIssues(value: unknown): string[] {
  if (typeof value !== "object" || value === null || Array.isArray(value)) return ["envelope must be a JSON object"];
  const e = value as Record<string, unknown>;
  const issues: string[] = [];
  const str = (key: string) => typeof e[key] === "string" && (e[key] as string).length > 0;

  if (!str("eventId")) issues.push("eventId must be a non-empty string");
  else if (!ULID_RE.test(e.eventId as string)) issues.push("eventId must be a ULID");
  if (!str("type")) issues.push("type must be a non-empty string");
  if (!str("source")) issues.push("source must be a non-empty string");
  if (!str("tenantId")) issues.push("tenantId must be a non-empty string");
  if (!str("occurredAt") || Number.isNaN(Date.parse(e.occurredAt as string))) {
    issues.push("occurredAt must be an ISO-8601 timestamp");
  }
  if (!str("traceId") || !TRACE_ID_RE.test(e.traceId as string) || e.traceId === ZERO_TRACE) {
    issues.push("traceId must be 32 lowercase hex characters");
  }
  if (e.actor !== undefined) {
    const a = e.actor as Record<string, unknown> | null;
    if (typeof a !== "object" || a === null || Array.isArray(a)) issues.push("actor must be an object");
    else {
      for (const k of ["userId", "serviceId"] as const) {
        if (a[k] !== undefined && typeof a[k] !== "string") issues.push(`actor.${k} must be a string`);
      }
    }
  }
  if (!("data" in e) || e.data === undefined) issues.push("data is required");
  return issues;
}

export function assertEnvelope(value: unknown): asserts value is EventEnvelope {
  const issues = envelopeIssues(value);
  if (issues.length) throw new SchemaError("Invalid event envelope", issues);
}

/**
 * Parses a raw Kafka message value into an envelope.
 * Throws SchemaError for unreadable or malformed messages (the consumer sends those straight to the DLQ).
 */
export function parseEnvelope(raw: Buffer | string | null | undefined, expectedType?: string): EventEnvelope {
  if (raw === null || raw === undefined || raw.length === 0) throw new SchemaError("Empty message value");
  let parsed: unknown;
  try {
    parsed = JSON.parse(typeof raw === "string" ? raw : raw.toString("utf8"));
  } catch (cause) {
    throw new SchemaError("Message value is not valid JSON", [], { cause });
  }
  assertEnvelope(parsed);
  if (expectedType !== undefined && parsed.type !== expectedType) {
    throw new SchemaError(`Envelope type "${parsed.type}" does not match topic "${expectedType}"`);
  }
  return parsed;
}
