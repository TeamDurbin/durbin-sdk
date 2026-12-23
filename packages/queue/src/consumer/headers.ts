/** Headers the SDK adds when it moves a message to a retry or dead-letter topic. */
export const FAILURE_HEADER = {
  originalTopic: "x-original-topic",
  originalPartition: "x-original-partition",
  originalOffset: "x-original-offset",
  /** Delayed-retry stage the message is in: 1 for the first retry topic. */
  attempt: "x-attempt",
  /** Epoch milliseconds before which the retry consumer must not run the message. */
  retryAt: "x-retry-at",
  firstFailedAt: "x-first-failed-at",
  group: "x-group",
  errorClass: "x-error-class",
  errorMessage: "x-error-message",
  errorStack: "x-error-stack",
  dlqReason: "x-dlq-reason",
  failedAt: "x-failed-at",
  replayedAt: "x-replayed-at",
} as const;

const SDK_HEADERS: ReadonlySet<string> = new Set(Object.values(FAILURE_HEADER));

type RawHeaders = Record<string, Buffer | string | (Buffer | string)[] | undefined> | undefined;

/** Kafka headers as plain strings (the last value wins for repeated headers). */
export function headersToStrings(headers: RawHeaders): Record<string, string> {
  const out: Record<string, string> = {};
  for (const [k, v] of Object.entries(headers ?? {})) {
    if (v === undefined) continue;
    const last = Array.isArray(v) ? v[v.length - 1] : v;
    if (last === undefined) continue;
    out[k] = Buffer.isBuffer(last) ? last.toString("utf8") : String(last);
  }
  return out;
}

/** The original message's headers without SDK failure headers (so they are not duplicated on re-publish). */
export function businessHeaders(headers: Record<string, string>): Record<string, string> {
  const out: Record<string, string> = {};
  for (const [k, v] of Object.entries(headers)) if (!SDK_HEADERS.has(k)) out[k] = v;
  return out;
}

export function truncate(value: string, max: number): string {
  // Kafka headers are bytes; keep them small and valid UTF-8.
  if (Buffer.byteLength(value) <= max) return value;
  let s = value.slice(0, max);
  while (Buffer.byteLength(s) > max - 3) s = s.slice(0, -1);
  return s + "...";
}

export function intHeader(headers: Record<string, string>, name: string): number | undefined {
  const raw = headers[name];
  if (raw === undefined || raw === "") return undefined;
  const n = Number(raw);
  return Number.isFinite(n) ? n : undefined;
}
