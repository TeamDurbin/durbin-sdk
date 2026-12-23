import { test } from "node:test";
import assert from "node:assert/strict";
import {
  buildEnvelope,
  parseEnvelope,
  serializeEnvelope,
  envelopeHeaders,
  envelopeIssues,
  parseTraceparent,
  HEADER,
  SchemaError,
  NonRetryableError,
} from "../../src";

const base = {
  type: "expense.report.submitted",
  source: "durbin-setu-api",
  tenantId: "durbin",
  data: { reportId: "rep_8f3c", totalAmount: 18450, currency: "INR" },
};

test("buildEnvelope fills ids, time and trace", () => {
  const e = buildEnvelope({ ...base, actor: { userId: "usr_12" } });
  assert.match(e.eventId, /^[0-9A-HJKMNP-TV-Z]{26}$/);
  assert.match(e.traceId, /^[0-9a-f]{32}$/);
  assert.ok(!Number.isNaN(Date.parse(e.occurredAt)));
  assert.equal(e.type, base.type);
  assert.equal(e.source, base.source);
  assert.deepEqual(e.actor, { userId: "usr_12" });
  assert.deepEqual(e.data, base.data);
});

test("eventIds are unique and time-sortable", () => {
  const ids = Array.from({ length: 200 }, () => buildEnvelope(base).eventId);
  assert.equal(new Set(ids).size, ids.length);
  assert.deepEqual([...ids].sort(), ids);
});

test("buildEnvelope keeps the caller's trace id", () => {
  const traceId = "4bf92f3577b34da6a3ce929d0e0e4736";
  const e = buildEnvelope({ ...base, traceparent: `00-${traceId}-00f067aa0ba902b7-01` });
  assert.equal(e.traceId, traceId);
});

test("buildEnvelope omits actor when not given and honours explicit id/time", () => {
  const at = new Date("2026-12-04T08:05:12.481Z");
  const e = buildEnvelope({ ...base, eventId: "01JE7R7Q8K4V2YH3N5P6ABCDEF", occurredAt: at });
  assert.equal("actor" in e, false);
  assert.equal(e.eventId, "01JE7R7Q8K4V2YH3N5P6ABCDEF");
  assert.equal(e.occurredAt, "2026-12-04T08:05:12.481Z");
});

test("buildEnvelope rejects bad input with SchemaError (non-retryable)", () => {
  assert.throws(() => buildEnvelope({ ...base, tenantId: "" }), SchemaError);
  assert.throws(() => buildEnvelope({ ...base, data: undefined }), NonRetryableError);
  assert.throws(() => buildEnvelope({ ...base, eventId: "not-a-ulid" }), /eventId must be a ULID/);
});

test("parseTraceparent accepts valid and rejects invalid headers", () => {
  assert.deepEqual(parseTraceparent("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"), {
    traceId: "4bf92f3577b34da6a3ce929d0e0e4736",
    spanId: "00f067aa0ba902b7",
    flags: "01",
  });
  for (const bad of [
    undefined,
    "",
    "garbage",
    "00-00000000000000000000000000000000-00f067aa0ba902b7-01",
    "00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01",
    "ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
  ]) {
    assert.equal(parseTraceparent(bad), undefined, String(bad));
  }
});

test("envelopeHeaders carries a new span in the same trace", () => {
  const e = buildEnvelope(base);
  const h = envelopeHeaders(e, { schemaVersion: 2 });
  const tp = parseTraceparent(h[HEADER.traceparent]);
  assert.equal(tp?.traceId, e.traceId);
  assert.equal(h[HEADER.schemaVersion], "2");
  assert.equal(h[HEADER.contentType], "application/json");
  assert.equal(h[HEADER.eventId], e.eventId);
  assert.equal(h[HEADER.eventType], e.type);
  assert.equal(HEADER.schemaVersion in envelopeHeaders(e), false);
});

test("serialize → parse round-trips", () => {
  const e = buildEnvelope({ ...base, actor: { userId: "usr_12" } });
  assert.deepEqual(parseEnvelope(serializeEnvelope(e), base.type), e);
  assert.deepEqual(parseEnvelope(JSON.stringify(e)), e);
});

test("parseEnvelope rejects unreadable messages with SchemaError", () => {
  const e = buildEnvelope(base);
  assert.throws(() => parseEnvelope(null), SchemaError);
  assert.throws(() => parseEnvelope(Buffer.alloc(0)), SchemaError);
  assert.throws(() => parseEnvelope("{not json"), /not valid JSON/);
  assert.throws(() => parseEnvelope("[]"), /JSON object/);
  assert.throws(() => parseEnvelope(serializeEnvelope(e), "visit.visit.approved"), /does not match topic/);
});

test("envelopeIssues lists every problem", () => {
  const issues = envelopeIssues({ eventId: 1, type: "", traceId: "XYZ", occurredAt: "yesterday", actor: { userId: 5 } });
  for (const fragment of ["eventId", "type", "source", "tenantId", "occurredAt", "traceId", "actor.userId", "data"]) {
    assert.ok(issues.some((i) => i.startsWith(fragment)), `${fragment} in ${issues.join(" | ")}`);
  }
  assert.deepEqual(envelopeIssues(buildEnvelope(base)), []);
});
