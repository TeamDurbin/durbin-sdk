import { test } from "node:test";
import assert from "node:assert/strict";
import {
  isValidTopicName,
  isFailureTopicName,
  assertTopicName,
  isValidGroupName,
  parseDelay,
  retryTopic,
  dlqTopic,
  ConfigError,
} from "../../src";

test("topic names from the design are valid", () => {
  for (const name of [
    "visit.visit.approved",
    "expense.report.submitted",
    "lead.lead.status-changed",
    "user.user.updated",
    "notif.requested",
    "notif.push",
    "notif.inbox.durbin-setu",
    "expense.report.submitted.v2",
    "payment.retry.scheduled", // "retry" as a business word is fine
  ]) {
    assert.ok(isValidTopicName(name), name);
  }
});

test("invalid topic names are rejected", () => {
  for (const name of [
    "",
    "expense",
    "Expense.Report.Submitted",
    "expense_report.submitted",
    "expense..submitted",
    ".expense.report",
    "a.b.c.d.e",
    "notification-orchestrator.dlq",
    "notification-orchestrator.retry",
    "notification-orchestrator.retry.10m",
    "notification-orchestrator.replay",
    "x." + "a".repeat(250),
  ]) {
    assert.equal(isValidTopicName(name), false, name);
  }
  assert.throws(() => assertTopicName("Bad"), ConfigError);
});

test("failure topic names are recognised", () => {
  assert.ok(isFailureTopicName("odoo-sync-expense.dlq"));
  assert.ok(isFailureTopicName("odoo-sync-expense.retry.1m"));
  assert.equal(isFailureTopicName("payment.retry.scheduled"), false);
});

test("group names follow <service>-<purpose>", () => {
  assert.ok(isValidGroupName("notification-orchestrator"));
  assert.ok(isValidGroupName("odoo-sync-expense"));
  assert.equal(isValidGroupName("orchestrator"), false);
  assert.equal(isValidGroupName("Notification-Orchestrator"), false);
  assert.equal(isValidGroupName("notification.orchestrator"), false);
});

test("parseDelay", () => {
  assert.equal(parseDelay("30s"), 30_000);
  assert.equal(parseDelay("1m"), 60_000);
  assert.equal(parseDelay("10m"), 600_000);
  assert.equal(parseDelay("1h"), 3_600_000);
  for (const bad of ["", "1", "1d", "0m", "-1m", "1.5m", "m"]) {
    assert.throws(() => parseDelay(bad), ConfigError, bad);
  }
});

test("retry and dlq topic names", () => {
  assert.equal(retryTopic("notification-orchestrator", "10m"), "notification-orchestrator.retry.10m");
  assert.equal(dlqTopic("odoo-sync-expense"), "odoo-sync-expense.dlq");
  assert.throws(() => retryTopic("bad", "1m"), ConfigError);
  assert.throws(() => retryTopic("odoo-sync-expense", "1d"), ConfigError);
});

test("plain topic names may not start with the test. prefix", () => {
  assert.equal(isValidTopicName("test.expense.submitted"), false);
  assert.throws(() => assertTopicName("test.expense.submitted"), ConfigError);
  assert.ok(isValidTopicName("testing.run.finished"), "only the exact first segment test is reserved");
});
