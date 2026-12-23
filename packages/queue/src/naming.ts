import { ConfigError } from "./errors";

/**
 * Naming rules from the design:
 *   events:  <domain>.<entity>.<event>   e.g. expense.report.submitted
 *            (notification topics are shorter or longer: notif.requested, notif.inbox.<app>)
 *   groups:  <service>-<purpose>         e.g. notification-orchestrator
 *   retry:   <group>.retry.<delay>       e.g. notification-orchestrator.retry.10m
 *   dlq:     <group>.dlq
 *   replay:  <group>.replay              (DLQ replays; handled like new events, seen by this group only)
 */

const SEGMENT = "[a-z][a-z0-9-]*";
const TOPIC_RE = new RegExp(`^${SEGMENT}(\\.${SEGMENT}){1,3}$`);
const GROUP_RE = /^[a-z][a-z0-9]*(-[a-z0-9]+)+$/;
const SERVICE_RE = /^[a-z][a-z0-9]*(-[a-z0-9]+)*$/;
const DELAY_RE = /^(\d+)(s|m|h)$/;
const MAX_TOPIC_LENGTH = 249; // Kafka limit

/** True for names shaped like SDK-managed topics: *.dlq, *.replay, *.retry, *.retry.<delay>. */
export function isFailureTopicName(name: string): boolean {
  const segments = name.split(".");
  const last = segments[segments.length - 1];
  const beforeLast = segments[segments.length - 2];
  return last === "dlq" || last === "replay" || last === "retry" || (beforeLast === "retry" && DELAY_RE.test(last ?? ""));
}

/** "test." is added by the SDK in the test environment, so no plain name may start with it. */
const RESERVED_FIRST_SEGMENT = "test";

/** Event topic names; SDK-managed retry/DLQ names and names starting with "test." are not valid event topics. */
export function isValidTopicName(name: string): boolean {
  return (
    name.length <= MAX_TOPIC_LENGTH - 5 &&
    TOPIC_RE.test(name) &&
    !isFailureTopicName(name) &&
    name.split(".")[0] !== RESERVED_FIRST_SEGMENT
  );
}

export function assertTopicName(name: string): void {
  if (!isValidTopicName(name)) {
    throw new ConfigError(
      `Invalid topic name "${name}": use lowercase <domain>.<entity>.<event> (2–4 dot-separated segments of a-z, 0-9, "-"), not starting with "test." and not ending in ".dlq", ".replay", ".retry" or ".retry.<delay>"`,
    );
  }
}

export function isValidGroupName(name: string): boolean {
  return name.length <= 200 && GROUP_RE.test(name);
}

export function assertGroupName(name: string): void {
  if (!isValidGroupName(name)) {
    throw new ConfigError(`Invalid consumer group "${name}": use lowercase <service>-<purpose>, e.g. "notification-orchestrator"`);
  }
}

export function isValidServiceName(name: string): boolean {
  return name.length <= 100 && SERVICE_RE.test(name);
}

/** Parses "30s", "1m", "10m", "1h" into milliseconds. */
export function parseDelay(delay: string): number {
  const match = DELAY_RE.exec(delay);
  if (!match) throw new ConfigError(`Invalid delay "${delay}": use <number><s|m|h>, e.g. "1m"`);
  const value = Number(match[1]);
  if (value <= 0) throw new ConfigError(`Invalid delay "${delay}": must be greater than zero`);
  const unit = match[2] === "s" ? 1_000 : match[2] === "m" ? 60_000 : 3_600_000;
  return value * unit;
}

export function retryTopic(group: string, delay: string): string {
  assertGroupName(group);
  parseDelay(delay);
  return `${group}.retry.${delay}`;
}

export function dlqTopic(group: string): string {
  assertGroupName(group);
  return `${group}.dlq`;
}

export function replayTopic(group: string): string {
  assertGroupName(group);
  return `${group}.replay`;
}

/** Every SDK-managed topic of a consumer group. */
export function groupFailureTopics(group: string, delayed: string[]): { retry: string[]; replay: string; dlq: string } {
  return { retry: delayed.map((d) => retryTopic(group, d)), replay: replayTopic(group), dlq: dlqTopic(group) };
}
