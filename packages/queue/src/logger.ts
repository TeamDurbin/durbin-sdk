import type { KafkaJS } from "@confluentinc/kafka-javascript";
import type { LoggerLike } from "./types";

/** Used when no logger is given: JSON lines on stderr for warn/error, nothing else. */
export const defaultLogger: LoggerLike = {
  debug() {},
  info() {},
  warn(obj, msg) {
    process.stderr.write(JSON.stringify({ level: "warn", lib: "@teamdurbin/queue", msg, ...serializeErrors(obj) }) + "\n");
  },
  error(obj, msg) {
    process.stderr.write(JSON.stringify({ level: "error", lib: "@teamdurbin/queue", msg, ...serializeErrors(obj) }) + "\n");
  },
};

function serializeErrors(obj: object): object {
  const out: Record<string, unknown> = { ...obj };
  for (const [k, v] of Object.entries(out)) {
    if (v instanceof Error) out[k] = { name: v.name, message: v.message, stack: v.stack };
  }
  return out;
}

/** Marker in messages the SDK throws on purpose to make the client seek back; not logged as errors. */
export const EXPECTED_SEEK_MARKER = "[queue:expected-seek]";

const LEVELS = { NOTHING: 0, ERROR: 1, WARN: 2, INFO: 3, DEBUG: 4 } as const;

/** Bridges the Kafka client's logger to the SDK logger. */
export function kafkaLogger(logger: LoggerLike, component: string): KafkaJS.Logger {
  let level: number = LEVELS.WARN;
  const make = (namespace: string): KafkaJS.Logger => ({
    debug: (message, extra) => {
      if (level >= LEVELS.DEBUG) logger.debug({ component, namespace, ...extra }, message);
    },
    info: (message, extra) => {
      if (level >= LEVELS.INFO) logger.info({ component, namespace, ...extra }, message);
    },
    warn: (message, extra) => {
      if (level >= LEVELS.WARN) logger.warn({ component, namespace, ...extra }, message);
    },
    error: (message, extra) => {
      if (level < LEVELS.ERROR) return;
      // The client logs every error thrown from eachMessage; ours are intentional seeks.
      if (typeof message === "string" && message.includes(EXPECTED_SEEK_MARKER)) return;
      logger.error({ component, namespace, ...extra }, message);
    },
    namespace: (ns) => make(ns),
    setLogLevel: (l) => {
      level = Math.min(Number(l), LEVELS.WARN);
    },
  });
  return make("kafka");
}
