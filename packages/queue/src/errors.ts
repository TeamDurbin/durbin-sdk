/** Base class for every error the SDK throws. */
export class QueueError extends Error {
  constructor(message: string, options?: { cause?: unknown }) {
    super(message, options);
    this.name = new.target.name;
  }
}

/** Invalid SDK configuration (missing brokers, bad service name…). Thrown at startup. */
export class ConfigError extends QueueError {}

/**
 * Throw from a handler when retrying cannot help (bad input, business rule violated).
 * The event goes straight to the consumer group's DLQ, skipping all retries.
 */
export class NonRetryableError extends QueueError {}

/**
 * The message or its envelope does not match the expected shape or registered schema.
 * On publish it is thrown to the caller; on consume the message goes straight to the DLQ.
 */
export class SchemaError extends NonRetryableError {
  readonly issues: string[];

  constructor(message: string, issues: string[] = [], options?: { cause?: unknown }) {
    super(issues.length ? `${message}: ${issues.join("; ")}` : message, options);
    this.issues = issues;
  }
}
