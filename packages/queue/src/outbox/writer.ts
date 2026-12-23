import { buildEnvelope, type EventEnvelope } from "../envelope";
import { assertTopicName } from "../naming";
import { RegistryUnavailableError } from "../schema/registry";
import type { SchemaValidator } from "../schema/validator";
import type { LoggerLike, SqlExecutor } from "../types";
import type { PublishInput } from "../publish-input";
import type { OutboxPayload, ResolvedOutboxTable } from "./table";

export interface OutboxWriterDeps {
  service: string;
  defaultTenantId: string;
  validator: SchemaValidator;
  table: ResolvedOutboxTable;
  logger: LoggerLike;
}

/** Writes events into the outbox table inside the caller's transaction. */
export class OutboxWriter {
  constructor(
    private readonly tx: SqlExecutor,
    private readonly deps: OutboxWriterDeps,
  ) {}

  /**
   * Adds an event to the outbox in the caller's transaction. It is published by the relay after the
   * transaction commits, and never if it rolls back.
   *
   * Invalid data throws SchemaError (the business transaction should fail). If the schema registry is
   * unreachable the row is written anyway and the relay validates it before publishing.
   */
  async add<T>(topic: string, input: PublishInput<T>): Promise<EventEnvelope<T>> {
    assertTopicName(topic);
    const envelope = buildEnvelope({
      type: topic,
      source: this.deps.service,
      tenantId: input.tenantId ?? this.deps.defaultTenantId,
      data: input.data,
      actor: input.actor,
      traceparent: input.traceparent,
      eventId: input.eventId,
      occurredAt: input.occurredAt,
    });

    let schemaVersion: number | undefined;
    try {
      schemaVersion = await this.deps.validator.validateForPublish(topic, input.data);
    } catch (err) {
      if (!(err instanceof RegistryUnavailableError)) throw err;
      this.deps.logger.warn({ err, topic }, "Schema registry unavailable; outbox row will be validated by the relay");
    }

    const payload: OutboxPayload = { queue: 1, topic, key: input.key, envelope };
    if (schemaVersion !== undefined) payload.schemaVersion = schemaVersion;

    const { table, col, pending } = this.deps.table;
    await this.tx.query(
      `INSERT INTO ${table} (${col.eventType}, ${col.payload}, ${col.status}, ${col.createdAt}) VALUES ($1, $2, $3, CURRENT_TIMESTAMP)`,
      [topic, JSON.stringify(payload), pending],
    );
    return envelope;
  }
}
