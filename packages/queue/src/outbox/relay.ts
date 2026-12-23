import { rowsOf } from "../db";
import { assertEnvelope, envelopeHeaders, serializeEnvelope } from "../envelope";
import { SchemaError } from "../errors";
import type { QueueMetrics } from "../metrics";
import type { OutgoingMessage, QueueProducer } from "../producer";
import type { SchemaValidator } from "../schema/validator";
import type { LoggerLike, TransactionRunner } from "../types";
import { isOutboxPayload, type OutboxPayload, type ResolvedOutboxTable } from "./table";

export interface OutboxRelayOptions {
  /** Database holding the outbox table: a TypeORM DataSource, or pgTransactionRunner(pool). */
  db: TransactionRunner;
  /** Poll interval when idle. Default 500 ms. */
  intervalMs?: number;
  /** Rows per transaction. Default 100. */
  batchSize?: number;
  /** Published rows older than this are deleted (checked hourly). Default 7 days. 0 disables cleanup. */
  cleanupAfterDays?: number;
}

export interface OutboxRelayDeps {
  producer: QueueProducer;
  validator: SchemaValidator;
  metrics: QueueMetrics;
  logger: LoggerLike;
  table: ResolvedOutboxTable;
}

interface Row {
  id: number | string;
  eventType: string;
  payload: unknown;
}

const MAX_BACKOFF_MS = 30_000;
const BACKLOG_EVERY_MS = 10_000;
const CLEANUP_EVERY_MS = 60 * 60_000;

/**
 * Publishes outbox rows to Kafka in id order.
 *
 * Only one relay publishes at a time across all instances of a service: each batch runs in a
 * transaction that first takes a Postgres advisory lock. Without it, two instances could publish
 * different rows of the same key concurrently and Kafka would receive them out of order.
 *
 * Crash after publishing but before the UPDATE commits → the rows are published again (consumers
 * deduplicate on eventId). Rows are never lost.
 */
export class OutboxRelay {
  private running = false;
  private loopDone: Promise<void> | undefined;
  private wake: (() => void) | undefined;
  private lastBacklogAt = 0;
  private lastCleanupAt = 0;
  private _lastSuccessAt: Date | undefined;
  private _lastError: unknown;
  private readonly lockKey: string;
  private readonly intervalMs: number;
  private readonly batchSize: number;
  private readonly cleanupAfterDays: number;

  constructor(
    private readonly options: OutboxRelayOptions,
    private readonly deps: OutboxRelayDeps,
  ) {
    this.lockKey = `durbin-queue:outbox:${deps.table.rawTable}`;
    this.intervalMs = options.intervalMs ?? 500;
    this.batchSize = options.batchSize ?? 100;
    this.cleanupAfterDays = options.cleanupAfterDays ?? 7;
  }

  get isRunning(): boolean {
    return this.running;
  }
  get lastSuccessAt(): Date | undefined {
    return this._lastSuccessAt;
  }
  get lastError(): unknown {
    return this._lastError;
  }

  start(): void {
    if (this.running) return;
    this.running = true;
    this.loopDone = this.loop();
  }

  async stop(): Promise<void> {
    this.running = false;
    this.wake?.();
    await this.loopDone;
  }

  /**
   * One batch. Returns the number of rows handled, or -1 if another instance holds the lock.
   * Exposed for tests and for services that drive the relay from their own scheduler.
   */
  async tick(): Promise<number> {
    const { table, col, pending, published, failed } = this.deps.table;
    const handled = await this.options.db.transaction(async (tx) => {
      const [lock] = rowsOf<{ locked: boolean }>(
        await tx.query("SELECT pg_try_advisory_xact_lock(hashtext($1)) AS locked", [this.lockKey]),
      );
      if (!lock?.locked) return -1;

      const rows = rowsOf<Row>(
        await tx.query(
          `SELECT ${col.id} AS "id", ${col.eventType} AS "eventType", ${col.payload} AS "payload"
             FROM ${table} WHERE ${col.status} = $1 ORDER BY ${col.id} LIMIT $2 FOR UPDATE`,
          [pending, this.batchSize],
        ),
      );
      if (rows.length === 0) return 0;

      const byTopic = new Map<string, OutgoingMessage[]>();
      const okIds: Array<number | string> = [];
      const badIds: Array<number | string> = [];
      for (const row of rows) {
        const payload = await this.prepare(row);
        if (!payload) {
          badIds.push(row.id);
          continue;
        }
        const list = byTopic.get(payload.topic) ?? [];
        list.push({
          key: payload.key,
          value: serializeEnvelope(payload.envelope),
          headers: envelopeHeaders(payload.envelope, { schemaVersion: payload.schemaVersion }),
        });
        byTopic.set(payload.topic, list);
        okIds.push(row.id);
      }

      // Topics are independent; within a topic the producer keeps the order given.
      await Promise.all(
        [...byTopic].map(async ([topic, messages]) => {
          const started = performance.now();
          try {
            await this.deps.producer.send(topic, messages);
            const seconds = (performance.now() - started) / 1000;
            this.deps.metrics.published(topic, "ok", seconds, messages.length);
          } catch (err) {
            this.deps.metrics.published(topic, "error", 0, messages.length);
            throw err;
          }
        }),
      );

      if (okIds.length) {
        await tx.query(
          `UPDATE ${table} SET ${col.status} = $1, ${col.processedAt} = CURRENT_TIMESTAMP WHERE ${col.id} = ANY($2)`,
          [published, okIds],
        );
      }
      if (badIds.length) {
        await tx.query(`UPDATE ${table} SET ${col.status} = $1 WHERE ${col.id} = ANY($2)`, [failed, badIds]);
      }
      this.deps.metrics.outboxPublished(okIds.length);
      this.deps.metrics.outboxFailed(badIds.length);
      return rows.length;
    });
    if (handled >= 0) this._lastSuccessAt = new Date();
    return handled;
  }

  /** Reads the payload and validates it if that was not possible at write time. Undefined = permanently bad row. */
  private async prepare(row: Row): Promise<OutboxPayload | undefined> {
    let payload: unknown = row.payload;
    try {
      if (typeof payload === "string") payload = JSON.parse(payload);
      if (!isOutboxPayload(payload)) throw new SchemaError("Outbox payload was not written by @teamdurbin/queue");
      if (payload.topic !== row.eventType) throw new SchemaError(`Payload topic "${payload.topic}" ≠ eventType "${row.eventType}"`);
      assertEnvelope(payload.envelope);
      if (payload.schemaVersion === undefined && this.deps.validator.enabled) {
        const version = await this.deps.validator.validateForPublish(payload.topic, payload.envelope.data);
        if (version !== undefined) payload.schemaVersion = version;
      }
      return payload;
    } catch (err) {
      if (!(err instanceof SchemaError)) throw err; // registry down etc. → retry the whole batch later
      this.deps.logger.error({ err, outboxId: row.id, eventType: row.eventType }, "Outbox row cannot be published; marked failed");
      return undefined;
    }
  }

  async backlog(): Promise<{ rows: number; oldestAgeSeconds: number }> {
    const { table, col, pending } = this.deps.table;
    const [r] = await this.options.db.transaction(async (tx) =>
      rowsOf<{ rows: number | string; age: number | string | null }>(
        await tx.query(
          `SELECT count(*) AS "rows", EXTRACT(EPOCH FROM (CURRENT_TIMESTAMP - min(${col.createdAt})::timestamptz)) AS "age"
             FROM ${table} WHERE ${col.status} = $1`,
          [pending],
        ),
      ),
    );
    return { rows: Number(r?.rows ?? 0), oldestAgeSeconds: Math.max(0, Number(r?.age ?? 0)) };
  }

  /** Deletes published rows older than cleanupAfterDays, in batches. Returns rows deleted. */
  async cleanup(batch = 5000): Promise<number> {
    if (this.cleanupAfterDays <= 0) return 0;
    const { table, col, published } = this.deps.table;
    let total = 0;
    for (;;) {
      const n = await this.options.db.transaction(async (tx) =>
        rowsOf(
          await tx.query(
            `DELETE FROM ${table} WHERE ${col.id} IN (
               SELECT ${col.id} FROM ${table}
                WHERE ${col.status} = $1 AND ${col.processedAt} < CURRENT_TIMESTAMP - make_interval(days => $2::int)
                LIMIT $3
             ) RETURNING 1`,
            [published, this.cleanupAfterDays, batch],
          ),
        ).length,
      );
      total += n;
      if (n < batch) return total;
    }
  }

  private async loop(): Promise<void> {
    let backoff = 0;
    while (this.running) {
      let handled = 0;
      try {
        handled = await this.tick();
        await this.housekeeping();
        backoff = 0;
        this._lastError = undefined;
      } catch (err) {
        this._lastError = err;
        this.deps.metrics.relayError();
        backoff = Math.min(backoff ? backoff * 2 : 1000, MAX_BACKOFF_MS);
        this.deps.logger.error({ err, retryInMs: backoff }, "Outbox relay iteration failed");
      }
      if (!this.running) break;
      // A full batch means more rows are waiting: go again at once.
      if (backoff === 0 && handled >= this.batchSize) continue;
      await this.sleep(backoff || this.intervalMs);
    }
  }

  private async housekeeping(): Promise<void> {
    const now = Date.now();
    if (now - this.lastBacklogAt >= BACKLOG_EVERY_MS) {
      this.lastBacklogAt = now;
      const b = await this.backlog();
      this.deps.metrics.outboxBacklog(b.rows, b.oldestAgeSeconds);
    }
    if (now - this.lastCleanupAt >= CLEANUP_EVERY_MS) {
      this.lastCleanupAt = now;
      const deleted = await this.cleanup();
      if (deleted) this.deps.logger.info({ deleted }, "Deleted old published outbox rows");
    }
  }

  private sleep(ms: number): Promise<void> {
    return new Promise((resolve) => {
      const timer = setTimeout(done, ms);
      function done() {
        clearTimeout(timer);
        resolve();
      }
      this.wake = done;
    });
  }
}
