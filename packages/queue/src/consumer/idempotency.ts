import { quoteIdent, rowsOf } from "../db";
import type { SqlExecutor, TransactionRunner } from "../types";

export interface IdempotencyOptions {
  /** Database holding the consumer's own data. A TypeORM DataSource, or pgTransactionRunner(pool). */
  db: TransactionRunner;
  /** Default "processed_events". */
  table?: string;
  /** Rows older than this are deleted (hourly). Must exceed topic retention + longest retry. Default 14 days. */
  retentionDays?: number;
}

/** Records handled event ids in the consumer's database, in the same transaction as the handler's own writes. */
export class IdempotencyStore {
  readonly table: string;
  private readonly retentionDays: number;

  constructor(
    private readonly options: IdempotencyOptions,
    private readonly group: string,
  ) {
    this.table = quoteIdent(options.table ?? "processed_events");
    this.retentionDays = options.retentionDays ?? 14;
  }

  /**
   * Runs `work` in a transaction unless this group already handled `eventId`.
   * Returns false (and does not run `work`) for a duplicate.
   */
  async runOnce(eventId: string, work: (tx: SqlExecutor) => Promise<void>): Promise<boolean> {
    return this.options.db.transaction(async (tx) => {
      const inserted = rowsOf(
        await tx.query(
          `INSERT INTO ${this.table} (consumer_group, event_id) VALUES ($1, $2) ON CONFLICT (consumer_group, event_id) DO NOTHING RETURNING event_id`,
          [this.group, eventId],
        ),
      );
      if (inserted.length === 0) return false;
      await work(tx);
      return true;
    });
  }

  /** Deletes old rows for this group in small batches. Returns rows deleted. */
  async cleanup(batch = 5000): Promise<number> {
    let total = 0;
    for (;;) {
      const deleted = await this.options.db.transaction(async (tx) =>
        rowsOf(
          await tx.query(
            `DELETE FROM ${this.table} WHERE ctid IN (
               SELECT ctid FROM ${this.table}
               WHERE consumer_group = $1 AND processed_at < now() - make_interval(days => $2::int)
               LIMIT $3
             ) RETURNING 1`,
            [this.group, this.retentionDays, batch],
          ),
        ).length,
      );
      total += deleted;
      if (deleted < batch) return total;
    }
  }
}
