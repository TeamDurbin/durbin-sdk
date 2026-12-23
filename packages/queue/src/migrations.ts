/**
 * SQL for the tables the SDK uses (Postgres). Run them from your own migrations, e.g. in TypeORM:
 *
 *   public async up(q: QueryRunner) { for (const sql of PROCESSED_EVENTS_SQL) await q.query(sql); }
 */

/** For consumers using `idempotency`. */
export const PROCESSED_EVENTS_SQL: readonly string[] = [
  `CREATE TABLE IF NOT EXISTS processed_events (
     consumer_group text        NOT NULL,
     event_id       text        NOT NULL,
     processed_at   timestamptz NOT NULL DEFAULT now(),
     PRIMARY KEY (consumer_group, event_id)
   )`,
  `CREATE INDEX IF NOT EXISTS processed_events_processed_at_idx ON processed_events (processed_at)`,
];

/** For a new service. Same shape as Durbin Setu's existing outboxEvent table. */
export const OUTBOX_TABLE_SQL: readonly string[] = [
  `CREATE TABLE IF NOT EXISTS "outboxEvent" (
     "id"          SERIAL PRIMARY KEY,
     "eventType"   varchar     NOT NULL,
     "payload"     jsonb       NOT NULL,
     "status"      varchar     NOT NULL DEFAULT 'PENDING',
     "createdAt"   timestamp   NOT NULL DEFAULT CURRENT_TIMESTAMP,
     "processedAt" timestamp   NULL
   )`,
  ...OUTBOX_INDEX_SQL(),
];

/**
 * Indexes the relay needs. Add these to an existing outboxEvent table (Durbin Setu): the relay polls
 * every 500 ms and must not scan the whole table.
 */
export function OUTBOX_INDEX_SQL(table = "outboxEvent", pendingStatus = "KAFKA_PENDING", publishedStatus = "KAFKA_PUBLISHED"): string[] {
  const t = `"${table.replace(/"/g, '""')}"`;
  const safe = table.replace(/[^A-Za-z0-9_]/g, "_");
  const lit = (s: string) => `'${s.replace(/'/g, "''")}'`;
  return [
    `CREATE INDEX IF NOT EXISTS "${safe}_kafka_pending_idx" ON ${t} ("id") WHERE "status" = ${lit(pendingStatus)}`,
    `CREATE INDEX IF NOT EXISTS "${safe}_kafka_published_idx" ON ${t} ("processedAt") WHERE "status" = ${lit(publishedStatus)}`,
  ];
}
