import type { SqlExecutor, TransactionRunner } from "./types";

/** Normalises query results: TypeORM returns a row array, node-postgres returns { rows }. */
export function rowsOf<T = Record<string, unknown>>(result: unknown): T[] {
  if (Array.isArray(result)) {
    // TypeORM returns [rows, affectedCount] for UPDATE/DELETE on Postgres.
    if (result.length === 2 && Array.isArray(result[0]) && typeof result[1] === "number") return result[0] as T[];
    return result as T[];
  }
  if (result && typeof result === "object" && Array.isArray((result as { rows?: unknown }).rows)) {
    return (result as { rows: T[] }).rows;
  }
  return [];
}

/** Double-quotes a SQL identifier ("outboxEvent", public."outboxEvent"). */
export function quoteIdent(name: string): string {
  return name
    .split(".")
    .map((part) => `"${part.replace(/"/g, '""')}"`)
    .join(".");
}

interface PgPoolLike {
  connect(): Promise<SqlExecutor & { release(err?: Error | boolean): void }>;
}

/** Adapts a node-postgres Pool to the SDK's TransactionRunner. */
export function pgTransactionRunner(pool: PgPoolLike): TransactionRunner {
  return {
    async transaction<T>(work: (tx: SqlExecutor) => Promise<T>): Promise<T> {
      const client = await pool.connect();
      let broken = false;
      try {
        await client.query("BEGIN");
        const result = await work(client);
        await client.query("COMMIT");
        return result;
      } catch (err) {
        try {
          await client.query("ROLLBACK");
        } catch {
          broken = true;
        }
        throw err;
      } finally {
        client.release(broken);
      }
    },
  };
}
