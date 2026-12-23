/**
 * Minimal structural types so the SDK works with TypeORM, node-postgres or anything similar
 * without depending on them.
 */

/** Runs one SQL statement with $1, $2… parameters. TypeORM's EntityManager and pg's Client/PoolClient both fit. */
export interface SqlExecutor {
  query(sql: string, parameters?: unknown[]): Promise<unknown>;
}

/**
 * Runs `work` inside one database transaction and commits when it resolves (rolls back when it throws).
 * A TypeORM DataSource fits as is; for a pg Pool use `pgTransactionRunner(pool)`.
 */
export interface TransactionRunner {
  transaction<T>(work: (tx: SqlExecutor) => Promise<T>): Promise<T>;
}

/** Subset of a pino logger (what @durbin/observability gives you). */
export interface LoggerLike {
  debug(obj: object, msg?: string): void;
  info(obj: object, msg?: string): void;
  warn(obj: object, msg?: string): void;
  error(obj: object, msg?: string): void;
}

/** Subset of prom-client used for metrics. */
export interface PromClientLike {
  Counter: new (config: { name: string; help: string; labelNames?: readonly string[]; registers?: unknown[] }) => {
    inc(labels: Record<string, string>, value?: number): void;
  };
  Histogram: new (config: {
    name: string;
    help: string;
    labelNames?: readonly string[];
    buckets?: number[];
    registers?: unknown[];
  }) => { observe(labels: Record<string, string>, value: number): void };
  Gauge: new (config: {
    name: string;
    help: string;
    labelNames?: readonly string[];
    registers?: unknown[];
    /** Called on every scrape (prom-client). */
    collect?: () => void;
  }) => {
    set(labels: Record<string, string>, value: number): void;
  };
}

export interface RegistryLike {
  getSingleMetric(name: string): unknown;
}

/** What the SDK uses from an @durbin/observability instance. */
export interface ObservabilityLike {
  logger?: LoggerLike;
  metrics?: { register: RegistryLike; client: PromClientLike };
}
