# @teamdurbin/queue

The SDK Durbin services use to publish and consume events on the Kafka platform. It handles the event envelope, schema validation, the transactional outbox, retries with backoff, dead-lettering and idempotency, so service code only writes handlers.

Before a service can use the queue, register it in the **Queue Console**: that gives it a Kafka user (`svc-<app>`; copy the connection settings from the app's *Connection details* page into the service's environment), the topics it owns, and approved subscriptions to other teams' topics with their consumer groups. See [docs/design.md](../../docs/design.md#queue-console).

## Install

```
# .npmrc
@teamdurbin:registry=https://npm.pkg.github.com
//npm.pkg.github.com/:_authToken=${GITHUB_TOKEN}
```

`GITHUB_TOKEN` is a GitHub token with `read:packages` and access to the `TeamDurbin/queue-sdk` repo. Keep it out of the repo.

```
npm install @teamdurbin/queue
```

Node 22 or later.

## Configure

Connection settings come from the environment; in production, copy them from the app's *Connection details* page in the Queue Console into the service's deploy environment.

| Variable | Example | |
|---|---|---|
| `QUEUE_ENV` | `test` or `prod` (default) | `test` maps every topic and group to `test.<name>` |
| `QUEUE_BROKERS` | `kafka-1.queue.internal:9094,…` | required |
| `QUEUE_USERNAME`, `QUEUE_PASSWORD` | `svc-durbin-setu-api` (prod) or `svc-durbin-setu-api-test` | turns on SCRAM and TLS |
| `QUEUE_SSL_CA_PATH` | `/etc/durbin/queue-ca.pem` | the platform CA |
| `QUEUE_SCHEMA_REGISTRY_URL` | `http://platform.queue.internal/registry` | required in production |
| `QUEUE_DEFAULT_TENANT` | `durbin` | tenant when `publish()` gets none |

**Test environment.** With `QUEUE_ENV=test` and the app's test credential (`svc-<app>-test`), the SDK maps every topic and group to `test.<name>` on Kafka. Code stays the same: `publish("expense.report.submitted", …)` writes to `test.expense.report.submitted`, the group `odoo-sync-expense` runs as `test.odoo-sync-expense`, and handlers, headers, schemas and metric labels all see the plain names. The test credential can only reach `test.*`, so a missing `QUEUE_ENV=test` fails instead of touching production. Plain topic names may not start with `test.`.

Local development: `npm run infra:up` in this repo, then `QUEUE_BROKERS=localhost:9092` and `QUEUE_SCHEMA_REGISTRY_URL=http://localhost:8081`.

```ts
import { createQueue } from "@teamdurbin/queue";

const queue = createQueue({ service: "durbin-setu-api", obs }); // obs: your @durbin/observability instance
await queue.start();                                              // after subscribe() calls, if any
process.on("SIGTERM", () => queue.stop());
```

`obs` supplies the logger and the Prometheus registry; the SDK's metrics then show up on the service's `/metrics`. Add `queue.readinessCheck()` to the readiness checks:

```ts
initObservability(app, { readiness: { queue: queue.readinessCheck() } });
```

## Publish

### From a database change: the outbox

Most events describe something the service just saved. Write them to the outbox **in the same transaction** as the change. They are published only if the transaction commits, and are never lost if Kafka is down.

```ts
await dataSource.transaction(async (manager) => {
  await manager.save(report);
  await queue.outbox(manager).add("expense.report.submitted", {
    key: report.publicId,                     // the entity whose events must stay in order
    data: { reportId: report.publicId, totalAmount: report.totalPaise, currency: "INR" },
    actor: { type: "user", id: user.publicId },
  });
});

queue.startOutboxRelay({ db: dataSource }); // once per process; it publishes committed rows in order
```

`outbox()` takes a TypeORM `EntityManager` or `DataSource`, or anything with `query(sql, params)`. `startOutboxRelay` takes a TypeORM `DataSource`, or `pgTransactionRunner(pool)` for plain `pg`. Several instances may run the relay: only one publishes at a time (Postgres advisory lock), which keeps per-key order.

The relay uses the existing `outboxEvent` table with its own statuses (`KAFKA_PENDING` → `KAFKA_PUBLISHED`, or `KAFKA_FAILED` if the data can never match the schema). Durbin Setu's SQS publisher only picks up `PENDING`, so the two run side by side. Published rows are deleted after 7 days.

### Directly

For events that don't come with a database write, such as a request from a job:

```ts
const { eventId } = await queue.publish("notif.requested", { key: userId, data: { … } });
```

`publish()` waits for all in-sync replicas to acknowledge and throws if the event can't be written.

Both ways validate `data` against the topic's latest schema in the registry and throw `SchemaError` with the problems. The SDK wraps `data` in the standard envelope (`eventId`, `type`, `source`, `occurredAt`, `tenantId`, `traceId`, `actor`, `data`) and forwards the trace context.

## Consume

```ts
queue.subscribe(
  "expense.report.submitted",
  { group: "odoo-sync-expense", idempotency: { db: dataSource } },
  async (event, ctx) => {
    await ctx.tx!.query(`INSERT INTO odoo_expense_jobs (report_id) VALUES ($1)`, [event.data.reportId]);
  },
);
await queue.start();
```

- **group:** `<service>-<purpose>`, as approved for the subscription in the Queue Console (the console also creates the group's retry, replay and DLQ topics). Every instance of the service uses the same group and shares the partitions.
- **Throw to retry.** The SDK retries in place (200 ms, 1 s, 2 s), then through delayed retry topics (1 min, 10 min, 1 h), then sends the event to the group's DLQ with the error. Throw `NonRetryableError` to skip straight to the DLQ (for example, data that can never be handled). Other events keep flowing while one waits for a retry.
- **idempotency:** Kafka delivers at least once. With `idempotency`, the handler runs inside a transaction that also records the event id in `processed_events`, so a redelivered event is skipped and the handler's writes and the record commit together. Write through `ctx.tx`. Without it, make the handler idempotent yourself.
- **ordered: true:** for consumers where per-key order matters more than throughput, such as applying entity updates. A failing event blocks only its own partition, which is retried with backoff for up to `orderedRetryLimitMs` (5 min). After that it is dead-lettered, the group moves on, and `KafkaOrderedConsumerSkipped` alerts. Ordered groups can't use delayed retry topics.
- Options: `retries: { inPlace, delayed }` (delays must match the group's retry topics: `1m`, `10m`, `1h`), `concurrency` (partitions processed in parallel, default 4), `startFrom` (`earliest` by default, for a new group).

Dead letters are inspected and replayed in the Queue Console (DLQ page of the group). A replay copies messages to `<group>.replay`, which only that group reads.

## Database migrations

The SDK doesn't run migrations; add the SQL to your own.

```ts
import { OUTBOX_INDEX_SQL, OUTBOX_TABLE_SQL, PROCESSED_EVENTS_SQL } from "@teamdurbin/queue";

export class QueueTables1765000000000 implements MigrationInterface {
  async up(q: QueryRunner) {
    for (const sql of OUTBOX_INDEX_SQL()) await q.query(sql);      // Durbin Setu: outboxEvent already exists
    // for (const sql of OUTBOX_TABLE_SQL) await q.query(sql);     // a new service: table + indexes
    for (const sql of PROCESSED_EVENTS_SQL) await q.query(sql);    // consumers using idempotency
  }
  async down() {}
}
```

For a different table or column names, pass `outbox: { table, columns }` to `createQueue` and the same table to `OUTBOX_INDEX_SQL(table)`.

## Metrics

| Metric | |
|---|---|
| `queue_published_total{topic,result}`, `queue_publish_duration_seconds` | publishes |
| `queue_consumed_total{group,topic,result}`, `queue_handler_duration_seconds` | handler runs |
| `queue_oldest_message_age_seconds{group,topic}` | age of the event being handled (`QueueMessagesTooOld`) |
| `queue_retries_total`, `queue_dlq_total{reason}`, `queue_ordered_skipped_total` | failures |
| `outbox_oldest_pending_seconds`, `queue_outbox_pending_rows`, `queue_outbox_published_total`, `queue_outbox_failed_total`, `queue_outbox_relay_errors_total` | outbox |

Every metric carries an `env` label (`test` or `prod`, from `QUEUE_ENV`). Alert rules match `env="prod"` only, so test services never page anyone. The rules will live in `infra/monitoring/` (not rebuilt yet).

## License

MIT
