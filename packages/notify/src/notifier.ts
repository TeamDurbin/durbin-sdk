import {
  createQueue,
  type CreateQueueOptions, type EventActor, type EventContext, type EventEnvelope, type PublishInput, type Queue,
  type SqlExecutor, type SubscribeOptions, type TransactionRunner,
} from '@teamdurbin/queue';
import { TOPICS, type NotificationRequested, type StatusEvent } from './contracts';
import { ids } from './ids';
import { NotifyError, sendResult, toRequest, type SendInput as BaseSendInput, type SendResult } from './request';

/** The notifier creates and runs its own queue: call start() once at boot and stop() on shutdown. */
export interface StandaloneNotifierOptions extends Omit<CreateQueueOptions, 'defaultTenantId'> {
  /**
   * Optional. Database holding the outbox table: a TypeORM DataSource, or pgTransactionRunner(pool). start() runs
   * the outbox relay on it. Without it, send() still writes the row, but another relay on the same table must publish it.
   */
  db?: TransactionRunner;
  /** Default tenant; falls back to QUEUE_DEFAULT_TENANT. */
  tenantId?: string;
  queue?: undefined;
}

/** For services that already run a queue: the notifier shares it, and the service starts and stops it. */
export interface SharedQueueNotifierOptions {
  /** Your service's queue (createQueue from @teamdurbin/queue). Its outbox relay publishes what send() writes. */
  queue: Queue;
  /** Default tenant; falls back to the queue's (QUEUE_DEFAULT_TENANT). */
  tenantId?: string;
  service?: undefined;
  db?: undefined;
}

export type NotifierOptions = StandaloneNotifierOptions | SharedQueueNotifierOptions;

export interface SendInput extends BaseSendInput {
  /** Overrides the notifier's tenant for this send. */
  tenantId?: string;
  actor?: EventActor;
}

export interface StatusSubscribeOptions extends Omit<SubscribeOptions, 'group'> {
  /** Your consumer group for notif.status, approved in the Queue Console, e.g. "orders-api-notif-status". */
  group: string;
}

/**
 * Sends notifications from a service. Use send() inside the transaction that saves the change, so the
 * notification goes out only if the change commits:
 *
 *   await dataSource.transaction(async (tx) => {
 *     await tx.save(order);
 *     await notify.send(tx, { event: 'order.shipped', to: order.userId, data: { orderId: order.publicId } });
 *   });
 */
export class Notifier {
  /** The queue in use: the one passed in, or the one this notifier created (e.g. for queue.readinessCheck()). */
  readonly queue: Queue;
  private readonly standalone: boolean;
  private readonly db: TransactionRunner | undefined;
  private readonly tenantId: string | undefined;
  private warnedNoRelay = false;

  constructor(options: NotifierOptions) {
    this.tenantId = options.tenantId;
    if (options.queue) {
      this.queue = options.queue;
      this.standalone = false;
    } else {
      const { db, tenantId: _tenantId, queue: _queue, ...queueOptions } = options;
      this.queue = createQueue(queueOptions);
      this.standalone = true;
      this.db = db;
    }
  }

  /** Starts the outbox relay and any onStatus() consumers. Only for a notifier that created its own queue. */
  async start(): Promise<void> {
    this.assertStandalone('start');
    if (this.db) this.queue.startOutboxRelay({ db: this.db });
    await this.queue.start();
  }

  /** Finishes in-flight work and disconnects. Only for a notifier that created its own queue. */
  async stop(): Promise<void> {
    this.assertStandalone('stop');
    await this.queue.stop();
  }

  /** Writes the request to the outbox in your transaction. */
  async send(tx: SqlExecutor, input: SendInput): Promise<SendResult> {
    const { publish, result } = this.prepare(input);
    const envelope = await this.queue.outbox(tx).add(TOPICS.requested, publish);
    if (this.standalone && !this.db && !this.warnedNoRelay && !this.queue.health().relay) {
      this.warnedNoRelay = true;
      this.queue.logger.warn({}, 'notify.send() without createNotifier({ db }): this notifier does not publish outbox rows, so another relay must');
    }
    return result(envelope.eventId);
  }

  /** Publishes right away, without a transaction (jobs, scripts). Throws if Kafka does not acknowledge. */
  async sendNow(input: SendInput): Promise<SendResult> {
    const { publish, result } = this.prepare(input);
    const { eventId } = await this.queue.publish(TOPICS.requested, publish);
    return result(eventId);
  }

  /**
   * Handles delivery statuses (sent, delivered, failed, ...) of the notifications your service requested.
   * Call before start() (or queue.start() if you passed your own queue). Pass `all: true` to see every service's statuses.
   */
  onStatus(
    options: StatusSubscribeOptions & { all?: boolean },
    handler: (status: StatusEvent, ctx: EventContext, envelope: EventEnvelope<StatusEvent>) => Promise<void> | void,
  ): this {
    const { all, ...subscribe } = options;
    const service = this.queue.config.service;
    this.queue.subscribe<StatusEvent>(TOPICS.status, subscribe, async (envelope, ctx) => {
      if (!all && envelope.data.requestSource !== undefined && envelope.data.requestSource !== service) return;
      await handler(envelope.data, ctx, envelope);
    });
    return this;
  }

  private assertStandalone(method: string): void {
    if (!this.standalone) throw new NotifyError(`${method}() is not for a shared queue: call queue.${method}() instead`);
  }

  private tenant(override?: string): string {
    return override ?? this.tenantId ?? this.queue.config.defaultTenantId;
  }

  private prepare(input: SendInput) {
    const data = toRequest(input);
    const tenantId = this.tenant(input.tenantId);
    const publish: PublishInput<NotificationRequested> = {
      key: `${tenantId}:${input.entityId ?? data.recipients[0]!.userId}`,
      tenantId,
      data,
      ...(input.idempotencyKey ? { eventId: ids.eventIdFromKey(tenantId, input.idempotencyKey) } : {}),
      ...(input.actor ? { actor: input.actor } : {}),
      ...(input.traceparent ? { traceparent: input.traceparent } : {}),
    };
    return { publish, result: (eventId: string) => sendResult(eventId, data) };
  }
}

export function createNotifier(options: NotifierOptions): Notifier {
  if (!options?.queue && !options?.service) throw new NotifyError('createNotifier needs { service, db } or an existing { queue }');
  return new Notifier(options);
}
