import type { EventActor, EventContext, EventEnvelope, PublishInput, Queue, SqlExecutor, SubscribeOptions } from '@teamdurbin/queue';
import {
  CHANNELS, MAX_PUSH_TOKENS, PRIORITIES, TOPICS,
  type Channel, type NotificationRequested, type Priority, type Recipient, type StatusEvent,
} from './contracts';
import { ids } from './ids';

export class NotifyError extends Error {
  override name = 'NotifyError';
}

export interface NotifierOptions {
  /** Your service's queue (createQueue from @teamdurbin/queue). Its outbox relay publishes what send() writes. */
  queue: Queue;
  /** Default tenant; falls back to the queue's (QUEUE_DEFAULT_TENANT). */
  tenantId?: string;
}

export interface SendInput {
  /** Event type that selects the templates, e.g. "order.shipped". */
  event: string;
  /**
   * A userId, a recipient with contact details ({ userId, email, phone, locale, tz, quietStart, quietEnd }),
   * or a list of them (max 500). The service keeps no user profiles: pass the details each channel needs.
   */
  to: string | Recipient | (string | Recipient)[];
  /** Template variables: IDs and the facts the templates need. No secrets. */
  data?: Record<string, unknown>;
  /**
   * The entity this is about, e.g. order.publicId. Notifications for one entity are handled in order.
   * Defaults to the userId when there is one recipient; required for several.
   */
  entityId?: string;
  /** Limit to these channels. Default: every channel with a template enabled by default. */
  channels?: Channel[];
  /** "high" for OTP and security: its own fast lane, and ignores quiet hours. */
  priority?: Priority;
  /** Send later. */
  sendAt?: Date | string;
  /**
   * Makes repeats harmless: the same key (per tenant) is one notification however often it is sent,
   * e.g. `payment-failed:${payment.id}`.
   */
  idempotencyKey?: string;
  tenantId?: string;
  actor?: EventActor;
  traceparent?: string;
}

export interface SendResult {
  /** The request's eventId; notif.status events carry it as requestEventId. */
  eventId: string;
  notifications: { userId: string; notificationId: string }[];
}

export interface StatusSubscribeOptions extends Omit<SubscribeOptions, 'group'> {
  /** Your consumer group for notif.status, approved in the Queue Console, e.g. "orders-api-notif-status". */
  group: string;
}

const EVENT_RE = /^[a-z][a-z0-9_-]*(\.[a-z][a-z0-9_-]*)*$/;
const MAX_RECIPIENTS = 500;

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
  constructor(private readonly options: NotifierOptions) {}

  /** Writes the request to the outbox in your transaction. */
  async send(tx: SqlExecutor, input: SendInput): Promise<SendResult> {
    const { publish, result } = this.prepare(input);
    const envelope = await this.options.queue.outbox(tx).add(TOPICS.requested, publish);
    return result(envelope.eventId);
  }

  /** Publishes right away, without a transaction (jobs, scripts). Throws if Kafka does not acknowledge. */
  async sendNow(input: SendInput): Promise<SendResult> {
    const { publish, result } = this.prepare(input);
    const { eventId } = await this.options.queue.publish(TOPICS.requested, publish);
    return result(eventId);
  }

  /**
   * Handles delivery statuses (sent, delivered, failed, ...) of the notifications your service requested.
   * Call before queue.start(). Pass `all: true` to see every service's statuses.
   */
  onStatus(
    options: StatusSubscribeOptions & { all?: boolean },
    handler: (status: StatusEvent, ctx: EventContext, envelope: EventEnvelope<StatusEvent>) => Promise<void> | void,
  ): this {
    const { all, ...subscribe } = options;
    const service = this.options.queue.config.service;
    this.options.queue.subscribe<StatusEvent>(TOPICS.status, subscribe, async (envelope, ctx) => {
      if (!all && envelope.data.requestSource !== undefined && envelope.data.requestSource !== service) return;
      await handler(envelope.data, ctx, envelope);
    });
    return this;
  }

  private tenant(override?: string): string {
    return override ?? this.options.tenantId ?? this.options.queue.config.defaultTenantId;
  }

  private prepare(input: SendInput) {
    if (!input || typeof input !== 'object') throw new NotifyError('send() needs an input object');
    if (typeof input.event !== 'string' || !EVENT_RE.test(input.event) || input.event.length > 100) {
      throw new NotifyError(`event "${input.event}" must be lowercase dot-separated words, e.g. "order.shipped"`);
    }
    const recipients = (Array.isArray(input.to) ? input.to : [input.to]).map((r) => (typeof r === 'string' ? { userId: r } : r));
    if (recipients.length === 0) throw new NotifyError('to: at least one recipient is required');
    if (recipients.length > MAX_RECIPIENTS) throw new NotifyError(`to: at most ${MAX_RECIPIENTS} recipients per send`);
    for (const r of recipients) {
      if (!r || typeof r.userId !== 'string' || !r.userId || r.userId.length > 100) {
        throw new NotifyError('to: every recipient needs a userId (1–100 characters)');
      }
      if ((r.quietStart === undefined) !== (r.quietEnd === undefined)) {
        throw new NotifyError(`to: set quietStart and quietEnd together (userId ${r.userId})`);
      }
      for (const t of [r.quietStart, r.quietEnd]) {
        if (t !== undefined && !/^([01][0-9]|2[0-3]):[0-5][0-9]$/.test(t)) throw new NotifyError(`to: quiet hours must be "HH:MM", got "${t}"`);
      }
      if (r.pushTokens !== undefined) {
        if (!Array.isArray(r.pushTokens) || r.pushTokens.some((t) => typeof t !== 'string' || t.length < 10 || t.length > 4096)) {
          throw new NotifyError(`to: pushTokens must be FCM token strings (userId ${r.userId})`);
        }
        if (new Set(r.pushTokens).size > MAX_PUSH_TOKENS) {
          throw new NotifyError(`to: at most ${MAX_PUSH_TOKENS} pushTokens per recipient; pass the newest first (userId ${r.userId})`);
        }
      }
    }
    const userIds = recipients.map((r) => r.userId);
    if (new Set(userIds).size !== userIds.length) throw new NotifyError('to: the same userId appears twice');
    if (!input.entityId && recipients.length > 1) {
      throw new NotifyError('entityId is required when sending to more than one recipient');
    }
    if (input.channels) {
      if (input.channels.length === 0) throw new NotifyError('channels: leave it out rather than passing []');
      for (const c of input.channels) if (!CHANNELS.includes(c)) throw new NotifyError(`channels: unknown channel "${c}"`);
    }
    if (input.priority && !PRIORITIES.includes(input.priority)) throw new NotifyError(`priority must be "high" or "normal"`);
    let sendAt: string | undefined;
    if (input.sendAt !== undefined) {
      const d = input.sendAt instanceof Date ? input.sendAt : new Date(input.sendAt);
      if (Number.isNaN(d.getTime())) throw new NotifyError('sendAt is not a valid date');
      sendAt = d.toISOString();
    }

    const tenantId = this.tenant(input.tenantId);
    const data: NotificationRequested = {
      eventType: input.event,
      recipients: recipients.map((r) => compact({ ...r, pushTokens: r.pushTokens?.length ? [...new Set(r.pushTokens)] : undefined })),
      data: input.data ?? {},
      ...(input.channels ? { channels: [...new Set(input.channels)] } : {}),
      ...(input.priority ? { priority: input.priority } : {}),
      ...(sendAt ? { sendAt } : {}),
    };
    const publish: PublishInput<NotificationRequested> = {
      key: `${tenantId}:${input.entityId ?? userIds[0]}`,
      tenantId,
      data,
      ...(input.idempotencyKey ? { eventId: ids.eventIdFromKey(tenantId, input.idempotencyKey) } : {}),
      ...(input.actor ? { actor: input.actor } : {}),
      ...(input.traceparent ? { traceparent: input.traceparent } : {}),
    };
    const result = (eventId: string): SendResult => ({
      eventId,
      notifications: userIds.map((userId) => ({ userId, notificationId: ids.notificationId(eventId, userId) })),
    });
    return { publish, result };
  }
}

/** Drops undefined fields (the schemas are closed and do not allow them as values). */
function compact<T extends object>(o: T): T {
  return Object.fromEntries(Object.entries(o).filter(([, v]) => v !== undefined)) as T;
}

export function createNotifier(options: NotifierOptions): Notifier {
  if (!options?.queue) throw new NotifyError('createNotifier needs { queue } from @teamdurbin/queue');
  return new Notifier(options);
}
