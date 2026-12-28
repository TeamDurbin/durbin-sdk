import {
  CHANNELS, MAX_PUSH_TOKENS, PRIORITIES,
  type Channel, type NotificationRequested, type Priority, type Recipient,
} from './contracts';
import { ids } from './ids';

/** Bad input (no `status` or `code`), or a request the notification service did not accept. */
export class NotifyError extends Error {
  override name = 'NotifyError';
  /** HTTP status of the service's answer. */
  readonly status: number | undefined;
  /** The service's error code, e.g. "idempotency_key_reused", or "unreachable" when it gave no answer. */
  readonly code: string | undefined;

  constructor(message: string, options: { status?: number; code?: string; cause?: unknown } = {}) {
    super(message, 'cause' in options ? { cause: options.cause } : undefined);
    this.status = options.status;
    this.code = options.code;
  }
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
   * e.g. `payment-failed:${payment.id}`. Over HTTP: 8–200 characters, and always with the same content.
   */
  idempotencyKey?: string;
  /** W3C traceparent of the caller, to join its trace. */
  traceparent?: string;
}

export interface SendResult {
  /** The request's eventId; notif.status events carry it as requestEventId. */
  eventId: string;
  notifications: { userId: string; notificationId: string }[];
}

const EVENT_RE = /^[a-z][a-z0-9_-]*(\.[a-z][a-z0-9_-]*)*$/;
const MAX_RECIPIENTS = 500;

/** Checks the input and builds the notif.requested payload, the same for HTTP and the outbox. */
export function toRequest(input: SendInput): NotificationRequested {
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

  return {
    eventType: input.event,
    recipients: recipients.map((r) => compact({ ...r, pushTokens: r.pushTokens?.length ? [...new Set(r.pushTokens)] : undefined })),
    data: input.data ?? {},
    ...(input.channels ? { channels: [...new Set(input.channels)] } : {}),
    ...(input.priority ? { priority: input.priority } : {}),
    ...(sendAt ? { sendAt } : {}),
  };
}

export function sendResult(eventId: string, request: NotificationRequested): SendResult {
  return {
    eventId,
    notifications: request.recipients.map(({ userId }) => ({ userId, notificationId: ids.notificationId(eventId, userId) })),
  };
}

/** Drops undefined fields (the schemas are closed and do not allow them as values). */
function compact<T extends object>(o: T): T {
  return Object.fromEntries(Object.entries(o).filter(([, v]) => v !== undefined)) as T;
}
