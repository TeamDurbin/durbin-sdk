import { randomUUID } from 'node:crypto';
import { setTimeout as sleep } from 'node:timers/promises';
import type { Channel, Priority, PublicStatus } from './contracts';
import { NotifyError, toRequest, type SendInput, type SendResult } from './request';

export interface NotifierOptions {
  /** Address of the notification service, e.g. https://notify.durbin.in */
  url: string;
  /** Your app's key from the Notification Console (App keys). It also sets the tenant and the app's name. */
  apiKey: string;
  /** Per attempt. Default 5000. */
  timeoutMs?: number;
  /** Extra attempts when the service is unreachable or busy. Default 3. */
  retries?: number;
}

export interface DeliveryInfo {
  id: string;
  channel: Channel;
  status: 'queued' | 'scheduled' | 'sending' | 'retrying' | PublicStatus;
  sendAt: string | null;
  attempt: number;
  provider: string | null;
  lastError: string | null;
  updatedAt: string;
  /** Push only: device tokens FCM rejected for good. Delete them on your side. */
  invalidTokens?: string[];
}

export interface NotificationInfo {
  id: string;
  eventId: string;
  userId: string;
  eventType: string;
  priority: Priority;
  status: 'dispatched' | 'scheduled' | 'suppressed' | 'cancelled';
  sendAt: string | null;
  cancelledAt: string | null;
  createdAt: string;
  /** One per channel. */
  deliveries: DeliveryInfo[];
}

/** The service's limits for the Idempotency-Key header; visible ASCII, because it travels as a header. */
const IDEMPOTENCY_KEY_RE = /^[\x21-\x7e]{8,200}$/;
const MAX_BACKOFF_MS = 5000;

/** Sends notifications through the notification service's HTTP API. */
export class Notifier {
  private readonly base: string;
  private readonly apiKey: string;
  private readonly timeoutMs: number;
  private readonly retries: number;

  constructor(options: NotifierOptions) {
    this.base = `${options.url.trim().replace(/\/+$/, '')}/v1/notifications`;
    this.apiKey = options.apiKey.trim();
    this.timeoutMs = options.timeoutMs ?? 5000;
    this.retries = options.retries ?? 3;
  }

  /**
   * Resolves once the service has stored the request; it then sends in the background. Call it after your own
   * change is committed. Attempts share one idempotency key, so a retry never sends twice.
   */
  async send(input: SendInput): Promise<SendResult> {
    const request = toRequest(input);
    for (const field of ['tenantId', 'actor']) { // plain JS callers used to the outbox mode
      if ((input as unknown as Record<string, unknown>)[field] !== undefined) throw new NotifyError(`${field} is set by the API key: leave it out`);
    }
    const key = input.idempotencyKey ?? randomUUID();
    if (!IDEMPOTENCY_KEY_RE.test(key)) {
      throw new NotifyError('idempotencyKey must be 8–200 characters: letters, digits and punctuation, no spaces');
    }
    const body = JSON.stringify({ ...request, ...(input.entityId ? { entityId: input.entityId } : {}) });
    return this.request<SendResult>('POST', this.base, body, {
      'idempotency-key': key,
      ...(input.traceparent ? { traceparent: input.traceparent } : {}),
    });
  }

  /**
   * How far a notification got, per channel. Undefined if the service has no such notification: not processed
   * yet (moments after send()), not sent by this app, or its event has no template.
   */
  async status(notificationId: string): Promise<NotificationInfo | undefined> {
    try {
      return await this.request<NotificationInfo>('GET', `${this.base}/${encodeURIComponent(notificationId)}`);
    } catch (err) {
      if (err instanceof NotifyError && err.status === 404 && err.code === 'not_found') return undefined;
      throw err;
    }
  }

  private async request<T>(method: string, url: string, body?: string, headers: Record<string, string> = {}): Promise<T> {
    for (let attempt = 0; ; attempt++) {
      let failure: NotifyError;
      try {
        const res = await fetch(url, {
          method,
          headers: { authorization: `Bearer ${this.apiKey}`, ...(body ? { 'content-type': 'application/json' } : {}), ...headers },
          ...(body ? { body } : {}),
          // Following a redirect would turn the POST into a GET.
          redirect: 'manual',
          signal: AbortSignal.timeout(this.timeoutMs),
        });
        const text = await res.text();
        const json = parseJson(text);
        if (res.ok && json) return json as T;
        failure = refused(res, json);
        if (res.status !== 408 && res.status !== 429 && res.status < 500) throw failure;
      } catch (err) {
        if (err instanceof NotifyError) throw err;
        const e = err as Error & { cause?: { code?: string; message?: string } };
        const why = e.name === 'TimeoutError' ? `no answer within ${this.timeoutMs} ms` : (e.cause?.code ?? e.cause?.message ?? e.message);
        failure = new NotifyError(`Cannot reach the notification service: ${why}`, { code: 'unreachable', cause: err });
      }
      if (attempt >= this.retries) throw failure;
      // 250 ms, 500 ms, 1 s, …, with jitter so that callers don't all come back at once.
      await sleep(Math.min(250 * 2 ** attempt, MAX_BACKOFF_MS) * (0.5 + Math.random() / 2));
    }
  }
}

function parseJson(text: string): Record<string, unknown> | undefined {
  try {
    const v: unknown = JSON.parse(text);
    return typeof v === 'object' && v !== null ? (v as Record<string, unknown>) : undefined;
  } catch {
    return undefined;
  }
}

function refused(res: Response, json: Record<string, unknown> | undefined): NotifyError {
  const code = typeof json?.error === 'string' ? json.error : undefined;
  const location = res.headers.get('location');
  const why = typeof json?.message === 'string' ? json.message
    : location ? `it redirects to ${location}; check url`
    : 'the answer is not from the notification service; check url';
  return new NotifyError(`Notification service answered ${res.status}: ${why}`, { status: res.status, ...(code ? { code } : {}) });
}

export function createNotifier(options: NotifierOptions): Notifier {
  if (options && ('queue' in options || 'service' in options)) {
    throw new NotifyError('createNotifier({ queue }) and createNotifier({ service, db }) are in "@teamdurbin/notify/outbox"');
  }
  if (typeof options?.url !== 'string' || !/^https?:\/\/\S+$/.test(options.url.trim())) {
    throw new NotifyError('createNotifier needs url, the address of the notification service, e.g. "https://notify.durbin.in"');
  }
  if (typeof options.apiKey !== 'string' || !options.apiKey.trim()) {
    throw new NotifyError('createNotifier needs apiKey: create one in the Notification Console, under App keys');
  }
  return new Notifier(options);
}
