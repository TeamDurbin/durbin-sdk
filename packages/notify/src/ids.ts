import { createHash } from 'node:crypto';
import type { Channel } from './contracts';

/** Fixed namespace for every deterministic id in the notification platform. Never change it. */
export const ID_NAMESPACE = '6f2b6c1e-3d4a-5b8c-9e0f-1a2b3c4d5e6f';
const CROCKFORD = '0123456789ABCDEFGHJKMNPQRSTVWXYZ';

/**
 * A ULID-shaped id (the queue SDK requires eventId to be a ULID) derived from `input`: the same input always
 * gives the same id. Its time part is not a real timestamp; nothing relies on that.
 */
export function deterministicUlid(input: string): string {
  const bytes = createHash('sha256').update(input).digest().subarray(0, 16); // 128 bits
  let n = 0n;
  for (const b of bytes) n = (n << 8n) | BigInt(b);
  let out = '';
  for (let i = 0; i < 26; i++) {
    out = CROCKFORD[Number(n & 31n)] + out;
    n >>= 5n;
  }
  return out; // 130 bits with the top 2 always 0, so the first char is 0–7 as ULID requires
}

/** RFC 4122 version 5 (SHA-1, name-based) UUID. */
export function uuidv5(name: string, namespace = ID_NAMESPACE): string {
  const ns = Buffer.from(namespace.replace(/-/g, ''), 'hex');
  const hash = createHash('sha1').update(ns).update(name, 'utf8').digest();
  hash[6] = (hash[6]! & 0x0f) | 0x50;
  hash[8] = (hash[8]! & 0x3f) | 0x80;
  const h = hash.subarray(0, 16).toString('hex');
  return `${h.slice(0, 8)}-${h.slice(8, 12)}-${h.slice(12, 16)}-${h.slice(16, 20)}-${h.slice(20)}`;
}

export const ids = {
  /** An idempotency key → stable request eventId, scoped per tenant (same for the SDK and the HTTP API). */
  eventIdFromKey: (tenantId: string, key: string) => deterministicUlid(`idem:${tenantId}:${key}`),
  /** One notification per (request event, recipient). */
  notificationId: (eventId: string, userId: string) => uuidv5(`notif:${eventId}:${userId}`),
  deliveryId: (notificationId: string, channel: Channel) => `${notificationId}:${channel}`,
};

export function parseDeliveryId(deliveryId: string): { notificationId: string; channel: Channel } {
  const i = deliveryId.lastIndexOf(':');
  if (i <= 0) throw new Error(`Invalid deliveryId "${deliveryId}"`);
  return { notificationId: deliveryId.slice(0, i), channel: deliveryId.slice(i + 1) as Channel };
}
