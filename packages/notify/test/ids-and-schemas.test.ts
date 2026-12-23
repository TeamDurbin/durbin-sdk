import { readFileSync } from "node:fs";
import { join } from "node:path";
import { Ajv } from 'ajv';
import addFormats from 'ajv-formats';
import { v5 } from 'uuid';
import { describe, expect, it } from 'vitest';
import {
  CHANNELS, ID_NAMESPACE, PRIORITIES, PUBLIC_STATUSES, TOPICS, deterministicUlid, ids, parseDeliveryId, uuidv5,
  type NotificationRequested, type StatusEvent,
} from '../src/index';

const ULID_RE = /^[0-9A-HJKMNP-TV-Z]{26}$/; // the queue SDK's check
const schema = (t: string) => JSON.parse(readFileSync(join(__dirname, `../../../schemas/${t}.schema.json`), "utf8"));
const ajv = new Ajv({ allErrors: true });
(addFormats as unknown as (a: Ajv) => void)(ajv);

describe('ids', () => {
  it('uuidv5 matches the uuid package (ids already stored stay valid)', () => {
    for (const name of ['notif:01JF7Z5V8Q4ZK3M9X2N6P0R1ST:u1', 'x', 'ünïcode']) expect(uuidv5(name)).toBe(v5(name, ID_NAMESPACE));
  });
  it('derives valid, stable ULIDs', () => {
    for (let i = 0; i < 500; i++) expect(deterministicUlid(`k${i}`)).toMatch(ULID_RE);
    expect(ids.eventIdFromKey('t', 'k')).toBe(ids.eventIdFromKey('t', 'k'));
    expect(parseDeliveryId(ids.deliveryId('n-1', 'sms'))).toEqual({ notificationId: 'n-1', channel: 'sms' });
  });
});

describe('schemas/ match the types', () => {
  it('every topic has a schema titled with its name', () => {
    for (const t of Object.values(TOPICS)) expect(schema(t).title).toBe(t);
  });
  it('notif.requested', () => {
    const v = ajv.compile(schema(TOPICS.requested));
    const ok: NotificationRequested = {
      eventType: 'order.shipped', data: {}, channels: ['email'], priority: 'normal',
      recipients: [{ userId: 'u1', email: 'a@b.in', phone: '+919876543210', locale: 'en-IN', tz: 'Asia/Kolkata', quietStart: '22:00', quietEnd: '07:00' }],
    };
    expect(v(ok)).toBe(true);
    expect(v({ ...ok, recipients: [{ userId: 'u1', pushTokens: ['fcm-token-0001', 'fcm-token-0002'] }] })).toBe(true);
    expect(v({ ...ok, recipients: [{ userId: 'u1', pushTokens: Array.from({ length: 11 }, (_, i) => `fcm-token-${1000 + i}`) }] })).toBe(false);
    expect(v({ ...ok, recipients: [{ userId: 'u1', phone: '98765' }] })).toBe(false);
    expect(v({ ...ok, recipients: [{ userId: 'u1', quietStart: '24:00', quietEnd: '07:00' }] })).toBe(false);
    expect(schema(TOPICS.requested).properties.channels.items.enum).toEqual([...CHANNELS]);
    expect(schema(TOPICS.requested).properties.priority.enum).toEqual([...PRIORITIES]);
  });
  it('notif.status', () => {
    const v = ajv.compile(schema(TOPICS.status));
    const ok: StatusEvent = {
      deliveryId: 'n:email', notificationId: '3f1c2a4e-9b1d-4c6e-8f2a-1b2c3d4e5f60', requestEventId: '01JF7Z5V8Q4ZK3M9X2N6P0R1ST',
      eventType: 'order.shipped', requestSource: 'orders-api', userId: 'u1', channel: 'email', priority: 'high', status: 'delivered', at: '2026-12-17T10:00:00Z',
    };
    expect(v(ok)).toBe(true);
    expect(schema(TOPICS.status).properties.status.enum).toEqual([...PUBLIC_STATUSES]);
    expect(schema(TOPICS.status).properties.priority.enum).toEqual([...PRIORITIES]);
    expect(v({ ...ok, priority: 'urgent' })).toBe(false);
    expect(v({ ...ok, channel: 'push', status: 'sent', invalidTokens: ['fcm-token-dead'] })).toBe(true);
    expect(v({ ...ok, channel: 'inbox' })).toBe(false);
  });
});
