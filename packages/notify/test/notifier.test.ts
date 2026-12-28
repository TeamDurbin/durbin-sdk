import { createQueue, type Queue } from '@teamdurbin/queue';
import { describe, expect, it, vi } from 'vitest';
import { ids, NotifyError, TOPICS } from '../src/index';
import { createNotifier } from '../src/outbox';

/** A queue that never connects (no Kafka): outbox() only writes SQL through the executor we pass. */
function offlineQueue(service = 'orders-api'): Queue {
  return createQueue({
    service,
    logger: { debug() {}, info() {}, warn() {}, error() {} },
    env: { QUEUE_ENV: 'test', QUEUE_BROKERS: 'localhost:1', QUEUE_DEFAULT_TENANT: 'durbin' },
  });
}

/** Captures what the outbox writer inserts. */
function recorder() {
  const rows: { topic: string; key: string | null; envelope: any }[] = [];
  return {
    rows,
    tx: {
      async query(_sql: string, params?: unknown[]) {
        const payload = JSON.parse(String(params![1]));
        rows.push({ topic: payload.topic, key: payload.key, envelope: payload.envelope });
        return { rows: [], rowCount: 1 };
      },
    },
  };
}

describe('notify.send', () => {
  it('writes notif.requested to the outbox, keyed by tenant and entity', async () => {
    const notify = createNotifier({ queue: offlineQueue() });
    const { rows, tx } = recorder();
    const res = await notify.send(tx, {
      event: 'order.shipped',
      to: 'user-1',
      entityId: 'order-9',
      data: { orderId: 'order-9' },
      sendAt: new Date('2026-12-18T03:30:00Z'),
    });
    expect(rows).toHaveLength(1);
    expect(rows[0]!.topic).toBe(TOPICS.requested);
    expect(rows[0]!.key).toBe('durbin:order-9');
    expect(rows[0]!.envelope).toMatchObject({
      eventId: res.eventId,
      type: 'notif.requested',
      source: 'orders-api',
      tenantId: 'durbin',
      data: { eventType: 'order.shipped', recipients: [{ userId: 'user-1' }], data: { orderId: 'order-9' }, sendAt: '2026-12-18T03:30:00.000Z' },
    });
    expect(res.notifications).toEqual([{ userId: 'user-1', notificationId: ids.notificationId(res.eventId, 'user-1') }]);
  });

  it('keeps inline contact details and drops undefined fields', async () => {
    const notify = createNotifier({ queue: offlineQueue(), tenantId: 'acme' });
    const { rows, tx } = recorder();
    await notify.send(tx, { event: 'auth.otp', to: { userId: 'u1', phone: '+919876543210', email: undefined }, priority: 'high', data: { code: '123456' } });
    expect(rows[0]!.key).toBe('acme:u1');
    expect(rows[0]!.envelope.data.recipients).toEqual([{ userId: 'u1', phone: '+919876543210' }]);
    expect(rows[0]!.envelope.data.priority).toBe('high');
  });

  it('passes quiet hours inline and checks them', async () => {
    const notify = createNotifier({ queue: offlineQueue() });
    const { rows, tx } = recorder();
    await notify.send(tx, { event: 'digest.daily', to: { userId: 'u1', tz: 'Asia/Kolkata', quietStart: '22:00', quietEnd: '07:00' } });
    expect(rows[0]!.envelope.data.recipients[0]).toEqual({ userId: 'u1', tz: 'Asia/Kolkata', quietStart: '22:00', quietEnd: '07:00' });
    await expect(notify.send(tx, { event: 'x', to: { userId: 'u1', quietStart: '22:00' } })).rejects.toBeInstanceOf(NotifyError);
    await expect(notify.send(tx, { event: 'x', to: { userId: 'u1', quietStart: '22:00', quietEnd: '7am' } })).rejects.toBeInstanceOf(NotifyError);
    expect(rows).toHaveLength(1);
  });

  it('passes push tokens inline, without duplicates, and checks them', async () => {
    const notify = createNotifier({ queue: offlineQueue() });
    const { rows, tx } = recorder();
    await notify.send(tx, { event: 'asset.assigned', to: { userId: 'u1', pushTokens: ['fcm-token-new', 'fcm-token-old', 'fcm-token-new'] } });
    expect(rows[0]!.envelope.data.recipients[0]).toEqual({ userId: 'u1', pushTokens: ['fcm-token-new', 'fcm-token-old'] });
    await notify.send(tx, { event: 'asset.assigned', to: { userId: 'u1', pushTokens: [] } });
    expect(rows[1]!.envelope.data.recipients[0]).toEqual({ userId: 'u1' });
    const many = Array.from({ length: 11 }, (_, i) => `fcm-token-${1000 + i}`);
    await expect(notify.send(tx, { event: 'x', to: { userId: 'u1', pushTokens: many } })).rejects.toThrow(/at most 10 pushTokens/);
    await expect(notify.send(tx, { event: 'x', to: { userId: 'u1', pushTokens: ['short'] } })).rejects.toBeInstanceOf(NotifyError);
    expect(rows).toHaveLength(2);
  });

  it('gives the same eventId for the same idempotency key, per tenant', async () => {
    const notify = createNotifier({ queue: offlineQueue() });
    const { tx } = recorder();
    const a = await notify.send(tx, { event: 'payment.failed', to: 'u1', idempotencyKey: 'pay-1' });
    const b = await notify.send(tx, { event: 'payment.failed', to: 'u1', idempotencyKey: 'pay-1' });
    const c = await notify.send(tx, { event: 'payment.failed', to: 'u1', idempotencyKey: 'pay-1', tenantId: 'other' });
    expect(a.eventId).toBe(b.eventId);
    expect(a.eventId).toBe(ids.eventIdFromKey('durbin', 'pay-1'));
    expect(c.eventId).not.toBe(a.eventId);
  });

  it('rejects bad input before touching the database', async () => {
    const notify = createNotifier({ queue: offlineQueue() });
    const { rows, tx } = recorder();
    const bad = [
      { event: 'Order Shipped', to: 'u1' },
      { event: 'x', to: [] },
      { event: 'x', to: ['a', 'b'] },
      { event: 'x', to: ['a', 'a'], entityId: 'e' },
      { event: 'x', to: 'a', channels: ['fax'] },
      { event: 'x', to: 'a', channels: [] },
      { event: 'x', to: 'a', sendAt: 'tomorrow' },
      { event: 'x', to: { userId: '' } },
    ];
    for (const input of bad) await expect(notify.send(tx, input as never), JSON.stringify(input)).rejects.toBeInstanceOf(NotifyError);
    expect(rows).toHaveLength(0);
  });

  it('sendNow publishes directly', async () => {
    const queue = offlineQueue();
    const publish = vi.spyOn(queue, 'publish').mockResolvedValue({ eventId: '01JF7Z5V8Q4ZK3M9X2N6P0R1ST', topic: 'notif.requested', partition: 0 });
    const res = await createNotifier({ queue }).sendNow({ event: 'report.ready', to: 'u1' });
    expect(publish).toHaveBeenCalledWith('notif.requested', expect.objectContaining({ key: 'durbin:u1' }));
    expect(res.eventId).toBe('01JF7Z5V8Q4ZK3M9X2N6P0R1ST');
  });
});

describe('a notifier that creates its own queue', () => {
  const base = {
    service: 'orders-api',
    logger: { debug() {}, info() {}, warn() {}, error() {} },
    env: { QUEUE_ENV: 'test', QUEUE_BROKERS: 'localhost:1', QUEUE_DEFAULT_TENANT: 'durbin' },
  };
  const db = { transaction: async <T>(work: (tx: any) => Promise<T>) => work({ query: async () => [] }) };

  it('sends without a queue being passed in', async () => {
    const { rows, tx } = recorder();
    await createNotifier({ ...base, db }).send(tx, { event: 'order.shipped', to: 'u1' });
    await createNotifier({ ...base, db, tenantId: 'acme' }).send(tx, { event: 'order.shipped', to: 'u1' });
    expect(rows[0]!.envelope).toMatchObject({ source: 'orders-api', tenantId: 'durbin' });
    expect(rows.map((r) => r.key)).toEqual(['durbin:u1', 'acme:u1']);
  });

  it('start() runs the relay on db and starts the queue; stop() stops it', async () => {
    const notify = createNotifier({ ...base, db });
    const relay = vi.spyOn(notify.queue, 'startOutboxRelay').mockReturnValue({} as never);
    const start = vi.spyOn(notify.queue, 'start').mockResolvedValue();
    const stop = vi.spyOn(notify.queue, 'stop').mockResolvedValue();
    await notify.start();
    expect(relay).toHaveBeenCalledExactlyOnceWith({ db });
    expect(start).toHaveBeenCalledOnce();
    await notify.stop();
    expect(stop).toHaveBeenCalledOnce();
  });

  it('send() works without db, and warns once that another relay must publish the rows', async () => {
    const { rows, tx } = recorder();
    const notify = createNotifier({ ...base, logger: { ...base.logger, warn() {} } });
    const warn = vi.spyOn(notify.queue.logger, 'warn');
    await notify.send(tx, { event: 'x', to: 'u1' });
    await notify.send(tx, { event: 'x', to: 'u2' });
    expect(rows.map((r) => r.key)).toEqual(['durbin:u1', 'durbin:u2']);
    expect(warn).toHaveBeenCalledExactlyOnceWith({}, expect.stringContaining('another relay'));
  });

  it('start() without db starts the queue but no relay', async () => {
    const notify = createNotifier(base);
    const relay = vi.spyOn(notify.queue, 'startOutboxRelay');
    const start = vi.spyOn(notify.queue, 'start').mockResolvedValue();
    await notify.start();
    expect(relay).not.toHaveBeenCalled();
    expect(start).toHaveBeenCalledOnce();
  });

  it('leaves a shared queue for the service to start and stop', async () => {
    const queue = offlineQueue();
    const start = vi.spyOn(queue, 'start');
    const notify = createNotifier({ queue });
    expect(notify.queue).toBe(queue);
    await expect(notify.start()).rejects.toThrow(/queue\.start\(\)/);
    await expect(notify.stop()).rejects.toThrow(/queue\.stop\(\)/);
    expect(start).not.toHaveBeenCalled();
  });

  it('needs a service or a queue', () => {
    expect(() => createNotifier({} as never)).toThrow(NotifyError);
  });
});

describe('notify.onStatus', () => {
  it('subscribes to notif.status and passes only this service’s statuses by default', async () => {
    const queue = offlineQueue('orders-api');
    let registered: ((e: any, ctx: any) => Promise<void>) | undefined;
    const subscribe = vi.spyOn(queue, 'subscribe').mockImplementation(((topic: string, opts: { group: string }, h: never) => {
      expect(topic).toBe('notif.status');
      expect(opts.group).toBe('orders-api-notif-status');
      registered = h;
      return queue;
    }) as never);
    const seen: string[] = [];
    createNotifier({ queue }).onStatus({ group: 'orders-api-notif-status' }, (s) => void seen.push(s.deliveryId));
    expect(subscribe).toHaveBeenCalledOnce();
    await registered!({ data: { deliveryId: 'mine', requestSource: 'orders-api' } }, {});
    await registered!({ data: { deliveryId: 'theirs', requestSource: 'billing-api' } }, {});
    await registered!({ data: { deliveryId: 'unknown' } }, {});
    expect(seen).toEqual(['mine', 'unknown']);
  });
});
