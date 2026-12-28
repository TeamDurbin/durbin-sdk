import { createServer, type IncomingMessage, type Server } from 'node:http';
import type { AddressInfo } from 'node:net';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { createNotifier, NotifyError } from '../src/index';

// An app that sends over HTTP does not have the queue SDK installed: loading it must not be needed.
vi.mock('@teamdurbin/queue', () => {
  throw new Error('@teamdurbin/queue was loaded by the main entry');
});

interface Seen { method: string; url: string; headers: IncomingMessage['headers']; body: any }
type Answer = { status: number; body?: unknown; headers?: Record<string, string> } | 'hang' | 'drop';

const ACCEPTED = { eventId: '01JF7Z5V8Q4ZK3M9X2N6P0R1ST', notifications: [{ userId: 'u1', notificationId: 'n-1' }] };

let server: Server;
let url: string;
let seen: Seen[];
/** Answers in order; the last one repeats. */
let answers: Answer[];

beforeEach(async () => {
  seen = [];
  answers = [{ status: 202, body: ACCEPTED }];
  server = createServer(async (req, res) => {
    let text = '';
    for await (const chunk of req) text += chunk;
    seen.push({ method: req.method!, url: req.url!, headers: req.headers, body: text ? JSON.parse(text) : undefined });
    const a = answers.length > 1 ? answers.shift()! : answers[0]!;
    if (a === 'hang') return;
    if (a === 'drop') return void req.socket.destroy();
    res.writeHead(a.status, a.headers).end(typeof a.body === 'string' ? a.body : JSON.stringify(a.body ?? {}));
  });
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  url = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
});
afterEach(async () => {
  server.closeAllConnections();
  await new Promise((resolve) => server.close(resolve));
});

const notifier = (over = {}) => createNotifier({ url, apiKey: 'ntf_test', ...over });
const failure = (p: Promise<unknown>) => p.then(() => { throw new Error('should have failed'); }, (e) => e as NotifyError);

describe('send over HTTP', () => {
  it('posts the request with the API key and an idempotency key', async () => {
    const result = await notifier({ url: `${url}/`, apiKey: 'ntf_test\n' }).send({
      event: 'order.shipped', to: { userId: 'u1', email: 'u1@example.com', phone: undefined, pushTokens: ['fcm-token-1', 'fcm-token-1'] },
      entityId: 'order-9', data: { orderId: 'order-9' }, channels: ['email', 'push'], sendAt: new Date('2026-12-18T03:30:00Z'),
    });
    expect(result).toEqual(ACCEPTED);
    expect(seen[0]).toMatchObject({ method: 'POST', url: '/v1/notifications', headers: { authorization: 'Bearer ntf_test' } });
    expect(seen[0]!.headers['idempotency-key']).toMatch(/^[0-9a-f-]{36}$/);
    expect(seen[0]!.body).toEqual({
      eventType: 'order.shipped', entityId: 'order-9', recipients: [{ userId: 'u1', email: 'u1@example.com', pushTokens: ['fcm-token-1'] }],
      data: { orderId: 'order-9' }, channels: ['email', 'push'], sendAt: '2026-12-18T03:30:00.000Z',
    });
  });

  it('retries when the service is busy or drops the connection, with the same key and body', async () => {
    answers = [{ status: 503 }, 'drop', { status: 202, body: ACCEPTED }];
    expect(await notifier().send({ event: 'x', to: 'u1' })).toEqual(ACCEPTED);
    expect(seen).toHaveLength(3);
    expect(new Set(seen.map((s) => s.headers['idempotency-key'])).size).toBe(1);
    expect(seen[2]!.body).toEqual(seen[0]!.body);
  });

  it('uses the caller’s idempotency key, and a new one for each send without it', async () => {
    const notify = notifier();
    await notify.send({ event: 'x', to: 'u1', idempotencyKey: 'payment:1234' });
    await notify.send({ event: 'x', to: 'u1' });
    await notify.send({ event: 'x', to: 'u1' });
    const keys = seen.map((s) => s.headers['idempotency-key']);
    expect(keys[0]).toBe('payment:1234');
    expect(new Set(keys).size).toBe(3);
  });

  it('gives up after the timeout and retries', async () => {
    answers = ['hang'];
    const err = await failure(notifier({ timeoutMs: 50, retries: 1 }).send({ event: 'x', to: 'u1' }));
    expect(err).toBeInstanceOf(NotifyError);
    expect(err).toMatchObject({ code: 'unreachable', status: undefined });
    expect(err.message).toContain('no answer within 50 ms');
    expect(seen).toHaveLength(2);
  });

  it('reports a refusal at once, with the service’s reason', async () => {
    answers = [{ status: 401, body: { error: 'unauthorized', message: 'unknown or revoked API key' } }];
    const err = await failure(notifier().send({ event: 'x', to: 'u1' }));
    expect(err).toMatchObject({ name: 'NotifyError', status: 401, code: 'unauthorized' });
    expect(err.message).toContain('unknown or revoked API key');
    expect(seen).toHaveLength(1);
  });

  it('explains a wrong url: a redirect, or something else answering', async () => {
    answers = [{ status: 301, headers: { location: 'https://notify.example.com/' } }, { status: 200, body: '<html></html>' }];
    expect((await failure(notifier().send({ event: 'x', to: 'u1' }))).message).toContain('redirects to https://notify.example.com/');
    expect((await failure(notifier().send({ event: 'x', to: 'u1' }))).message).toContain('check url');
    expect(seen).toHaveLength(2);
  });

  it('rejects bad input without calling the service', async () => {
    const bad = [
      { event: 'Order Shipped', to: 'u1' },
      { event: 'x', to: [] },
      { event: 'x', to: ['a', 'b'] },
      { event: 'x', to: 'a', idempotencyKey: 'short' },
      { event: 'x', to: 'a', idempotencyKey: 'नमस्ते-1234' },
      { event: 'x', to: 'a', tenantId: 'other' },
    ];
    for (const input of bad) {
      const err = await failure(notifier().send(input as never));
      expect(err, JSON.stringify(input)).toBeInstanceOf(NotifyError);
      expect(err).toMatchObject({ status: undefined, code: undefined });
    }
    expect(seen).toHaveLength(0);
  });
});

describe('status', () => {
  it('returns the notification, or undefined when the service has none', async () => {
    const info = { id: 'n-1', status: 'dispatched', deliveries: [{ channel: 'push', status: 'sent', invalidTokens: ['fcm-token-1'] }] };
    answers = [{ status: 200, body: info }, { status: 404, body: { error: 'not_found', message: 'not found' } }, { status: 404, body: 'no route' }];
    expect(await notifier().status('n-1')).toEqual(info);
    expect(seen[0]).toMatchObject({ method: 'GET', url: '/v1/notifications/n-1', headers: { authorization: 'Bearer ntf_test' } });
    expect(await notifier().status('n-2')).toBeUndefined();
    expect(await failure(notifier().status('n-3'))).toMatchObject({ status: 404 }); // wrong url, not a missing notification
  });
});

describe('createNotifier', () => {
  it('checks its settings and points the outbox modes to their entry', () => {
    expect(() => createNotifier({} as never)).toThrow(/url/);
    expect(() => createNotifier({ url: 'notify.durbin.in', apiKey: 'k' })).toThrow(/url/);
    expect(() => createNotifier({ url, apiKey: ' ' })).toThrow(/apiKey/);
    expect(() => createNotifier({ queue: {} } as never)).toThrow('@teamdurbin/notify/outbox');
    expect(() => createNotifier({ service: 'orders-api' } as never)).toThrow('@teamdurbin/notify/outbox');
  });
});
