# @teamdurbin/notify

Send notifications (push to the web and mobile apps, email, and SMS for OTPs) from any Durbin service with one call inside your own database transaction. It writes to the queue outbox you already run with [`@teamdurbin/queue`](https://github.com/TeamDurbin/queue-sdk), so a notification goes out only if your change commits, and is never lost if Kafka is down.

You don't render messages, pick providers or handle retries: the notification service does that from the templates in the Notification Console.

## Before you start

1. Your service already uses `@teamdurbin/queue` with its outbox relay running (`queue.startOutboxRelay(...)`).
2. In the **Queue Console**, ask to be approved as a writer on the shared topic `notif.requested`.
3. In the **Notification Console**, make sure templates exist for your event types (e.g. `order.shipped` for email and push).

## Install

```
npm install @teamdurbin/notify
```

Same `.npmrc` as `@teamdurbin/queue` (GitHub Packages, `@teamdurbin` scope). Node 22 or later.

## Set up once

```ts
import { createQueue } from "@teamdurbin/queue";
import { createNotifier } from "@teamdurbin/notify";

export const queue = createQueue({ service: "orders-api", obs });
export const notify = createNotifier({ queue });
```

## Send

```ts
await dataSource.transaction(async (tx) => {
  await tx.save(order);
  await notify.send(tx, {
    event: "order.shipped",
    to: { userId: user.publicId, email: user.email, phone: user.phone, locale: "en-IN", tz: "Asia/Kolkata" },
    entityId: order.publicId,                 // keeps notifications about one order in order
    data: { orderId: order.publicId, eta: "19 Dec" },
  });
});
```

`tx` is a TypeORM `EntityManager`, a `pg` client, or anything with `query(sql, params)`, the same as `queue.outbox(tx)`.

| Field | |
|---|---|
| `event` | Template key, lowercase dotted: `order.shipped`, `auth.otp` |
| `to` | `{ userId, email?, phone?, pushTokens?, locale?, tz?, quietStart?, quietEnd? }`, a bare userId, or a list of up to 500. Pass the details the channels need (see below). |
| `data` | Template variables. IDs and facts, no secrets. |
| `entityId` | Ordering key. Defaults to the userId for one recipient; required for several. |
| `channels` | Limit to these: `push`, `email`, `sms`. Default: every channel whose template is on by default. |
| `priority` | `"high"` for OTP and security: a separate fast lane, and it ignores quiet hours. |
| `sendAt` | `Date` or ISO string to send later. Cancel with `DELETE /v1/notifications/:id/schedule`. |
| `idempotencyKey` | The same key is one notification however often you send it, e.g. `payment-failed:${payment.id}`. |

It returns `{ eventId, notifications: [{ userId, notificationId }] }`. Store `notificationId` if you want to show its status later.

Without a database change (a cron job, a script), `await notify.sendNow({...})` publishes straight to Kafka.

Bad input throws `NotifyError` before anything is written; data that doesn't match the topic schema throws `SchemaError` from the queue SDK. Both should fail your transaction.

## Recipients

The notification service keeps no user profiles: your service owns its users, so pass what each channel needs with every send.

| Channel | Needs |
|---|---|
| `email` | `email` |
| `sms` | `phone` in E.164 (`+919876543210`). OTPs only: see below |
| `push` | `pushTokens`: the FCM tokens of the user's devices, newest first (see below) |

A channel whose detail is missing is skipped for that recipient (and reported as `suppressed`). `locale` picks the template language (`en-IN` → `en` → default); `tz` with `quietStart`/`quietEnd` ("22:00"/"07:00", local time) holds normal-priority sends until quiet hours end. `userId` is your own id for the person: keep it stable, because opt-outs are kept under it.

## Push to the user's devices

Your service keeps its users' devices, the same way it keeps their email and phone, and passes them with each send. One send reaches every device: the service pushes to the **first 3** tokens you pass (at most 10 are accepted), so pass the newest first.

**1. The app gives your backend its token.** After sign-in and on every app start (Android, iOS or web), the app gets its FCM token from Firebase and sends it to *your* API with the user's normal session. Also send it when Firebase reports a new token (`onNewToken` / `onTokenRefresh`). On sign-out, the app asks your API to delete it.

**2. Your backend keeps one row per token.** A token belongs to an app install, not to a person, so on a shared phone the token must move to whoever signed in last. Otherwise one user's pushes reach the next user.

```sql
CREATE TABLE push_devices (
  tenant_id    TEXT NOT NULL,
  token        TEXT NOT NULL,
  user_id      TEXT NOT NULL,
  platform     TEXT NOT NULL CHECK (platform IN ('android', 'ios', 'web')),
  last_seen_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (tenant_id, token)          -- one owner per device
);
CREATE INDEX push_devices_user ON push_devices (tenant_id, user_id, last_seen_at DESC);

-- register (sign-in, app start, new token): the last user to sign in owns it
INSERT INTO push_devices (tenant_id, token, user_id, platform) VALUES ($1, $2, $3, $4)
ON CONFLICT (tenant_id, token) DO UPDATE SET user_id = EXCLUDED.user_id, platform = EXCLUDED.platform, last_seen_at = now();

-- sign-out
DELETE FROM push_devices WHERE tenant_id = $1 AND token = $2;
```

**3. Pass the newest tokens with each send.** Use only tokens seen in the last 60 days, so old phones drop off by themselves:

```ts
const devices = await tx.query(
  `SELECT token FROM push_devices
    WHERE tenant_id = $1 AND user_id = $2 AND last_seen_at > now() - interval '60 days'
    ORDER BY last_seen_at DESC LIMIT 10`, [tenantId, user.publicId]);

await notify.send(tx, {
  event: "asset.assigned",
  to: { userId: user.publicId, email: user.email, pushTokens: devices.rows.map((d) => d.token) },
  data: { assetId: asset.publicId, assetName: asset.name },
});
```

**4. Delete tokens FCM rejects.** When an app is uninstalled, its token stops working. The push's final status (`sent`, `failed` or `dead_lettered`) then carries `invalidTokens`. Delete those rows, so that dead tokens don't take the 3 places:

```ts
notify.onStatus({ group: "assets-api-notif-status", idempotency: { db: dataSource } }, async (status, ctx, envelope) => {
  if (status.invalidTokens?.length) {
    await ctx.tx!.query("DELETE FROM push_devices WHERE tenant_id = $1 AND token = ANY($2)", [envelope.tenantId, status.invalidTokens]);
  }
});
```

Without a status subscription the 60-day rule still drops them, just later.

**The apps never call the notification service.** They talk only to your API, so they need no notification token. The Firebase web config, the `firebase-messaging-sw.js` service worker and the mobile Firebase files all come from the shared Firebase project.

## Notification history in your app

The notification service keeps no in-app inbox. If your app shows a notification list, keep it in your own database. Write the row in the same transaction as the send, with the text your app wants to show:

```ts
await dataSource.transaction(async (tx) => {
  const { notifications } = await notify.send(tx, { event: "asset.assigned", to: { userId, pushTokens }, data });
  await tx.insert(NotificationHistory, {
    userId, notificationId: notifications[0].notificationId,
    title: `${asset.name} assigned to you`, link: `/assets/${asset.publicId}`, readAt: null,
  });
});
```

Keep `notificationId` on the row if you want to show its delivery status later.

## SMS is for OTPs only

Indian SMS must use a template approved on the TRAI DLT portal, so the service sends SMS only when both hold:

- the request has `priority: "high"`, and
- the event's `sms` template is an OTP template that a Notification Console **admin** entered with its DLT template ID and approved text.

Otherwise the SMS channel is skipped for that request (`suppressed`, reason `sms_otp_only`); other channels still go out. Put the OTP itself in `data` (e.g. `{ otp: "482913" }`) and send it with `channels: ["sms"]`.

## Delivery status (optional)

```ts
notify.onStatus({ group: "orders-api-notif-status", idempotency: { db: dataSource } }, async (status, ctx) => {
  if (status.status === "failed" && status.channel === "email") { /* ... */ }
});
await queue.start();
```

You get `sent`, `delivered`, `opened`, `clicked`, `failed`, `bounced`, `cancelled`, `suppressed` and `dead_lettered` for the notifications your service requested (`all: true` for everyone's). Each status carries `deliveryId`, `notificationId`, `requestEventId` (the `eventId` that `send()` returned), `eventType`, `channel`, `priority` and, for failures, a short `reason`. Push statuses also carry `invalidTokens` when FCM rejected some of the devices (see above). The group must be approved in the Queue Console as a subscription to `notif.status`.

## Test environment

Nothing to change: with `QUEUE_ENV=test` the queue SDK writes to `test.notif.requested`, and the test notification service picks it up.

## License

MIT
