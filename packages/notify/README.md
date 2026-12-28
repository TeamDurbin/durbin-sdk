# @teamdurbin/notify

Send notifications (push to the web and mobile apps, email, and SMS for OTPs) from any Durbin app with one call:

```ts
import { createNotifier } from "@teamdurbin/notify";

const notify = createNotifier({ url: process.env.NOTIFY_URL, apiKey: process.env.NOTIFY_API_KEY });

await notify.send({ event: "order.shipped", to: { userId, email, pushTokens }, data: { orderId } });
```

You don't render messages, pick providers or handle delivery retries: the notification service does that from the templates in the Notification Console.

There are two ways to send. Start with HTTP. For a complete app to copy, see the [full example](#full-example).

| | HTTP: `@teamdurbin/notify` | Outbox: `@teamdurbin/notify/outbox` |
|---|---|---|
| Your app needs | A URL and an API key | Kafka access, an outbox table and `@teamdurbin/queue` |
| When you send | After your change is committed | Inside your database transaction |
| Can a notification get lost? | Yes, if your app crashes between the commit and the send, or the service stays down longer than the retries | No: it goes out if, and only if, your change commits |
| Delivery status | Ask with `notify.status(id)` | Subscribe with `notify.onStatus()` |

Use the outbox for messages that must never be lost, such as payments.

## Before you start

1. Ask a **Notification Console** admin for an API key (App keys → Create a key). Keep it on your server: anyone with it can send as your app.
2. There too, make sure templates exist for your event types (e.g. `order.shipped` for email and push).

## Install

```
npm install @teamdurbin/notify
```

Same `.npmrc` as `@teamdurbin/queue` (GitHub Packages, `@teamdurbin` scope). Node 22 or later.

## Send

```ts
await dataSource.transaction((tx) => tx.save(order));

await notify.send({
  event: "order.shipped",
  to: { userId: user.publicId, email: user.email, phone: user.phone, locale: "en-IN", tz: "Asia/Kolkata" },
  entityId: order.publicId,                 // keeps notifications about one order in order
  data: { orderId: order.publicId, eta: "19 Dec" },
  idempotencyKey: `order-shipped:${order.publicId}`,
});
```

Send after the commit, not inside the transaction: a rollback cannot take back an HTTP call.

| Field | |
|---|---|
| `event` | Template key, lowercase dotted: `order.shipped`, `auth.otp` |
| `to` | `{ userId, email?, phone?, pushTokens?, locale?, tz?, quietStart?, quietEnd? }`, a bare userId, or a list of up to 500. Pass the details the channels need (see below). |
| `data` | Template variables. IDs and facts, no secrets. |
| `entityId` | Ordering key. Defaults to the userId for one recipient; required for several. |
| `channels` | Limit to these: `push`, `email`, `sms`. Default: every channel whose template is on by default. |
| `priority` | `"high"` for OTP and security: a separate fast lane, and it ignores quiet hours. |
| `sendAt` | `Date` or ISO string to send later. Cancel with `DELETE /v1/notifications/:id/schedule`. |
| `idempotencyKey` | The same key is one notification however often you send it, e.g. `payment-failed:${payment.id}`. 8–200 characters, no spaces. Keys are shared by all apps of a tenant. |

It returns `{ eventId, notifications: [{ userId, notificationId }] }` once the service has stored the request. Keep `notificationId` if you want to show its status later.

### When a send fails

`send()` tries up to 4 times, 5 seconds each, when the service is unreachable or busy (`retries` and `timeoutMs` in `createNotifier` change that). The attempts share one idempotency key, so a retry never sends twice. After that, or when the service refuses the request, it throws `NotifyError`:

| `status` | `code` | Meaning |
|---|---|---|
| – | – | Bad input; nothing was sent |
| – | `unreachable` | No answer. Send again later |
| 401 | `unauthorized` | The API key is wrong or revoked |
| 422 | `idempotency_key_reused` | This `idempotencyKey` was used before with different content |
| other | from the service | See the message |

If the send happens in a user's request, decide whether that request should fail with it; often it is better to log the error. To send again safely from your own job, pass the same `idempotencyKey` and the same content. One request may be at most 256 KB.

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
const devices = await db.query(
  `SELECT token FROM push_devices
    WHERE tenant_id = $1 AND user_id = $2 AND last_seen_at > now() - interval '60 days'
    ORDER BY last_seen_at DESC LIMIT 10`, [tenantId, user.publicId]);

await notify.send({
  event: "asset.assigned",
  to: { userId: user.publicId, email: user.email, pushTokens: devices.rows.map((d) => d.token) },
  data: { assetId: asset.publicId, assetName: asset.name },
});
```

**4. Delete tokens FCM rejects.** When an app is uninstalled, its token stops working. The push delivery then lists it in `invalidTokens`, in `notify.status()` and in `onStatus()`. Delete those rows, so that dead tokens don't take the 3 places:

```ts
const info = await notify.status(notificationId);
const dead = info?.deliveries.flatMap((d) => d.invalidTokens ?? []) ?? [];
if (dead.length) await db.query("DELETE FROM push_devices WHERE tenant_id = $1 AND token = ANY($2)", [tenantId, dead]);
```

If you skip this, the 60-day rule still drops them, just later.

**The apps never call the notification service.** They talk only to your API, so they need no notification token. The Firebase web config, the `firebase-messaging-sw.js` service worker and the mobile Firebase files all come from the shared Firebase project.

## Notification history in your app

The notification service keeps no in-app inbox. If your app shows a notification list, keep it in your own database, with the text your app wants to show: `send()` does not return the text made from the template.

**1. Create a table:**

```sql
CREATE TABLE app_notifications (
  id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  tenant_id       TEXT NOT NULL,
  user_id         TEXT NOT NULL,
  title           TEXT NOT NULL,
  body            TEXT,
  data            JSONB NOT NULL DEFAULT '{}',   -- e.g. orderId, to open the right screen
  notification_id TEXT,                          -- from send(), to look up the delivery status
  read_at         TIMESTAMPTZ,
  created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX app_notifications_user ON app_notifications (tenant_id, user_id, created_at DESC);
```

**2. Save the row with your change, then send.** The user then sees it in the app even if the push or email fails:

```ts
const id = await dataSource.transaction(async (tx) => {
  await tx.save(order);
  const [row] = await tx.query(
    `INSERT INTO app_notifications (tenant_id, user_id, title, body, data)
     VALUES ($1, $2, $3, $4, $5) RETURNING id`,
    [tenantId, userId, "Order shipped", `Order ${orderId} is on its way`, JSON.stringify({ orderId })]);
  return row.id;
});

try {
  const { notifications } = await notify.send({
    event: "order.shipped",
    to: { userId, email, pushTokens },
    data: { orderId },
    idempotencyKey: `app-notification:${id}`,
  });
  await dataSource.query("UPDATE app_notifications SET notification_id = $1 WHERE id = $2", [notifications[0].notificationId, id]);
} catch (err) {
  console.error("Notification not sent", err); // the row is still in the user's list
}
```

With the outbox, send and save in one transaction instead: see [below](#send-inside-your-transaction-outbox).

**3. Show the list from your own API.** Take the tenant and user from the session, never from the request:

```sql
-- newest first
SELECT id, title, body, data, read_at, created_at FROM app_notifications
 WHERE tenant_id = $1 AND user_id = $2 ORDER BY created_at DESC LIMIT 50;

-- unread badge
SELECT count(*)::int AS unread FROM app_notifications
 WHERE tenant_id = $1 AND user_id = $2 AND read_at IS NULL;

-- mark one as read
UPDATE app_notifications SET read_at = now()
 WHERE tenant_id = $1 AND user_id = $2 AND id = $3 AND read_at IS NULL;
```

**4. Keep it up to date.** Load the list when the app opens, and again when a push arrives while it is open (`onMessage`). Don't build the list from pushes alone: users can turn them off or miss them.

## SMS is for OTPs only

Indian SMS must use a template approved on the TRAI DLT portal, so the service sends SMS only when both hold:

- the request has `priority: "high"`, and
- the event's `sms` template is an OTP template that a Notification Console **admin** entered with its DLT template ID and approved text.

Otherwise the SMS channel is skipped for that request (`suppressed`, reason `sms_otp_only`); other channels still go out. Put the OTP itself in `data` (e.g. `{ otp: "482913" }`) and send it with `channels: ["sms"]`.

## Delivery status (optional)

```ts
const info = await notify.status(notificationId);
// { id, eventId, userId, eventType, priority, status, sendAt, cancelledAt, createdAt,
//   deliveries: [{ channel: "email", status: "sent", lastError: null, ... }, { channel: "push", ..., invalidTokens: [...] }] }
```

A delivery ends as `sent`, `delivered`, `opened`, `clicked`, `failed`, `bounced`, `cancelled`, `suppressed` or `dead_lettered`; before that it is `queued`, `scheduled`, `sending` or `retrying`. `lastError` says why it failed or was skipped.

You see only what your own app sent. The result is `undefined` for a notification the service doesn't have: it is not processed yet (try again in a moment), another app sent it, or its event has no template.

## Full example

A small web app that sends its signed-in user an email and a web push, then shows the delivery status. You need an API key, email and push templates for `test.hello` that use `{{name}}`, and the `push_devices` table [from above](#push-to-the-users-devices).

```
npm install @teamdurbin/notify express pg
```

`.env`. Keep it out of git:

```
DATABASE_URL=postgres://localhost:5432/my_app
NOTIFY_URL=https://<notification service>
NOTIFY_API_KEY=ntf_...
```

`server.mjs`. Start it with `node --env-file=.env server.mjs`:

```js
import express from "express";
import pg from "pg";
import { createNotifier, NotifyError } from "@teamdurbin/notify";

const TENANT = "durbin";
const db = new pg.Pool({ connectionString: process.env.DATABASE_URL });
const notify = createNotifier({ url: process.env.NOTIFY_URL, apiKey: process.env.NOTIFY_API_KEY });

const app = express();
app.use(express.static("public"), express.json());

// Stand-in for your app's own sign-in.
app.use((req, _res, next) => {
  req.user = { id: "user-1", name: "Asha", email: "you@example.com" };
  next();
});

// The browser sends its push token here on every page load.
app.post("/api/push-devices", async (req, res) => {
  await db.query(
    `INSERT INTO push_devices (tenant_id, token, user_id, platform) VALUES ($1, $2, $3, 'web')
     ON CONFLICT (tenant_id, token) DO UPDATE SET user_id = EXCLUDED.user_id, platform = EXCLUDED.platform, last_seen_at = now()`,
    [TENANT, req.body.token, req.user.id],
  );
  res.sendStatus(204);
});

app.post("/api/hello", async (req, res) => {
  const { rows } = await db.query(
    `SELECT token FROM push_devices
      WHERE tenant_id = $1 AND user_id = $2 AND last_seen_at > now() - interval '60 days'
      ORDER BY last_seen_at DESC LIMIT 10`,
    [TENANT, req.user.id],
  );
  const { notifications } = await notify.send({
    event: "test.hello",
    to: { userId: req.user.id, email: req.user.email, pushTokens: rows.map((r) => r.token) },
    data: { name: req.user.name }, // every variable the templates use
  });
  res.status(202).json({ id: notifications[0].notificationId });
});

app.get("/api/notifications/:id", async (req, res) => {
  const info = await notify.status(req.params.id);
  if (!info) return res.json({ deliveries: [] }); // not processed yet
  if (info.userId !== req.user.id) return res.sendStatus(404);

  const dead = info.deliveries.flatMap((d) => d.invalidTokens ?? []);
  if (dead.length) await db.query("DELETE FROM push_devices WHERE tenant_id = $1 AND token = ANY($2)", [TENANT, dead]);
  res.json({ deliveries: info.deliveries.map(({ channel, status, lastError }) => ({ channel, status, lastError })) });
});

app.use((err, _req, res, _next) => {
  console.error(err);
  res.status(err instanceof NotifyError ? 502 : 500).json({ error: "Could not send the notification" });
});

app.listen(3000, () => console.log("http://localhost:3000"));
```

`public/firebase-config.js`, with the web config of the shared Firebase project. The page and the service worker both load it:

```js
self.firebaseConfig = { apiKey: "...", authDomain: "...", projectId: "...", messagingSenderId: "...", appId: "..." };
```

`public/firebase-messaging-sw.js`. It must be at the root of your site. It shows pushes while the page is closed or in the background:

```js
importScripts("/firebase-config.js");
importScripts("https://www.gstatic.com/firebasejs/10.12.2/firebase-app-compat.js");
importScripts("https://www.gstatic.com/firebasejs/10.12.2/firebase-messaging-compat.js");

firebase.initializeApp(self.firebaseConfig);
firebase.messaging();
```

`public/index.html`:

```html
<!DOCTYPE html>
<button id="enable">Enable push</button>
<button id="send">Send</button>
<pre id="result"></pre>

<script src="/firebase-config.js"></script>
<script type="module">
  import { initializeApp } from "https://www.gstatic.com/firebasejs/10.12.2/firebase-app.js";
  import { getMessaging, getToken, onMessage } from "https://www.gstatic.com/firebasejs/10.12.2/firebase-messaging.js";

  const show = (value) => (document.getElementById("result").textContent = JSON.stringify(value, null, 2));
  const post = (path, body = {}) =>
    fetch(path, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) });

  async function registerBrowser() {
    await navigator.serviceWorker.register("/firebase-messaging-sw.js");
    const serviceWorkerRegistration = await navigator.serviceWorker.ready;
    const messaging = getMessaging(initializeApp(self.firebaseConfig));
    // While the page is in front, the browser shows nothing by itself.
    onMessage(messaging, ({ notification }) =>
      serviceWorkerRegistration.showNotification(notification.title, { body: notification.body }));
    await post("/api/push-devices", { token: await getToken(messaging, { serviceWorkerRegistration }) });
    document.getElementById("enable").disabled = true;
  }

  // Browsers only allow the permission prompt after a click.
  document.getElementById("enable").onclick = async () => {
    if ((await Notification.requestPermission()) === "granted") await registerBrowser();
  };

  document.getElementById("send").onclick = async () => {
    const { id, error } = await (await post("/api/hello")).json();
    if (error) return show(error);
    for (let i = 0; i < 10; i++) {
      const { deliveries } = await (await fetch(`/api/notifications/${id}`)).json();
      show(deliveries);
      if (deliveries.length && deliveries.every((d) => !["queued", "sending", "retrying"].includes(d.status))) return;
      await new Promise((resolve) => setTimeout(resolve, 1000));
    }
  };

  // Register again on every load, so the server always has the current token.
  if (Notification.permission === "granted") await registerBrowser();
</script>
```

Open `http://localhost:3000`, click **Enable push**, then **Send**. Both channels should end as `sent`. If the result stays `[]`, the event has no template, or a template uses a variable that is missing from `data`.

## Send inside your transaction (outbox)

`@teamdurbin/notify/outbox` writes the request to an outbox table in your database, in your own transaction. [`@teamdurbin/queue`](https://github.com/TeamDurbin/queue-sdk) then publishes it to Kafka in the background, so the notification goes out only if your change commits, and is not lost if Kafka is down.

```
npm install @teamdurbin/notify @teamdurbin/queue
```

In the **Queue Console**, register your service, copy its `QUEUE_*` settings into its environment, and ask to be approved as a writer on the shared topic `notif.requested`. No API key is needed.

```ts
// notify.ts
import { createNotifier } from "@teamdurbin/notify/outbox";
import { dataSource } from "./data-source";

export const notify = createNotifier({ service: "my-app", db: dataSource });
```

`service` is the name you registered in the Queue Console. To get the SDK's logs and metrics in your own, also pass `obs`, your `@durbin/observability` instance.

Start it once at boot, after any `onStatus()` calls:

```ts
import { notify } from "./notify";

await notify.start();
process.on("SIGTERM", () => notify.stop());
```

`db` is the database your transactions run on: a TypeORM `DataSource`, or `pgTransactionRunner(pool)` for `pg`. With it, `start()` publishes the outbox rows that `send()` writes; until it runs, they wait in the table.

`db` is optional: `createNotifier({ service: "my-app" })` is enough for `sendNow()` and `onStatus()`. `send()` works too, but then only writes the row, so another process must run the relay on that table. Otherwise the notification is never sent.

For readiness checks use `notify.queue.readinessCheck()`.

Create the outbox table in a migration (skip this if your service already has one):

```ts
import { OUTBOX_TABLE_SQL } from "@teamdurbin/notify/outbox";

for (const sql of OUTBOX_TABLE_SQL) await queryRunner.query(sql);
```

**Already using `@teamdurbin/queue` in this service?** Pass your queue instead, so both share one connection and one relay. You then start and stop the queue yourself, not the notifier:

```ts
export const notify = createNotifier({ queue });
queue.startOutboxRelay({ db: dataSource });
await queue.start();
```

`send()` takes your transaction first, then the same fields as above. Rows you write with it, such as your app's [notification history](#notification-history-in-your-app), commit together with it:

```ts
await dataSource.transaction(async (tx) => {
  await tx.save(payment);
  const { notifications } = await notify.send(tx, { event: "payment.received", to: { userId, email }, data: { paymentId } });
  await tx.query(
    "INSERT INTO app_notifications (tenant_id, user_id, title, notification_id) VALUES ($1, $2, $3, $4)",
    [tenantId, userId, "Payment received", notifications[0].notificationId]);
});
```

`tx` is a TypeORM `EntityManager`, a `pg` client, or anything with `query(sql, params)`. Without a database change (a cron job, a script), `await notify.sendNow({...})` publishes straight to Kafka.

Bad input throws `NotifyError` before anything is written; data that doesn't match the topic schema throws `SchemaError` from the queue SDK. Both should fail your transaction.

**Statuses** arrive as events:

```ts
notify.onStatus({ group: "my-app-notif-status", idempotency: { db: dataSource } }, async (status, ctx, envelope) => {
  if (status.status === "failed" && status.channel === "email") { /* ... */ }
  if (status.invalidTokens?.length) {
    await ctx.tx!.query("DELETE FROM push_devices WHERE tenant_id = $1 AND token = ANY($2)", [envelope.tenantId, status.invalidTokens]);
  }
});
```

You get the final statuses listed above for the notifications your service requested (`all: true` for everyone's). Each carries `deliveryId`, `notificationId`, `requestEventId` (the `eventId` that `send()` returned), `eventType`, `channel`, `priority` and, for failures, a short `reason`. The group must be approved in the Queue Console as a subscription to `notif.status`.

**Test environment:** with `QUEUE_ENV=test` the queue SDK writes to `test.notif.requested`, and the test notification service picks it up. (Over HTTP, use the test service's URL and a key made in its console.)

## Upgrading from 0.1

`createNotifier({ queue })` moved: import it from `@teamdurbin/notify/outbox`, and list `@teamdurbin/queue` in your own `package.json`. Nothing else about it changed.

## License

MIT
