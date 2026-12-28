# @teamdurbin/notify

Send push, email and SMS (OTPs only) from any Durbin app:

```ts
import { createNotifier } from "@teamdurbin/notify";

const notify = createNotifier({ url: process.env.NOTIFY_URL, apiKey: process.env.NOTIFY_API_KEY });

await notify.send({ event: "order.shipped", to: { userId, email, pushTokens }, data: { orderId } });
```

The notification service writes the message from your template, sends it and retries.

- [Set up](#set-up)
- [Send](#send)
- [Push and Firebase tokens](#push-and-firebase-tokens)
- [SMS](#sms)
- [Delivery status](#delivery-status)
- [Full example](#full-example)
- [Send inside a transaction (outbox)](#send-inside-a-transaction-outbox)
- [Upgrading](#upgrading)

## Set up

1. In the **Notification Console**, ask an admin for an API key (App keys → Create a key). Keep it on your server: anyone who has it can send as your app.
2. In the same console, check that your event has a template for each channel you use.
3. Install. This needs Node 22 or later and the same `.npmrc` as `@teamdurbin/queue` (GitHub Packages, `@teamdurbin` scope).

```
npm install @teamdurbin/notify
```

### HTTP or outbox?

Start with HTTP. Use the outbox for messages that must never be lost, such as payments.

| | HTTP: `@teamdurbin/notify` | Outbox: `@teamdurbin/notify/outbox` |
|---|---|---|
| Needs | URL and API key | Kafka access, an outbox table and `@teamdurbin/queue` |
| Send | After your change is committed | Inside your database transaction |
| Can a message be lost? | Yes, if your app crashes before the send, or the service is down longer than the retries | No, it is sent if your change commits |
| Status | `notify.status(id)` | `notify.onStatus()` |

## Send

```ts
await dataSource.transaction((tx) => tx.save(order));

// After the commit: a rollback cannot take back an HTTP call.
const { notifications } = await notify.send({
  event: "order.shipped",
  to: { userId: user.publicId, email: user.email, locale: "en-IN" },
  entityId: order.publicId,
  data: { orderId: order.publicId, eta: "19 Dec" },
  idempotencyKey: `order-shipped:${order.publicId}`,
});
```

| Field | Meaning |
|---|---|
| `event` | Template key, lowercase with dots: `order.shipped` |
| `to` | One recipient, or a list of up to 500 |
| `data` | Values for the template. No secrets. |
| `entityId` | Notifications with the same `entityId` stay in order. Default: the userId. Required for several recipients. |
| `channels` | Only these: `push`, `email`, `sms`. Default: every channel whose template is on by default. |
| `priority` | `"high"` for OTP and security: faster, and ignores quiet hours |
| `sendAt` | Send later: a `Date` or ISO string. Cancel with `DELETE /v1/notifications/:id/schedule`. |
| `idempotencyKey` | The same key is sent only once. 8–200 characters, no spaces. Shared by all apps of a tenant. |

`send()` returns `{ eventId, notifications: [{ userId, notificationId }] }`. Keep `notificationId` if you need the status later.

### Recipient

The service stores no user profiles, so pass the details with every send.

| Field | Meaning |
|---|---|
| `userId` | Your own ID for the user. Never change it: opt-outs are stored under it. |
| `email` | Needed for email |
| `phone` | Needed for SMS, as `+919876543210` |
| `pushTokens` | Needed for push: [Firebase tokens](#push-and-firebase-tokens), newest first |
| `locale` | Template language, e.g. `en-IN` |
| `tz`, `quietStart`, `quietEnd` | Quiet hours, e.g. `Asia/Kolkata`, `22:00`, `07:00`. Normal messages wait until they end. |

If a detail is missing, that channel is skipped with the status `suppressed`.

### Errors

`send()` tries up to 4 times, 5 seconds each (change this with `retries` and `timeoutMs`). Retries never send twice. Then it throws `NotifyError`:

| `status` | `code` | Meaning |
|---|---|---|
| – | – | Bad input. Nothing was sent. |
| – | `unreachable` | The service did not answer. Send again later. |
| 401 | `unauthorized` | The API key is wrong or revoked |
| 422 | `idempotency_key_reused` | This key was used before with different content |
| other | from the service | See the message |

To send again safely, use the same `idempotencyKey` and the same content. A request can be up to 256 KB.

## Push and Firebase tokens

Firebase gives each app install or browser a **token**, the address for its pushes. Your backend stores the tokens and passes them when it sends. The app talks only to your backend, never to the notification service.

| Question | Answer |
|---|---|
| When does a token stop working? | When the app is uninstalled, when Firebase replaces the token, or on Android after 270 days without use |
| Can I read its expiry date? | No, it has none |
| Can I check it before sending? | Not reliably. Send only to tokens seen recently, and delete the ones Firebase rejects. |
| How do I add a new token? | The app sends its token on every start, and your backend replaces the old one |

### 1. Create the table

```sql
CREATE TABLE push_devices (
  tenant_id    TEXT NOT NULL,
  token        TEXT NOT NULL,
  device_id    TEXT NOT NULL,
  user_id      TEXT NOT NULL,
  platform     TEXT NOT NULL CHECK (platform IN ('android', 'ios', 'web')),
  last_seen_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (tenant_id, token)
);
CREATE INDEX push_devices_user ON push_devices (tenant_id, user_id, last_seen_at DESC);
CREATE INDEX push_devices_device ON push_devices (tenant_id, device_id);

-- Pushes whose tokens still have to be checked (step 5, HTTP only)
CREATE TABLE push_checks (
  notification_id TEXT PRIMARY KEY,
  sent_at         TIMESTAMPTZ NOT NULL DEFAULT now()
);
```

`device_id` is a random ID that the app creates once and keeps. It stays the same when the token changes.

### 2. Add the queries

`push-devices.mjs`, where `db` is a `pg` pool or client:

```js
/** Adds a token. It replaces the device's old token, and moves to the user who signed in last. */
export const registerDevice = (db, { tenantId, userId, deviceId, token, platform }) =>
  db.query(
    `WITH old AS (DELETE FROM push_devices WHERE tenant_id = $1 AND device_id = $2 AND token <> $3)
     INSERT INTO push_devices (tenant_id, device_id, token, user_id, platform) VALUES ($1, $2, $3, $4, $5)
     ON CONFLICT (tenant_id, token) DO UPDATE SET device_id = EXCLUDED.device_id, user_id = EXCLUDED.user_id,
       platform = EXCLUDED.platform, last_seen_at = now()`,
    [tenantId, deviceId, token, userId, platform],
  );

/** Sign-out. */
export const removeDevice = (db, { tenantId, userId, deviceId }) =>
  db.query("DELETE FROM push_devices WHERE tenant_id = $1 AND user_id = $2 AND device_id = $3", [tenantId, userId, deviceId]);

/** The user's tokens seen in the last 60 days, newest first. */
export async function getPushTokens(db, { tenantId, userId }) {
  const { rows } = await db.query(
    `SELECT token FROM push_devices
      WHERE tenant_id = $1 AND user_id = $2 AND last_seen_at > now() - interval '60 days'
      ORDER BY last_seen_at DESC LIMIT 10`,
    [tenantId, userId],
  );
  return rows.map((r) => r.token);
}

/** Deletes tokens that Firebase rejected. */
export const deleteTokens = (db, { tenantId, tokens }) =>
  db.query("DELETE FROM push_devices WHERE tenant_id = $1 AND token = ANY($2)", [tenantId, tokens]);
```

### 3. Register and sign out

Add two routes to your backend. Take the user from the session, not from the request body.

| When | The app calls | Your backend runs |
|---|---|---|
| After sign-in, on every app start, and when Firebase reports a new token | `POST /api/push-devices` with `{ deviceId, token }` | `registerDevice` |
| On sign-out, before the session ends | `DELETE /api/push-devices/:deviceId` | `removeDevice` |

Firebase reports a new token through `onNewToken` (Android), `messaging(_:didReceiveRegistrationToken:)` (iOS) or `onTokenRefresh` (Flutter, React Native). The web has no such event: call `getToken()` on every page load.

### 4. Send

```js
const pushTokens = await getPushTokens(db, { tenantId, userId });
const { notifications } = await notify.send({ event: "asset.assigned", to: { userId, pushTokens }, data: { assetName } });

if (pushTokens.length) {
  await db.query("INSERT INTO push_checks (notification_id) VALUES ($1) ON CONFLICT DO NOTHING", [notifications[0].notificationId]);
}
```

You can pass up to 10 tokens, but the push goes only to the **first 3**. This is why old tokens must go: they take the place of real devices.

### 5. Delete dead tokens

Firebase rejects a dead token when you send to it, and the service reports it in `invalidTokens`.

**HTTP:** run this on a schedule, for example every hour:

```js
export async function deleteDeadTokens(db, notify, tenantId) {
  const { rows } = await db.query("SELECT notification_id FROM push_checks WHERE sent_at < now() - interval '1 hour'");
  for (const { notification_id: id } of rows) {
    const info = await notify.status(id);
    const tokens = info?.deliveries.flatMap((d) => d.invalidTokens ?? []) ?? [];
    if (tokens.length) await deleteTokens(db, { tenantId, tokens });
    await db.query("DELETE FROM push_checks WHERE notification_id = $1", [id]);
  }
}
```

Each push is checked once. If a dead token is missed, for example because the push was scheduled for later, the next push reports it again.

**Outbox:** skip `push_checks` and use [`onStatus()`](#status-events).

## SMS

SMS is for OTPs only, because Indian SMS needs a template approved on the TRAI DLT portal. It is sent only when:

- the request has `priority: "high"`, and
- a Notification Console admin has added the event's OTP template with its DLT template ID and approved text.

```ts
await notify.send({ event: "auth.otp", to: { userId, phone }, data: { otp }, channels: ["sms"], priority: "high" });
```

Otherwise the SMS is skipped (`suppressed`, reason `sms_otp_only`). Other channels are still sent.

## Delivery status

```ts
const info = await notify.status(notificationId);
// { id, eventId, userId, eventType, priority, status, sendAt, cancelledAt, createdAt,
//   deliveries: [{ channel: "push", status: "sent", lastError: null, invalidTokens: [...], ... }] }
```

| | Status of a delivery |
|---|---|
| In progress | `queued`, `scheduled`, `sending`, `retrying` |
| Done | `sent`, `delivered`, `opened`, `clicked` |
| Not delivered | `failed`, `bounced`, `cancelled`, `suppressed`, `dead_lettered`. See `lastError`. |

The result is `undefined` when the notification is not processed yet, was sent by another app, or its event has no template.

The service has no in-app inbox. To show a list of notifications in your app, store them in your own database.

## Full example

A small web app that sends an email and a web push and shows their status. You need:

- an API key
- email and push templates for `test.hello` that use `{{name}}`
- the [tables](#1-create-the-table) from above
- `push-devices.mjs` from above, with [`deleteDeadTokens`](#5-delete-dead-tokens) added to it

```
npm install @teamdurbin/notify express pg
```

`.env` (keep it out of git):

```
DATABASE_URL=postgres://localhost:5432/my_app
NOTIFY_URL=https://<notification service>
NOTIFY_API_KEY=ntf_...
```

`server.mjs`:

```js
import express from "express";
import pg from "pg";
import { createNotifier, NotifyError } from "@teamdurbin/notify";
import { deleteDeadTokens, getPushTokens, registerDevice, removeDevice } from "./push-devices.mjs";

const tenantId = "durbin";
const db = new pg.Pool({ connectionString: process.env.DATABASE_URL });
const notify = createNotifier({ url: process.env.NOTIFY_URL, apiKey: process.env.NOTIFY_API_KEY });

const app = express();
app.use(express.static("public"), express.json());

// Replace this with your app's own sign-in.
app.use((req, _res, next) => {
  req.user = { id: "user-1", name: "Asha", email: "you@example.com" };
  next();
});

app.post("/api/push-devices", async (req, res) => {
  const { deviceId, token } = req.body;
  await registerDevice(db, { tenantId, userId: req.user.id, deviceId, token, platform: "web" });
  res.sendStatus(204);
});

app.delete("/api/push-devices/:deviceId", async (req, res) => {
  await removeDevice(db, { tenantId, userId: req.user.id, deviceId: req.params.deviceId });
  res.sendStatus(204);
});

app.post("/api/hello", async (req, res) => {
  const { id: userId, email, name } = req.user;
  const pushTokens = await getPushTokens(db, { tenantId, userId });
  const { notifications } = await notify.send({ event: "test.hello", to: { userId, email, pushTokens }, data: { name } });
  const id = notifications[0].notificationId;
  if (pushTokens.length) await db.query("INSERT INTO push_checks (notification_id) VALUES ($1) ON CONFLICT DO NOTHING", [id]);
  res.status(202).json({ id });
});

app.get("/api/notifications/:id", async (req, res) => {
  const info = await notify.status(req.params.id);
  if (!info) return res.json({ deliveries: [] }); // not processed yet
  if (info.userId !== req.user.id) return res.sendStatus(404);
  res.json({ deliveries: info.deliveries.map(({ channel, status, lastError }) => ({ channel, status, lastError })) });
});

app.use((err, _req, res, _next) => {
  console.error(err);
  res.status(err instanceof NotifyError ? 502 : 500).json({ error: "Something went wrong" });
});

setInterval(() => deleteDeadTokens(db, notify, tenantId).catch(console.error), 60 * 60 * 1000);

app.listen(3000, () => console.log("http://localhost:3000"));
```

`public/firebase-config.js`, with the web config of the shared Firebase project:

```js
self.firebaseConfig = { apiKey: "...", authDomain: "...", projectId: "...", messagingSenderId: "...", appId: "..." };
```

`public/firebase-messaging-sw.js`, which shows pushes while the page is closed. It must be at the root of your site:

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
<button id="signOut">Sign out</button>
<pre id="result"></pre>

<script src="/firebase-config.js"></script>
<script type="module">
  import { initializeApp } from "https://www.gstatic.com/firebasejs/10.12.2/firebase-app.js";
  import { getMessaging, getToken, onMessage } from "https://www.gstatic.com/firebasejs/10.12.2/firebase-messaging.js";

  const $ = (id) => document.getElementById(id);
  const show = (value) => ($("result").textContent = JSON.stringify(value, null, 2));
  const api = (method, path, body) =>
    fetch(path, { method, headers: { "Content-Type": "application/json" }, body: body && JSON.stringify(body) });

  // Names this browser. It stays the same when the token changes.
  const deviceId = (localStorage.deviceId ??= crypto.randomUUID());
  let messaging;

  async function registerBrowser() {
    await navigator.serviceWorker.register("/firebase-messaging-sw.js");
    const serviceWorkerRegistration = await navigator.serviceWorker.ready;
    if (!messaging) {
      messaging = getMessaging(initializeApp(self.firebaseConfig));
      // While the page is open in front, the browser shows nothing by itself.
      onMessage(messaging, ({ notification }) =>
        serviceWorkerRegistration.showNotification(notification.title, { body: notification.body }));
    }
    const token = await getToken(messaging, { serviceWorkerRegistration });
    const res = await api("POST", "/api/push-devices", { deviceId, token });
    if (!res.ok) throw new Error("Could not register this browser");
    $("enable").disabled = true;
  }

  // Browsers allow the permission prompt only after a click.
  $("enable").onclick = async () => {
    if ((await Notification.requestPermission()) === "granted") await registerBrowser();
  };

  $("signOut").onclick = async () => {
    const res = await api("DELETE", `/api/push-devices/${deviceId}`);
    if (!res.ok) return show("Could not remove this browser");
    $("enable").disabled = false;
    // Now end your app's session.
  };

  $("send").onclick = async () => {
    const { id, error } = await (await api("POST", "/api/hello")).json();
    if (error) return show(error);
    for (let i = 0; i < 10; i++) {
      const { deliveries } = await (await api("GET", `/api/notifications/${id}`)).json();
      show(deliveries);
      if (deliveries.length && deliveries.every((d) => !["queued", "sending", "retrying"].includes(d.status))) return;
      await new Promise((resolve) => setTimeout(resolve, 1000));
    }
  };

  // Send the current token on every load. In your app, do this only while a user is signed in.
  if (Notification.permission === "granted") await registerBrowser();
</script>
```

Run `node --env-file=.env server.mjs` and open `http://localhost:3000`. Click **Enable push**, wait until the button is disabled, then click **Send**. The first time can take half a minute.

Both channels should end as `sent`. If the result stays `[]`, the event has no template, or the template uses a value that is missing from `data`.

## Send inside a transaction (outbox)

The outbox writes the request to a table in your own transaction. [`@teamdurbin/queue`](https://github.com/TeamDurbin/durbin-sdk/tree/main/packages/queue) then publishes it to Kafka. If your change commits, the notification is sent, even if Kafka was down.

```
npm install @teamdurbin/notify @teamdurbin/queue
```

1. In the **Queue Console**, register your service, copy its `QUEUE_*` settings into its environment, and ask to be approved as a writer on `notif.requested`. You need no API key.

2. Create the outbox table in a migration, unless your service already has one:

   ```ts
   import { OUTBOX_TABLE_SQL } from "@teamdurbin/notify/outbox";

   for (const sql of OUTBOX_TABLE_SQL) await queryRunner.query(sql);
   ```

3. Create the notifier. `db` is a TypeORM `DataSource`, or `pgTransactionRunner(pool)` for `pg`:

   ```ts
   import { createNotifier } from "@teamdurbin/notify/outbox";

   export const notify = createNotifier({ service: "orders-api", obs, db: dataSource });

   await notify.start(); // once at boot, after any onStatus() calls
   process.on("SIGTERM", () => notify.stop());
   ```

4. Send. Pass your transaction first, then the same fields as [above](#send):

   ```ts
   await dataSource.transaction(async (tx) => {
     await tx.save(payment);
     await notify.send(tx, { event: "payment.received", to: { userId, email }, data: { paymentId } });
   });
   ```

- `tx` is a TypeORM `EntityManager`, a `pg` client, or anything with `query(sql, params)`.
- Without a transaction (a cron job, a script), use `await notify.sendNow({ ... })`. It publishes straight to Kafka.
- Bad input throws `NotifyError`. Data that doesn't match the topic schema throws `SchemaError`. Let both fail your transaction.
- For readiness checks, use `notify.queue.readinessCheck()`.
- With `QUEUE_ENV=test`, messages go to the test notification service. Over HTTP, use the test service's URL and key instead.

**Already using `@teamdurbin/queue`?** Pass your queue, and start and stop it yourself:

```ts
export const notify = createNotifier({ queue });
queue.startOutboxRelay({ db: dataSource });
await queue.start();
```

### Status events

```ts
notify.onStatus({ group: "orders-api-notif-status", idempotency: { db: dataSource } }, async (status, ctx, envelope) => {
  if (status.status === "failed") console.warn(status.channel, status.reason);
  if (status.invalidTokens?.length) {
    await deleteTokens(ctx.tx!, { tenantId: envelope.tenantId, tokens: status.invalidTokens });
  }
});
```

- The group must be approved in the Queue Console as a subscription to `notif.status`.
- You get final statuses for your own service's notifications. Pass `all: true` for everyone's.
- Each event has `deliveryId`, `notificationId`, `requestEventId` (the `eventId` from `send()`), `eventType`, `channel`, `priority`, `status` and, for failures, `reason`.

## Upgrading

**Your `push_devices` table has no `device_id`:** add it. Old rows get theirs when the app next starts.

```sql
ALTER TABLE push_devices ADD COLUMN device_id TEXT;
CREATE INDEX push_devices_device ON push_devices (tenant_id, device_id);
```

**From 0.1:** import `createNotifier({ queue })` from `@teamdurbin/notify/outbox`, and add `@teamdurbin/queue` to your own `package.json`.

## License

MIT
