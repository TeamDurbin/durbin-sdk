# Durbin queue SDKs

Two npm packages, published to GitHub Packages under `@teamdurbin`:

| Package | Folder | What it does |
|---|---|---|
| `@teamdurbin/queue` | [packages/queue](packages/queue) | Thin SDK over Kafka: event envelope, schema validation, outbox relay, consumers with retry and DLQ. |
| `@teamdurbin/notify` | [packages/notify](packages/notify) | Send notifications from an app in one HTTP call, or inside your own database transaction through the queue outbox. |

`schemas/` holds the notification topics' JSON schemas; the notify tests check the types against them.

## Develop

```bash
npm install
npm run check        # typecheck + unit tests for both packages
```

The queue package's integration tests need a Kafka broker and Postgres: `npm run test:integration -w @teamdurbin/queue`.

## Publish (manual)

Needs a GitHub token with `write:packages` in `~/.npmrc` (`//npm.pkg.github.com/:_authToken=…`).

```bash
cd packages/queue   # or packages/notify
npm version patch
npm publish         # builds and runs the unit tests first
```

Publish `queue` before `notify` when both change: `notify` lists `@teamdurbin/queue` as an optional peer dependency.

## License

[MIT](LICENSE)
