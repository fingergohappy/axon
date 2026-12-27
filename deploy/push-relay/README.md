# Push relay (Cloudflare Worker)

Forwards notifications from Axon to Apple's APNs, for phones with the App Store
build of SiliGo. The APNs key stays in the secrets of the Worker.

## Who may send

| Request | Limits |
| :--- | :--- |
| `Authorization: Bearer <RELAY_AUTH_TOKEN>` | none |
| any other `Authorization` | refused with `401` |
| no `Authorization` | the ones below, and only while `PUBLIC_ACCESS` is `on` |

Without the bearer token:

- **1000 pushes per device token and UTC day**, then `429 daily_limit` with
  `Retry-After` up to midnight. A phone has one token for alerts and another
  for each Live Activity. The relay cannot tell that they belong together, so
  each has its own 1000. An attempt counts, whatever APNs answers.
- **60 requests per minute and address** (`/64` for IPv6), then
  `429 too_many_requests` with `Retry-After: 60`. That is ten events a minute
  for three phones with a Live Activity each, and one address cannot use up
  the 100,000 counts a day of the account by itself. Cloudflare counts it
  approximately, and separately in each of its locations.
- Bodies up to 4096 bytes, `application/json` only, known fields with a maximum
  length each. Unknown fields are dropped. Topic, priority and sound are fixed.
- If a push cannot be counted, it is not sent: `503 quota_unavailable`.

## What it keeps

A SHA-256 of the device token with a day and a number, until that day is over.
No tokens, titles or texts, and nothing is logged. Keep observability off in
`wrangler.toml`: traces record the URL of requests to APNs, which contains the
device token.

## Capacity on the free plan

Every request without the bearer token takes one Worker request, one Durable
Object request and one written row. The account gets 100,000 of each per day
([Workers](https://developers.cloudflare.com/workers/platform/limits/),
[Durable Objects](https://developers.cloudflare.com/durable-objects/platform/pricing/)),
and each token in use costs a few more for its cleanup. Refused requests count
as Worker requests too. When these are used up, the Worker answers nobody until
00:00 UTC, with or without the bearer token.

Workers KV would allow 1,000 writes a day
([limits](https://developers.cloudflare.com/kv/platform/limits/)), and the
[rate limiting binding](https://developers.cloudflare.com/workers/runtime-apis/bindings/rate-limit/)
knows only periods of 10 and 60 seconds.

## Develop

```bash
npm ci
npm run typecheck
npm test          # in a local workerd, with a fake APNs
npm run check     # builds without deploying
```

## Deploy

```bash
npx wrangler deploy
npx wrangler deploy --var PUBLIC_ACCESS:off    # only requests with the bearer token
```

The second one is the switch. A later plain `deploy` turns it on again, unless
`wrangler.toml` says `off`.

Secrets, each with `npx wrangler secret put <name>`: `APNS_PRIVATE_KEY` (the
contents of `AuthKey_<KEY_ID>.p8`), `APNS_KEY_ID`, `APNS_TEAM_ID` and
`RELAY_AUTH_TOKEN`. A deployment keeps them.

`wrangler rollback` cannot go back to a version from before the Durable Object
class. To deploy such a version, add this to its `wrangler.toml`. It deletes
the counts:

```toml
[exports.DailyQuota]
type = "durable-object"
state = "deleted"
```

## Endpoints

- `GET /v1/health` → `200 {"ok":true,"service":"siligo-push-relay"}`
- `POST /v1/notify` with `kind` `alert` or `liveactivity`. `410` with
  `"invalidToken": true` means that APNs no longer knows the device token.
