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

- **1000 pushes per device token and UTC day**, then `429 token_limit`. A phone
  has one token for alerts and another for each Live Activity. The relay cannot
  tell that they belong together, so each has its own 1000. An attempt counts,
  whatever APNs answers.
- **50,000 pushes a UTC day for all of them together**
  (`PUBLIC_DAILY_LIMIT` in `wrangler.toml`), then `429 public_limit`. Both
  limits send `Retry-After` up to midnight.
- **60 requests per minute and address**, then `429 too_many_requests` with
  `Retry-After: 60`. That is ten events a minute for three phones with a Live
  Activity each. A device token that APNs refuses costs 15 of the 60, so an
  address can try four of them a minute. IPv6 counts by `/56`, which is what a
  home usually gets. Cloudflare counts approximately, and separately in each of
  its locations.
- Bodies up to 4096 bytes, `application/json` only, known fields with a maximum
  length each. Unknown fields are dropped. Topic, priority and sound are fixed.
- If a push cannot be counted, it is not sent: `503 quota_unavailable`.

## What it keeps

For each device token that APNs has accepted today, the first half of its
SHA-256 and a number. The first push of the next day deletes them all. No
tokens, titles or texts, nothing about tokens that APNs has not accepted, and
nothing is logged. Keep observability off in `wrangler.toml`: traces record the
URL of requests to APNs, which contains the device token.

## Capacity

A free account gets 100,000 Worker requests
([limits](https://developers.cloudflare.com/workers/platform/limits/)), 100,000
Durable Object requests and 100,000 written rows
([pricing](https://developers.cloudflare.com/durable-objects/platform/pricing/))
a day, together with everything else in it.

| Request | Worker | Durable Object | Rows written |
| :--- | ---: | ---: | ---: |
| with the bearer token | 1 | 0 | 0 |
| public push | 1 | 1 | 1 |
| first one that APNs accepts for a token on a day | 1 | 2 | 2 |
| device token that APNs refuses | 1 | 1 | 1 |
| over the limit of its token | 1 | 1 | 0 |
| over the public limit, or refused for its address or content | 1 | 0 | 0 |

A new day deletes at most 32 rows. So 50,000 public pushes to 1000 device tokens
take 50,000 Worker requests, 51,000 Durable Object requests and about 51,000
rows, and leave 50,000 Worker requests.

### What this does not prevent

- **Refused requests are Worker requests too.** Whoever sends 100,000 of any kind
  in a day uses up the free plan. Then the Worker answers nobody until 00:00
  UTC, **with or without the bearer token**, and turning `PUBLIC_ACCESS` off
  does not help. On a paid plan it goes on answering, and refused requests are
  billed. A [spending limit](https://developers.cloudflare.com/workers/platform/spend-management/)
  stops that, and every Worker of the account with it. Only a node with its own
  APNs key does not depend on the relay.
- About ten addresses that each send invented device tokens as fast as they may
  use up the 50,000 in a day. The public pushes then stop until midnight.
- The minute limit is approximate. A burst can get more through than it says.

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

### Back to the version before public access

Usually the switch is enough: with it off, only the bearer token counts, as
before. `wrangler rollback` cannot go back past the Durable Object class. To
deploy the old code, run this in `deploy/push-relay` of any clone. It deletes
the counts and keeps the logs off:

```bash
old=$(mktemp -d)
first=$(git log --diff-filter=A --format=%H -- src/index.ts | tail -1)
git archive "$first" . | tar -x -C "$old"
cat >> "$old/wrangler.toml" <<'EOF'

[exports.DailyQuota]
type = "durable-object"
state = "deleted"

[observability]
enabled = false

  [observability.logs]
  enabled = false
  invocation_logs = false

  [observability.traces]
  enabled = false
EOF
npx wrangler deploy -c "$old/wrangler.toml"
```

It takes the commit that moved the Worker here, so that commit has to stay in
the history: merge this branch without squashing.

## Endpoints

- `GET /v1/health` → `200 {"ok":true,"service":"siligo-push-relay"}`
- `POST /v1/notify` with `kind` `alert` or `liveactivity`. `410` with
  `"invalidToken": true` means that APNs no longer knows the device token.
