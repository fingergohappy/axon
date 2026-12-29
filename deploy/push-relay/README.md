# Push relay (Cloudflare Worker)

Forwards notifications from Axon to Apple's APNs, for phones with the App Store
build of Nekox. The APNs key stays in the secrets of the Worker.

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
- **8 new device tokens at a time per address.** A token is new if APNs has not
  accepted it within the last 7 days. It takes one of the 8 places before the
  push. The place is free again when APNs accepts the token or does not answer
  about it, and after ten minutes otherwise. So one address gets at most 8
  invented tokens to APNs in ten minutes, also when it sends them all at once.
  More are refused with `429 source_limit`. Known tokens need no place.
- **10,000 pushes a day to new tokens that APNs has not accepted**, a fifth of
  the public limit, then `429 new_token_limit` for new ones. The rest of the
  public limit is for known tokens only.
- **300 requests per minute and address**, then `429 too_many_requests` with
  `Retry-After: 60`. It only stops floods. Cloudflare counts approximately, and
  separately in each of its locations.
- An address is a `/56` for IPv6, which is what a home usually gets.
- Bodies up to 4096 bytes, as a request and as what APNs gets, `application/json`
  only, known fields with a maximum length each. Unknown fields are dropped. Topic, priority and sound are fixed.
- If a push cannot be counted, it is not sent: `503 quota_unavailable`.

## What it keeps

For each device token that APNs has accepted, the first half of its SHA-256, the
day of its last push and a number. Those without a push for more than 7 days are
deleted by the next push without the bearer token, so they stay as long as there
is none. No tokens, titles or texts, nothing about tokens
that APNs has not accepted, and nothing is logged. Hashes of addresses are only
in memory. Keep observability off in `wrangler.toml`: traces record the URL of
requests to APNs, which contains the device token.

## Capacity

A free account gets 100,000 Worker requests
([limits](https://developers.cloudflare.com/workers/platform/limits/)), 100,000
Durable Object requests and 100,000 written rows
([pricing](https://developers.cloudflare.com/durable-objects/platform/pricing/))
a day, together with everything else in it.

| Request | Worker | Durable Object | Rows written |
| :--- | ---: | ---: | ---: |
| with the bearer token | 1 | 0 | 0 |
| push to a known token | 1 | 1 | 1 |
| new token that APNs accepts | 1 | 2 | 2 |
| new token that APNs refuses | 1 | 1 | 1 |
| new token, and no answer of APNs about it | 1 | 2 | 1 |
| over the limit of the token, of new tokens or of the address for them | 1 | 1 | 0 |
| public limit reached, over 300 a minute, or refused for its content | 1 | 0 | 0 |

A new day rewrites at most 32 rows. So 50,000 public pushes, 1000 of them to new
tokens, take 50,000 Worker requests, 51,000 Durable Object requests and about
51,000 rows, and leave 50,000 Worker requests.

### What this does not prevent

- **Refused requests are Worker requests too.** Whoever sends 100,000 of any kind
  in a day uses up the free plan. Then the Worker answers nobody until 00:00
  UTC, **with or without the bearer token**, and turning `PUBLIC_ACCESS` off
  does not help. On a paid plan it goes on answering, and refused requests are
  billed. A [spending limit](https://developers.cloudflare.com/workers/platform/spend-management/)
  stops that, and every Worker of the account with it. Only a node with its own
  APNs key does not depend on the relay.
- One address gets at most 1,152 invented tokens a day to APNs. About nine that do
  nothing else use up the 10,000 of new tokens. Phones that are new then get
  nothing until midnight. Known ones go on.
- Many invented tokens could make Apple slow down the APNs key, which the pushes
  with the bearer token use as well. The 10,000 a day are the most that it sees.
- When the object that counts restarts, for example with a deployment, it forgets
  which places are taken.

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

The Worker was called `siligo-push-relay` before. The name is a part of its
address, so nodes that name the old address in `push_relay_url` need the new one.

### Back to the version before public access

Usually the switch is enough: with it off, only the bearer token counts, as
before. `wrangler rollback` cannot go back past the Durable Object class. To
deploy the old code, run this in `deploy/push-relay` of any clone. It deletes
the counts and keeps the logs off. The old configuration still has the former
name of the Worker, so this replaces it:

```bash
old=$(mktemp -d)
first=$(git log --diff-filter=A --format=%H -- src/index.ts | tail -1)
git archive "$first" . | tar -x -C "$old"
sed -i.bak 's/^name = .*/name = "nekox-push-relay"/
/^compatibility_date/a\
preview_urls = false
' "$old/wrangler.toml"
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

- `GET /v1/health` → `200 {"ok":true,"service":"nekox-push-relay"}`
- `POST /v1/notify` with `kind` `alert` or `liveactivity`. `410` with
  `"invalidToken": true` means that APNs no longer knows the device token.
