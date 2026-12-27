# SiliGo Stateless APNs Push Relay (Cloudflare Worker)

Forwards `POST /v1/notify` requests from `siligod` (`internal/push/relay.go`) to Apple APNs HTTP/2 endpoints using an ES256 `.p8` key stored exclusively in Cloudflare Worker Secrets.

## Secrets

Set all secrets via `wrangler secret put`:

- `APNS_PRIVATE_KEY` (contents of Apple `AuthKey_<KEY_ID>.p8`)
- `APNS_KEY_ID` (10-char APNs Key ID)
- `APNS_TEAM_ID` (10-char Apple Team ID)
- `RELAY_AUTH_TOKEN` (shared Bearer token configured as `SILIGOD_PUSH_RELAY_TOKEN` in `siligod`)

## Deploy

```bash
npx wrangler deploy
```

## Endpoints

- `GET /v1/health` -> `200 {"ok":true,"service":"siligo-push-relay"}`
- `POST /v1/notify` (`Authorization: Bearer <RELAY_AUTH_TOKEN>`) -> forwards `kind: "alert"` or `kind: "liveactivity"` to Apple APNs (`sandbox` or `production`), returning `410` with `"invalidToken": true` when Apple rejects an expired or invalid device token.
