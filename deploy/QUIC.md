# QUIC terminals and events for Tailscale

## Deployment

Build with `cargo build --release -p axon-cli --features quic`. The default
build excludes Quinn and Zstandard. It refuses to start with a nonempty
`quic_listen` and warns if peer addresses specify `quic_addr`. Leave
`quic_listen` empty to disable UDP. Keep HTTPS/WSS available on TCP for fallback.
Bind UDP directly to the Tailscale address and allow it in the tailnet ACL
and host firewall. A TCP reverse proxy such as Tailscale Serve cannot
forward this listener.

In the node's private `config.toml` (mode 0600), set a unique `auth_token`
and configure both certificate files before enabling UDP. An empty token
is allowed only if both listeners are loopback. Example for an existing
authenticated node with a certificate for `alpha.example.ts.net`

```toml
listen = "100.64.0.10:7420"
quic_listen = "100.64.0.10:7421"
tls_cert = "/etc/axon/alpha.example.ts.net.crt"
tls_key = "/etc/axon/alpha.example.ts.net.key"
public_url = "https://alpha.example.ts.net:7420"
```

Use the same TLS identity for WSS and QUIC. Replace PEM files by atomic
rename. New handshakes refresh both transports from the same resolver.
Existing connections keep their identity. Rust clients honor
`AXON_TLS_CA_FILE` for additional trusted PEM roots and verify the hostname
from the WSS or peer URL even when dialing a numeric Tailscale address.

On another node with the shared cluster secret, add the UDP address to
the corresponding `peers.toml` entry to prefer QUIC for terminal forwarding.

```toml
[[peers]]
id = "alpha"
url = "https://alpha.example.ts.net:7420"
quic_addr = "100.64.0.10:7421"
```

Use an HTTPS peer URL for secure fallback. Omit `quic_addr` for the existing WebSocket route. The node must recognize
the sender in its own inventory. Control RPCs continue over HTTP(S).

## Nekox connection setup

For native iOS and macOS events, use a standalone Network.framework
`NWConnection(host:port:using:)` with `singleStreamEvents: true` on UDP
**:7421**. This exposes stream 0 directly. An `NWMultiplexGroup` can reserve
stream 0 internally and expose stream 4 first, which cannot authenticate.
Use the certificate DNS name as the endpoint host and preserve normal
trust and hostname checks. Configure these [QUIC options](https://developer.apple.com/documentation/network/nwprotocolquic/options)
before starting the connection.

```swift
let options = NWProtocolQUIC.Options(alpn: ["axon-term-quic-v1"])
options.maxUDPPayloadSize = 1200
options.initialMaxStreamDataBidirectionalLocal = 256 * 1024
options.initialMaxData = 16 * 1024 * 1024
let parameters = NWParameters(quic: options)
```

Use TLS 1.3 and wait for handshake completion. Never send early data.
The server disables 0-RTT, session tickets and resumption. Keep UDP payloads
at **1200 bytes or less** for the 1280-byte WireGuard path. Apple's
[maxUDPPayloadSize](https://developer.apple.com/documentation/network/nwprotocolquic/options/maxudppayloadsize)
advertises the receive limit. Axon advertises 1200 in both roles, starts
at 1200 and disables path MTU discovery. The limit applies to packets.
QUIC can segment a much larger terminal frame.

## Control stream 0

Within 5 seconds of handshake completion send one UTF-8 JSON object prefixed
by its byte count (unsigned 32-bit big-endian, 1–8192 bytes, prefix excluded).
The token is the raw bearer secret. Never log these messages. Read the
reply with the same framing.

For **single-stream events**, send the first frame below and **keep the
write side open (no FIN)**. Wait for the second frame, then send
`events.subscribe` on the same bidirectional stream 0 within 5 seconds.

```text
[len:u32 BE]{"mode":"client","token":"<token>","zstd":false,"singleStreamEvents":true}
[len:u32 BE]{"ok":true,"zstd":false,"events":true}
```

Each bracketed prefix represents four binary bytes. The server always
replies with `zstd:false` in this mode and keeps `max_concurrent_bi_streams`
at 1. This connection serves only events on stream 0. Older servers reject
the unknown field during authentication. Use the 900 ms WSS fallback below.

For **multiplexed clients** and peers, finish the write side after the
authentication frame. Omitting `singleStreamEvents` defaults to false and
preserves compatibility with older servers. A multiplexed client sends

```json
{"mode":"client","token":"<token>","zstd":true}
```

A node forwarding a single hop uses the following form. The timestamp is
a decimal **string** of Unix seconds. Generate a new nonce for every dial.

```json
{"mode":"peer","nodeId":"edge","timestamp":"<seconds>","nonce":"<uuid>","signature":"sha256=<hex>","zstd":true}
```

The signature covers nine fields in order. Encode each as its decimal
UTF-8 byte count, a colon and the exact bytes. Concatenate without separators
and compute HMAC-SHA256 with the cluster secret, using lowercase hex.

1. `v1`
2. `stream`
3. Sender node ID
4. Destination node ID
5. `GET`
6. `/peer/v1/quic/term`
7. Lowercase SHA-256 hex of the empty body
8. Timestamp
9. Nonce (1–256 bytes)

Clock skew is limited to ±300 seconds. The HTTP and QUIC paths share nonce
tracking. Peer sessions may only subscribe to panes on the destination.
The server closes failed or timed-out authentication with an application
close. In multiplexed mode wait for the stream 0 Ack before opening other streams.
For example, `{"ok":true,"zstd":true,"events":true}` allows compressed
terminal data and an events stream. Omitting `zstd` in the request disables
compression. Client sessions receive `events:true`, peers receive
`events:false`. Treat a missing `events` field as false.

## Events stream

On UDP **:7421** with ALPN `axon-term-quic-v1`, continue on stream 0 after
the single-stream Ack. In multiplexed mode open one new bidirectional
events stream alongside up to 64 terminal tabs. Both modes use the same
protocol from `events.subscribe` through FIN. Each frame in either
direction is a four-byte unsigned big-endian length followed by exactly
that many bytes of uncompressed UTF-8 JSON. Handle fragmented and coalesced
reads. Send all four length bytes, including the leading `0x00`. Events
consume no terminal `streamId`. On new multiplexed streams the server uses
the first byte to distinguish JSON from terminal version `0x01`. Other
first bytes close only that stream.

| Frame | JSON bytes, excluding prefix |
| --- | --- |
| First client request, within 5 seconds | 1–8192 |
| Later client commands | 1–65,536 |
| Server messages | 1–4,194,304 |

Send the subscription, keep the write side open and wait for the reply.

```json
{"type":"events.subscribe","afterSeq":123,"deviceId":"iphone-1"}
{"type":"events.subscribed","latestSeq":125,"afterSeq":123}
```

`afterSeq` is a nonnegative signed 64-bit cursor. Omit it for live-only
delivery starting at the returned `latestSeq`. The reply echoes the effective
cursor. `deviceId` defaults to empty, accepts up to 128 UTF-8 bytes without
control characters and is trimmed. A nonempty ID starts in the foreground.
Send `{"type":"client.state","state":"background"}` or use
`"foreground"` on each transition to update push suppression.

A client that says which sessions it has open gets less about the others. Add
`"focus":["<sessionId>"]` to the subscription, `[]` when none is open. For
`/v1/ws` that is `&focus=<id>,<id>` with encoded IDs, and `&focus=` for none.
Send `{"type":"events.focus","sessionIds":["<id>"]}` on each change. A client
that never does gets every event. For one that does:

- `timeline.append` of a session that is not open comes only for the final
  answer of a turn and for assistant messages with attachments. Anything else
  is one `timeline.changed` with the `sessionId`, and no second one until the
  session was open.
- `session.upsert` of any session leaves out `backgroundTasks` when the list is
  the same as in the last one on this connection: keep the one you have. An
  empty list is sent as `[]`.
  After loading `/v1/bootstrap` again, open a new connection from its
  `latestSeq`: the snapshot can be older than what this one has sent already.
- `events.cursor` comes after many events that were left out. It has their last
  `seq` and nothing else. Store that number like the one of any event, or a
  reconnect may need `resync.required`. The numbers in between are never sent.

`{"seq":0,"type":"events.focused","payload":{"sessionIds":[...]}}` confirms a
change. Read the timeline of the session after it, so that nothing is missed in
between. An older Axon does not answer and sends everything.

More than 64 sessions or an ID over 256 bytes is refused in the subscription.
Later it is answered with
`{"seq":0,"type":"events.error","payload":{"code":"invalid_focus","message":"..."}}`,
and the list from before stays.

Replay after the cursor and subsequent live events use the same
`EventEnvelope` as `/v1/ws`. The optional `sessionId` is omitted when absent.
Send `{"type":"ping"}` for the current cursor in a `pong`.

```json
{"seq":124,"ts":"2026-12-23T12:00:00Z","type":"pane.read","sessionId":"s","payload":{"paneKey":"alpha:p"}}
{"seq":0,"ts":"2026-12-23T12:00:01Z","type":"pong","payload":{"latestSeq":125}}
{"seq":0,"ts":"2026-12-23T12:00:02Z","type":"resync.required","payload":{"afterSeq":125,"minRetainedSeq":0,"latestSeq":0}}
```

Persist the last applied positive sequence. On `resync.required` refresh
the snapshot and resume from its cursor. Send `{"type":"events.unsubscribe"}`
or FIN to release presence. Drain any in-flight frames and wait for the
server FIN. In single-stream mode the connection then closes. Reconnect
to subscribe again. Multiplexed clients may open another events stream
on the same connection after FIN. If a race returns
`duplicate_events_stream`, wait for the old stream's FIN
and retry. On shutdown the server tries to send
`{"type":"events.closing","reason":"daemon stopping"}` and FIN within 500 ms.
An admission error such as
`{"type":"events.error","code":"duplicate_events_stream","message":"duplicate events stream"}`
finishes only the rejected stream. Other codes are `forbidden` for peers
and `invalid_request` for malformed subscriptions or invalid fields.

On iOS use a standalone `NWConnection` and send `"singleStreamEvents":true`.
Allow 900 ms total for QUIC dial and authentication. If UDP fails,
authentication is rejected or times out, or the Ack lacks `events:true`,
open a TLS-verified `URLSessionWebSocketTask` with
`Authorization: Bearer <token>` at
`wss://alpha.example.ts.net:7420/v1/ws?after_seq=123&device_id=iphone-1`.
URL-encode the values and omit `after_seq` for live-only delivery. On iOS
explicitly encode a literal `+` in `device_id` as `%2B`. The server decodes
an unescaped `+` as a space.
WSS subscribes during upgrade. Read text envelopes immediately, send
state and ping as text JSON, and close the socket to unsubscribe.

In Rust, await `QuicTermClient::open_events(after_seq, device_id)` to reuse
an authenticated QUIC session. The returned `QuicEventsStream` exposes
`latest_seq` and `after_seq`. A closed session, a WSS-only client or a missing
events capability fails immediately. Otherwise the subscription handshake
has a 5-second timeout.

For independent dialing and fallback, await
`axon_mesh::quic::connect_events_prefer_quic(quic_addr, wss_events_url, token, after_seq, device_id)`
with a query-free WSS URL ending in `/v1/ws`. The opaque `EventsStream` offers
`is_quic()` and `cursors() -> Option<(i64, i64)>`. QUIC returns
`Some((latest_seq, after_seq))` from the ready frame. WSS returns `None`.
Both stream types support `recv()` for JSON messages, `send_client_state(bool)`,
`send_focus(&[&str])`, `ping()` and `unsubscribe()`. QUIC `unsubscribe().await` waits up to 5 seconds
for the server FIN after finishing the write side. On success the same
connection can immediately open another events stream.

## Tabs and framing

Each multiplexed QUIC connection permits only one active bidirectional stream per
absolute `paneKey`, with at most 64 active tab streams in total.
Assign strictly increasing nonzero application `streamId` values in stream
creation order. Never reuse IDs. Send a single Subscribe first, within
5 seconds. Keep that ID on every frame of the stream. Send Unsubscribe
before closing a tab. Do not finish its write side during normal use.

When a decoded first frame fails admission, the server sends Error
(`0x13`) with the submitted ID and finishes only that stream. Treat these
codes as protocol errors. Keep the QUIC connection and do not switch to WSS.

| Code | Cause and recovery |
| --- | --- |
| `duplicate_pane` | Another stream still holds this pane. After Unsubscribe, wait for the old stream to finish before reopening. If the streams raced, retry with a new ID after the old stream ends. |
| `invalid_stream_id` | The ID conflicts with stream creation order. Open a new stream with a fresh increasing ID. |
| `unexpected_frame` | The first frame was not Subscribe. Start a new stream with Subscribe. |
| `too_many_streams` | All 64 tab slots are occupied. Close a tab before subscribing again. |

Each tab needs an independent read loop and buffer. Accumulate exactly
12 bytes, validate version, type, flags, ID and length, then read the
declared number of bytes. Handle split and coalesced reads.

| Offset | Big-endian field |
| --- | --- |
| 0 | version u8 = 1 |
| 1 | frame type u8 |
| 2 | flags u16 |
| 4 | streamId u32 |
| 8 | payloadLen u32, at most 4 MiB |

Subscribe (`0x01`) uses a JSON payload such as
`{"paneKey":"alpha:p","cols":80,"rows":24,"isOwner":true}`. Wait for
StreamState (`0x12`) with `state=connected`, matching pane and instance,
`leaseGranted=true` and a positive `leaseGen` before enabling Input (`0x06`)
or Resize (`0x05`). Clear the lease on Pause (`0x03`), Resume (`0x04`),
disconnect or revocation. Resume needs a fresh ACK and snapshot. Apply
HydrateSnapshot (`0x10`) as one DEC 2026 update, then append Output
(`0x11`). Respect `exited` as terminal. Unsubscribe (`0x02`) leaves the
shim alive. See [the frame contract](../docs/DESIGN.md#73-data-plane-二进制终端流帧格式unix-socket--ws-binary-v1wsterm)
for the underlying encodings.

Only when negotiated, Output and HydrateSnapshot payloads of at least
1024 bytes may be sent compressed if smaller. Bit `0x08` marks one ordinary
Zstandard frame. The header stays uncompressed. The length counts compressed
bytes. Compress the entire payload, including the eight snapshot coordinate
bytes. Preserve all other flags. Reject unnegotiated compression, invalid
types, trailing bytes, malformed streams and windows over 4 MiB. Stream
decompression into a bounded buffer and reject byte 4,194,305 regardless
of advertised size. Clear bit `0x08`, restore the length and run normal
frame validation before rendering.

## WSS fallback

Use a short QUIC dial deadline (Rust uses 900 ms). Try resolved addresses
in order, sharing the remaining time among candidates so an unreachable
IPv6 address leaves time for IPv4. On unreachable UDP,
timeout or refusal open a TLS-verified `URLSessionWebSocketTask` at
`wss://alpha.example.ts.net:7420/v1/ws/term` with an
`Authorization: Bearer <token>` request header. Use one binary message
per plain TermFrame. There is no QUIC control prefix or Zstandard bit on WSS.

On unexpected QUIC stream loss freeze writes, clear the lease, report
`reconnecting` and discard partial frames and queued input. Subscribe on
WSS using the last dimensions confirmed by HydrateSnapshot, or the original
dimensions if no snapshot arrived. Never replay Input or Resize, even if a
write returned an error. Wait for a fresh grant and replace the display
from the new snapshot.

For a paused tab, subscribe with `isOwner=false` and immediately send Pause.
The shim fixes ownership eligibility at subscription time. When the user
resumes a tab that originally requested ownership, close the observer socket,
open a fresh WSS connection and Subscribe with `isOwner=true`. Wait for the
new ACK before writing. An observer can Resume on its existing socket.

A deliberate daemon stop or lost upstream peer sends its own
`reconnecting` state. Release the old tab and reconnect when available.
Authentication failures on WSS are final. Never downgrade to plaintext.

The Rust API is `axon_mesh::quic::connect_prefer_quic(udp_addr, wss_url, token, zstd)`.
Await `open_tab(id, subscribe)` on the returned client. Each independent
`TermTab` accepts `send(Payload)` and yields `recv() -> Result<TermFrame>`.
Continue receiving after a transport loss to drive the WSS resubscription.
