# QUIC terminal transport for Tailscale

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

Use [Network.framework multiplexing](https://developer.apple.com/videos/play/wwdc2021/10094/)
with one `NWMultiplexGroup` for the tailnet endpoint, one `NWConnectionGroup`
and a fresh `NWConnection(from: group)` for each client-initiated bidirectional
stream. Use the certificate DNS name as the endpoint host. Preserve normal
trust and hostname checks. Configure these [QUIC options](https://developer.apple.com/documentation/network/nwprotocolquic/options)
on the group before starting it.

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
Finish the write side and read a reply with the same framing. The token is
the raw bearer secret. Never log these messages.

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
close. Only after receiving `{"ok":true,"zstd":true}` or
`{"ok":true,"zstd":false}` may the client open tab streams. Omitting the
request's `zstd` field defaults to false.

## Tabs and framing

Each QUIC connection permits only one active bidirectional stream per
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
