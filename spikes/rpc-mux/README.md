# Spike: first-byte multiplexer on the server RPC port (ADR-0015)

Throwaway evidence crate, excluded from the workspace. A tokio listener that peeks the first byte of
each connection on the server RPC port and dispatches it, as `docs/protocol/rpc.md` §1 and §8 describe
(§8.4 for TLS). Facts come from `docs/protocol/` and the captures in `fixtures/wire/` only; no Consul
source was read.

Run from the repository root: `./spikes/rpc-mux/run.sh` writes `evidence.txt` (test output, then the
dispatch measurement). Separately: `./dev cargo test --manifest-path spikes/rpc-mux/Cargo.toml` and
`./dev cargo run --release --manifest-path spikes/rpc-mux/Cargo.toml`.

- `src/lib.rs`: `serve` (accept loop, one task per connection, logs every close with its reason),
  `serve_conn` (route under the handshake deadline, then the handler) and the handlers.
- `src/frames.rs`: frame counters (yamux, HTTP/2 with gRPC messages, TLS records) and `Tap`, which counts
  what a handler reads.
- `src/pki.rs`: a CA, server and client certificates generated at run time with `rcgen` (no keys committed).
- `tests/mux.rs`: the evidence; `src/main.rs`: the measurement.

## Dispatch

| First byte | Route | Handler in the spike |
|---|---|---|
| `0x04` | yamux | `yamux` 0.14.1 server session; each stream read to its end and decoded as msgpack-RPC values with `kiyome-codec` v0.1.5 |
| `0x05` | snapshot | reads the `SnapshotRequest` map (stub: no archive) |
| `0x08` | internal gRPC | `hyper` HTTP/2 server with `tonic` routes (the `tonic-health` service) on the same TCP stream |
| `0x55` | unsu openraft | stub that drains the stream |
| `0x03` | TLS (`rustls`, client certificate required), then the inner byte again | inner `0x04`, `0x05`, `0x08`, `0x55` as above; `0x03`, `0x07`, `0x16` closed (TLS-in-TLS) |
| `0x16` | native TLS (not consumed: it starts the ClientHello) | by ALPN: `consul/rpc-multi`, `consul/rpc-snapshot`, `consul/rpc-grpc`; `consul/raft` and `consul/raft-forwarding` are negotiated only to close with the WIRE-005 reason; no ALPN closes; other names fail the handshake (alert 120) |
| `0x01`, `0x09` | closed: Raft from a Go server (WIRE-005) | |
| anything else (`0x00`, `0x02`, `0x06`, `0x07`, other values), EOF before the byte | closed with the byte in the log | |

With `verify_incoming` every plain type byte is refused (`0x07` excepted, which the spike closes as
unknown). One deadline (300 ms in the tests, 5 s default in Consul) covers the first byte, the TLS
handshake and the inner byte.

## Results

All numbers from `tests/mux.rs` (8 tests, 1.2 s) and `evidence.txt`.

| Input | Through the listener | Asserted |
|---|---|---|
| `wire/rpc/.../conns/000` (M3, `0x04`) | yamux, served | 24 yamux frames c2s (2 SYN, streams 1 and 3), equal to an offline parse of the file; 22 request headers and 22 request bodies; with the 21 response bodies of `000.s2c` (testkit reader) the 43 bodies of M5 |
| `wire/rpc/.../conns/001` (M3, `0x05`) | snapshot, served | `SnapshotRequest` keys `AllowStale`, `Datacenter`, `Op`, `Token`; `Op` 0; 44 bytes after the type byte |
| `rpc-port` 3 × `0x04` | yamux, served | 11, 7 and 20 frames c2s (38), with 10, 6 and 17 calls (§8.3 counts 6 and 17); s2c offline 10, 7, 19 (36): **74 yamux frames** |
| `rpc-port` 2 × `0x08` | tonic, served | preface + 10 and 7 HTTP/2 frames c2s with the §8.5 per-type counts, 1 gRPC message each; s2c offline 10 and 8 frames, 3 and 1 messages: **35 HTTP/2 frames, 6 gRPC messages** |
| `rpc-port` 2 × `0x01` (Raft between Go servers) | closed, WIRE-005 reason | |
| `rpc-port` 2 × `0x03` (TLS) | TLS upgrade, handshake fails (recorded keys) | TLS records offline: 16 and 28 c2s, 15 and 27 s2c, per-type counts of §8.5 |
| `conns/000` inside `0x03` + `0x04` and inside native TLS `consul/rpc-multi` | yamux, served | same 24 frames and 22 calls as plain |
| `conns/001` inside native TLS `consul/rpc-snapshot` | snapshot, served | `Op` 0 |
| tonic `Health/Check` via `0x08`, `0x03`+`0x08`, native `consul/rpc-grpc` | gRPC, served | `SERVING`; 1 gRPC message read |
| `0x55` plain and inside `0x03` | Raft stub, served | payload bytes |

Every frame is counted, not only the first: the counter sees every byte the handler read, every file
ends on a frame boundary (no trailing bytes), and the totals equal rpc.md §8.5.

Failure cases (20), each a clean close with a logged reason. After every connection the test waits
until `tokio`'s count of alive tasks is back at its baseline (no leaked task, so no leaked socket); the
report must arrive within 10 s and a client that sent bytes must see the close within 10 s (no hang);
none panics:

| Case | Logged reason |
|---|---|
| `0x01` + Raft bytes, `0x09` | `Raft from a Consul (Go) server (type byte 0x01): unsu servers run openraft on type byte 0x55 and cannot share a Raft group with Go servers (WIRE-005)` |
| `0x02` | `unrecognized RPC byte 0x02 (muxado, no longer supported)` |
| `0x00`, `0x06`, `0x0a`, `0xff` | `unrecognized RPC byte 0x..` (with a note for `0x00` and `0x06`) |
| connect and close | `connection closed before the type byte` |
| connect and stay silent; `0x03` and silence; `0x03` + handshake, no inner byte | `no type byte or TLS handshake within 300ms` |
| `0x16` with TLS off | `TLS connection (byte 0x16) but TLS is not configured` |
| `0x04` with `verify_incoming` | `non-TLS connection (type byte 0x04) refused: verify_incoming is set` |
| untrusted client certificate, `0x03` and native | `TLS handshake failed: invalid peer certificate: BadSignature` |
| native TLS without ALPN | `native TLS without an ALPN protocol name` |
| native TLS, ALPN `foo/bar` | `TLS handshake failed: peer doesn't support any known protocol` (alert 120, as Consul) |
| native TLS, ALPN `consul/raft` | the WIRE-005 reason with `consul/raft` |
| `0x03` + inner `0x03` | `TLS-in-TLS refused (inner byte 0x03)` |
| `0x03` + inner `0x01` | the WIRE-005 reason |

## Dispatch cost

`cargo run --release`, 2000 connections per form, client and server on one tokio thread, loopback,
Intel Core Ultra 7 265U laptop. "Dispatch" is accept to handler start (`Report::routed_after`); TLS
forms are full handshakes (resumption off, P-256 certificates, aws-lc-rs) and include the client's
share of the CPU.

| Form | Dispatch median / p99 | Whole connection median / p99 |
|---|---|---|
| plain type byte (`0x55`) | 0.47 µs / 0.82 µs | 16 µs / 34 µs |
| `0x03` TLS + inner byte | 0.80 ms / 1.05 ms | 0.90 ms / 1.19 ms |
| native TLS, ALPN | 0.82 ms / 0.98 ms | 0.91 ms / 1.11 ms |

The first-byte dispatch is one `peek` and one 1-byte `read`: under a microsecond, nothing next to the
TLS handshake. Release binary of `src/main.rs` (tokio, rustls/aws-lc-rs, hyper, tonic, yamux): 8.2 MB.

## Findings

- `yamux` 0.14.1 in server mode accepts the Go yamux sessions of every capture (stream opened by a window
  update with SYN and delta 0); with its default `read_after_close` the streams keep their data after
  the client's EOF.
- `hyper`'s HTTP/2 server accepts the recorded Go gRPC client byte streams, including PING ACKs for pings
  it never sent, and `tonic` answers the unknown `Subscribe` and `GenerateToken` methods as unimplemented.
- `rustls` negotiates no ALPN when the client offers none and fails with alert 120 when it offers only
  unknown names: both behaviours rpc.md §8.4 reports for Consul.
- rustls 0.23.49 deprecates `ServerConfig::builder()`; the spike passes the aws-lc-rs provider explicitly.
- Not built: `0x00`, `0x07` (auto-encrypt and auto-config), the `wan-gossip`, `rpc-gossip` and
  `rpc-single` ALPN names, answers to msgpack-RPC requests, snapshot streaming, the openraft transport,
  idle timeouts after dispatch.
