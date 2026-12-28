# ADR-0015: Server RPC port multiplexing

- Status: Accepted (2026-12-20, spike result)
- Date: 2026-12-20
- Spec: [04-compatibility.md](../spec/04-compatibility.md) (WIRE-001…003, WIRE-005, WIRE-006), [11-roadmap.md](../spec/11-roadmap.md) Phase 0 ("Consul RPC preamble/gRPC-on-RPC-port"), [12-decisions.md](../spec/12-decisions.md); ADR-0002 (openraft over an unsu stream type)

## Context

Every Consul server listens on one RPC port (8300) for client agents and other servers. The dialler sends
one type byte and the server dispatches on it (`docs/protocol/rpc.md` §1, §8.1): `0x04` a yamux session of
msgpack-RPC streams, `0x05` a snapshot, `0x08` internal gRPC (HTTP/2 with prior knowledge, §8.2), `0x03`
TLS and then an inner type byte, `0x01` Raft between Go servers. A mutual-TLS-capable server reads a first
byte above `0x09` as native TLS and dispatches on the negotiated ALPN name instead (§8.4). Bytes 0–9 are
Consul's, so that none collides with the first byte of a TLS record.

unsu must serve the same port for Go client agents and Go servers of other datacenters (WIRE-001…003), and
run its own openraft traffic over an unsu stream type there (ADR-0002). A Go server that tries to join an
unsu Raft group must be rejected with a clear error, and the reverse must fail as safely (WIRE-005).

## Decision

One tokio listener per server RPC port. It reads the first byte under one deadline that also covers the
TLS handshake and the inner byte (`limits.rpc_handshake_timeout`, default 5 s, rpc.md §8.1), then hands the
connection to its handler. A connection that is not served is closed at once and logged with its reason.

| First byte | unsu server |
|---|---|
| `0x04` | yamux session (`yamux` crate, server mode); msgpack-RPC on every stream, no per-stream type byte (rpc.md §1) |
| `0x05` | snapshot save or restore (rpc.md §6) |
| `0x08` | internal gRPC: the `tonic` services served by a `hyper` HTTP/2 connection on the same TCP stream |
| `0x03` | TLS (`rustls`, aws-lc-rs, DEP-5), then dispatch again on the inner byte; inner `0x03`, `0x07` or `0x16` is closed (TLS-in-TLS) |
| `0x16` | native TLS: the byte is not consumed; dispatch on the negotiated ALPN name (`consul/rpc-multi` = `0x04`, `consul/rpc-snapshot` = `0x05`, `consul/rpc-grpc` = `0x08`); no ALPN closes; an unknown name fails the handshake with alert 120 (as Consul, rpc.md §8.4) |
| **`0x55`** | **unsu openraft stream** (ADR-0002); inside `0x03` when TLS is on |
| **`0x56`** | **unsu: a snapshot save or restore that a server relays to its leader** (M4d-Q118, below); inside `0x03` when TLS is on |
| `0x01`, `0x09`; ALPN `consul/raft`, `consul/raft-forwarding` | closed: "Raft from a Consul (Go) server (...): unsu servers run openraft on type byte 0x55 and cannot share a Raft group with Go servers (WIRE-005)". The two ALPN names are negotiated only so that the close carries this reason |
| `0x07` | TLS without client verification, then msgpack-RPC with no inner byte, for `AutoEncrypt.Sign` and `AutoConfig.InitialConfiguration` only (rpc.md §8.4); built with auto-encrypt, closed until then |
| `0x00`, `0x02`, `0x06`, every other byte, EOF before the byte | closed, the byte in the log (`0x00` was never observed; `0x02` muxado is gone; `0x06` is a stream type) |

With `verify_incoming` set every plain type byte except `0x07` is refused, as Consul does (rpc.md §8.1);
unsu Raft then runs inside `0x03`. The ALPN names `consul/rpc-single`, `consul/rpc-gossip` and the two
`consul/wan-gossip/*` names are decided with WAN federation through mesh gateways, the only dialler of
native TLS (rpc.md §8.4).

### The Raft byte: `0x55`

- **Outside Consul's range.** 0–9 are Consul's type bytes; `0x01` is hashicorp/raft. A distinct byte lets
  unsu tell Go Raft from its own and log the WIRE-005 reason instead of a decode error.
- **Not a TLS record type.** `0x14`–`0x17` are TLS record types and `0x16` starts every TLS connection
  (native TLS is recognised by it). Bytes `0x80` and up are avoided as well: they are where SSLv2-style
  hellos and msgpack maps and arrays of other protocols start.
- **Away from the edge of Consul's range.** `0x0a`–`0x13` would sit next to Consul's bytes; `0x55` (ASCII
  `U`) is easy to spot in a capture and is not the first byte of an RFC 9110 method, the HTTP/2 preface
  (`P`) or an SSH banner.
- **What a Go Consul server does with it** (the reverse direction of WIRE-005).
  - *From rpc.md:* a Go server reaches its Raft handler only through type byte `0x01` or the ALPN name
    `consul/raft` (§1, §8.4). An unknown type byte, and an empty or unknown negotiated ALPN name, is
    offered to an enterprise hook, and Consul CE closes the connection (§8.1, §8.4). Observed on CE for
    `0x02` and for `0x16` on a server without TLS: closed at once, `unrecognized RPC byte: byte=2`,
    `byte=22` (§8.1, `rpc-port` `workload.log`). By that rule a CE server without TLS closes a plain `0x55`
    the same way (not observed for `0x55` itself).
  - *Reasoning, not observed:* a mutual-TLS-capable server reads any first byte above `0x09` as native TLS
    (§8.1); `0x55` is not a TLS record type, so the handshake fails and the connection is closed. Inside
    `0x03` the Go server dispatches on the inner byte, but whether its native-TLS peek applies there is not
    documented, so whether an inner `0x55` is handled as TLS-in-TLS or as an unknown byte is open. Either
    way, by the §1/§8.4 map, `0x55` cannot reach the Raft handler. What an Enterprise hook does with `0x55`
    is unknown.
  - Go client agents only dial servers and never see the byte.

### Calls that a server forwards: `0x56` and a suffix on `0x04` (added with M4d-3a)

A follower forwards to the *address* of its leader. A server that was rebuilt there with `bootstrap = true`
founds a Raft group of its own and leads it, and it would acknowledge writes that the cluster never sees. So
an unsu server names on each `0x04` call and each snapshot it forwards whom it is for (ruling M4d-Q118): its own Raft group ID, zeros
while it knows none, and the node ID of the leader, 16 bytes each, big-endian.

| Type byte | Where the two IDs are |
|---|---|
| `0x04` | behind the method name of each call: `KVS.Apply@` and 64 lower-case hex digits, the group first |
| `0x56` | the first 32 bytes; what follows is a `0x05` connection (rpc.md §6), but for the length of an archive (below) |

- The receiver checks them before it decodes the request. It answers `No cluster leader` and does nothing when
  the node ID is not its own, when both group IDs are known and differ, and when only the sender knows one. A
  sender without a group ID is served by the node it names: a joining server forwards before it learns the ID.
- A call without them is a client's and is served as in Consul. A `ServiceMethod` with an `@` that is not the
  suffix of a method unsu serves gets the texts of rpc.md §9.2, unchanged.
- They are no authentication.
- On `0x56` the length of the archive, 8 bytes, big-endian, comes before the archive (ruling M5-Q78, added
  with M5c): the end of the stream does not say whether the archive is whole. For a save the leader sends it
  behind its reply; a reply with an `Error` has none. For a restore the follower sends it behind the request
  header, and the leader restores only when exactly that many bytes came.
- `Status.*` calls between servers ask one server, whichever it is, and carry none. Nor does a relayed
  `TransferLeader` (`0x08`): it changes no data, and a leader that lost its group ID, which would have to
  refuse it, is helped by just that call (ruling M4d-Q95).
- `0x56` has the properties of `0x55` above: outside Consul's range, no TLS record type, closed by a Go server
  the same way. It is a byte of its own, as a `0x05` connection starts with a msgpack map that Go agents send
  and has no room for an ID in front.
- A server of an unsu version before this does not know the suffix or the byte: all servers upgrade together,
  as for the group ID on `0x55`.

### Difference to Consul

Consul (mutual-TLS capable) hands every first byte above `0x09` to TLS; unsu hands only `0x16` to TLS and
closes the rest as unknown bytes. A TLS client always starts with a handshake record (`0x16`), so no client
sees a difference; the log names the byte instead of a TLS error.

## Evidence

Spike: [`spikes/rpc-mux`](../../spikes/rpc-mux/README.md), `yamux` 0.14.1, `tonic` 0.14.11,
`hyper` 1.13.1, `rustls` 0.23.49 with aws-lc-rs, `tokio-rustls` 0.26.6, `rcgen` 0.14.12 (test CA generated
at run time, no keys committed), `kiyome-codec`/`kiyome-testkit` v0.1.5. Tests: `spikes/rpc-mux/tests/mux.rs`,
8 tests plus 2 unit tests of the frame counters, all passing; output in `spikes/rpc-mux/evidence.txt`
(`run.sh`).

- **Every recorded c2s stream replayed through the listener (11 connections):** the 9 of
  `fixtures/wire/rpc-port/consul-2.1.1/` and `conns/000`, `conns/001` of `fixtures/wire/rpc/consul-2.1.1/`.
  Routing: 4 yamux, 2 gRPC, 1 snapshot served; 2 Go Raft (`0x01`) closed with the WIRE-005 reason; 2
  `0x03` routed to TLS, whose handshake cannot finish with the recorded keys (test
  `replays_rpc_port_tls_captures`).
- **Full frame parsing, rpc.md §8.5 totals:** the handlers read 38 yamux frames c2s (10, 6 and 17
  msgpack-RPC calls; §8.3 gives 6 and 17) and 17 HTTP/2 frames with 2 gRPC messages; with the s2c files
  parsed offline, **74 yamux frames, 35 HTTP/2 frames and 6 gRPC messages**, per-type counts as in §8.5, no
  trailing bytes (`replays_rpc_port_captures`). TLS records offline: 44 c2s, 42 s2c, per-type as §8.5.
- **M3 counts:** `conns/000` 24 yamux frames c2s, 22 requests (header and body each); with the 21 response
  bodies the **43 bodies** of M5; `conns/001` a `SnapshotRequest` with `Op` 0, 44 bytes after the type byte
  (`replays_m3_connections`). The same `conns/000` session inside `0x03` + `0x04` and inside native TLS
  (`consul/rpc-multi`) gives the same counts; the snapshot request also arrives over `consul/rpc-snapshot`
  (`m3_session_inside_both_tls_forms`).
- **tonic client through the mux:** `grpc.health.v1.Health/Check` answers `SERVING` via `0x08`, via
  `0x03` + `0x08` and via native TLS `consul/rpc-grpc` (`tonic_client_through_0x08_and_both_tls_forms`).
  `0x55` reaches the Raft stub plain and inside `0x03` (`unsu_raft_byte_reaches_the_stub`).
- **20 failure cases close cleanly with a logged reason:** `0x01`, `0x09`, `0x02`, `0x00`, `0x06`, `0x0a`,
  `0xff`, EOF before the byte, `0x16` with TLS off, silence (timeout), `0x04` with `verify_incoming`, an
  untrusted client certificate (`0x03` and native), native TLS without ALPN, with `foo/bar` (alert 120),
  with `consul/raft`, `0x03` + inner `0x03`, `0x03` + inner `0x01`, `0x03` without a handshake, `0x03` with a
  handshake and no inner byte (`plain_failures_close_with_a_reason`, `tls_failures_close_with_a_reason`).
  After every connection tokio's alive-task count returns to its baseline (no leaked task or socket); no
  hang, no panic.
- **Cost** (release, loopback, one thread, 2000 connections each, Intel Core Ultra 7 265U): dispatch on a
  plain type byte 0.47 µs median (0.82 µs p99); `0x03` TLS and native TLS full handshakes 0.80 and 0.82 ms
  median, client CPU included. The first-byte dispatch is negligible next to TLS. Release binary of the
  spike: 8.2 MB.

## Consequences

- The server RPC listener (in `unsu-rpc`, or the shared rpc crate once it moves to kiyome-crates) is
  this dispatcher; the per-byte handlers are separate modules behind it.
- `0x55` is unsu's Raft type byte on the wire, fixed from Phase 1 on; changing it needs a new ADR and
  breaks mixed-version unsu clusters.
- WIRE-005 holds on both sides by construction: unsu closes `0x01`, `0x09`, `consul/raft` and
  `consul/raft-forwarding` with a clear reason; a Go server cannot reach its Raft handler with `0x55`.
  Open item for the protocol team: observe what a Go server does with `0x55` in three cases, plain, as
  first byte on a mutual-TLS-capable server, and as inner byte after `0x03` (TLS-in-TLS or unknown byte,
  and the log lines), and whether an Enterprise server's hook treats `0x55` differently from CE.
- The accept loop must survive accept errors (for example `EMFILE`): log, back off and keep listening.
  The spike's `serve` returns on the first accept error, which is acceptable only in a spike.
- One deadline covers the type byte, the handshake and the inner byte. Idle timeouts after dispatch
  (yamux keepalive, HTTP/2 pings) belong to the handlers and are not covered by the spike.
- `0x07`, `0x00` and the gossip and `rpc-single` ALPN names stay closed until a feature needs them;
  each is one row of the dispatch table.
- The internal gRPC server is `hyper` + `tonic` routes per connection, not `tonic::transport::Server`,
  because connections arrive already accepted and routed.

## Alternatives considered

- **Reuse `0x01` for openraft:** a Go server would read openraft frames as hashicorp/raft msgpack and fail
  with decode errors, and unsu could not tell a Go server from its own; WIRE-005 asks for a clear error.
- **A separate port for unsu Raft:** no collision question, but one more port to configure and open, and
  ADR-0002 already places Raft on the RPC port.
- **A byte in `0x0a`–`0x13`:** also read as native TLS by Consul and so equally safe, but adjacent to
  Consul's range.
- **Native TLS with an unsu ALPN name for Raft:** native TLS is used only through mesh gateways between
  datacenters (rpc.md §8.4); Raft stays inside a datacenter, where `0x03` is the norm.
- **Hand every byte above `0x09` to rustls, like Consul:** incompatible with a plain `0x55` unless `0x55`
  is checked first, so the rule would no longer be "above `0x09`" anyway; beyond that, the same outcome
  for every client and worse logs.
