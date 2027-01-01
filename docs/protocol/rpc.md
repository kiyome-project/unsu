# Consul RPC wire protocol

Status: 2027-01-01 (section 9.23 is new: a stale KV read without a token under the default policy `deny`). M5c, 2026-12-26 (section 6: a restore through a follower whose HTTP body ends early; 9.17 r: more texts of refused archives). M5 task 1, 2026-12-25 (sections 9.20 and 9.21 are new, observed on 2.1.1: the deadline of a stalled request, the Serf LAN and WAN bind addresses in the advertised addresses, and a client agent with `use_streaming_backend = false`; section 9.9 gains the first streams refused). M4d-2 task 18b, 2026-12-23 (section 9.17 (v) points to the limits on node and service metadata, `http-api.md` 4.3.1). M4d-2 task 16, 2026-12-23 (section 9.19 gains the `LastContact` forms of one second or more and of a server that has never heard from a leader, observed on 2.1.1). M4d task 1, 2026-12-23 (section 9.19 is new, observed on 2.1.1: `Status.RaftStats`; section 8.7 gains what a Go leader does with a server it cannot replicate to). M4c-2b2 task 31, 2026-12-22 (section 9.18 is new, observed on 2.1.1: a client agent's streaming health reads against a server whose `0x08` refuses `Subscribe`, with no fallback to `Health.ServiceNodes`; sections 7, 9.8 and 9.9 updated). M4c-2b task 20, 2026-12-22 (section 9.17 is new, observed on 2.1.1: coordinates over RPC, Raft peer removal, operator reads with blocking options, refused `0x05` restores and the save index, `Filter` and read options of catalog and health reads, the `Source` order, catalog write refusals, `Operator.ServerHealth` and a follower's autopilot entry; sections 7, 9.8 and 9.9 updated). M4c-2 task 14, 2026-12-22 (section 9.16 is new, observed on 2.1.1: query meta by consistency mode, an empty or missing `Datacenter`, no size checks on the RPC write path, `Filter` ignored by KV and session reads, `Session.Apply` and `KVS.Apply` refusals, the `Operator.AutopilotState` reply, `Operator.RaftGetConfiguration` indexes; sections 7, 9.8 and 9.9 updated). M4c task 1, 2026-12-22 (sections 9.10 to 9.15 are new, observed on 2.1.1: the index after a restore, the `0x05` stream with `AllowStale`, on a follower, without a leader and with a long header, the prefixes of state refusals, `Operator.FeatureGateGet`, the `TransferLeader` success reply, the order of `Status.Peers`; sections 5.1, 6, 7, 9.8 and 9.9 updated). Phase 1 M4a, 2026-12-21 (task 4: section 9 is new, the server-side rules observed on 2.1.1: error replies of the RPC layer, no leader and `rpc_hold_timeout`, forwarding, blocking over RPC, a client agent's streams, the restore half-close; sections 6 and 7 updated. M2 task 7: section 5.1 maps every Phase 1 HTTP route to its RPC method from a new capture, section 3.1 is an observed error reply, section 4 settles floats, section 6 gains an observed snapshot restore, section 8.7 is the first byte `0x55`; the rest keeps its Phase 0 draft text of 2026-12-20). Covers connection types, yamux multiplexing, msgpack-RPC framing, codec settings, the methods seen in one client agent to server capture, the snapshot stream connection, and (section 8, M6) what else arrives on the server RPC port: internal gRPC (`0x08`), server-to-server connections, `0x03` TLS and native TLS with ALPN. Per-method schemas beyond the observed field names, blocking-query behaviour, the Raft transport framing and the gossip stream type are *open* (marked below).

## Sources (CR-1)

| Source | Licence | Used for |
|---|---|---|
| Recording of a Consul 2.1.1 client agent to server connection through a TCP proxy, `fixtures/wire/rpc/consul-2.1.1/` (`conns/000.*`, `conns/001.*`, `snapshot.snap`, `workload.log`, `PROVENANCE`; image `docker.io/hashicorp/consul:2.1.1@sha256:a88c5e1c766c8060c70310127b045ab9073b97e7bbeb81da63906c8e23738e04`) | observed | Every "observed" fact: framing, field names, values, integer and string encodings |
| `/bin/consul` of the pinned 2.1.1 image, build info only. Reproduce: `podman create --name c <image>`, `podman cp c:/bin/consul ./consul`, `./dev go version -m ./consul` (run twice, same result: go1.26.11) | observed | Module versions in section 3 |
| `hashicorp/yamux` `spec.md` | MPL-2.0 | Frame header layout in section 2, cross-checked against the capture |
| `hashicorp/consul` at tag v1.16.1 (MPL-2.0 per `docs/protocol/licenses.md`): `agent/pool/conn.go`, `agent/pool/pool.go`, `agent/consul/rpc.go`, `agent/consul/snapshot_endpoint.go`, `agent/structs/snapshot.go`, `agent/structs/structs.go`, `agent/structs/txn.go`, `agent/consul/catalog_endpoint.go`, `agent/consul/health_endpoint.go`, `agent/consul/kvs_endpoint.go`, `agent/consul/session_endpoint.go`, `agent/consul/txn_endpoint.go`, `go.mod` | MPL-2.0 | Connection type bytes, dispatch rules, yamux use, codec handle, snapshot connection flow, endpoint method signatures, struct names and field lists |
| `hashicorp/consul-net-rpc` at `156cfab66a69` (the module version `go.mod` of v1.16.1 requires), `net-rpc-msgpackrpc/codec.go`. Nearest `LICENSE`: `net-rpc-msgpackrpc/LICENSE.md` (opened: MIT, "Copyright (c) 2013 HashiCorp, Inc."). Repo root `LICENSE` (opened): MPL-2.0. The vendored `go-msgpack/LICENSE` (opened, header and clauses): BSD-3-Clause, "Copyright (c) 2012, 2013 Ugorji Nwoke"; no file under `go-msgpack/` was read | MIT | Request/response framing: header then body, buffered writes |
| Recording of the server RPC port of a three-server cluster with one client agent and of a TLS cluster, `fixtures/wire/rpc-port/consul-2.1.1/` (`plain/*/NNN.*`, `tls/*/NNN.*`, `workload.log` with the probe results and server log lines, `PROVENANCE`; same image) | observed | Every fact marked "observed (`rpc-port`)" in section 8 |
| `hashicorp/consul` at tag v1.16.1 (MPL-2.0): `agent/pool/peek.go`, `agent/consul/raft_rpc.go`, `agent/consul/server.go` (internal gRPC registration, `newGRPCHandlerFromConfig`), `agent/grpc-internal/client.go`, `agent/grpc-internal/handler.go`, `tlsutil/config.go`, `agent/rpcclient/health/health.go` (each opened file carries `SPDX-License-Identifier: MPL-2.0`) | MPL-2.0 | Section 8: dispatch order, TLS and ALPN rules, gRPC dialer, which side writes which byte |
| Public agent configuration reference, <https://developer.hashicorp.com/consul/docs/reference/agent/configuration-file/general> (v2.1.x, read 2026-12-20): `use_streaming_backend`, `rpc.enable_streaming`, `limits.rpc_handshake_timeout` | public docs | Section 8: when a client agent uses gRPC; the first-byte timeout |
| ronin `docs/protocol/rpc.md` at commit fc89c6f (Nomad 2.0.7 capture, Phase 0 codec spike; `git -C ../ronin show fc89c6f:docs/protocol/rpc.md`) | project document | Structural model; the codec comparison in section 4 |
| Recording of the same client agent to server path with a Phase 1 workload, `fixtures/wire/rpc/consul-2.1.1-phase1/` (`conns/000.*` msgpack-RPC, `conns/001.*` snapshot save, `conns/002.*` snapshot restore, `direct/000.*` internal gRPC, `workload.log`, `PROVENANCE`; same image, recorded by `fixtures/wire/capture.sh phase1`, twice) | observed | Section 5.1, the error reply in section 3.1, floats in section 4, the restore in section 6 |
| Probe log `fixtures/wire/rpc-port/consul-2.1.1/probe-0x55.log` (`fixtures/wire/capture-rpc-port.sh probe55`, `fixtures/wire/probe-0x55.py`; same image, run twice) | observed | Section 8.7 |
| `hashicorp/consul` at tag v1.16.1 (MPL-2.0, each file carries `SPDX-License-Identifier: MPL-2.0`): `agent/consul/{status,catalog,health,kvs,session,txn,coordinate,prepared_query,operator_raft,operator_autopilot}_endpoint.go` (method signatures only), `agent/structs/{structs,prepared_query,operator,txn}.go` (field lists of the request and reply structs), `proto/private/pboperator/operator.proto` | MPL-2.0 | Section 5.1: struct names, and the comparison of the observed field names with the v1.16.1 fields |
| Go standard library, vendored `golang.org/x/net/http2/hpack` Huffman tables (`tables.go`, BSD-3-Clause, read from the dev image's Go tree) | BSD-3-Clause | Decoding the Huffman strings of the recorded gRPC headers (section 5.1) |
| Black-box probes of 2.1.1 servers on a private `--internal` network, 2026-12-21: `fixtures/wire/rpc-port/rpc_probe.py` (own msgpack and yamux code, Python standard library), `rpc-behaviour.sh`, output in `fixtures/wire/rpc-port/consul-2.1.1/rpc-behaviour/` (runs `errors-E1/E2`, `L-limits-*`, `S-slow-*`, `A0` to `A7`, `B-long-*`, `B2` to `B6`, `E-restore*`; same image) | observed | Section 9 (9.2, 9.3, 9.5, 9.7) |
| Black-box probes and recordings of 2.1.1, M4c task 1, 2026-12-22: `fixtures/wire/rpc-port/consul-2.1.1/rpc-behaviour/m4c-probes.sh` (drives the runs), `m4c_probe.py` (own `0x05` client and a msgpack-RPC relay stub, on top of `rpc_probe.py`), `m4c_h2dec.go` (HTTP/2 frame reader that runs the hpack package vendored in the dev image's Go tree, BSD-3-Clause, as row "Go standard library" above; the package was executed, not read), output `M4c-a-*`, `M4c-b-*`, `M4c-c-*`, `M4c-d-*`, `M4c-ef-*` in the same directory (same image, each item run twice); M4c-2 task 14 extends both scripts (`meta`, `sized` and `conns` scenarios of `m4c_probe.py`, the last a decoder of a recorded connection) and adds `M4c-g-*` to `M4c-n-*`; M4c-2b task 20 adds the `firstleader`, `order`, `typedcalls`, `block` and `mkbad` scenarios (the last builds damaged archives from `rpc/consul-2.1.1-phase1/snapshot.snap`) and `M4c-o-*` to `M4c-w-*`; M4c-2b2 task 31 adds `m4c_h2stub.go` (an HTTP/2 stub for `0x08`, Go standard library only, built in the dev image), the optional H2 argument of the `stub` scenario and `M4c-x-*` | observed | Sections 9.10 to 9.18 |
| Recordings on the accepting server of a client agent's and a follower's connections, three runs: `fixtures/wire/rpc-port/capture-forwarding.sh`, `tapproxy.py` (timestamping recorder), `decode_tap.py`, `storm_stats.py`, decoded output in `fixtures/wire/rpc-port/consul-2.1.1/forwarding*/` (same image) | observed | Section 9 (9.4, 9.5 mapping of `wait`, 9.6) |
| Black-box runs of 2.1.1, M4d task 1, 2026-12-23: `fixtures/server/m4d/` (`run.sh` drives them; `m4d_probe.py` on top of `rpc_probe.py` and `m4c_probe.py`; the `mimic/` program, a `kiyome-gossip` pool; output in `logs/`; `PROVENANCE`). Three podman `--internal` networks `10.89.250.0/24`, `10.89.251.0/24`, `10.89.252.0/24`, static addresses, nothing published | observed | Sections 8.7 (the Go leader's side) and 9.19 |

Section 9 rests on observation only: no Consul, `net/rpc`, yamux or msgpack source was read for it, so it adds no licence row. Nothing at v2.1.1 outside the captures, the probes and the binary's build info was read. The v1.16.1 structs are a base: the 2.1.1 wire shape was checked against the capture, and every difference is listed in section 5.

## 1. Connection types by first byte

A client opens a TCP connection to the server RPC port (8300 in the reference cluster) and sends one type byte. The values come from v1.16.1; 2.1.1 observed `0x01`, `0x02` (rejected), `0x03`, `0x04`, `0x05` and `0x08`, and native TLS (section 8).

| Byte | Name | Meaning | Status |
|---|---|---|---|
| `0x00` | RPCConsul | Plain msgpack-RPC on the raw connection | from v1.16.1; not observed |
| `0x01` | RPCRaft | Raft transport | **observed** between servers (`rpc-port`, section 8.3); framing after the byte *open* |
| `0x02` | RPCMultiplex | Old muxado multiplexing, no longer supported | from v1.16.1; **observed** rejected: closed at once, "unrecognized RPC byte" (section 8.1) |
| `0x03` | RPCTLS | TLS upgrade, then another type byte inside TLS | **observed** from a client agent (`rpc-port` `tls/`); inner byte from v1.16.1 (section 8.4) |
| `0x04` | RPCMultiplexV2 | yamux session carrying msgpack-RPC streams | **observed** (`conns/000`) |
| `0x05` | RPCSnapshot | One snapshot save or restore per connection | **observed** (`conns/001`) |
| `0x06` | RPCGossip | Stream-level only: not a connection type. Inside a `0x04` session a stream starting with `0x06` is routed to a gossip handler; in v1.16.1 that handler is enterprise code and CE closes the stream and logs an unrecognised RPC byte. Its native-TLS counterpart `consul/rpc-gossip` is negotiated by 2.1.1 CE and then discarded (observed, section 8.4). The config key `connect.enable_mesh_gateway_wan_federation` exists in CE (`config.md`) | from v1.16.1 (`agent/consul/rpc.go`); not observed |
| `0x07` | RPCTLSInsecure | Like `0x03` but incoming-verify is disabled for that call; used for `AutoEncrypt.Sign` and `AutoConfig.InitialConfiguration` (section 8.4) | from v1.16.1; not observed |
| `0x08` | RPCGRPC | Internal gRPC: HTTP/2 with prior knowledge, cleartext after the byte | **observed** client agent to server and server to server (section 8.2) |
| `0x09` | RPCRaftForwarding | Raft forwarding | from v1.16.1; not observed (its ALPN name is negotiated, section 8.4) |
| `0x55` | (none) | Not a Consul type: the unsu Raft stream (ADR-0015) | **observed** on a Go 2.1.1 server: never accepted, closed with "unrecognized RPC byte" or a TLS handshake error, nothing sent back (section 8.7) |

Values 0 to 9 are reserved so that they never collide with the first byte of a TLS record; a server with mutual-TLS capability peeks the first byte to tell native TLS from a type byte (v1.16.1). Native TLS with ALPN names: section 8.4.

Inside a `0x04` session the server peeks the first byte of every accepted stream. A first byte of `0x06` routes the stream to gossip; anything else is treated as plain msgpack-RPC (v1.16.1). Consequently a msgpack-RPC stream carries **no type byte**: observed, the first payload byte of both streams is `0x82`, the start of the request header map.

## 2. yamux (type 0x04)

After the type byte both directions carry yamux frames (observed; yamux `spec.md`). Header: 12 bytes, big-endian.

| Field | Size | Values |
|---|---|---|
| version | 1 | 0 |
| type | 1 | 0 data, 1 window update, 2 ping, 3 go away |
| flags | 2 | 1 SYN, 2 ACK, 4 FIN, 8 RST |
| stream ID | 4 | odd: client-opened; 0 for session-level ping and go away |
| length | 4 | data: payload size; window update: window delta; ping: opaque value; go away: reason |

Observed: the client opens streams 1 and 3 with a window-update frame carrying SYN and delta 0; the server answers each with a window-update frame carrying ACK and delta 0. After that only data frames (type 0, flags 0) appear. No ping, go away, FIN or RST frame occurred in the capture. The first data frame of a stream follows the SYN directly.

This capture contains client-to-server calls only; the server opened no streams. Server-opened calls to a client agent are *open*.

Streams are reused for sequential calls and are not one-per-call: 20 calls ran over stream 1 and 2 over stream 3 (22 requests in all). The client agent keeps a separate stream for its blocking query: stream 3 carried two `Operator.FeatureGateGet` requests, the first answered at once (index 8), the second sent with `MinQueryIndex` 8 and `MaxQueryTime` 60 s and unanswered when the capture ended. `Seq` is one counter for the whole session: 1 on stream 1, 2 and 3 on stream 3, 4 to 22 on stream 1. Idle-stream reuse (at most 32 kept), the number of concurrent streams, and the keepalive pings every 30 s: section 9.4 and 9.6.

## 3. msgpack-RPC framing

Each call is a request header value followed immediately by a request body value; each response is a response header followed by a body. Values are consecutive msgpack objects with no length prefix (observed; `net-rpc-msgpackrpc` codec writes header and body, then flushes).

| Message | Header (map) | Body |
|---|---|---|
| Request | `Seq` (uint), `ServiceMethod` (string) | The request struct (map) |
| Response | `Error` (string, empty on success), `Seq`, `ServiceMethod` | The reply value; on an error the body is an empty map (section 3.1) |

Header keys are sorted byte-wise, so the response header writes `Error` first. The body of a reply may be a map (struct), a bool (`KVS.Apply`), a string (`Session.Apply`), or an empty map `0x80` (`Catalog.Register`, `Catalog.Deregister`).

### 3.1 Error reply (observed, `rpc/consul-2.1.1-phase1`)

Three error replies were captured (`PreparedQuery.Get` of an unknown query ID; `Operator.RaftRemovePeerByID` and `Operator.RaftRemovePeerByAddress` with an ID or address that is not in the Raft configuration). In each, the response header carries a non-empty `Error` string and the body that follows is the **empty map `0x80`**, even for a method whose success reply is a large struct (`PreparedQuery.Get`). The first, as bytes: `83 a5 "Error" af "Query not found" a3 "Seq" 46 ad "ServiceMethod" b1 "PreparedQuery.Get" 80` (Seq 70 in the committed run; header keys stay sorted, section 3). The yamux stream stays open and carries the next call. The `Error` text is the bare message *of a leader's reply* (a follower's forwarded reply adds `rpc error making call: `, section 9.4); the HTTP answer of the same call adds the prefix `rpc error making call: ` (`workload.log`: 404 `rpc error making call: Query not found`; 500 for the two Raft removals). A "not found" that is not an error is a normal reply: `Session.Renew` of an unknown ID has an empty `Error` and `Sessions` nil (HTTP 404), and `KVS.Get` of a missing key has `Entries` nil.

`POST /v1/operator/raft/transfer-leader` is not a msgpack-RPC call (section 5.1); its failures are gRPC statuses.

Errors of the RPC layer itself (unknown service or method, ill-formed `ServiceMethod`, undecodable header or body) and whether the stream stays open: section 9.2.

Build info of the 2.1.1 binary (`go version -m`, Go go1.26.11): `github.com/hashicorp/yamux v0.1.2`, `github.com/hashicorp/go-msgpack/v2 v2.1.5`, `github.com/hashicorp/consul-net-rpc v0.0.0-20260422052036-0160352460d6`. v1.16.1 required yamux `v0.0.0-20211028200310-0bc27b27de87` and consul-net-rpc `v0.0.0-20221205195236-156cfab66a69` (with its own `go-msgpack/codec`).

## 4. Codec settings compared with ronin's `rpc.md` section 3 (commit fc89c6f)

The decoding handle in v1.16.1 sets only: raw msgpack strings decode as strings (`RawToString`), and untyped maps decode as `map[string]interface{}`. Encoding settings are defaults. Observed over all 43 header-plus-body messages of `conns/000` (22 requests, 21 responses; the 24 client and 23 server yamux frames include window updates and the unanswered blocking request):

| Topic | Consul 2.1.1 (observed) | Versus ronin (Nomad 2.0.7) |
|---|---|---|
| Strings | Old-spec raw: fixraw `a0`-`bf`, raw16 `da` (12 times). No `d9` (str8), no `c4`-`c6` (bin), no ext | Same |
| Byte slices (`DirEnt.Value`) | Written as raw strings (`world` is `a5 ...`); nil is `c0` | Not covered by ronin |
| Unsigned integers | Not observed: no unsigned field above 127 occurs (all indexes are fixint, no `cc`). Rule assumed from ronin: smallest unsigned form | Not observed; ronin rule |
| Positive signed integers | **Unsigned forms** (signedness inferred from the v1.16.1 field types: `Port` is `int`, the others `time.Duration`; 2.1.1 types not read): `Port` 8080 is `cd 1f 90`; `MaxStaleDuration` 2 s (int64 ns) is `ce`; `MaxQueryTime` 60 s and `LockDelay` 15 s are `cf` | **Different.** ronin: signed positive above 127 takes the smallest signed form (300 is `d1 01 2c`). Not observed here: negative integers, so the signed form for negatives is *open* |
| Floats | **float64** (`cb` plus 8 big-endian bytes), observed in `Coordinate.Update` (`Coord` {`Adjustment`, `Error`, `Height`, `Vec`: list of 8}): `Error` 1.5 is `cb 3f f8 00 00 00 00 00 00`, `Height` 0.0001 is `cb 3f 1a 36 e2 eb 1c 43 2d` (`rpc/consul-2.1.1-phase1`). No float32 seen | *open*: ronin's capture had none |
| `time.Time` | 15-byte binary form as a raw string (`af`): `01`, int64 seconds since year 1, int32 nanoseconds, int16 offset (`ffff` = UTC); observed in the snapshot, `snapshot.md` section 6. No RPC message in the capture carries one | ronin: 15-byte binary form; same size, layout equality not compared byte by byte |
| Durations | int64 nanoseconds (`MaxQueryTime` 60e9, `LockDelay` 15e9) | Same |
| Struct encoding | Map keyed by field name, keys in byte-wise sorted order; all struct maps sorted (e.g. `APIGateway` before `AllowNotModifiedResponse`) | Same |
| Nil pointers, slices, maps | `c0`. A nil `Header`, `Checks`, `Service`, `Ops` entry member is `c0`; an empty non-nil `TaggedAddresses` is `80` | Same for nil |
| Go maps (`TaggedAddresses`, `Meta`, `NodeMeta`, `Services` reply) | Random iteration order: three `TaggedAddresses` maps and the `Services` reply were unsorted (151 maps checked, 4 unsorted) | Same |
| Array/map sizes | fixarray/fixmap up to 15 entries, then `de` (16-bit map). 21 `de` maps seen; `dc` (16-bit array) never observed | Not covered by ronin |
| Embedded struct promotion | Embedded structs (`QueryMeta`, `QueryOptions`, `WriteRequest`) are flattened into the parent map (observed in every reply: `Index`, `KnownLeader`, ... beside the payload field) | Same idea; ronin's duplicate-key case did not occur here (*open*) |
| Nil embedded struct pointer: promoted fields still written | Not observed | ronin: observed; *open* for Consul |
| Nil values inside maps | Not observed | ronin: observed; *open* for Consul |
| raw32 `db` strings | Not observed (longest string uses raw16) | ronin: same rule; *open* |
| Streams | Header and body are separate values on one yamux stream | Same layout; Consul has no stream-type byte (section 1) |
| Header field names | `Seq`, `ServiceMethod` (+ `Error`) | Same |

Unlike ronin's capture, Consul writes **unsigned** forms for positive Go integers, so a decoder that re-encodes ronin-style (signed forms for positive values) would not be byte-identical. Whether the difference is the fork `consul-net-rpc/go-msgpack` or its handle settings is *open* (no 2.1.1 source was read).

## 5. Methods observed

All on `conns/000`. Datacenter in the capture: `unsu-ref`. Request/response field names are as observed; the Go struct is from v1.16.1 (`agent/structs`) unless noted. "Agent" means the client agent's own background sync; "workload" means triggered by `workload.log`.

| Method | Seen from | Request struct | Reply struct | Notes |
|---|---|---|---|---|
| `Catalog.NodeServiceList` | agent (Seq 1, 6) | `NodeSpecificRequest` | `IndexedNodeServiceList` | Request: `Node`, `Datacenter`, `AllowStale` true, `MaxStaleDuration` 2 s, `MergeCentralConfig`, `PeerName`, `Token`, `Filter`, ... Reply: `NodeServices` {`Node`, `Services`} plus query meta |
| `Health.NodeChecks` | agent (Seq 4, 7) | `NodeSpecificRequest` | `IndexedHealthChecks` | Reply `HealthChecks`: list of checks (`CheckID`, `Definition`, `Node`, `Output`, `ServiceID`, `Status`, ...) |
| `Catalog.Register` | agent (5, 12) | `RegisterRequest` | `struct{}` (empty map) | Node: `Address`, `ID`, `Node`, `NodeMeta`, `TaggedAddresses`, `Service`, `Check`, `Checks`, `SkipNodeUpdate`, `Locality`, `PeerName`, `Token`, `CreateIndex`, `ModifyIndex`. On service sync `Service` is a map and `Check` a map |
| `Catalog.Deregister` | agent (21) | `DeregisterRequest` | `struct{}` | `Node`, `ServiceID`, `CheckID`, `Datacenter`, `PeerName`, `Token` |
| `Catalog.ListServices` | workload (13, 22) | `DCSpecificRequest` | `IndexedServices` | Reply `Services`: map service name to tag list |
| `Health.ServiceNodes` | workload (14) | `ServiceSpecificRequest` | `IndexedCheckServiceNodes` | Reply `Nodes`: list of {`Node`, `Service`, `Checks`}. Request has extra fields in 2.1.1, see below |
| `KVS.Apply` | workload (8, 11, 16, 18) | `KVSRequest` | `bool` | `Op` strings seen: `set`, `delete`, `lock`, `unlock`; `DirEnt` {`CreateIndex`, `Flags`, `Key`, `LockIndex`, `ModifyIndex`, `Session`, `Value`}. Reply `false` for set and delete, `true` for lock and unlock (the HTTP `PUT`/`DELETE` of the same operations answer `true`: `http-api.md` KV section) |
| `KVS.Get` | workload (9, 17) | `KeyRequest` | `IndexedDirEntries` | `Key`; reply `Entries` list of DirEntry |
| `KVS.List` | workload (10) | `KeyRequest` | `IndexedDirEntries` | `Key` is the prefix (`capture/`) |
| `Session.Apply` | workload (15, 19) | `SessionRequest` | `string` | `Op` `create` / `destroy`; `Session` {`Behavior`, `Checks`, `CreateIndex`, `ID`, `LockDelay`, `ModifyIndex`, `Name`, `Node`, `NodeChecks`, `ServiceChecks`, `TTL`}. Reply on create is the new session ID; on destroy `""` |
| `Txn.Read` | 9.22 | `TxnReadRequest` | `TxnReadResponse` | A transaction that writes nothing. `Ops` as in `Txn.Apply`, and the query options |
| `Txn.Apply` | workload (20) | `TxnRequest` | `TxnResponse` | `Ops`: list of {`Check`, `Intention`, `KV` {`DirEnt`, `Verb`}, `Node`, `Service`, `Session`}; `Verb` seen: `set`, `get`, `delete`. Reply `Results` list of {`Check`, `KV`, `Node`, `Service`}, `Errors` nil |
| `Operator.FeatureGateGet` | agent, stream 3 (2, 3) | *not in v1.16.1* | *not in v1.16.1* | New in the 2.x line (*open*: struct names). Request fields: the query options plus `Name`, `Node`, `NodeMetaFilters`, `Source`. Reply `Features`: list of {`BeforeMinimumVersion`, `DefaultEnabled`, `Description`, `DesiredEnabled`, `EffectiveEnabled`, `Eligible`, `MinVersion`, `Name`, `Owner`, `PolicyIndex`, `Reason`, `Source`, `Stage`, `StatusIndex`} plus query meta and `Uninitialized`. Two features listed: `api-gateway-upstream-routing`, `localized-dns` (both `Stage` experimental, `EffectiveEnabled` false) |

Query meta fields in every read reply (`QueryMeta` flattened): `Index`, `LastContact`, `KnownLeader`, `ConsistencyLevel`, `NotModified`, `Backend`, `ResultsFilteredByACLs`. Query options in every read request (`QueryOptions` flattened): `Token`, `MinQueryIndex`, `MaxQueryTime`, `AllowStale`, `RequireConsistent`, `UseCache`, `MaxAge`, `StaleIfError`, `MaxStaleDuration`, `MustRevalidate`, `Filter`, `AllowNotModifiedResponse`. Write requests carry `Datacenter` and `Token`.

Differences between v1.16.1 field lists and the 2.1.1 capture:

| Struct | Extra field(s) seen in 2.1.1 |
|---|---|
| `ServiceSpecificRequest` (`Health.ServiceNodes`) | `APIGateway`, `HealthFilterType` (value 2 for `passing=true`), `PortName`, `SamenessGroup` |
| `Operator.FeatureGateGet` reply | whole method new (`Uninitialized` is not in v1.16.1 `QueryMeta`) |

Every other request and reply field set matched v1.16.1 exactly (checked by name for all structs in the table above, including `DirEntry`, `Session`, `TxnOp`, `TxnResult`, `TxnKVOp`). Embedded and nested payloads (`Service`, `HealthCheck`, `CheckDefinition`, `NodeService`) have their own field lists in `conns/000`; they are the input to the schema work, not repeated here. The schema (`schema/consul-2.1.1.toml`) compares them with v1.16.1. It records 2.1.1 additions in the nested types: `QuerySource.DisableNode`, `NodeService.AI` and `Ports`, `HealthCheckDefinition.SessionName` and `TCPUseTLS`, and `ConnectProxyConfig.LocalServicePorts`.

### 5.1 Phase 1 routes and the RPC method behind each (Consul 2.1.1)

Source: `fixtures/wire/rpc/consul-2.1.1-phase1/` ("observed (phase1)"), recorded by `fixtures/wire/capture.sh phase1`: one server, one client agent, and a workload that sends one HTTP request per route of `http-api.md` section 6 to the **client agent** (`workload.log`). Totals of the committed run: 82 msgpack-RPC calls (81 answered; the last, a blocking `Operator.FeatureGateGet`, has no reply) on one yamux connection (`conns/000`: 5 streams, 41 distinct methods), 1 snapshot save (`conns/001`), 1 snapshot restore (`conns/002`), and 3 gRPC calls on one `0x08` connection (`direct/000`; HTTP/2 + protobuf, outside the msgpack corpus by design). Leaving out the agent's own sync and housekeeping calls (`Catalog.Register`, `Catalog.Deregister`, `Catalog.NodeServiceList`, `Health.NodeChecks`, `Operator.FeatureGateGet`, and `Coordinate.Update` for the node `client-1`), the 54 remaining calls are the same, in the same order, in both recordings (both recordings have 82 calls and 41 methods; an earlier pair of runs had 83 and 82). Request and reply struct names are from the v1.16.1 endpoint signatures; for every method in the table except those marked *2.x* the observed top-level field set of the request equals the v1.16.1 struct's field set (checked by name for each method; the request fields `CreateIndex` and `ModifyIndex` of `Catalog.Register` are the flattened `RaftIndex`), with the 2.1.1 additions already listed in section 5. Every reply listed has the observed top-level keys of the v1.16.1 reply struct, none missing and none extra; `AutopilotConfig`, `AutopilotHealthReply` and the autopilot library's `State` were not compared (their definitions are outside the files read).

Common parts. A read request carries the twelve `QueryOptions` keys (section 5) plus the fields listed; a read reply carries the seven `QueryMeta` keys flattened beside the payload field, unless noted. Observed mapping of HTTP query parameters, all with default values elsewhere: `?stale` sets `AllowStale` true; `?consistent` sets `RequireConsistent` true; `?index=N&wait=D` sets `MinQueryIndex` N and `MaxQueryTime` D in nanoseconds (`1s` is 1000000000); `?near=X` sets `Source.Node` to X (`_agent` becomes the client agent's node name, `client-1`); `?node-meta=k:v` sets `NodeMetaFilters` {k: v}. `Source` is {`Datacenter`, `DisableNode`, `Ip`, `Node`, `NodePartition`, `Segment`}; for the catalog and health queries, `ServiceNodes` and `PreparedQuery.Execute` the agent fills `Datacenter` and `Ip` (`127.0.0.1`, the HTTP client's address); for the other methods taking a `DCSpecificRequest` it is all empty. `Datacenter` is the local datacenter name in every request except `Catalog.ListDatacenters` and `Coordinate.ListDatacenters`, and `Token` is the empty string (ACLs off).

| HTTP route(s) | RPC method | Request struct | Reply struct | Fields seen beyond the common parts | Notes |
|---|---|---|---|---|---|
| `GET /v1/status/leader` | `Status.Leader` | `DCSpecificRequest` | `string` | request: `Datacenter`, `NodeMetaFilters`, `PeerName`, `Source` | Reply is the leader's RPC address as a msgpack string |
| `GET /v1/status/peers` | `Status.Peers` | `DCSpecificRequest` | `[]string` | as above | Reply is a list of RPC addresses |
| `GET /v1/agent/self`, `/members` (also `?wan`), `/host`, `/services`, `/service/:id`, `/checks`, `/health/service/id/:id`, `/health/service/name/:name` | none | | | | No call between the HTTP request and the next one (answered from the agent's own state) |
| `PUT /v1/agent/service/register`, `/agent/service/maintenance/:id`, `/agent/maintenance`, `/agent/check/register`, `/agent/check/pass/:id`, `/warn/:id`, `/fail/:id`, `/update/:id` | `Catalog.Register` (later, by the agent's sync) | `RegisterRequest` | `struct{}` (empty map `80`) | `Node` `client-1`, `SkipNodeUpdate` true, one `Service` map and/or one `Check` map | Not seen during the HTTP call: the agent's sync sends it afterwards, before the next request (the workload pauses 3 s after each). Service register: `Service` web-1 and `Check` `service:web-1`; service maintenance on: `Check` `_service_maintenance:web-1` status `critical`; node maintenance on: `Check` `_node_maintenance` `critical`; check register: `critical`; pass: `passing`; warn: `warning`; fail: `critical`; update: `passing` |
| `PUT /v1/agent/service/deregister/:id`, `/agent/service/maintenance/:id?enable=false`, `/agent/maintenance?enable=false`, `/agent/check/deregister/:id` | `Catalog.Deregister` (later, by the agent's sync) | `DeregisterRequest` | `struct{}` | `Node`, `ServiceID`, `CheckID`, `Datacenter`, `PeerName` | Deregister service: `ServiceID` web-1, empty `CheckID`; the other three: `CheckID` `_service_maintenance:web-1`, `_node_maintenance`, `chk-1` and empty `ServiceID` |
| `PUT /v1/catalog/register` | `Catalog.Register` | `RegisterRequest` | `struct{}` | `Address`, `Check`, `Checks`, `CreateIndex`, `ID`, `Locality`, `ModifyIndex`, `Node`, `NodeMeta`, `PeerName`, `Service`, `SkipNodeUpdate`, `TaggedAddresses` | HTTP `Check` (singular) arrives as `Check`, `Checks` is nil; `SkipNodeUpdate` false (the agent's sync sets it true). Reply `true` over HTTP. Limits on the fields: `http-api.md` 4.3.1 |
| `PUT /v1/catalog/deregister` | `Catalog.Deregister` | `DeregisterRequest` | `struct{}` | as above | Body `{"Node": ...}` gives empty `ServiceID` and `CheckID` |
| `GET /v1/catalog/datacenters` | `Catalog.ListDatacenters` | `DatacentersRequest` | `[]string` | request: the twelve query options only, no `Datacenter` | |
| `GET /v1/catalog/nodes` | `Catalog.ListNodes` | `DCSpecificRequest` | `IndexedNodes` | reply `Nodes`: list of {`Address`, `CreateIndex`, `Datacenter`, `ID`, `Locality`, `Meta`, `ModifyIndex`, `Node`, `Partition`, `PeerName`, `TaggedAddresses`} | `near`, `node-meta`, `stale` as above |
| `GET /v1/catalog/services` | `Catalog.ListServices` | `DCSpecificRequest` | `IndexedServices` | reply `Services`: map of service name to tag list | `Source` empty (no `near` on this route); `?index`/`?wait` as above |
| `GET /v1/catalog/service/:service` | `Catalog.ServiceNodes` | `ServiceSpecificRequest` | `IndexedServiceNodes` | request: `ServiceName`, `ServiceTag`, `ServiceTags`, `TagFilter`, `ServiceAddress`, `ServiceKind`, `Connect`, `Ingress`, `MergeCentralConfig`, `NodeMetaFilters`, `PeerName`, `Source`, plus the 2.1.1 additions of section 5. Reply `ServiceNodes`: list of flat service-node maps (`Node`, `Address`, `ServiceID`, `ServiceName`, `ServicePort`, `ServiceProxy`, ...) | |
| `GET /v1/catalog/node/:node` | `Catalog.NodeServices` | `NodeSpecificRequest` | `IndexedNodeServices` | request: `Node`, `MergeCentralConfig`, `PeerName`; reply `NodeServices` {`Node`, `Services`: map of ID to service} | |
| `GET /v1/catalog/node-services/:node` | `Catalog.NodeServiceList` | `NodeSpecificRequest` | `IndexedNodeServiceList` | reply `NodeServices` {`Node`, `Services`: list} | The agent's own sync calls the same method with `AllowStale` true and `MaxStaleDuration` 2 s |
| `GET /v1/health/node/:node` | `Health.NodeChecks` | `NodeSpecificRequest` | `IndexedHealthChecks` | reply `HealthChecks`: list of checks | Also called by the agent's sync |
| `GET /v1/health/checks/:service` | `Health.ServiceChecks` | `ServiceSpecificRequest` | `IndexedHealthChecks` | `ServiceName` | |
| `GET /v1/health/service/:service` | `Health.ServiceNodes` | `ServiceSpecificRequest` | `IndexedCheckServiceNodes` | reply `Nodes`: list of {`Node`, `Service`, `Checks`} | Without `?index`/`?cached` only; with either the client agent answers from streaming over gRPC (section 8.2, not part of this workload) |
| `GET /v1/health/state/:state` | `Health.ChecksInState` | `ChecksInStateRequest` | `IndexedHealthChecks` | request `State` (`any`, `passing`) | |
| `PUT /v1/kv/:key`, `?acquire`, `DELETE /v1/kv/:key` | `KVS.Apply` | `KVSRequest` | `bool` | request `Op` (`set`, `delete`, `lock`), `DirEnt` {`CreateIndex`, `Flags`, `Key`, `LockIndex`, `ModifyIndex`, `Session`, `Value`} | Reply `false` for `set` and `delete`, `true` for `lock` (section 5); `?acquire=<id>` sets `DirEnt.Session`; `delete` has `Value` nil |
| `GET /v1/kv/:key`, `?consistent` | `KVS.Get` | `KeyRequest` | `IndexedDirEntries` | request `Key`; reply `Entries` (nil when the key is missing) | `?consistent`: `RequireConsistent` true |
| `GET /v1/kv/:prefix?recurse` | `KVS.List` | `KeyRequest` | `IndexedDirEntries` | `Key` is the prefix | |
| `GET /v1/kv/:prefix?keys` | `KVS.ListKeys` | `KeyListRequest` | `IndexedKeyList` | request `Prefix`, `Seperator` (this misspelling is the wire key; empty, no separator parameter was sent); reply `Keys` list of strings | |
| `PUT /v1/session/create`, `PUT /v1/session/destroy/:id` | `Session.Apply` | `SessionRequest` | `string` | request `Op` (`create`, `destroy`), `Session` {`Behavior`, `Checks`, `CreateIndex`, `ID`, `LockDelay`, `ModifyIndex`, `Name`, `Node`, `NodeChecks`, `ServiceChecks`, `TTL`} | Create reply: the new ID; destroy reply `""`. On create the request carries `Node` `client-1`, `NodeChecks` `["serfHealth"]` and `LockDelay` 15e9 ns, none of which the HTTP body had |
| `PUT /v1/session/renew/:id` | `Session.Renew` | `SessionSpecificRequest` | `IndexedSessions` | request `Session` and `SessionID` (both the ID, also from an HTTP follower; `Session.List` leaves both empty; [`w20` of `fixtures/api/server-agent/`]); reply `Sessions` (nil for an unknown ID) | |
| `GET /v1/session/info/:id` | `Session.Get` | `SessionSpecificRequest` | `IndexedSessions` | as above | |
| `GET /v1/session/list` | `Session.List` | `SessionSpecificRequest` | `IndexedSessions` | `Session` and `SessionID` empty | |
| `GET /v1/session/node/:node` | `Session.NodeSessions` | `NodeSpecificRequest` | `IndexedSessions` | `Node` | |
| `PUT /v1/txn` that only reads | `Txn.Read` | `TxnReadRequest` | `TxnReadResponse` | request `Ops` and the query options; reply `Results`, `Errors` and the query meta | 9.22 |
| `PUT /v1/txn` | `Txn.Apply` | `TxnRequest` | `TxnResponse` | request `Ops`; reply `Results`, `Errors` (nil) | Layout as in section 5 |
| `GET /v1/coordinate/datacenters` | `Coordinate.ListDatacenters` | empty struct (v1.16.1 `struct{}`): an empty map `80` | `[]DatacenterMap` | | The one read request with no `QueryOptions` keys |
| `GET /v1/coordinate/nodes` | `Coordinate.ListNodes` | `DCSpecificRequest` | `IndexedCoordinates` | reply `Coordinates` | `Source` empty |
| `GET /v1/coordinate/node/:node` | `Coordinate.Node` | `NodeSpecificRequest` | `IndexedCoordinates` | `Node` | |
| `PUT /v1/coordinate/update` | `Coordinate.Update` | `CoordinateUpdateRequest` | `struct{}` | request `Coord` {`Adjustment`, `Error`, `Height`, `Vec`}, `Datacenter`, `Node`, `Segment` | The agent sends the same method for its own coordinate periodically (`Node` `client-1`, twice in the committed run) |
| `POST /v1/query`, `PUT /v1/query/:uuid`, `DELETE /v1/query/:uuid` | `PreparedQuery.Apply` | `PreparedQueryRequest` | `string` | request `Op` (`create`, `update`, `delete`), `Query` {`CreateIndex`, `DNS`, `ID`, `ModifyIndex`, `Name`, `Service`, `Session`, `Template`, `Token`, ...}; reply is the query ID | `Service` {`Connect`, `Failover`, `IgnoreCheckIDs`, `Near`, `NodeMeta`, `OnlyPassing`, `Peer`, `SamenessGroup`, `Service`, `ServiceMeta`, `Tags`}; `delete` carries the ID with the other `Query` fields empty |
| `GET /v1/query` | `PreparedQuery.List` | `DCSpecificRequest` | `IndexedPreparedQueries` | reply `Queries` | |
| `GET /v1/query/:uuid` | `PreparedQuery.Get` | `PreparedQuerySpecificRequest` | `IndexedPreparedQueries` | request `QueryID`; reply `Queries` | Unknown ID: the error reply of section 3.1 |
| `GET /v1/query/:uuid-or-name/execute` | `PreparedQuery.Execute` | `PreparedQueryExecuteRequest` | `PreparedQueryExecuteResponse` | request `Agent` (`Node` `client-1`, `Datacenter`), `Connect`, `Limit`, `QueryIDOrName`, `Source`; reply `DNS`, `Datacenter`, `Failovers`, `Nodes`, `PeerName`, `Service` | `?near`, `?limit`, `?connect` map to `Source.Node`, `Limit`, `Connect` |
| `GET /v1/query/:uuid-or-name/explain` | `PreparedQuery.Explain` | `PreparedQueryExecuteRequest` | `PreparedQueryExplainResponse` | reply `Query` | |
| `GET /v1/operator/raft/configuration` | `Operator.RaftGetConfiguration` | `DCSpecificRequest` | `RaftConfigurationResponse` | reply `Servers`: list of {`Address`, `ID`, `LastIndex`, `Leader`, `Node`, `ProtocolVersion`, `Voter`} | |
| `DELETE /v1/operator/raft/peer?id=` | `Operator.RaftRemovePeerByID` | `RaftRemovePeerRequest` | `struct{}` | request `Address`, `Datacenter`, `ID`, `Token` | Error reply captured (section 3.1) |
| `DELETE /v1/operator/raft/peer?address=` | `Operator.RaftRemovePeerByAddress` | `RaftRemovePeerRequest` | `struct{}` | as above | Error reply captured |
| `POST /v1/operator/raft/transfer-leader` | **gRPC** `/hashicorp.consul.internal.operator.OperatorService/TransferLeader` | `TransferLeaderRequest` (protobuf: `ID` string, field 1) | `TransferLeaderResponse` (protobuf: `success` bool, field 1; success observed in section 9.14) | request message: tag `0a`, length `24`, the 36-character server ID; empty message when `?id` is absent | Not msgpack-RPC: HTTP/2 over a `0x08` connection from the client agent (`direct/000`), which `conns/` of `capture.sh` cannot record (section 8.6); recorded with a redirect in the server's namespace. Three calls, each answered with an error message (the first decoded fully: `grpc-status` 2 with the message in `grpc-message`; the other two answers use HPACK dynamic-table references that were not resolved, their messages are readable): unknown ID `Could not find address for server id <id>`; the leader's own ID `cannot transfer leadership to itself`; no ID `cannot find peer`. The HTTP answer is 500 with the bare message. Request headers: `content-type: application/grpc`, `:authority` `server-1` (the server's node name), `te: trailers`; the success reply (`success` true, `grpc-status` 0, empty `grpc-message`) is in section 9.14 |
| `GET /v1/operator/autopilot/configuration` | `Operator.AutopilotGetConfiguration` | `DCSpecificRequest` | `AutopilotConfig` | reply is the config map itself, **no** `QueryMeta` keys: `CleanupDeadServers`, `CreateIndex`, `DisableUpgradeMigration`, `LastContactThreshold`, `MaxTrailingLogs`, `MinQuorum`, `ModifyIndex`, `RedundancyZoneTag`, `ServerStabilizationTime`, `UpgradeVersionTag` | Durations in nanoseconds |
| `PUT /v1/operator/autopilot/configuration` | `Operator.AutopilotSetConfiguration` | `AutopilotSetConfigRequest` | `bool` | request `CAS`, `Config`, `Datacenter` | Reply `false` without `?cas` although the HTTP answer is `true` |
| `GET /v1/operator/autopilot/health` | `Operator.ServerHealth` | `DCSpecificRequest` | `AutopilotHealthReply` | reply `FailureTolerance`, `Healthy`, `Servers` (no `QueryMeta`) | |
| `GET /v1/operator/autopilot/state` | `Operator.AutopilotState` | `DCSpecificRequest` | autopilot library `State` | reply `Ext`, `FailureTolerance`, `Healthy`, `Leader`, `Servers`, `Voters` (no `QueryMeta`) | |
| `GET /v1/snapshot` | snapshot connection (section 6), `Op` 0 | `SnapshotRequest` | `SnapshotResponse` then the stream | | Observed (`conns/001`) |
| `PUT /v1/snapshot` | snapshot connection (section 6), `Op` 1 | `SnapshotRequest` | `SnapshotResponse` | | Observed (`conns/002`) |

Routes of `http-api.md` section 6 that do not appear in the table: none. `GET /v1/agent/members?wan` returned `null` and caused no call.

Agent background calls in the same recording (not caused by a route): `Catalog.NodeServiceList` and `Health.NodeChecks` (`AllowStale` true, `MaxStaleDuration` 2 s) and `Catalog.Register` for the node itself (no `Service`, no `Check`, `SkipNodeUpdate` false) at start-up and during sync; `Coordinate.Update` for the agent's own node; and `Operator.FeatureGateGet` three times (`AllowStale` true, `MaxQueryTime` 60 s, the second and third with `MinQueryIndex` 8, i.e. a blocking query). The number of these calls (and so the total) varies by one or two between runs.

## 6. Snapshot connection (type 0x05)

Observed on `conns/001`, a `consul snapshot save`:

1. Client sends byte `0x05`, then a single msgpack map (no framing, no `Seq`): `AllowStale` false, `Datacenter` `unsu-ref`, `Op` 0, `Token` empty. Four keys, sorted. 45 bytes including the type byte. Struct: `SnapshotRequest`; `Op` 0 is `SnapshotSave`, 1 is `SnapshotRestore` (v1.16.1). The v1.16.1 comment calls the header JSON; on the wire it is msgpack.
2. Server answers with one msgpack map: `Backend` 0, `ConsistencyLevel` "", `Error` "", `Index` 30, `KnownLeader` true, `LastContact` 0, `NotModified` false, `ResultsFilteredByACLs` false. Struct: `SnapshotResponse` (`Error` plus flattened `QueryMeta`), 104 bytes.
3. Immediately after the header the server streams the snapshot archive (3651 bytes) until it closes the connection. The streamed bytes equal `fixtures/wire/rpc/consul-2.1.1/snapshot.snap` byte for byte. The archive is gzip (`1f 8b 08`) holding a tar of `meta.json`, `state.bin` and `SHA256SUMS`; its layout is in `snapshot.md`.

**`Datacenter` may not be empty here** (observed, M9 task 12: `SERVERS=go CLIENT=unsu fixtures/cli/compat.sh` with a header whose `Datacenter` was empty): a save is refused with `No path to datacenter`, though a msgpack-RPC call without one counts as for the own datacenter (section 9.16).

Restore, observed on `rpc/consul-2.1.1-phase1/conns/002` (`PUT /v1/snapshot`): the client sends `0x05`, a header map with the same four keys and `Op` 1 (45 bytes in all), then the archive bytes at once (equal to the file `snapshot.snap` of that directory, which is the archive `conns/001` saved: both byte for byte). The server answers with one header of the same shape as in step 2 (104 bytes: `Error` empty, `Index` 0, `KnownLeader` false); nothing follows it. Whether the client half-closes after the archive is not visible in the recording (v1.16.1 below). The archive (57 records after the header) holds the cluster's throwaway Connect CA EC private key (type 14), as do the same bytes in `conns/001` and `conns/002`; see `secrets` in the PROVENANCE.

Half-close, observed on 2.1.1 (section 9.7, `E-restore*`): with the client's write side half-closed after the archive the server restores and answers in 0.04 to 0.05 s; **without the half-close it never answers** (nothing in 150 s); a half-close after half the archive gets the `Error` `failed to read snapshot file: failed to read or write snapshot data: unexpected EOF` in 0.00 s.

**A follower passes a cut restore on as a whole one** (observed, item `w23-restore` of `fixtures/api/server-agent/`, `http-api.md` 9.26): `PUT /v1/snapshot` on a follower with a body that breaks off behind a whole archive answers 500 `failed to copy snapshot in: readfrom tcp <follower>:<port>-><leader>:8300: unexpected EOF`, and the leader **has restored the archive**, also when the HTTP client reset its connection. The leader itself restores nothing from the same body. With less than the whole archive nothing is restored. *Reading (the traffic on port 8300 was not captured):* the follower sends the bytes on as they come and closes its connection to the leader when the body fails, and the leader cannot tell that close from the end of the archive. The protocol has no length.

Observed on 2.1.1 (section 9.11): a restore with `AllowStale` is refused (`stale not allowed for restore`); a save on a follower gets a leader's reply (`LastContact` 0) and only after the client half-closes, while a stale save is answered by the follower (`LastContact` > 0) without it; without a leader both operations fail at once with `No cluster leader`, but a stale save is answered by the server itself (`KnownLeader` false; `http-api.md` section 9.26); save requests on the leader with headers of 511 bytes to 4 MiB were all answered, so the 512-byte limit of msgpack-RPC did not apply to them (restore headers and followers were not tried). From v1.16.1 (the parts not observed are the other datacenter and ACLs): the server may forward the request to the leader (unless `AllowStale`) or to another datacenter. For `SnapshotRestore` the client half-closes its write side after the archive; the server restores, then answers with the response header (confirmed above). A non-empty `Error` in the header means failure. Restore with `AllowStale` is refused. All operations need a management-level ACL token when ACLs are on (v1.16.1).

## 7. Open items

- Inner type byte of a `0x03` connection and the `0x07` flow on 2.1.1 (encrypted; v1.16.1 only, section 8.4). Native TLS from a real Consul dialer (only probes were observed; v1.16.1 uses it for WAN federation through mesh gateways).
- Types `0x00`, `0x06`, `0x09` on 2.1.1; the Raft transport framing after `0x01`; gossip transports.
- Why a nft rule in the dialling client agent's namespace (`fixtures/wire/capture.sh`) does not redirect the client's `0x08` connection (section 8.6).
- Server-opened streams to client agents (none seen in any recording of section 9 either).
- Blocking-query wake-ups over RPC (a write that wakes a blocked RPC read; the timing, clamp, default, jitter and `NotModified` are settled in section 9.5, the error replies in section 3.1 and 9.2). The rest of section 9.9.
- The first byte `0x55` against a Consul Enterprise server (section 8.7): only the community image was available, and v1.16.1 offers an unknown byte to an Enterprise hook before closing.
- Reply field lists of `AutopilotConfig`, `AutopilotHealthReply` and the autopilot library `State` against v1.16.1 (section 5.1: names observed, not compared). The `State` reply is decoded with its msgpack formats in 9.16 (m), a follower's entry and the `Operator.ServerHealth` reply in 9.17 (w).
- Items that 9.16 and 9.17 leave open (coordinate updates for unregistered nodes, the delay before a coordinate update is readable, the order of `Coordinate.ListDatacenters`, a reply lost to the `Op` 2 reset, a `0x05` header naming another datacenter on a follower, the removed server's `Status.Leader`, extra Raft entries after large KV writes, which Raft index `LastIndex` follows, `ConsistencyLevel` values) and 9.18 leaves open (the client agent's `Subscribe` retries after the 10th refusal, when its streaming reads turn from 500 to an empty 200): section 9.9.
- Negative integers and floats in Consul 2.1.1 (`time.Time` is settled: `snapshot.md` section 6).
- The unsigned-forms difference to ronin: cause (codec fork or handle).
- `Operator.FeatureGateGet`: struct names, and schemas beyond the fields of a fresh server's reply (section 9.13); the reply after a gate is changed: `agent-operations.md` 11.2, with `Operator.FeatureGateSet` and `Operator.Usage`.
- `Internal.EventFire`, `?dc=` of it and a server that does not know it: `events.md` 2.5.
- Per-method schemas beyond those listed: see `schema/` (`schema/README.md`).

## 8. The server RPC port (M6)

Section 1 lists the type bytes; this section is what a first-byte multiplexer on port 8300 needs. Captures: `fixtures/wire/rpc-port/consul-2.1.1/` ("observed (`rpc-port`)"), recorded by `fixtures/wire/capture-rpc-port.sh` on the accepting server (fixtures/README.md, "RPC port capture"). Connection files are named `<link>/NNN.c2s` (bytes from the dialling agent) and `NNN.s2c`.

### 8.1 Dispatch on the first byte

| Rule | Source |
|---|---|
| The server waits at most `limits.rpc_handshake_timeout` (default 5 s, public config docs) for the first byte. Observed: a connection that sends nothing is closed after 5 s, logged `failed to read byte ... i/o timeout` (no TLS configured) or `failed to read first byte` (TLS configured) | observed (`rpc-port` `workload.log`); v1.16.1 `agent/consul/rpc.go` (`handleConn` sets a read deadline, cleared after the byte; for native TLS the same deadline also covers the TLS handshake and is cleared only after it, in `handleNativeTLS`; on a `0x03` connection `handleConn` runs again inside TLS and sets the deadline anew, so it covers that handshake and the inner byte) |
| If the server has a CA and a certificate for internal RPC ("mutual-TLS capable"), a first byte above `0x09` means native TLS (section 8.4); otherwise the byte is a type byte | v1.16.1 `agent/consul/rpc.go`, `agent/pool/peek.go`, `tlsutil/config.go` (`MutualTLSCapable`) |
| Without TLS configured, `0x16` (a TLS handshake record) is just an unknown type byte: closed at once, `unrecognized RPC byte: byte=22` | observed (`rpc-port` `workload.log`) |
| Unknown type byte (`0x02` probed): the connection is closed at once and logged `unrecognized RPC byte: byte=2`. v1.16.1 first offers the byte to an enterprise hook; CE closes | observed (`rpc-port` `workload.log`); v1.16.1 `agent/consul/rpc.go` |
| With `verify_incoming` set, a type byte other than `0x03`/`0x07` on a non-TLS connection is refused: `0x04` was closed at once with `[WARN] Non-TLS connection attempted with VerifyIncoming set` | observed (`rpc-port` `workload.log`); v1.16.1 `agent/consul/rpc.go` |
| The server writes nothing before the client's first byte, and nothing in answer to the type byte itself: the first server bytes are yamux frames (`0x04`), HTTP/2 SETTINGS (`0x08`), a msgpack value (`0x01`, `0x05`) or a TLS ServerHello (`0x03`) | observed (`rpc-port`, all `.s2c` files; `conns/001` of `wire/rpc`) |

### 8.2 Internal gRPC (`0x08`)

- **Bytes after the type byte:** the HTTP/2 client connection preface `PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n` follows `0x08` directly, then HTTP/2 frames: HTTP/2 with prior knowledge over cleartext (no HTTP/1.1 upgrade, no TLS when TLS is off). The server answers with HTTP/2 frames, starting with SETTINGS. Observed (`rpc-port` `plain/client-to-server-2/000`, `plain/server-2-to-server-1/001`). In v1.16.1 the gRPC client uses insecure transport credentials and a custom dialer that writes `0x08` (after `0x03` and a TLS handshake when TLS is on); the server hands the connection to a gRPC server (`agent/grpc-internal/client.go`, `handler.go`).
- **Content type:** `application/grpc`; standard gRPC length-prefixed messages (1-byte flag, 4-byte big-endian length) in DATA frames. Header blocks fit in one HEADERS frame each (no CONTINUATION observed). Observed.
- **Client agent to server:** one `0x08` connection, accepted before the client's `0x04` connection. It carried one call, `/subscribe.StateChangeSubscription/Subscribe` (server streaming, one request message), while the workload made two HTTP health queries that the agent answered from streaming, `?index=1&wait=2s` and `?cached`. The HTTP answers of both carry `X-Consul-Query-Backend: streaming`; the same query without `?index`/`?cached` answers `blocking-query` and is the msgpack-RPC `Health.ServiceNodes` on the `0x04` connection. Observed (`rpc-port` `plain/client-to-server-2/`, `workload.log`). Defaults that make this happen: `use_streaming_backend` and `rpc.enable_streaming` both default to true (public config docs); v1.16.1 uses streaming for `ServiceNodes` when the request uses the cache or has a `MinQueryIndex` (`agent/rpcclient/health/health.go`).
- **Server to server:** a follower forwarded `consul peering generate-token` to the leader as `/hashicorp.consul.internal.peering.PeeringService/GenerateToken` on a new `0x08` connection; the reply ends with trailers `grpc-status: 0`. Observed (`rpc-port` `plain/server-2-to-server-1/001`).
- **Services the internal handler registers** (v1.16.1 `agent/consul/server.go`, `newGRPCHandlerFromConfig`; not all observed): subscribe (only if `rpc.enable_streaming`), peering, operator, enterprise services, and, for forwarding between servers, peer stream, ACL and connect CA.
- Message schemas (protobuf) are not in scope here; the method paths above are wire names (CR-4).

### 8.3 Server-to-server connections

Observed between server-1 (leader, bootstrapped) and server-2 (follower) of a three-server cluster (`rpc-port` `plain/server-1-to-server-2/`, `plain/server-2-to-server-1/`); the `server-3` links and each server's connections to itself were not recorded.

| Direction | Connections | First byte and content |
|---|---|---|
| Leader to follower | 3 | Two Raft connections, `0x01`: the next byte is `0x00`, then a msgpack map whose keys start `Addr`, `Entries`, ...; the follower's answer starts with `a0` (msgpack empty string) and a map with keys such as `Addr`, `ID`, `LastLog`, `NoRetryBackoff`, `ProtocolVersion`, `Success`, `Term`. The Raft framing beyond this is *open*. One `0x04` yamux connection carrying 6 `Status.RaftStats` calls |
| Follower to leader | 2 | One `0x04` yamux connection with forwarded calls (`KVS.Apply`, `Operator.RaftGetConfiguration`, `Catalog.Register` ×3, `Catalog.Deregister`, `Catalog.NodeServiceList`, `Health.ServiceNodes`, `ConnectCA.Roots` ×2, `ConnectCA.Sign`, `Status.RaftStats` ×6; method names counted with `strings`); one `0x08` gRPC connection (section 8.2) |

Not observed: `0x05`, `0x09` and `0x03` between servers. From v1.16.1 only: with TLS on, the Raft dialer writes `0x03`, does the TLS handshake and then writes `0x01` inside TLS (`agent/consul/raft_rpc.go`); a Raft or Raft-forwarding connection over TLS must present a certificate valid for `server.<dc>.<domain>` with client-auth usage when `verify_incoming` and `verify_server_hostname` are on (`tlsutil/config.go`, `AuthorizeServerConn`; observed as two `[WARN] AuthorizeServerConn failed` lines during the ALPN probes with a client certificate, section 8.4; that they belong to the `consul/raft` and `consul/raft-forwarding` probes is inferred from the order of the log lines, not from the log text).

### 8.4 TLS: `0x03` and native TLS with ALPN

Observed on a one-server cluster with `tls.defaults` `verify_incoming` and `verify_outgoing` true and `tls.internal_rpc.verify_server_hostname` true, certificates from `consul tls ca create` / `consul tls cert create` generated at run time (`rpc-port` `tls/`, `workload.log`).

- **`0x03` (client agent):** both connections of the client agent start with `0x03` followed directly by a TLS ClientHello record (`16 03 01 ...`). The ClientHello carries SNI `server.unsu-ref.consul` and **no ALPN extension**. The server answers with a ServerHello; everything after is encrypted. Observed. The inner type byte (`0x04` for RPC, `0x08` for gRPC) is written as the first application data after the handshake (v1.16.1 `agent/pool/pool.go` `dial`, `agent/grpc-internal/client.go`); it is not visible in the capture. The server re-dispatches on that inner byte and refuses `0x03`/`0x07` inside TLS ("TLS-in-TLS") (v1.16.1 `agent/consul/rpc.go`).
- **`0x07`** (from v1.16.1 only): the client writes `0x07`, completes TLS without the server verifying a client certificate, and sends msgpack-RPC directly, with no inner type byte; used for `AutoEncrypt.Sign` and `AutoConfig.InitialConfiguration`, the two methods the client pool sends this way and the two endpoints the server registers on its insecure RPC server (`agent/pool/pool.go` `RPC` and `rpcInsecure`, `agent/consul/server.go` registrations on `insecureRPCServer`, `agent/consul/rpc.go` `handleInsecureConn`).
- **Native TLS:** a mutual-TLS-capable 2.1.1 server accepts a TLS ClientHello as the first bytes on port 8300 and negotiates these ALPN protocol names (each observed with `openssl s_client -alpn <name>` and a client certificate): `consul/rpc-single`, `consul/raft`, `consul/rpc-multi`, `consul/rpc-snapshot`, `consul/rpc-gossip`, `consul/rpc-grpc`, `consul/raft-forwarding`, `consul/wan-gossip/packet`, `consul/wan-gossip/stream`. The negotiated name replaces the type byte: no type byte follows inside TLS. Mapping from v1.16.1 (`agent/pool/conn.go`): `consul/rpc-single` = `0x00`, `consul/raft` = `0x01`, `consul/rpc-multi` = `0x04`, `consul/rpc-snapshot` = `0x05`, `consul/rpc-gossip` = `0x06`, `consul/rpc-grpc` = `0x08`, `consul/raft-forwarding` = `0x09`; the two `wan-gossip` names carry WAN gossip packets and streams; `0x02`, `0x03` and `0x07` have no ALPN name.
- Native TLS failures, observed: ALPN `h2` only: handshake fails with alert 120 (no application protocol), log `client requested unsupported application protocols`. No client certificate: alert 116 (certificate required), log `client didn't provide a certificate` (v1.16.1 forces mutual TLS on this path, `tlsutil/config.go` `IncomingALPNRPCConfig`). `consul/rpc-gossip` is negotiated and then discarded by CE (`discarding RPC for unknown negotiated protocol`). `consul/rpc-snapshot` with no request logs `Snapshot RPC error ... EOF`. No ALPN extension at all: the handshake completes with an empty negotiated protocol, then CE logs `discarding RPC for unknown negotiated protocol` (empty protocol) and closes. An unlisted name (`foo/bar`): handshake fails with alert 120, like `h2`. Both observed in a development probe (`fixtures/wire/rpc-port/EVIDENCE.txt`, item 2). v1.16.1: an empty or unknown negotiated protocol falls to the `default` branch of `handleNativeTLS`, which offers it to an enterprise hook and otherwise closes (`agent/consul/rpc.go`).
- Who dials native TLS (from v1.16.1 only, not observed): a server dialing a server in another datacenter through a mesh gateway (WAN federation), with SNI `<node>.server.<dc>.<domain>` and exactly one ALPN name (`agent/pool/pool.go` `DialRPCViaMeshGateway`, `tlsutil/config.go` `wrapALPNTLSClient`). Same-datacenter agents use `0x03`.

### 8.5 Counts for replay tests

Exact for the committed capture; a new run differs (PROVENANCE). yamux counts follow section 2; HTTP/2 frames are 9-byte-header frames after the preface; gRPC messages are complete length-prefixed messages per stream; every file ends on a frame boundary (no trailing bytes).

| Connection | Type | Bytes c2s / s2c | c2s | s2c |
|---|---|---|---|---|
| `plain/client-to-server-2/000` | `0x08` | 283 / 695 | preface + 10 HTTP/2 frames (SETTINGS 2, WINDOW_UPDATE 2, PING 3, HEADERS 1, DATA 1, GOAWAY 1); 1 gRPC message, stream 1 | 10 frames (SETTINGS 2, WINDOW_UPDATE 1, PING 3, HEADERS 1, DATA 3); 3 gRPC messages, stream 1; no trailers (stream open when the agent left) |
| `plain/client-to-server-2/001` | `0x04` | 4501 / 5608 | 11 yamux frames (1 window update SYN, 10 data), stream 1 | 10 (1 window update ACK, 9 data) |
| `plain/server-1-to-server-2/000` | `0x01` | 39126 / 23064 | Raft, not decoded | |
| `plain/server-1-to-server-2/001` | `0x01` | 2891 / 2108 | Raft, not decoded | |
| `plain/server-1-to-server-2/002` | `0x04` | 313 / 624 | 7 yamux frames (1 SYN, 6 data), stream 1 | 7 (1 ACK, 6 data) |
| `plain/server-2-to-server-1/000` | `0x04` | 5473 / 7436 | 20 yamux frames (3 SYN, 17 data), streams 1, 3, 5 | 19 (3 ACK, 16 data) |
| `plain/server-2-to-server-1/001` | `0x08` | 214 / 1700 | preface + 7 frames (SETTINGS 2, WINDOW_UPDATE 1, PING 2, HEADERS 1, DATA 1); 1 gRPC message | 8 frames (SETTINGS 2, WINDOW_UPDATE 1, PING 2, HEADERS 2, DATA 1); 1 gRPC message; trailers `grpc-status: 0` |
| `tls/client-to-server/000` | `0x03` | 2928 / 3747 | TLS records: 1 handshake, 1 change-cipher-spec, 14 application data | 1, 1, 13 |
| `tls/client-to-server/001` | `0x03` | 5633 / 6178 | 1, 1, 26 | 1, 1, 25 |

Totals: 9 connections. yamux: 3 connections, 38 frames c2s and 36 s2c (74). HTTP/2: 2 connections, 17 frames c2s and 18 s2c (35), 2 gRPC messages c2s and 4 s2c (6). Raft: 2 connections. TLS (`0x03`): 2 connections. No connection in the capture starts with `0x00`, `0x02`, `0x05`, `0x06`, `0x07`, `0x09` or native TLS (those were probed, not recorded).

### 8.6 Capture caveat

In development runs (recorded in `fixtures/wire/rpc-port/EVIDENCE.txt`, item 1; the committed fixtures cannot reproduce it), a DNAT rule in the dialling client agent's namespace (the M3 method, `fixtures/wire/capture.sh`) redirected the client agent's `0x04` connection but not its `0x08` connection: the client's conntrack table listed that connection with the server as originator, and the proxy never saw it. The cause is *open*. `fixtures/wire/rpc/consul-2.1.1/` (M3) is therefore expected to lack the client's gRPC connection, if the client opened one there (the M3 workload made no `?index`/`?cached` health query; in the rpc-port capture the client's `0x08` connection, `plain/client-to-server-2/000`, was accepted before its `0x04` connection `001`). The rpc-port capture redirects on the accepting server instead, which recorded both.

### 8.7 The first byte `0x55` (reverse side of WIRE-005)

`0x55` is the type byte unsu servers use for their Raft stream (ADR-0015), not a Consul one. Source: `fixtures/wire/rpc-port/consul-2.1.1/probe-0x55.log` (`fixtures/wire/capture-rpc-port.sh probe55`, probe program `fixtures/wire/probe-0x55.py`; image `docker.io/hashicorp/consul:2.1.1`, community build). Three single servers on a private internal network, each probed with `0x55` alone and with `0x55` followed by 64 bytes of `0x41`; the connection is held open for up to 20 s and the probe reports when and how the server ended it and every byte received. The TLS probes send `0x03`, run a TLS 1.3 handshake (SNI `server.unsu-ref.consul`, no ALPN extension, with or without a client certificate) and send `0x55` as the first application byte. TLS material was generated at run time and deleted. The run was repeated: log lines and outcomes are the same; close times differ by up to 0.1 s.

| Server | Probe | Server behaviour | Closed after | Bytes sent back | Server log (`agent.server.rpc`) |
|---|---|---|---|---|---|
| No TLS configured | `0x55` | Not a known type byte | at once, orderly close | 0 | `[ERROR] unrecognized RPC byte: byte=85` (decimal) |
| No TLS configured | `0x55` + 64 bytes | Same, but the probe's connection was reset (the server closed with unread data) | at once, TCP reset | 0 | same line |
| TLS with `verify_incoming` (mutual-TLS capable) | `0x55` | Read as the start of a TLS record: the server waits for the rest of the 5-byte record header | 5.0 s (`limits.rpc_handshake_timeout` default, section 8.1), orderly close | 0 | `[ERROR] TLS handshake failed: ... error="read tcp ...: i/o timeout"` |
| same | `0x55` + 64 bytes | Record header complete and not a TLS handshake | at once, orderly close | 0 | `[ERROR] TLS handshake failed: ... error="tls: first record does not look like a TLS handshake"` |
| same | `0x03`, TLS with client certificate, then `0x55` (alone or with 64 bytes) | Handshake succeeds; the inner byte is a type byte and unknown | within 0.1 s, orderly TLS close | 0 | `[ERROR] unrecognized RPC byte: byte=85` |
| same | `0x03`, TLS without client certificate, then `0x55` | The client side finishes the handshake; the server then refuses the missing certificate before it reads any inner byte; the probe sees alert `certificate required` on its first read | at once | 0 (an alert only) | `[ERROR] failed to read byte: ... error="tls: client didn't provide a certificate"` |
| TLS configured, `verify_incoming` unset (still mutual-TLS capable: CA and certificate present) | `0x55`, `0x55` + 64 bytes | As on the `verify_incoming` server: a TLS record header | 5.0 s; at once | 0 | `TLS handshake failed` lines as above |
| same | `0x03`, TLS (with or without client certificate), then `0x55` (alone or with 64 bytes) | The handshake succeeds in both cases; the inner byte is unknown | within 0.1 s | 0 | `[ERROR] unrecognized RPC byte: byte=85` |

What it means for unsu (WIRE-005, reverse side):

- A Go 2.1.1 server never accepts `0x55` and never answers it: no byte is sent back in any case, and no log line names Raft or says what the byte was meant for (the byte is logged in decimal, `85`, only on the paths that reach the type-byte dispatch).
- The first-byte rule of section 8.1 explains the plain-TCP difference: without TLS, `0x55` is an unknown type byte; on a mutual-TLS-capable server any first byte above `0x09` is read as the start of native TLS, so `0x55` fails as a malformed TLS record. If the unsu dialler sends only the byte and waits for an answer, it sees the connection close after 5 s on such a server, not at once; once five bytes have arrived it is at once.
- Inside `0x03` TLS the byte reaches the type dispatch and is refused as unknown (`unrecognized RPC byte`), on both TLS-configured servers, with or without a client certificate when `verify_incoming` is unset. With `verify_incoming` a missing client certificate fails earlier.
- A second server in the same group (`0x01` and `0x09` from a Go server arriving at an unsu server) is the other half of WIRE-005. The paragraph below covers what a Go leader sends and logs when the far end closes its `0x01` connections. What an unsu server logs for them is unsu's own choice.
- *Open:* Consul Enterprise (v1.16.1 offers an unknown byte to an Enterprise hook before closing; no Enterprise image was used), and what a Go server logs for `0x55` after native TLS with an ALPN name (not probed: the negotiated name replaces the type byte, section 8.4).

**The Go leader's side: a server it cannot replicate to (M4d task 1, item b).** This is what a 2.1.1 cluster does with a LAN member that carries server tags but closes every connection to its port 8300: a stand-in for an unsu server, which does not take part in a Go Raft group. Runs `b-1` and `b-2` in `fixtures/server/m4d/logs/`, with the listener's bytes in `b-RUN-mimic.txt` (`fixtures/server/m4d/run.sh b RUN`; `--internal` network `unsu_m4d1`, `10.89.250.0/24`). The cluster has three 2.1.1 servers (`.11` to `.13`, `bootstrap_expect` 3, `log_level` debug). The mimic `m4d-mimic` at `.40` is one container of the pinned Python image. It holds a `kiyome-gossip` pool (`fixtures/server/m4d/mimic/`, kiyome-crates `v0.8.1`, timings as `crates/unsu-agent/tests/gossip_reference.rs`) and a listener on `.40:8300` (`m4d_probe.py listen`). The pool joins `.11:8301` with the tags of `fixtures/wire/gossip/consul-2.1.1-lan-server-tags.json`, minus `bootstrap`, with its own `id`, `dc` `unsu-ref` and the extra tag `unsu` `0.0.0` (`gossip.md` section 4). The listener records the bytes each connection sends in its first 2 s, then closes it. The pool leaves gracefully 240 s after the start. The two runs agree apart from times, counts and indexes.

- **Raft membership (obs).** Within 40 ms of the mimic's `EventMemberJoin`, the leader logs `Adding LAN server` and `updating configuration: command=AddNonvoter server-id=<the mimic's id> server-addr=<ip>:8300 ...`, then `added peer, starting replication`. `/v1/operator/raft/configuration` lists the mimic at 10, 30, 60, 120 and 180 s with `Voter` false and `LastIndex` 0. It was never promoted, and the three Go servers stayed voters with the same leader.
- **The leader's `0x01` connections (obs).** The leader (and only the leader) opened a new `0x01` connection each time it tried to replicate: 83 in `b-1` and 84 in `b-2`, over the 240 s. Each carried one message: `01`, then `00`, then a msgpack map with the keys `Addr`, `Entries`, `ID`, `Leader`, `LeaderCommitIndex`, `PrevLogEntry`, `PrevLogTerm`, `ProtocolVersion`, `Term`, and nothing more in 2 s. Per run there were 53 and 54 heartbeats (`Entries` nil, `PrevLogEntry`, `PrevLogTerm` and `LeaderCommitIndex` 0) and 29 messages with log entries. Those entries start at the index right after the configuration change: the first such message had `PrevLogEntry` 26 and an entry of index 27 in `b-1`, and 27 and 28 in `b-2`. Each entry is a map of `AppendedAt`, `Data`, `Extensions`, `Index`, `Term`, `Type`. Each run also had one message whose `Entries` was an empty array. Each close is logged by the leader as `[ERROR] agent.server.raft: failed to heartbeat to: peer=<ip>:8300 backoff time=<d> error=EOF` (the backoff starts at 10ms, doubles up to 2.5s, then stays at 2.5s) and `failed to appendEntries to: peer="{Nonvoter <id> <ip>:8300}" error=EOF`. There are also several `[WARN] agent.server.raft: unable to get address for server, using fallback address`. No line says what the peer is or why it fails.
- **`Status.RaftStats` and `0x08` from every server (obs).** Each of the three servers opened a `0x04` connection about every 4 s (60 to 62 per server per run) and sent two `Status.RaftStats` calls on it (9.19). Each server logged `[WARN] agent: error getting server health from server: server=m4d-mimic error=...` for each failure, 240 to 242 lines per server per run. Two `0x08` connections in `b-1` and three in `b-2` came from some of the servers, leader or follower. They sent `08`, then the HTTP/2 client preface `PRI * HTTP/2.0` and, in most, an empty SETTINGS frame. The sender logged `grpc: addrConn.createTransport failed to connect to {Addr: "unsu-ref-<ip>:8300", ServerName: "m4d-mimic", }`. Port 8302 of the mimic (named by `wan_join_port`) refused the WAN flood join (DEBUG lines only).
- **Autopilot (obs).** `/v1/operator/autopilot/health` answered **429** at every sample while the mimic was a member: `Healthy` false, `FailureTolerance` 1 (unchanged). The mimic's entry has `Healthy` false, `Voter` false, `SerfStatus` `alive`, `LastContact` `0s`, `LastIndex` 0, `LastTerm` 0 and `Version` `2.1.1` (reading, not observed: taken from its `build` tag, which is the only place the mimic gives that value). The Go servers' entries stayed healthy.
- **Leave (obs).** After the mimic's graceful leave, the leader logs: `EventMemberLeave`, `Removing LAN server`, `updating configuration: command=RemoveServer server-id=<id> server-addr=` (empty), `removed peer, stopping replication`, `agent.server.autopilot: removed server: id=<id>` and `deregistering member: ... reason=left`. In both runs they all came within 0.013 s. 30 s later the member is `left` (Serf status 3), it is gone from the Raft configuration, and autopilot health answers **200** `Healthy` true.

What it means for unsu (WIRE-005; reading, not observed): a 2.1.1 leader does not keep an unsu server out of its Raft group. It adds the server as a non-voter at once and keeps it there, unhealthy and never promoted. While the server is a member, the Go cluster's autopilot health reports 429 and the leader logs replication errors every 2.5 s. The Go cluster's leadership and voters were not disturbed in these runs, and the graceful leave of the unsu server undoes the membership.

## 9. Server-side rules: no leader, forwarding, blocking, errors, restore (M4a task 4)

Every fact here is an observation of Consul 2.1.1 as a black box, from hand-built msgpack-RPC sent to port 8300 and from recordings made on the accepting server. No Consul source was read for this section and no source licence applies (the Sources table has the rows). Where a fact is *open* it says so. Runs are named after the files in `fixtures/wire/rpc-port/consul-2.1.1/rpc-behaviour/` (one probe output per file; reproduction in 9.8), run on 2026-12-21; `n` is the number of samples, and each probe was run twice or more. Times are wall-clock seconds measured by the probe from the send of the request to the reply header. Durations on the wire are nanoseconds.

### 9.1 Method

- A probe container on a private `--internal` podman network (static server addresses `10.89.236.11` to `.13`, `bootstrap_expect` 3, `datacenter` `unsu-ref`, no ACLs, nothing published, no agent with egress) runs `fixtures/wire/rpc-port/rpc_probe.py`: Python standard library only, its own msgpack and yamux code, no unsu code. It sends `0x04`, opens yamux streams (window-update SYN, section 2), answers pings, and sends a header map and a body map by hand. Strings are written in the old raw form, unsigned integers in unsigned forms (section 4).
- The recordings of 9.5 and 9.6 use an nft redirect in each server's namespace and a timestamping proxy (`tapproxy.py`, decoded by `decode_tap.py` and `storm_stats.py`), the method of section 8 with timestamps.
- Servers were stopped with `podman stop` (a clean shutdown) or `podman kill` (the address then answers nothing: "no route to host"). Behaviour for a crashed process whose host still answers with a TCP reset may differ in the minute after a leader dies (9.3).

### 9.2 Errors at the RPC layer (extra item (a) of ruling R2)

The request header is a msgpack map (section 3). Two kinds of failure were observed. The bytes of an error reply are as in section 3.1: header `Error`, `Seq`, `ServiceMethod`, then the body as the empty map `0x80`.

**Kind 1: an error reply, then the server ends that stream.** The header has `Seq` and `ServiceMethod` of the request (as parsed), the body is `80`. After the reply the server half-closes the stream (a yamux FIN; no RST, no GoAway). A further request on the same stream is not answered; the session and a new stream are unaffected (run `errors-E1`, `errors-E2`, 26 cases each, equal outcomes; the same texts are in the server log as `[ERROR] agent.server.rpc: RPC error: conn=from=... error="..."`, `errors-E*.server-log.txt`).

| Request | `Error` text (exact) |
|---|---|
| Unknown service, `Foo.Bar` | `rpc: can't find service Foo.Bar` |
| Known service, unknown method: `Status.Nope`, `KVS.Nope` | `rpc: can't find method Status.Nope` (the full `ServiceMethod`) |
| No dot: `StatusLeader` | `rpc: service/method request ill-formed: StatusLeader` |
| `ServiceMethod` empty string, nil, or missing from the header; header map with a nil key | `rpc: service/method request ill-formed: ` (ends with a space; the reply header has `ServiceMethod` `""`; `Seq` is the request's, or 0 when the header had none or a nil key) |
| `Status.` (empty method) | `rpc: can't find method Status.` |
| `.Leader` (empty service) | `rpc: can't find service .Leader` |
| `Status.Leader.X` | `rpc: can't find service Status.Leader.X` |
| `status.leader` (lower case) | `rpc: can't find service status.leader` (names are case-sensitive) |
| Body is a string | `codec.decoder: Only encoded map or array can be decoded into a struct. (valueType: 6)` |
| Body is an integer (5) | `codec.decoder: Only encoded map or array can be decoded into a struct. (valueType: 2)` |
| Body is an array `[1, 2]` | `codec.decoder: readContainerLen: Unrecognized descriptor byte: hex: 1, dec: 1` |
| A body field of the wrong type (`Datacenter: 5`; `Key: 5` for `KVS.Get`) | `codec.decoder: readContainerLen: Unrecognized descriptor byte: hex: 5, dec: 5` (the byte is the first byte of the offending value) |
| Body is the unused byte `0xc1` | `codec.decoder: currentEncodedType: Undeciphered descriptor: Unrecognized descriptor byte: hex: c1, dec: 193` |
| Body map announces more pairs than it holds (truncated) | `i/o deadline reached`, **5.00 s** after the header (`errors-E*`, `S-slow-*`) |
| Body is nil (`c0`) | **no error**: an empty request, answered normally (`Status.Leader` answered) |

The body error texts come from the msgpack decoder and vary with the byte (`hex: 1`, `hex: 5`): a client cannot rely on them, only on the prefix `codec.decoder: `.  The same decoder errors in the *header* get no reply at all (next paragraph).

**Kind 2: no reply at all.** The header itself cannot be decoded into the request header struct. The server sends nothing and half-closes the stream (FIN) at once; the session and other streams stay. The server log has `RPC error: ... error="rpc: server cannot decode request: <decoder text>"`. Observed for: `ServiceMethod` an integer (`... readContainerLen: Unrecognized descriptor byte: hex: 7, dec: 7`); `Seq` a string (`... Unhandled single-byte unsigned integer value: Unrecognized descriptor byte: a1`); a header that is a string, an array, or the byte `0xc1` (`... Only encoded map or array can be decoded into a struct. (valueType: 6)`, `... readContainerLen: ... hex: 1`, and for `0xc1` `rpc: request header exceeds maximum allowed size`); and a header map larger than **512 bytes**.

**Header limit.** With a `ServiceMethod` string of n bytes the header is n + 23 bytes (raw16 string, 4-byte key `Seq`): 488 and 489 bytes (headers 511 and 512) are read and answered with the ill-formed error; 490 bytes (header 513), 500 and 1 MiB get kind 2 (`L-limits-1`, `L-limits-2`, n = 2, same outcome). The boundary is therefore 512 to 513 bytes; it is a header cap, not a body cap.

**Not errors of this layer** (the stream stays open and carries the next call, as section 3.1): an error the endpoint returns (`No path to datacenter` for an unknown `Datacenter` string, 0.001 s; `No cluster leader`, 9.3), and a request with `Seq` missing from the header (answered normally, reply `Seq` 0, the next call on the stream is answered; `errors-E*`).

**Body size and time.** A body size limit is *not determined*: the 5 s body deadline masks any cap (open item, 9.9). A `Status.Leader` body with a `Datacenter` string of 64 KiB, 1 MiB, 4 MiB, 16 MiB, 20 MiB and 32 MiB (`L-limits-1`, `-2`, `L-limits-big-1`, `-2`) was read in every run and answered `No path to datacenter`, and the same stream carried the next call. The reading has a deadline: **5 s from the first byte of the header** to the end of the body (corrected in M5 task 1, 9.20; the runs named here sent the header in one piece). A body that arrives later gets `i/o deadline reached` and the stream ends (kind 1). Evidence (`S-slow-1`, `S-slow-2`, n=2): header then a pause of 3 s or 4.5 s then the body is answered; a pause of 6 s fails at 5.00 s. A stream that is idle **before** the header (8 s, and a blocking query held for 10 minutes) is not cut by this deadline. Bodies of 48 MiB to 64 MiB (`L-limits-big-*`: `b50331648`, `b58000000`, `b64000000`, `b67000000`, `b67108864`) failed with `i/o deadline reached` at 5.25 to 5.40 s in both runs, which also loaded the host with a second cluster. In an earlier run on an idle host (terminal transcription, not saved) 48 MiB was accepted after 2.6 s, 58 000 000 bytes after 3.7 s and 67 000 000 bytes after 5.5 s (answered `No path to datacenter`), while 67 108 800 bytes and more failed at 5.2 s. So the failure follows the sender's speed: it is the 5 s deadline. The saved runs show bodies up to 32 MiB accepted; the larger results are timing-dependent and no size cap can be stated.

### 9.3 No leader (`performance.rpc_hold_timeout`)

State for the numbers below: three servers, two stopped (`podman stop`) for a minute or more, the third probed (`A2-no-leader`, `A3-*`), or a server started alone with `bootstrap_expect` 2 and so never elected (`A4-*`, `A6-*`). Every server in these states is a follower or candidate; Raft was trying elections.

| Call on a server with no leader | Result |
|---|---|
| Write (`KVS.Apply`, `Session.Apply`), default read (`KVS.Get`, `Catalog.ListNodes`, `Health.ServiceNodes`), consistent read (`RequireConsistent`) | Held, then `Error` **`No cluster leader`** with the empty-map body, stream stays open (A2, A3, A4, n = 11 or 12 per call; no other text) |
| `Status.Leader` | Answered at once: `Error` `""` and the body the **empty string** `""` (A2 pass 2, A6 x2; A2 pass 1, three seconds after the stop, still returned the dead leader's address) |
| `Status.Peers` | Answered at once: the list of the Raft peers the server knows (three addresses on the 3-server cluster, `[]` on the never-elected server) |
| Stale read (`AllowStale`) on a follower that **has data** | Answered at once from local state with **`KnownLeader` false** and `LastContact` = nanoseconds since the follower last heard from a leader: 45 596 938 178 (45.6 s) in A2 pass 1 and 113 735 643 937 (113.7 s) in pass 2, 68 s later and 68.1 s apart: it counts up |
| Stale read on a server that **never had a leader** (no Raft state) | **Not** answered locally: held, then `No cluster leader` (10.29 and 12.08 s for `KVS.Get`, 7.62 and 9.62 s for `Catalog.ListNodes`, A6) |

**Hold time.** The call is held at least `rpc_hold_timeout` and then answered with the error; the delay is not exactly the timeout.

| Run | `rpc_hold_timeout` | n | min | median | max |
|---|---|---|---|---|---|
| `A3-write`, `A3-read-default`, `A3-listnodes-default` (columns in this order; 3-server cluster, 2 down) | default 7 s | 12 each | 7.40 / 7.31 / 8.95 | 8.9 / 10.1 / 10.7 | 14.3 / 12.3 / 18.5 |
| `A4-solo-default-read`, `A4-solo-default-write` (never elected) | default 7 s | 12 and 11 | 7.07 / 7.57 | 8.5 / 8.9 | 13.5 / 14.4 |
| `A4-solo-hold3-read`, `A4-solo-hold3-write` (config `performance { rpc_hold_timeout = "3s" }`) | 3 s | 12 each | 3.03 / 3.39 | 4.05 / 4.32 | 6.40 / 8.05 |

So the minimum equals the configured hold (7 s, or 3 s) and the setting is honoured; the extra time (up to 11 s over 7 s, up to 5 s over 3 s, one 8.05 s sample) varies per call and its source is *open* (no jitter formula can be given from these runs; mean extra 2.1 to 4.6 s at 7 s and 1.2 to 1.6 s at 3 s). A write and a read wait alike. The 12th sample of `A4-solo-default-write` is the probe losing its connection when its server container was removed and is not counted (n = 11).

**Just after the leader dies** (a leader is lost with a quorum left, `A5a`, `A5b`: `podman kill` of the leader, then calls on a follower, 3 servers, 2 remain). For about 10 s the follower still believes in the old leader: `Status.Leader` answered the dead leader's address, a stale read answered with `KnownLeader` **true** and `LastContact` 10 252 592 381 (10.25 s) in A5a. A write was forwarded to the dead address and failed after 9.62 s (A5a), 9.82 s (A5b) and 6.84 s (A2 pass 1, when two servers stopped) with `Error` **`rpc error getting client: failed to get conn: rpc error: lead thread didn't get connection`**. Calls right after that behaved differently in the two runs: in A5a two calls (a write and a default read) failed at once, 0.000 s, with `Error` **`Raft leader not found in server lookup mapping`**; in A5b the next write succeeded after 1.14 s (election finished) and `Status.Leader` then showed the new leader. These two texts occur during a leader change, not in steady state. The 10 s of staleness may be an effect of the killed container's address not answering (the dial waits), so it is *open* whether a TCP reset shortens it.

### 9.4 Forwarding

Source: the recordings of the leader's port from the follower address (`forwarding/summary.txt`, `forwarding/follower-to-leader-messages.txt`, run 1; `forwarding-run2/`, run 2), `A0-with-leader`, `A7-maxstale-*`.

- **Which calls are forwarded.** On a follower, a default read, a consistent read (`RequireConsistent`) and every write are forwarded to the leader; an `AllowStale` read is answered **locally**. Evidence: the client agent's 293 forwarded `KVS.Get` requests in run 1 are all `AllowStale` false, and the agent's own `?stale` blocking read never appeared on the follower-to-leader connection; a stale read right after a write on a follower returned `Entries` null and `Index` 1 while a default read returned the entry (index 111; A0), so the stale read is the follower's local copy; stale reads on a follower kept answering with `LastContact` > 0 with `MaxStaleDuration` 1 ns, 1 ms, 2 s and 10 s (A7, n = 5 per run, 2 runs), so `MaxStaleDuration` did not make the follower forward. *Open:* in run 1 two of the client agent's stale calls were forwarded (both `Catalog.NodeServiceList`, `AllowStale` true, `MaxStaleDuration` 2 s, at 2.5 s and 14.1 s after the connection opened); the probe could not reproduce a forwarded stale read, so the rule behind them is unknown.
- **One session per follower and leader.** A follower holds **one** `0x04` yamux connection to the leader (`s3-from-11/000`: one file for the pair in run 1; run 2 has one per follower) and forwards every call on it. A new stream is opened for each call that is in flight at once, and an idle stream is reused for the next call: in run 1, 158 streams carried 391 requests on that connection; the client agent's burst of 150 concurrent blocking queries (9.6) became 150 concurrent forwarded streams, and in run 2 (200 queries) 201 requests were in flight on the one connection with no refusal, GoAway or RST. 20 sessions that each sent one write to the follower at once became 20 concurrent streams on that connection (all answered within 0.1 s, `par 20`). A blocking read on one stream does not delay writes on another stream of the same client session (`mix`: writes answered in 0.011 to 0.095 s while a 4 s blocking read was pending; n = 2 in run 1, 2 in run 2).
- **The same connection also carries the follower's own calls** to the leader: `Status.RaftStats` every 2 s and the client agent's sync calls (section 8.3). The yamux session pings: **both sides send a ping (SYN) every 30 s** with an opaque value that counts 0, 1, ...; the peer answers with an ACK of the same value (`ping flags=1`, then `flags=2`; seen at 30.0 s and 60.0 s on the follower connection and on the client agent connection).
- A follower's forwarding failure reaches the client as the `Error` text of its own reply; over HTTP the agent prefixes it with `rpc error making call: ` (`http-api.md` 3.7, 3.4 and `cli.md`), **the msgpack-RPC reply of a follower carries the prefix itself, once**: a call that the leader rejects, sent straight to a follower, comes back with `Error` `rpc error making call: Must provide ID` (`Session.Apply` destroy without an ID), `rpc error making call: Must provide node` (`Catalog.Register` without a node) and `rpc error making call: failed prepared query lookup: index error: UUID must be 36 characters` (`PreparedQuery.Get`, unknown ID), and the same calls sent to the leader return the bare text (n = 2 runs of 3 calls each on each; `rpc-behaviour/I3-follower-error-prefix.txt`). So the bare text of section 3.1 is a leader's reply (those captures were not forwarded); a forwarded error gets one prefix at the follower, and the HTTP "once or twice" (`http-api.md` 3.7) is that one plus, at most, one from the agent's own call to a server (the agent-side prefix was not isolated here). Texts of the two leader-change failures of 9.3 are the bare ones.
- **The forwarded request is the client's request**: `MaxQueryTime`, `MinQueryIndex` and `AllowStale` arrive at the leader unchanged (for example `MaxQueryTime` 8 000 000 000 and 1 200 000 000 000 forwarded as sent). The follower numbers the requests with its own `Seq` (the `Seq` of the follower connection counts all calls on it: 12, 13, 16, 17, ...), not the client's `Seq`.

### 9.5 Blocking queries over RPC (`MaxQueryTime`, `MinQueryIndex`, `AllowNotModifiedResponse`)

**The server applies the rules**, not the client agent. The agent copies the HTTP `wait` into `MaxQueryTime` without clamping (recorded: `?wait=20m` is 1 200 000 000 000, `?wait=1h` is 3 600 000 000 000, `?wait=90s` is 90 000 000 000, `?wait=500ms` is 500 000 000; no `wait` and `wait=0` are both `MaxQueryTime` 0; `?index=N` is `MinQueryIndex` N; `?stale` is `AllowStale` true, `?consistent` is `RequireConsistent` true; run `forwarding/client-agent-messages.txt`), and the rules of `http-api.md` 3.4.1 hold for a probe that sends the fields itself, on a leader-forwarded read and on a stale read answered by a follower.

| Run | `MaxQueryTime` sent | Replies after (s) | Result |
|---|---|---|---|
| `B-long-default-mqt0-1`, `-2`; `B-long-stale-mqt0-1`, `-2` (n = 4; default = forwarded to the leader, stale = local) | 0 | 306.8, 305.9; 308.5, 306.7 | The default wait is **300 s** plus 5.9 to 8.5 s (bound 300/16 = 18.75 s) |
| `B-long-*-mqt11m-*` (n = 4) | 660 000 000 000 (11 m) | 610.7, 628.5; 627.0, 619.3 | **Clamped to 600 s**, extra 10.7 to 28.5 s (bound 600/16 = 37.5 s) |
| `B-long-*-mqt20m-*` (n = 4) | 1 200 000 000 000 (20 m) | 610.3, 624.1; 616.3, 635.5 | Clamped to 600 s, extra 10.3 to 35.5 s |
| `B3-jitter-1s` (n = 40) | 1 000 000 000 | min 1.003, median 1.031, max 1.064 | between `MaxQueryTime` and `MaxQueryTime` + 1/16 (1.0625) plus about 2 ms |
| `B3-jitter-5s` (n = 12) | 5 000 000 000 | min 5.047, median 5.165, max 5.307 | bound 5.3125 |

The jitter is a random addition of 0 to `MaxQueryTime`/16 to the clamped wait, as over HTTP. Whether its base is the clamped wait or the requested one is still *not decided* by these runs: all eight clamped samples (11 m and 20 m) are below 600/16 = 37.5 s (the largest 35.5 s); a requested-wait base would allow up to 75 s for 20 m, and four samples all below half the bound have probability 1/16. The numbers favour the clamped base.

- **`MinQueryIndex` 0** returns at once with the current index, with or without a `MaxQueryTime` (`B2-minindex0-1`, `-2`: `KVS.Get` 0.001 to 0.006 s, `Catalog.ListNodes` 0.002 s, 2 calls each in 2 runs). An index **behind** the current one returns at once (`Catalog.ListNodes` with `MinQueryIndex` 1: 0.005 s and 0.002 s in `B2-*`, 0.001 s in `B4-*`). An index **ahead** of the current one blocks for the wait and returns the current index (`mix`: `MinQueryIndex` 2^40, `MaxQueryTime` 4 s: 4.04 to 4.25 s, n = 4, `Index` 44 and 50).
- **`AllowNotModifiedResponse`**. When it is true, the request blocks the whole wait with `MinQueryIndex` equal to the current index and nothing changed, the reply has **`NotModified` true**, `Index` equal to `MinQueryIndex`, `KnownLeader` true and **the payload field nil** (`Nodes` null for `Catalog.ListNodes`, `Services` null for `Catalog.ListServices`; `B4-notmodified-1`, `-2`, 2.00 to 2.09 s for a 2 s wait, 4 calls). With the flag false, the same call returns the full payload and `NotModified` false. A call whose `MinQueryIndex` is behind the current index answers at once with the full payload and `NotModified` false (B4). Only **`Catalog.ListNodes` and `Catalog.ListServices`** returned `NotModified` true; the other methods tried ignored the flag and answered the full reply after the wait with `NotModified` false: `KVS.Get`, `KVS.List`, `KVS.ListKeys`, `Health.ServiceNodes`, `Catalog.ServiceNodes`, `Catalog.NodeServices`, `Health.NodeChecks`, `Health.ChecksInState`, `Session.List`, `Coordinate.ListNodes`, `PreparedQuery.List` (`B5-*`, 2 runs, equal); `Catalog.NodeServiceList`, `Internal.ServiceDump`, `Internal.NodeDump`, `Internal.NodeInfo`, `Intention.List`, `Catalog.ServiceList`, `Health.ServiceChecks`, `Catalog.GatewayServices` (`B6-*`, 2 runs, equal). Two further calls of `B6` (`ConfigEntry.List`, `ConfigEntry.ListAll`) were not blocked by index and are not interpreted. Methods other than these 21 were not tried. A write that wakes a blocked RPC read was not run (the HTTP wake-ups are in `http-api.md` 3.4.2).

### 9.6 Streams of a client agent (extra item (b) of ruling R2)

Source: `forwarding/summary.txt` (run 1) and `forwarding-run2/summary.txt` (run 2): a Go client agent on the `reference`-like cluster, with N blocking HTTP queries sent to the agent at once (`curl ... /v1/kv/stormK/I?index=1&wait=8s`, different keys, so N concurrent `KVS.Get` blocking reads).

- The agent opens **one stream per call that is in flight** on one `0x04` connection, and sends a request on the new stream at once. Bursts of 60, 60 and 150 (run 1), 40, 40, 100, 100 and 193 (run 2; of the 200 curl processes of the last burst 193 requests fell into the burst) and 60 and 60 (run 3) were each carried on as many distinct streams as there were requests, all sent within 0.014 to 0.081 s, with no refusal, no GoAway, no RST and no error reply. The highest number of requests without a reply on one agent connection was **159** (run 1) and **201** (run 2); stream ids reached 431 in run 1. **No upper limit on concurrent streams was seen** up to 201.
- The agent **keeps at most 32 idle streams for reuse** and closes the others. After a burst, the next burst reused at most 32 streams and opened the rest as new streams: run 1, bursts of 60 (0 reused), 60 (32 reused, 28 new), 150 (32 reused, 118 new); run 2, 40 (0), 40 (31 reused, 9 new), 100 (32 reused, 68 new), 100 (32, 68), 193 (32 reused, 161 new); run 3, 60 (1, 59), 60 (32, 28). Run 3 recorded the closes: the client sent a FIN for 57 of its 97 streams (28 + 28 + 1) and no RST; the server answered each FIN with its own (`forwarding-run3/summary.txt`).
- Sequential calls reuse the same stream (section 2): after the bursts, five sequential reads ran on one stream.
- A call whose HTTP client has gone (curl stopped after 3 s) keeps its stream busy until the server replies (`MaxQueryTime`), so abandoned blocking queries hold streams too: in the first part of run 1 each abandoned blocking read took a new stream (streams 5, 7, 9, 11).
- The client agent normally holds **one** `0x04` connection and one `0x08` connection to one server (run 1: `s1-from-31/000` is `0x08`, `001` is `0x04`); a second short `0x04` connection to another server appeared in run 2 (`s3-from-31/001`, 4 requests in 10.9 s, then no traffic).
- The agent pings the server every 30 s on its connection and answers the server's ping (9.4).

What this means for `max_streams` (not a fact, for the unsu ruling): a server should accept at least the number of blocking queries the agents' HTTP clients can have open at once, plus a margin. The agent has no stream cap of its own that these runs reached (largest 201 in flight on one connection, no refusal), so the cap is the server's choice, and a follower's forwarding connection carries the sum of its clients' concurrent calls (201 on one connection with a single client agent).

### 9.7 Snapshot restore: half-close (`0x05`, `Op` 1)

Probe: `0x05`, the 45-byte header with `Op` 1 (section 6), then the 4326-byte archive of `fixtures/wire/rpc/consul-2.1.1-phase1/snapshot.snap`, on a single-server cluster (`E-restore`, `E-restore-hold150`, n = 2 per mode).

| What the client does after the archive | Server |
|---|---|
| Half-closes its write side (TCP FIN) | Restores (`restored user snapshot` in the log) and answers one header of the shape of section 6 step 2 (104 bytes, `Error` `""`, `Index` 0, `KnownLeader` false) after **0.04 to 0.05 s**, then closes |
| Sends the whole archive and does **not** half-close | **No reply and no close**: nothing within 25 s (n = 2) and nothing within 150 s (n = 1, `E-restore-hold150`); the server waits for the end of the stream |
| Half-closes after half the archive | Answers after 0.00 s with a 189-byte header whose `Error` is **`failed to read snapshot file: failed to read or write snapshot data: unexpected EOF`**, then closes; the server log has `[ERROR] agent.server: Failed to close snapshot decompressor: error="unexpected EOF"` (n = 2) |

So the end of the archive is the end of the stream: the server needs the half-close to answer. This settles the open question of section 6 for 2.1.1 (section 6 had it from v1.16.1 only). 

### 9.8 Reproduction

The committed decoded summaries and probe outputs are the evidence. A rerun gives different timings and addresses, not a bit-for-bit reproduction.

- `fixtures/wire/rpc-port/rpc-behaviour.sh up | probe N ARGS | solo N | single | stop N | start N | down` builds the networks and runs `rpc_probe.py` (scenarios `errors`, `limits`, `slow`, `calls`, `block`, `mix`, `par`, `restore`); the file names above are the outputs of those scenarios, with the call lists named in the first line of each file.
- `fixtures/wire/rpc-port/capture-forwarding.sh [OUTDIR]` runs 9.4 and 9.6 (set `STORM="40 40 100"` to change the burst sizes). Only the decoded summaries of the three runs (and the message lists of run 1) are committed; the raw recordings are about 2.7 MB per run and the script regenerates them.
- Raw per-run output (second runs equal the first apart from times and addresses) is in the files named in the sections above.
- Sections 9.10 to 9.15: `fixtures/wire/rpc-port/consul-2.1.1/rpc-behaviour/m4c-probes.sh ITEM RUN` with ITEM `a`, `b`, `c`, `d` or `ef` writes `M4c-ITEM-RUN.txt` beside it (network `unsu-m4c1`, `10.89.233.0/24`, `--internal`; servers `.11` to `.13`, client `.31`, single servers `.21`, `.22`, `.29`, probe `.50`; everything is removed at the end). Snapshot archives and raw tap logs stay in `WORK` and are not committed (the archives hold the cluster's throwaway CA key).
- Section 9.16: the same script with ITEM `g` to `n` and `NET=unsu-m4c2 P=10.89.234 PFX=m4c2` writes `M4c-ITEM-RUN.txt` (servers `.11` to `.13`, single servers `.21` and `.22`, probe `.50`; everything is removed at the end). Items `m` and the first part of `g` read the recording `rpc/consul-2.1.1-phase1/conns/000` in a container with `--network none`.
- Section 9.17: the same script with ITEM `o` to `w` and `NET=unsu-m4c3 P=10.89.235 PFX=m4c3` writes `M4c-ITEM-RUN.txt` (servers `.11` to `.13`, probe `.50`; everything is removed at the end). Item `r` builds its archives in a container with `--network none`; they and the saved archives stay in `WORK`.
- Section 9.18: the same script with ITEM `x` and `NET=unsu-m4c4 P=10.89.238 PFX=m4c4` writes `M4c-x-RUN.txt` (server `.11`, client agent `.31`; the two stubs share the server's network namespace; everything is removed at the end). It first builds `m4c_h2stub.go` in the dev image with `--network none`; the binary stays in `WORK`.
- Section 9.19 and the Go leader's side in 8.7: `fixtures/server/m4d/run.sh ITEM RUN` with ITEM `a` or `b` writes `logs/ITEM-RUN.txt` (item `b` also `logs/b-RUN-mimic.txt`). It uses the `--internal` network `unsu_m4d1`, `10.89.250.0/24`: servers `.11` to `.13`, mimics `.40` and `.41`, probe `.50`. Item `b` needs `run.sh build` first. `teardown.sh` removes only what the runs create (`fixtures/server/m4d/PROVENANCE`).

### 9.9 What the settled facts leave *open*

- The extra hold time beyond `rpc_hold_timeout` (up to +11 s at 7 s) and whether its distribution is a jitter or a retry artefact.
- Whether a follower that finds its leader dead by a TCP reset (not an unreachable address) answers `No cluster leader` sooner than the 6.8 to 9.8 s of 9.3, and when the two leader-change texts appear.
- The rule that forwarded two stale `Catalog.NodeServiceList` calls of the client agent (9.4).
- Whether the base of the jitter is the clamped or the requested wait (9.5).
- `NotModified` for methods other than the 21 tried; `AllowNotModifiedResponse` on a woken (not timed-out) query.
- The **server-side stream cap**: of 300 streams opened in one burst, the 258th and later ones were reset (9.20). Whether that counts open streams or streams not yet accepted is open. Method: open 300 streams slowly, each with a blocking `KVS.Get`; repeat on a follower.
- A **body size cap**: send bodies of 1, 2, 4 ... MiB at a rate that finishes inside the 5 s deadline (a local sender, or raise the sender's speed by sending from the server's own network namespace) and note the first size refused and how.
- The agent's idle-stream limit of 32 as a configuration value, and whether it depends on the connection (only one agent version was observed).
- After a restore (9.10): what the two Raft entries after the restore's own index (321 and 322) carry; (the index rule when the archive's `Index` is *below* the server's last Raft index is answered in 9.17 r: one above the server's last index). Tried: `consul info` (Raft indexes) and the `X-Consul-Index` of seven table reads, 2 s after the restore; the entries moved no table index. Method: read `consul info` at once after the restore reply and again after 2 s, and read more tables (autopilot configuration, system metadata, feature gates, Connect CA) to find the one whose index is 321 or 322.
- A request that the state refuses with an error for `Catalog.Deregister`, `Coordinate.Update` and `Operator.AutopilotSetConfiguration` (9.12: none found among those tried; the refusals of 9.17 o and v come before the state, and a stale `CAS` answers `false`, 9.17 q). Tried: unknown node, unknown service and unknown check for `Catalog.Deregister`; an unknown node for `Coordinate.Update`; a stale `CAS` for the autopilot configuration. Method: send further requests that pass the endpoint's checks but conflict with the state (for example a deregister of a check bound to a service on another node), on the leader, and record the `Error` and the leader's log.
- An upper limit on the `0x05` request header (9.11: 4 MiB accepted). Tried: save headers of 511 bytes to 4 MiB on the leader only. Method: save headers of 16, 64 and 256 MiB on the leader, restore headers of the same sizes, and both on a follower; note the first size refused and how.
- What sets the order of `Status.Peers` and `list-peers` when a cluster forms (9.15: fixed afterwards, different between runs). Tried: two runs of the same three-server setup, order read before and after three leader changes. Method: form clusters with a chosen join order (start the servers one at a time, each joining only the ones already up) and compare the order with the join order and with the order of the servers' first Raft membership entries.

- What the second Raft entry is that a `KVS.Apply` `set` of a 512 KiB value adds (9.16 i: `last_log_index` +2, +1 for 1 KiB). Entries that no client sent can land in the same window (9.16 n: one small write gave +2; g: coordinate writes), so the index step alone does not show that the second entry belongs to the write. Tried: `consul info` before and after each write on an idle one-server cluster, two runs, two configurations. Method: write values of 64, 128, 256 and 512 KiB and note from which size the step is 2; save a snapshot over `0x05` before and after and compare the records, or read the follower's log at trace level.
- Which of `last_log_index`, `commit_index` and `applied_index` the `LastIndex` of `Operator.RaftGetConfiguration` follows (9.16 n: the three were equal at every sample). Tried: `consul info` on each server right before and after the call, before and after one write, two runs. Method: pause two of three servers (`podman pause`), send a write to the leader so that it cannot commit, then read `consul info` and a stale `Operator.RaftGetConfiguration` on the leader while `last_log_index` is above `commit_index`.
- Whether `ConsistencyLevel` in an RPC reply is ever non-empty (9.16 g). Tried: 30 read methods with default, `AllowStale` and `RequireConsistent`, on the leader and on a follower (180 calls per run, two runs), and the 39 replies of the recording: always `""`. Method: send reads with `MaxStaleDuration`, `UseCache` and `StaleIfError` set, on the leader and on a follower, and record the field.
- What sets the order of `Servers` in a stale `Operator.RaftGetConfiguration` answered by a follower (9.16 n: different from the leader's order, the same on one server across the calls of one run). Tried: default and stale calls on each of three servers, before and after one write, two runs. Method: send stale calls on every server across several leader changes and server restarts, and compare each server's order with the order of its own Raft configuration entries, its join order and the leader's order.
- Whether a `Coordinate.Update` for a node that is not registered takes a Raft entry (9.17 o: no error, the node never listed; `last_log_index` moved by 1 within 6 s in both runs, but the servers' own coordinate writes land in such windows, and the coordinate table index went from 30 to 31 in both runs while `last_log_index` reached 32 in run 1 and 31 in run 2). Tried: `consul info` and `Coordinate.Node` before and 6 s after the update, on the leader, two runs. Method: on a one-server cluster whose own coordinate is already written, send only that update and read `consul info` before and after, or save a snapshot over `0x05` before and after and compare the coordinate records.
- What sets the delay before a valid `Coordinate.Update` is readable (9.17 o, o7: 4.02 to 4.52 s in four samples, polled every 0.25 s) and what bounds it. Tried: two updates per run on the leader, two runs. Method: send 20 updates at random moments, poll `Coordinate.Node` every 0.05 s, and plot the delays against the moment of sending; a fixed batch period shows as delays spread evenly up to that period.
- What sets the order of the `Coordinates` entries of `Coordinate.ListDatacenters` (9.17 o: not by name, not by distance from the answering server, and different between two calls 1 ms apart). Tried: three calls on the leader and three on a follower, two runs. Method: send 50 calls to one server and count the orders; compare with the order of the WAN members in `consul members -wan`.
- A `0x05` header naming another datacenter **on a follower** (9.17 r: on the leader a save and a restore with `Datacenter` `other` both answer `No path to datacenter`). Tried: the leader only, two runs. Method: send the same save and restore to a follower, with and without `AllowStale`, and record the reply and whether the server closes or resets.
- Whether a client can lose the reply to a `0x05` request with `Op` 2 to the TCP reset that follows it (9.17 r: seen once, in a take that is not committed). Tried: one restore with `Op` 2 per run, two committed runs and one discarded take, with the 4 326-byte Phase 1 archive. Method: send 20 `Op` 2 restores with a large archive (several MiB) and count the replies that arrive whole, cut, or not at all.
- What the removed server answers to `Status.Leader` after a Raft peer removal (9.17 p: `""` in both committed runs, the leader's address in a discarded take, 10 s after the removal). Tried: one call 10 s after the removal per run. Method: call `Status.Leader` on the removed server every 0.5 s from the removal for 60 s and record when the answer changes.
- Whether an RPC write above 524 289 bytes meets any upper limit (9.16 i: values and txn bodies up to 524 289 bytes were stored, with both configurations). Tried: nothing larger than 524 289 bytes on the write path (9.2 shows bodies of a `Status.Leader` up to 32 MiB read, not written). Method: send `KVS.Apply` `set` and `Txn.Apply` with values of 1, 4, 16 and 32 MiB at a rate that finishes inside the 5 s body deadline, and record the reply, the stored length and the Raft index step.
- Whether a 2.1.1 client agent sends `Subscribe` again after its 10th refusal, and what sets the gaps (9.18: none in the 67 s and 54 s after the 10th, gaps roughly doubling before it). Tried: one service, two runs, about 2 minutes after the first read. Method: keep the SUB=1 part running for 15 minutes after the first read, with the stub logging every `Subscribe` call.
- What turns a client agent's refused streaming read from HTTP 500 into `200 []` with `X-Consul-Index: 1` (9.18: run 1 still answered 500 at the 10th refusal, run 2 already answered `200 []` before it), whether a `?cached` read changes the same way, and whether a read of another service starts a new series of 500s. Tried: one service, `?index=1&wait=2s` reads only after the change. Method: after the change, send `?cached` and a read of a second registered service, and repeat the blocking read with `wait` of 10 s and 60 s.

### 9.10 Index after restoring an archive whose `Index` is above the server's (M4c task 1, item a)

Runs `M4c-a-1` and `M4c-a-2` (`m4c-probes.sh a`; both runs gave the same indexes). Source: one server that bootstraps itself (`bootstrap_expect` 1) and takes 300 KV writes over HTTP; its last Raft index is then 319, and the archive it saves over `0x05` has `Index` 319 in the save reply and in `consul snapshot inspect` (`Term` 2, 300 `KVS` records). Target: a fresh one-server cluster with last Raft index 19. The archive is restored into the target over `0x05` with the half-close (section 9.7); the reply comes after 0.07 to 0.08 s with `Error` `""`, `Index` 0, `KnownLeader` false.

| Read on the target | Before the restore | 2 s after the restore | After one KV write |
|---|---|---|---|
| `X-Consul-Index` of `/v1/kv/?recurse` | 1 | **319** | 323 |
| `/v1/catalog/nodes` | 19 (run 2: 16) | 17 | 17 |
| `/v1/catalog/services`, `/v1/health/state/any` | 15 (run 2: 14) | 15 | 15 |
| `/v1/session/list`, `/v1/query`, `/v1/coordinate/nodes` | 1 | 1 | 1 |
| Raft `last_log_index` = `commit_index` = `applied_index` (`consul info`) | 19 | **322** | 323 |
| Raft `last_snapshot_index` | 0 | **320** | 320 |
| Raft `term` | 2 | 2 | 2 |

- Every table index after the restore is the **archive's** value, the value the source showed before the save (KV 319, nodes 17, services 15, ...); the target's own values are replaced, not kept as a floor: the nodes index went from 19 down to 17 in run 1 and from 16 up to 17 in run 2.
- The restore itself sits at **archive `Index` + 1** in the target's Raft log: `last_snapshot_index` 320 and the log lines `snapshot restore progress: ... last-index=320 last-term=2` and `restored user snapshot: index=320`. The target's own log was at 19, so its Raft index jumps by about 300.
- Two more entries (321 and 322) were in the log 2 s after the restore, before any client write; what they carry was not identified (*open*). They changed none of the table indexes read.
- The next write, a KV `PUT` over HTTP on the server, got **index 323** (`CreateIndex` = `ModifyIndex` = 323, `X-Consul-Index` 323), the Raft index after 322. A second write over msgpack-RPC (`KVS.Apply`) got 324 (`KVS.Get` `CreateIndex` 324, reply `Index` 324). So a write after the restore takes the next Raft index, which is above every index the archive's tables carry.
- In short, for the case tried (archive `Index` above the server's last Raft index): Consul's Raft index itself jumps to the archive's `Index` + 1, the table indexes are the archive's, and the next write takes the next Raft index after the restore. The case of an archive whose `Index` is *below* the server's last Raft index was not run.

### 9.11 The snapshot stream (`0x05`): stale, follower, no leader, header size (M4c task 1, item b)

Runs `M4c-b-1` and `M4c-b-2` (`m4c-probes.sh b`; the outcomes agree, the indexes and times differ by one or two units). Three servers as in 9.1, then the same cluster with two servers stopped, then a server alone with `bootstrap_expect` 2. The header is the 44-byte map of section 6 (45 bytes with the type byte); a restore sends the archive and half-closes (9.7).

| Request | Server | Reply |
|---|---|---|
| Restore, `AllowStale` true | leader, follower | after 0.01 s, `Error` **`stale not allowed for restore`**, `Index` 0, `KnownLeader` false. The server then closes without reading the archive: the probe, which had sent it, sees a TCP reset after the reply |
| Save, `AllowStale` false | leader | the reply header after 0.03 to 0.06 s (`KnownLeader` true, `LastContact` 0, `Index` the leader's index), the archive (gzip, `1f 8b 08`), then the server closes. The client need not half-close |
| Save, `AllowStale` false, the client does **not** half-close | follower | **No reply and no close** within 30 s (2 runs) |
| Save, `AllowStale` false, the client half-closes after the header | follower | as on the leader, after 0.03 s: `KnownLeader` true, `LastContact` **0**, `Index` the leader's index, then the archive |
| Save, `AllowStale` false, with half-close | leader | the same as without it |
| Save, `AllowStale` true (with or without the half-close) | follower | answered after 0.03 s **without** the half-close: `KnownLeader` true, `LastContact` > 0 (3.6 to 45 ms: the follower answers from its own state, as a stale read does in 9.3), `Index` 36 or 37 (the cluster had no writes in between), then the archive |
| Restore, `AllowStale` false | follower | after 0.14 to 0.15 s (the leader: 0.08 to 0.16 s): `Error` `""`, `Index` 0, `KnownLeader` false, the same as a leader's reply (9.7) |

So a save sent to a follower that is not stale gets a reply that looks like the leader's (`LastContact` 0; the forwarding itself was not recorded), and only after the client has half-closed its side; on the leader, and for a stale save on a follower, the request header is enough. A restore on a follower behaves as on the leader.

**No leader.** On the last server of a cluster that lost two of three servers 60 s before, and on a server that never had a leader (`bootstrap_expect` 2, alone), a save and a restore (two of each per state, per run) are answered **at once**: after 0.01 to 0.02 s, `Error` **`No cluster leader`**, `Index` 0, `KnownLeader` false, `LastContact` 0. There is **no hold**: unlike msgpack-RPC (9.3, at least `rpc_hold_timeout`), the `0x05` path does not wait for a leader. After a save's error the server closes; after a restore's error the probe sees a reset (the archive was not read).

**Header size.** The `0x05` request header has **no 512-byte limit** (that limit is msgpack-RPC's, 9.2): save requests whose header map was exactly 511, 512, 513, 1 024, 4 096, 65 536, 1 048 576 and 4 194 304 bytes (the `Token` string padded) were all answered with a reply header and an archive, in 0.02 to 0.06 s, on the leader. A larger header was not tried; an upper limit is not determined.

### 9.12 Raft-apply error prefixes on the leader (M4c task 1, item c)

Runs `M4c-c-1` and `M4c-c-2` (`m4c-probes.sh c`; every `Error` text is the same in both runs). One msgpack-RPC request per write method that the state refuses, sent to the **leader** (a follower adds `rpc error making call: ` in front, 9.4). Every error reply has the empty-map body `{}`. That the stream stays open after such a reply rests on section 3.1 and was not re-observed here: the probe opens a new stream after each error reply. Times are about 0.007 s for a refusal on the apply path (a Raft round) and 0.000 s for a refusal before it.

| Method | Request | Reply `Error` (exact) |
|---|---|---|
| `KVS.Apply` | `Op` `lock` with an unknown `Session` | `raft apply failed: invalid session "<session id>"` |
| `Session.Apply` | `create` for a node that is not registered | `apply failed: Missing node registration` |
| `Session.Apply` | `create` on `server-1` listing a check that does not exist | `apply failed: Missing check 'no-such-check' registration` |
| `PreparedQuery.Apply` | `create` bound to an unknown `Session` | `raft apply failed: invalid session "<session id>"` |
| `Txn.Apply` | a KV `cas` with a stale `ModifyIndex`; a KV `lock` with an unknown session | **no RPC error**: `Error` `""`, reply `Results` nil and `Errors` `[{OpIndex 0, What "failed to set key \"c/txn\", index is stale"}]` and `[{OpIndex 0, What "invalid session \"<session id>\""}]` |
| `Catalog.Register` | node `server-1`, which has an ID and a `serfHealth` check that is not `critical`, with another node `ID` | **bare**, no prefix: `failed inserting node: Error while renaming Node ID: "<new id>": Node name server-1 is reserved by node <old id> with name server-1 (<its address>)`; the leader logs `[WARN] agent.fsm: EnsureRegistration failed: error="<same text>"` (followers log it too). With `serfHealth` critical or absent, or an old node without ID, such an ID change is accepted; this holds for an ID that no other node holds. With an ID another node holds, a request without `SkipNodeUpdate` is a rename: a rename onto a name whose `serfHealth` is `passing` or `warning` is refused, with ` (<new address>)` after the quoted ID; `PUT /v1/txn` answers 409 with the text without `failed inserting node: `. The ` (<new address>)` is part of the text of a rename, not of an ID change; a holder without an ID gives `reserved by node  with name` (two spaces): `server.md` 5.6 |
| `Catalog.Register` | a `Check` naming a `ServiceID` that is not registered (refused before the apply, 0.000 s) | bare: `Unknown service ID 'no-such-service' for check ID 'c1'` |
| `Catalog.Deregister` | an unknown node; a known node with an unknown `ServiceID`; with an unknown `CheckID` | no error (`Error` `""`, body `{}`): no refusal by the state was found |
| `Coordinate.Update` | an unknown node | no error, after 0.001 s; 8 s later `Coordinate.ListNodes` does not list the node, and the leader logs no `WARN` or `ERROR` line (only those levels were collected) |
| `Operator.AutopilotSetConfiguration` | `CAS` true with a stale `ModifyIndex` (1; current 4) | no error, body `false`; the configuration is unchanged |

So three forms occur: `raft apply failed: ` (KV and prepared queries), `apply failed: ` (sessions), and the bare state text (catalog register). `Txn.Apply` reports state refusals inside its reply, not as an RPC error. For `Catalog.Deregister`, `Coordinate.Update` and `Operator.AutopilotSetConfiguration` no request that the state refuses with an error was found (*open*: other requests may exist). The HTTP texts of `http-api.md` 3.7 for KV acquire and session create match these RPC texts.

### 9.13 `Operator.FeatureGateGet` (M4c task 1, item d)

Runs `M4c-d-1` and `M4c-d-2` (`m4c-probes.sh d`).

**A fresh server's reply.** On a one-server cluster (`bootstrap_expect` 1) a few seconds after its election, `Operator.FeatureGateGet` with the query options only (and again with `AllowStale` true) answers at once with `Error` `""` and a body with these keys: `Backend` 0, `ConsistencyLevel` `""`, `Features` (a list of two maps), `Index` 8 (run 2: 7), `KnownLeader` true, `LastContact` 0, `NotModified` false, `ResultsFilteredByACLs` false, **`Uninitialized` false**. The two `Features` entries, in this order:

| Key | First entry | Second entry |
|---|---|---|
| `Name` | `api-gateway-upstream-routing` | `localized-dns` |
| `Description` | `Compose API Gateway HTTPRoutes with upstream routing policy` | `Add inline virtual DNS and egress recursor DNS listeners to connect-proxy sidecars` |
| `Stage`, `MinVersion`, `Owner` | `experimental`, `2.1.0`, `proxycfg` | the same |
| `DefaultEnabled`, `DesiredEnabled`, `EffectiveEnabled` | false, false, false | the same |
| `Eligible` | true | true |
| `BeforeMinimumVersion`, `Reason`, `Source` | `disabled`, `default-disabled`, `registry-default` | the same |
| `PolicyIndex`, `StatusIndex` | equal to the reply's `Index` (8; run 2: 7) | the same |

`Index` is a low Raft index written while the cluster formed; both runs answered the same apart from it.

**A client agent whose server does not know the method.** A 2.1.1 client agent joined a one-server cluster whose port 8300, for connections from the client's address, was redirected (nft, in the server's namespace) to a stub on the server's network (`m4c_probe.py stub`). The stub answers the yamux session itself, relays every msgpack-RPC call to the real server unchanged, but answers `Operator.FeatureGateGet` with the unknown-method error reply of 9.2 (`Error` `rpc: can't find method Operator.FeatureGateGet`, the request's `Seq` and `ServiceMethod`, body `{}`) and then ends that stream with a FIN, as a real server does. A control run relayed `Operator.FeatureGateGet` as well. Every connection was observed for 100 s after the agent started, in both runs.

- **Retries.** The agent does not give up and does not block on the gate: it sends `Operator.FeatureGateGet` (`AllowStale` true, `MaxQueryTime` 60 s, `MinQueryIndex` **0**) 2.94 to 3.39 s after its first sync (the stub runs) and then **every 5.0 s** (gaps 5.00 to 5.05 s), each time on a new stream (the old one was ended): 19 such calls in the stub's log in each run. In the control run it sends one call with `MinQueryIndex` 0, then one blocking call (answered after 62 to 63 s, the 60 s wait plus jitter) and no others.
- **Log.** Each refused call gives two lines in the agent's log, `[ERROR] agent.client: RPC failed to server: method=Operator.FeatureGateGet server=<ip>:8300 error="rpc error making call: rpc: can't find method Operator.FeatureGateGet"` and `[WARN]  agent: failed to refresh client feature gates: error="rpc error making call: rpc: can't find method Operator.FeatureGateGet"` (21 `ERROR` and 20 `WARN` lines when the log was read, in each run; the HTTP call below adds an `ERROR` line without a `WARN`). Before the join, in both modes, the agent logs `failed to fetch initial client feature gates: error="No known Consul servers"` and `failed to refresh client feature gates: error="No known Consul servers"` once each.
- **Everything else works.** The agent keeps the server (no line removes it or marks it failed), keeps one `0x04` connection, and its sync, `Coordinate.Update` and the reads and writes of a workload pass: after 100 s, `PUT /v1/kv/d` 200, `GET /v1/catalog/nodes` 200, `consul members` lists both nodes `alive`.
- **HTTP.** `GET /v1/operator/features` on the agent sends one `Operator.FeatureGateGet` (`AllowStale` false, `MaxQueryTime` 0); refused, the agent still answers **200 with body `[]`** (control: 200 with the two gates).

So, for an unsu server that does not implement the method: the unknown-method error keeps a 2.1.1 client agent working, at the cost of one call and two log lines every 5 s and an empty gate list; implementing the method with the reply above removes both.

### 9.14 `OperatorService/TransferLeader` success (M4c task 1, item e)

Runs `M4c-ef-1` and `M4c-ef-2` (`m4c-probes.sh ef`). The tool is the one of section 5.1: a 2.1.1 client agent makes the gRPC call for `POST /v1/operator/raft/transfer-leader` (no `id`), and the `0x08` connections are recorded on the accepting server (nft redirect in each server's namespace, `tapproxy.py`), here on a three-server cluster as in 9.1 with one client agent; the HTTP/2 frames are decoded with the HPACK package that the Go tree vendors (`m4c_h2dec.go`). Three transfers per run, 10 s apart; each answered HTTP 200 `{"Success":true}` and moved the leadership.

- **Path of the call.** The client agent sends it on its own `0x08` connection to one server (run 1: server-3; run 2: server-1), with `:authority` the server's node name. A server that is not the leader forwards it to the leader on a server-to-server `0x08` connection, with **`:authority` `leader`** and the same empty request message (run 1: once, when server-3 was a follower; run 2: all three times). The leader's reply is the same on both links.
- **Request.** `HEADERS` (`:method` POST, `:scheme` http, `:path` `/hashicorp.consul.internal.operator.OperatorService/TransferLeader`, `:authority`, `content-type` `application/grpc`, `user-agent` `grpc-go/1.83.2`, `te` `trailers`), then one `DATA` frame with `END_STREAM` holding the gRPC message `00 00 00 00 00`: uncompressed, length 0 (no `ID`, field 1 absent).
- **Success reply**, three HTTP/2 frames on the call's stream, the same in every one of the 6 client calls and 4 forwarded calls:
  1. `HEADERS` with `END_HEADERS` (flags `0x04`): `:status` 200, `content-type` `application/grpc`. First call on a connection: block `88 5f 8b 1d 75 d0 62 0d 26 3d 4c 4d 65 64` (14 bytes); later calls on the same connection `88 c0` (dynamic-table reference).
  2. `DATA`, no flags: **`00 00 00 00 02 08 01`**, an uncompressed gRPC message of 2 bytes, protobuf field 1 (varint) = 1, that is `success` true (field number as in section 5.1).
  3. Trailers: `HEADERS` with `END_STREAM` and `END_HEADERS` (flags `0x05`): **`grpc-status` `0`** and **`grpc-message` empty** (`""`, present with a zero-length value). First call on a connection: block `40 88 9a ca c8 b2 12 34 da 8f 01 30 40 89 9a ca c8 b5 25 42 07 31 7f 00` (24 bytes: two literals with incremental indexing, Huffman-coded names, the value `0` as one raw byte, an empty value); later calls `bf be` (dynamic-table references).
- No `grpc-status-details-bin` or other trailer, no `RST_STREAM` after the reply. One forwarding connection of run 2 (server-1 to server-3) carries a `GOAWAY` from the forwarding server (last stream 1, code 0, debug data `client transport shutdown`) in the decoded output; that output lists each direction separately and the timestamped tap logs are not committed, so its order relative to the reply is not shown. The HPACK bytes depend on the connection's dynamic table, so a peer must decode, not compare bytes; the decoded fields and the `DATA` bytes are what both runs share.

### 9.15 Order of `Status.Peers` across leader changes (M4c task 1, item f)

Runs `M4c-ef-1` and `M4c-ef-2`: `Status.Leader` and `Status.Peers` sent to each of the three servers before the first transfer and 10 s after each of the three transfers of 9.14 (12 calls of each per run), and `consul operator raft list-peers` on server-1 at the same moments.

| Run | Leaders (start, after 1, 2, 3) | `Status.Peers` on every server, every time |
|---|---|---|
| `M4c-ef-1` | server-3, server-2, server-3, server-2 | `["10.89.233.13:8300", "10.89.233.12:8300", "10.89.233.11:8300"]` |
| `M4c-ef-2` | server-3, server-2, server-3, server-2 | `["10.89.233.12:8300", "10.89.233.13:8300", "10.89.233.11:8300"]` |

- The order is the **same on all three servers** and **does not change** when the leader changes: the leader is not moved to the front, and the list is not sorted by address.
- It is the **order of `consul operator raft list-peers`** (run 1: server-3, server-2, server-1; run 2: server-2, server-3, server-1), which also stayed fixed through the transfers.
- It **differs between runs** of the same setup: it is set when the cluster forms, and neither the first leader (server-3 in both runs) nor the node name decides it. What sets it is *open*; the facts above are what a client can rely on.
- `Status.Leader` returned the new leader's address on every server 10 s after each transfer.

### 9.16 Query meta, `Datacenter`, size checks, filters, session and KV refusals, autopilot state, Raft configuration indexes (M4c-2 task 14, items g to n)

Runs `M4c-g-1` to `M4c-n-2` (`m4c-probes.sh ITEM RUN`, each item run twice; network `unsu-m4c2`, `10.89.234.0/24`, `--internal`, set by `NET`, `P` and `PFX` as in 9.8). Unless a paragraph says otherwise the cluster is the one of 9.1: three servers, `bootstrap_expect` 3, no ACLs. Requests carry `Datacenter` `unsu-ref` and `Token` `""` unless the item changes them. The two runs of every item agree. They differ only in times, Raft indexes, generated IDs, the leader's address and the order of the peers.

**(g) Query meta by consistency mode.**

*From the recording.* `rpc/consul-2.1.1-phase1` `conns/000` (decoded in `M4c-g-*`, part g0; one server, so every reply comes from the leader). Every reply that carries query meta has `ConsistencyLevel` `""`, `Backend` 0, `LastContact` 0 and `NotModified` false. This holds for all 39 such replies, of `Catalog.*`, `Health.*`, `KVS.Get`, `KVS.List`, `KVS.ListKeys`, `Session.Get`, `Session.List`, `Session.NodeSessions`, `Session.Renew`, `Coordinate.ListNodes`, `Coordinate.Node`, `PreparedQuery.List`, `PreparedQuery.Get`, `PreparedQuery.Execute`, `PreparedQuery.Explain` and `Operator.FeatureGateGet`, whether the request was default, `AllowStale` (the agent's own calls) or `RequireConsistent` (Seq 45). `KnownLeader` is true in all of them except the two `Session.Renew` replies (Seq 49 and 55), which have **`KnownLeader` false**. These replies carry no query meta: `Status.Leader` (a string), `Status.Peers`, `Catalog.ListDatacenters` and `Coordinate.ListDatacenters` (lists), and the write replies. `Operator.RaftGetConfiguration` has only `Index` and `Servers`; `Operator.AutopilotGetConfiguration`, `Operator.ServerHealth` and `Operator.AutopilotState` have only their own keys (5.1).

*New runs.* Every read method of 5.1 and `Session.Renew` were sent three ways: default, `AllowStale` true, and `RequireConsistent` true. Each was sent once to the leader and once to a follower. That is 30 methods and 180 calls per run, all answered with `Error` `""`.

| Server, mode | `KnownLeader` | `LastContact` | `ConsistencyLevel` | `Backend` |
|---|---|---|---|---|
| Leader, all three modes | true | 0 | `""` | 0 |
| Follower, default or `RequireConsistent` (forwarded, 9.4) | true | 0 | `""` | 0 |
| Follower, `AllowStale` (answered locally) | true | **> 0**: 4.5 ms to 19.4 ms (run 1), 0.1 ms to 67.7 ms (run 2), in nanoseconds, all 21 methods | `""` | 0 |
| `Session.Renew`, every mode, on leader and follower | **false** | **0**, even with `AllowStale` on the follower | `""` | 0 |

- `ConsistencyLevel` was the empty string in every reply, including `AllowStale` and `RequireConsistent` requests. `Backend` was 0 and `NotModified` false everywhere.
- The meta-less replies listed above stay meta-less in all three modes.
- `Index` is the index of the table read. It was the same in all six combinations: catalog and health 28 (run 2: 30), KV 29 (31), sessions 30 (32), and prepared-query `List` and `Get` 31 (33). `PreparedQuery.Execute` and `PreparedQuery.Explain` returned **`Index` 1** in every mode on both servers and in the recording. `Coordinate.ListNodes` and `Coordinate.Node` returned 1 until the servers' coordinates were first written; in run 2 that happened before the last group (the follower's `RequireConsistent` calls), which returned 34.

**(h) `Datacenter` empty or absent** (`M4c-h-*`). Sent to the leader and to a follower. Each request carried `Datacenter` `""`, or no `Datacenter` key at all.

| Call | `Datacenter` `""` | `Datacenter` left out |
|---|---|---|
| `Status.Leader` | answered: the leader's address | answered: the leader's address |
| `Status.Peers` | answered: the peer list | answered: the peer list |
| `KVS.Get` | answered with query meta (`KnownLeader` true) | answered |
| `KVS.Apply` `set` | answered `false`, and the value is written (a later `KVS.Get` returns it) | answered `false`, written |

So an empty or missing `Datacenter` is treated as the server's own datacenter, for reads and writes alike, on the leader and on a follower. **No call got `No path to datacenter`.** The control `Status.Leader` with `Datacenter` `other` got `No path to datacenter` (9.2) in the same runs.

**But it is stored as it comes** (observed, M9 task 12, `SERVERS=go CLIENT=unsu fixtures/api/compat.sh catalog txn` with an agent that sent none): a node that `Catalog.Register` or a node operation of `Txn.Apply` makes with an empty `Datacenter` has an empty one in every later answer, HTTP and RPC. In the recordings through an agent of Consul it is the agent's own, so that one fills it in.

**(i) Size checks over RPC** (`M4c-i-*`). A one-server cluster (`bootstrap_expect` 1) was run twice per run: once with the default configuration, and once with `-hcl 'limits { kv_max_value_size = 1024, txn_max_req_len = 1024 }'`. Each `KVS.Apply` write was followed by a key list over RPC, the stored length over HTTP, and the Raft indexes from `consul info`. A `Txn.Apply` write was followed by the Raft indexes only: its evidence is the `Results` entry of its reply (the key with a new `CreateIndex`) and the index step.

| Request over RPC | Default configuration | Limits 1024 |
|---|---|---|
| `KVS.Apply` `set`, `Value` 1 024 and 1 025 bytes (limits run only) | | `Error` `""`, reply `false`; stored with that length |
| `KVS.Apply` `set`, `Value` 524 288 bytes | `Error` `""`, reply `false`; stored, 524 288 bytes | the same |
| `KVS.Apply` `set`, `Value` 524 289 bytes | `Error` `""`, reply `false`; stored, 524 289 bytes | the same |
| `Txn.Apply`, one KV `set`, msgpack body of exactly 1 024 and 1 025 bytes (limits run only) | | `Error` `""`, `Errors` nil, the `Results` entry with the new index |
| `Txn.Apply`, the same, body 524 288 bytes | `Error` `""`, `Errors` nil, applied | the same |
| `Txn.Apply`, the same, body 524 289 bytes | `Error` `""`, `Errors` nil, applied | the same |

- **The RPC endpoints apply neither limit.** No RPC write was refused, so no refused write exists to move `last_log_index`. Every accepted write moved it.
- The same server's HTTP API did apply the limits (control, both runs). With the defaults, `PUT /v1/kv` with a 1 025-byte body answered 200. With a 524 289-byte body it answered **413** with the body `Request body(524289 bytes) too large, max size: 524288 bytes. See https://developer.hashicorp.com/docs/agent/config/config-files#kv_max_value_size.`, and a 1 652-byte `PUT /v1/txn` answered 200. With the limits configuration, both KV bodies got 413 with `max size: 1024 bytes`, and the 1 652-byte `PUT /v1/txn` got 413 with `Request body(1652 bytes) too large, max size: 1024 bytes. See https://developer.hashicorp.com/docs/agent/config/config-files#txn_max_req_len.`. The server logs each 413 as `[ERROR] agent.http: Request error: ... error="<same text>"`.
- *Raft entries.* A `KVS.Apply` `set` of 524 288 or 524 289 bytes moved `last_log_index` by **2**, in both runs and both configurations. A set of 1 024 or 1 025 bytes moved it by 1. A `Txn.Apply` with a 512 KiB value moved it by 1, except one 1 025-byte `Txn.Apply` in run 1 (limits), which moved it by 2. What the second entry carries is *open* (9.9). Entries that no client sent also land in such windows: in item n one small `KVS.Apply` `set` raised the leader's index by 2 (27 to 29) in both runs, and in g run 2 the servers' coordinates were written between two groups of reads.
- The probe's own limit: it sends no yamux window updates, so it cannot read a reply above the initial 256 KiB window. A `KVS.Get` of the 512 KiB value stalled in the probe in the first attempt of this item. That attempt is not committed: the item was rerun with a key list and an HTTP length check instead.

**(j) `Filter` on KV and session reads** (`M4c-j-*`, on the leader). There were two entries of each kind: keys `f/a` and `f/b`, and sessions `s1` and `s2` on `server-1`.

| Method | `Filter` matching one entry | `Filter` `Nope == 1` |
|---|---|---|
| `KVS.List` (`Key == "f/a"`) | **unfiltered**: both entries, `Error` `""` | unfiltered, no error |
| `KVS.ListKeys` (`Key == "f/a"`) | unfiltered: both keys | unfiltered, no error |
| `Session.List` (`Name == "s1"`) | unfiltered: both sessions | unfiltered, no error |
| `Session.NodeSessions` (`Name == "s1"`) | unfiltered: both sessions | unfiltered, no error |
| Control: `Catalog.ListNodes` (`Node == "server-1"`) | filtered: one node | `Error` **`Failed to create boolean expression evaluator: Selector "Nope" is not valid`**, body `{}` |

So these four methods ignore `Filter` entirely: an invalid selector is not even parsed. The same key on a catalog read is applied and validated.

**(k) `Session.Apply` over RPC** (`M4c-k-*`, on the leader).

- **`create` with `Session.ID` set to a fresh UUID:** the reply is a **new** ID that the server chose, not the one sent. `Session.Get` of the sent ID returns `Sessions` nil, and `Session.List` lists only the new ID.
- **`destroy` of an unknown ID:** `Error` `""`, reply `""` (the same as a successful destroy, 5.1). `last_log_index` did not move in either run.
- **`Op` `renew`** (with an unknown ID, and with the ID that `create` had sent): `Error` **`Invalid session operation "renew"`**, body `{}`, after 0.001 s. This is bare: it has no `apply failed: ` prefix, unlike the state refusals of 9.12. (In run 1 `last_log_index` moved by one between the destroy and after the renews, and in run 2 it did not, so the move was not the renew's.)

**(l) `KVS.Apply` refusals** (`M4c-l-*`, on the leader).

- **`Op` `frob`:** `Error` **`unknown KV operation: frob`**. It is bare, with no `raft apply failed: ` prefix, the body is `{}`, and it comes after 0.001 s. **`last_log_index` did not move** (27 before and after, both runs), and the key was not written.
- **`lock` with `Session` `""`:** `Error` **`raft apply failed: missing session`**, body `{}`. `last_log_index` moved by **1** in both runs, so the refusal is an applied Raft entry, as for the unknown session of 9.12. The key was not written. A control `set` moved the index by 1 more.

**(m) `Operator.AutopilotState` reply** (`M4c-m-*`: the reply of `conns/000` Seq 78, decoded with its msgpack formats; no new run). The reply is one map of six keys in sorted order, with no query meta:

- `Ext` nil.
- `FailureTolerance` positive fixint 0.
- `Healthy` true.
- `Leader`: the leader's server ID as a raw16 string.
- `Servers`: a map keyed by server ID.
- `Voters`: an array of server IDs.

Each `Servers` entry is a map of four keys:

- `Health` {`Healthy` bool, `StableSince` a 15-byte raw string: the binary time of `snapshot.md` section 6, here with zone bytes `0000` and not `ffff`}.
- `Server` {`Address` the RPC address, `Ext` nil, `ID`, `IsLeader` bool, `Meta` {`consul-network-segment` `""`, `consul-version` `2.1.1`}, `Name` the node name, `NodeStatus` `alive`, `NodeType` `voter`, `RaftVersion` fixint 3, `Version` `2.1.1`}.
- `State` `leader`.
- `Stats` {`LastContact` 0, `LastIndex` 46, `LastTerm` 2}.

The types are in `schema/consul-2.1.1.toml` as `AutopilotStateReply`, `AutopilotStateServer`, `AutopilotStateServerHealth`, `AutopilotStateServerInfo` and `AutopilotStateServerStats`. Those names are chosen here, because the Go names are not on the wire. Integer widths, and the unit of `LastContact`, are open. The recording is one server, so a follower's entry (`State`, non-zero `LastContact`) is not observed.

**(n) `Operator.RaftGetConfiguration` indexes** (`M4c-n-*`). On each server the probe read `consul info` (`last_log_index`, `commit_index`, `applied_index`), sent `Operator.RaftGetConfiguration` default and then `AllowStale`, and read `consul info` again. It did this before and after one `KVS.Apply` `set` on the leader.

- **The reply's `Index` is 0** in every reply of both runs: all three servers, both modes, before and after the write, and also in the recording (Seq 72). It does not follow any Raft index.
- **`LastIndex` is the same number in every `Servers` entry of one reply.** It is the answering server's own index, not a per-peer value. A default request (forwarded to the leader) shows the leader's index: 27 before the write and 29 after it, on all three servers. A stale request shows the follower's own index. After the write, a follower whose `consul info` still read 28 answered `LastIndex` 28 for all three entries while the leader answered 29. The one small write raised the index by 2 (27 to 29) in both runs; what the second entry carries was not identified.
- At every moment sampled, `last_log_index`, `commit_index` and `applied_index` were **equal** on each server (27, then 28 or 29). So these runs cannot tell which of the three `LastIndex` follows: *open* (9.9).
- The order of `Servers` in a default reply is the order of `consul operator raft list-peers` (9.15). The stale replies of followers listed the servers in other orders (for example server-1, server-2, server-3 on server-1 in run 1, while the leader's order was server-3, server-1, server-2).

### 9.17 Coordinates, Raft peer removal, operator reads, `0x05` refusals and the save index, `Filter`, catalog and health read options, `Source` order, catalog write refusals, operator health (M4c-2b task 20, items o to w)

Runs `M4c-o-1` to `M4c-w-2` (`m4c-probes.sh ITEM RUN`, each item run twice; network `unsu-m4c3`, `10.89.235.0/24`, `--internal`, set by `NET=unsu-m4c3 P=10.89.235 PFX=m4c3` as in 9.8). The cluster is the one of 9.1: three servers, `bootstrap_expect` 3, no ACLs. Requests carry `Datacenter` `unsu-ref` and `Token` `""` unless the item says otherwise. "Leader" and "follower" are the servers that `consul operator raft list-peers` named at the start of the run. The two runs of every item agree unless a paragraph names a difference; they differ in times, Raft indexes, generated IDs, which server leads, and the coordinates the servers compute for themselves. Coordinates sent by the probe use `Error` 1.5, `Adjustment` 0.0 and `Height` 0.0001 unless the item says otherwise.

**(o) Coordinates over RPC** (`M4c-o-*`).

- *Right after the first election.* The probe polled `Status.Leader` on server-1 every 0.1 s from the moment the three containers started; it named a leader after 4.80 s (run 1) and 5.92 s (run 2). At once (0.001 s after that) `Coordinate.ListNodes` on the leader returned **`Coordinates` nil** (msgpack nil, not an empty array) and **`Index` 1**, with `KnownLeader` true; `Coordinate.Node` for `server-1` returned the same. The servers' own coordinates appeared later: the coordinate table index was still 1 about 12 s after the containers started and was 29 about 21 s after it, in both runs.
- *No coordinate.* `Coordinate.Node` for a node registered without a coordinate (`o-node`) and for a node that does not exist returned `Error` `""`, `Coordinates` nil and `Index` equal to the coordinate table's index at that moment (1 before any coordinate existed, later 29, 30 or 31): the reply is the same for both nodes.
- *Refused updates*, sent to the leader (body `{}`, after 0.000 to 0.001 s):

| `Coordinate.Update` request | Leader's `Error` (exact) | Follower's `Error` |
|---|---|---|
| `Coord.Vec` with 7 numbers (registered node) | `incompatible coordinate` | `rpc error making call: incompatible coordinate` |
| `Coord.Vec` with 8 numbers, one of them NaN | `invalid coordinate` | (not sent) |
| 8 numbers, `Height` +Inf | `invalid coordinate` | (not sent) |
| 8 finite numbers for a node that is not registered (`o-ghost`) | **no error**: `Error` `""`, body `{}` (as 9.12) | (not sent) |

  `last_log_index` on the leader did not move at the reply in any case. Six seconds later it had moved by 1 after the 7-number, the NaN and the unregistered-node updates, and not after the +Inf update, in both runs (the runs of the first commit, since overwritten, had the 7-number case at 0 and the +Inf case at 1). The servers' own coordinate writes land in these windows: after the refused updates the coordinate table index rose with `last_log_index` while `o-node` still had no coordinate, so those entries were not the refused updates. `o-ghost` never appeared (`Coordinate.Node` returned nil 6 s later); after its update the table index followed `last_log_index` in run 2 (31) and stayed one below it in run 1 (31 against 32). Whether an update for an unregistered node takes a Raft entry is *open* (9.9).
- *When a valid update becomes readable* (item o7): a well-formed 8-number update for a registered node (`o-node`, then `o-node2`) on the leader, then `Coordinate.Node` for that node every 0.25 s. The coordinate was first returned **4.27 s and 4.02 s** (run 1) and **4.27 s and 4.52 s** (run 2) after the update's reply, with the stored values as sent; until then `Coordinates` was nil. Each time the reply's `Index` jumped at that moment (33 to 35, 35 to 38), and `last_log_index` moved by 1 to 3 over the same span. So the update is not applied at the reply but in a later batch, about 4 to 4.5 s later in these four samples; whether the delay is a fixed period and what bounds it is *open* (9.9).
- *`Coordinate.ListDatacenters`*, with the body `{}` (no `Datacenter`, no `Token`), with `Datacenter` `unsu-ref` only, and with both, on the leader and on a follower: every call answered at once with `Error` `""` and the same shape, a list of **one** map with keys `AreaID` `wan`, `Datacenter` `unsu-ref` and `Coordinates`: one entry per server, each a map with `Node` (the node name, `server-1`, without a datacenter suffix), `Segment` `""`, `Partition` `""` and `Coord` (`Vec` of 8 floats, `Error`, `Adjustment`, `Height`). No query meta. The follower's values differ from the leader's at the same moment, so a follower answers this call itself. **The order of the entries is not fixed**: it was not by name and not by distance from the answering server, and it changed between two calls 1 ms apart on the same server (run 1 on server-3: server-3, server-1, server-2, then server-2, server-3, server-1; run 2 on server-1: server-1, server-2, server-3, then server-3, server-1, server-2). A client must not rely on it.
- *Blocking `Coordinate.ListNodes`* (`MinQueryIndex` = the `Index` of a call just before, `MaxQueryTime` 10 s, on the leader, two calls per run): the call returns either when a coordinate write raises the index, with the new `Index` (run 1: after 6.064 s, 31 to 33; run 2: after 4.205 s, 32 to 33), or at the end of the wait with the same `Index` and the full list (10.152 s and 10.364 s). `NotModified` was false in all four (9.5).

**(p) Raft peer removal over RPC** (`M4c-p-*`).

| Request | Leader's `Error` (exact; body `{}`, 0.000 to 0.001 s) |
|---|---|
| `Operator.RaftRemovePeerByID`, `ID` a fresh UUID | `id "<uuid>" was not found in the Raft configuration` |
| `Operator.RaftRemovePeerByID`, `ID` `""` | `id "" was not found in the Raft configuration` |
| `Operator.RaftRemovePeerByAddress`, `Address` `10.89.235.99:8300` | `address "10.89.235.99:8300" was not found in the Raft configuration` |
| `Operator.RaftRemovePeerByAddress`, `Address` `""` | `address "" was not found in the Raft configuration` |

On a follower each text comes back with the prefix `rpc error making call: ` (9.4). None of the four moved `last_log_index`.

*Removing a live follower by `ID`*, through the leader: `Error` `""`, body `{}`, after 0.005 s; the leader logs `[WARN]  agent.server.operator: Removed Raft peer with id: peer_id=<id>`.

| When (on the leader) | `Operator.RaftGetConfiguration` | `Status.Peers` |
|---|---|---|
| 1 s after the reply | `Index` 0, two `Servers` (the leader, `Leader` true, and the other follower), `LastIndex` the leader's index | the two remaining addresses, in their earlier order (9.15) |
| 10 s after the reply | the same two servers | the same two addresses |

- *The removed server's view* 10 s after the removal (it keeps running): `Status.Leader` `""` in both committed runs (an earlier take of run 1, not committed, answered the leader's address here: the value depends on when the removed server notices the removal, so it is *not settled*, 9.9), `Status.Peers` the two remaining addresses (not its own), and a stale `Operator.RaftGetConfiguration` the two remaining servers, both with `Leader` false.
- *It comes back by itself.* The leader adds the removed server again **without any action**, as a non-voter: about 55 s after the removal `list-peers` showed it with `Voter` false, and 25 s later with `Voter` true. The leader's log line `added peer, starting replication` for it came 47.6 s (run 1) and 51.9 s (run 2) after the removal, and in both runs exactly 60.0 s after the leader's own `added peer` lines at its election (that is, on a 60 s cycle of the leader, not a fixed time after the removal). It is appended at the end of `Status.Peers`. A restart of its container afterwards left all three as voters.

**(q) Operator reads with blocking options** (`M4c-q-*`). `MinQueryIndex` 2^40 and `MaxQueryTime` 3 s, sent to the leader and to a follower, without and with `AllowStale` (4 calls of each method per run):

| Method | Time to the reply | Index field of the reply |
|---|---|---|
| `Operator.RaftGetConfiguration` | **at once** (0.001 s): does not block | `Index` 0 (as 9.16 n) |
| `Operator.AutopilotGetConfiguration` | **at once** (0.000 to 0.001 s): does not block | no query meta; `CreateIndex` 4 and `ModifyIndex` 4 (the configuration's own indexes) |
| `Operator.FeatureGateGet` | **blocks** the whole wait: 3.006 to 3.157 s | `Index` 8, unchanged; `KnownLeader` true; `LastContact` 0 except a stale call on a follower (41.7 ms, 12.6 ms) |

The `Operator.AutopilotGetConfiguration` reply has the keys `CleanupDeadServers` true, `CreateIndex`, `DisableUpgradeMigration` false, `LastContactThreshold` 200 000 000, `MaxTrailingLogs` 250, `MinQuorum` 0, `ModifyIndex`, `RedundancyZoneTag` `""`, `ServerStabilizationTime` 10 000 000 000 and `UpgradeVersionTag` `""` (durations in nanoseconds).

*`Operator.AutopilotSetConfiguration` with `CAS` true*: with `Config` equal to the current reply (all ten keys, `ModifyIndex` 4) and `MaxTrailingLogs` 251, the reply is **`true`** after 0.005 s; `last_log_index` moved by 1 and the next read shows `MaxTrailingLogs` 251 and `ModifyIndex` equal to the new `last_log_index` (30 in run 1, 29 in run 2), `CreateIndex` still 4. The same request again (its `ModifyIndex` 4 is now stale, `MaxTrailingLogs` 252) answers **`false`**, `Error` `""`, and the configuration stays at 251 (as 9.12).

**(r) The `0x05` stream: refused restores and the save index** (`M4c-r-*`). Restores on the leader, each sent as in 9.7 (header, archive, half-close). The refused archives were built from `rpc/consul-2.1.1-phase1/snapshot.snap` (`m4c_probe.py mkbad`); a control archive repacked from it unchanged was accepted, so the repacking alone does not cause a refusal.

| Archive or header | Reply (after) | `Error` (exact) |
|---|---|---|
| Empty (0 bytes) | header, then close (0.01 s) | `failed to decompress snapshot: EOF` |
| 100 zero bytes | the same | `failed to decompress snapshot: gzip: invalid header` |
| gzip of 1 KiB of `x` (not a tar) | the same | `failed to read snapshot file: failed reading snapshot: archive/tar: invalid tar header` |
| The archive with one hex digit of the `state.bin` line of `SHA256SUMS` changed | the same | `failed to read snapshot file: failed checking integrity of snapshot: hash check failed for "state.bin"` |
| The archive repacked with its tar padded with zero blocks to 10 KiB (3 072 bytes after the tar's end blocks) | the same | `3072 unread uncompressed bytes remain` |
| Header with `Op` 2 (archive and half-close as for a restore) | header after 0.01 s, then a **TCP reset** (the archive is not read) | `unrecognized snapshot op 2` |
| Header with `Datacenter` `other` (the unchanged archive) | header after 0.01 s, then a **TCP reset** (the archive is not read) | **`No path to datacenter`**; `last_snapshot_index` did not move |
| **Save** with `Datacenter` `other` (no half-close) | header after 0.01 s, then close; **no archive** follows | **`No path to datacenter`** |
| The archive with a record of type 99 after its last record (`meta.json` `Size` and both sums made to match) | **no reply**; the connection closes after 0.03 to 0.04 s | the leader **process exits** (container exit code 2); its last log line is `panic: failed to restore snapshot: failed to restore snapshot <term>-<index>-<ms>: msg type <99> is a Consul Enterprise log entry. Consul CE cannot restore it` |

- *More archives* (item `w23-restore` of `fixtures/api/server-agent/`, 2026-12-26): 36 bodies sent as above to the leader, with the `Error` of each, are in the table of `http-api.md` 9.26; the text is that of `PUT /v1/snapshot` on the leader. The first row for 100 zero bytes holds from 10 bytes on; 1 to 9 bytes (1 and 9 tried) are `failed to decompress snapshot: unexpected EOF`.
- Every refused reply has `Index` 0, `KnownLeader` false and `LastContact` 0, and the server closes after it; when it refuses a restore by its header (`Op` 2, `Datacenter` `other`) the probe sees a TCP reset, since the archive it sent is not read. **`last_log_index` read right after a refused reply was unchanged** in every case but one (the save with `Datacenter` `other` in run 2: +1); moves of 1 within the next 2 s followed some refusals and not others, as the servers' coordinate writes do on their own (item o), so no refusal was seen to take a Raft entry.
- In an earlier take of run 1 (not committed) the reset after the `Op` 2 reply arrived before the probe had read the whole reply (82 bytes of a map of 8 keys). A client **may** lose that reply: *unverified*, seen once in a take that is not committed and not reproduced in `M4c-r-1` and `M4c-r-2` (9.9).
- *Restore index.* The accepted restores sat at **one above the larger of the archive's `Index` and the server's last Raft index**: the control archive (`Index` 50) restored into a server at 29 (run 1) and 30 (run 2) gave `last_snapshot_index` 51 (log `restored user snapshot: index=51`); the unchanged Phase 1 archive (`Index` 50, `Datacenter` `unsu-ref`) restored next into the server now at 53 (run 1) and 54 (run 2) gave 54 and 55 (log `restored user snapshot: index=54`, `index=55`). Two seconds later `last_log_index` was 2 or 3 above that (53; 56 and 58), as in 9.10. (In the first committed version of this section that second restore was labelled `Datacenter` `other`: the probe script did not pass the variable into the probe container, and the header said `unsu-ref`. The rerun sends `other`, and that restore is refused, row above.)
- *After the type-99 restore.* The leader had logged `copied to local snapshot` for the archive before it failed. The two other servers elected a new leader within 15 s. When the crashed server's container was started again, it logged `[ERROR] ... failed to restore snapshot: id=<the same snapshot> ... error="msg type <99> is a Consul Enterprise log entry. Consul CE cannot restore it"`, then restored its previous snapshot instead and rejoined; 30 s later `list-peers` showed three voters. (The goroutine stack after the panic line is not kept in the run files.)
- *Save index.* A save on the leader replied after 0.03 s with `Index` equal to `last_log_index` and `commit_index` at that moment (78 in both runs). The save also **took a Raft snapshot**: `last_snapshot_index` read right after it equalled the same number. The archive's `meta.json` had `Index` the same number and `ID` `<term>-<index>-<unix ms>`. After three `KVS.Apply` writes, a second save gave `Index`, `last_log_index`, `last_snapshot_index` and `meta.json` `Index` all 3 higher (81).

**(s) `Filter` per method** (`M4c-s-*`, on the leader). State: nodes `n-a` (service `web`, checks) and `n-b` (services `web` and `db`), three services `hf-1` to `hf-3` on `n-a`, the three servers, prepared queries `q-a` and `q-b`, coordinates for `n-a` and `n-b`. Each method was sent with no `Filter`, with the selector in the table (it matches one entry), with `Nope == 1`, and with the unparsable `Node ==`.

| Method | Selector that matches one entry | Result |
|---|---|---|
| `Catalog.ListNodes` | `Node == "n-a"` | filtered (one node) |
| `Catalog.ListServices` | `ServiceName == "web"` | filtered (`Services` has only `web`) |
| `Catalog.ServiceNodes` (`web`) | `Node == "n-a"` | filtered |
| `Catalog.NodeServices` (`n-b`) | `Service == "db"` | filtered (`Services` has only `db`) |
| `Catalog.NodeServiceList` (`n-b`) | `Service == "db"` | filtered |
| `Health.NodeChecks` (`n-b`) | `ServiceName == "db"` | filtered |
| `Health.ServiceChecks` (`web`) | `Node == "n-a"` | filtered |
| `Health.ServiceNodes` (`web`) | `Node.Node == "n-a"` | filtered |
| `Health.ChecksInState` (`any`) | `Node == "n-a" and CheckID == "c-web"` | filtered |
| `PreparedQuery.List` | `Name == "q-a"` | **ignored**: both queries, for all three selectors, no error |
| `Coordinate.ListNodes` | `Node == "n-a"` | **ignored**: all five nodes, for all three selectors, no error |
| `Coordinate.Node` (`n-a`) | `Node == "n-a"` | **ignored**: the one entry, for all three selectors, no error |

For the nine methods that filter, `Nope == 1` gets `Error` `Failed to create boolean expression evaluator: Selector "Nope" is not valid` and `Node ==` gets ``Failed to create boolean expression evaluator: 1:8 (7): no match found, expected: "-", "0", "\"", "`", [ \t\r\n], [1-9] or [a-zA-Z]`` (the characters as printed: backslash-t, backslash-r, backslash-n), both with the body `{}`. With 9.16 (j), `Filter` is ignored by `KVS.List`, `KVS.ListKeys`, `Session.List`, `Session.NodeSessions`, `PreparedQuery.List`, `Coordinate.ListNodes` and `Coordinate.Node`.

**(t) Catalog and health read options** (`M4c-t-*`, on the leader, the state of item s; node meta `n-a` {`env` `prod`, `rack` `r1`}, `n-b` {`env` `prod`, `rack` `r2`}; `web` tags `a`, `common` on `n-a` and `b`, `common` on `n-b`).

- **`NodeMetaFilters`** {`rack`: `r1`} and {`env`: `prod`, `rack`: `r2`}: `Catalog.ListNodes`, `Catalog.ServiceNodes`, `Health.ServiceNodes` and `Health.ChecksInState` return only the matching node's entries (`n-a`, then `n-b`; with two pairs every pair must match; the servers, which carry other meta, are left out). **`Health.NodeChecks` ignores it**: node `n-a` with the filter {`env` `prod`, `rack` `r2`} still returned all four of `n-a`'s checks.
- **Tags** (`Catalog.ServiceNodes` and `Health.ServiceNodes` of `web`, the same result for both):

| Request | Nodes returned |
|---|---|
| no tag fields | `n-a`, `n-b` |
| `ServiceTag` `a` (no `TagFilter`), or with `TagFilter` false | `n-a`, `n-b`: **not filtered** |
| `ServiceTag` `a`, `TagFilter` true | `n-a` |
| `ServiceTags` [`a`, `common`] without `TagFilter`, or with it false | `n-a`, `n-b`: not filtered |
| `ServiceTags` [`a`, `common`], `TagFilter` true | `n-a` (every listed tag must be present) |
| `ServiceTags` [`a`, `b`], `TagFilter` true | none: the list field is **nil**, `Error` `""` |
| `ServiceTags` [`common`], `TagFilter` true | `n-a`, `n-b` |

- **`HealthFilterType`** on `Health.ServiceNodes` of `hf` (instance `hf-1` passing, `hf-2` warning, `hf-3` critical): left out, 0 and 3: all three; **1**: passing and warning (critical dropped); **2**: passing only. No call got an error.
- **`Health.ChecksInState` with `State` `bogus`**: `Error` `""` and `HealthChecks` **nil** (no refusal); the control `State` `warning` returned the one warning check.

**(u) Order by `Source.Node`** (`M4c-u-*`, on the leader). Nodes registered in this order: `u-far` (coordinate `Vec[0]` 2.0), `u-b` (0.75), `u-c` (no coordinate), `u-src` (0.5), `u-a` (0.25), `u-0` (no coordinate), the other seven vector components 0; each with service `u-svc` and a passing check; prepared query `u-q` for `u-svc`. So `u-a` and `u-b` are at equal distance from `u-src`. Each call was sent three times with `Source` {`Datacenter` `unsu-ref`, `Node` `u-src`}, with `Source.Node` `nobody` (not a node), and without `Source`.

| Method | No `Source`, or `Source.Node` unknown | `Source.Node` `u-src` |
|---|---|---|
| `Catalog.ListNodes` | by node name, every call (`server-1`, `server-2`, `server-3`, `u-0`, `u-a`, ...) | `u-src`, `u-a`, `u-b`, then the others with a coordinate by distance, then the nodes **without** a coordinate by name |
| `Catalog.ServiceNodes`, `Health.ServiceNodes` | by node name | `u-src`, `u-a`, `u-b`, `u-far`, `u-0`, `u-c` |
| `PreparedQuery.Execute` | **a different order in every call** (shuffled) | `u-src` first, `u-far` after `u-a` and `u-b`, the nodes without a coordinate last; the tie `u-a`/`u-b` and the pair `u-0`/`u-c` came in either order across calls (run 2) |

- The catalog and health methods gave the same order in all three calls of both runs; ties (`u-a`, `u-b`) and the nodes without a coordinate keep name order (`u-a` was registered after `u-b`, so this is not registration order).
- In run 1 the servers had no coordinate yet and came after `u-far` with `u-0` and `u-c`, by name. In run 2 they had one and sat between `u-b` and `u-far` in the order server-2, server-3, server-1; that is the order of the distances to `u-src` computed from the vectors plus both heights (0.500224, 0.500237, 0.500250).
- An unknown `Source.Node` gives no error and no sorting.
- The same `Source` on a follower with `AllowStale` gave the same order as on the leader.

**(v) Catalog write refusals** (`M4c-v-*`). Sent to the leader; on a follower the same texts come back with the prefix `rpc error making call: `. Body `{}`, 0.000 to 0.001 s.

| Request | `Error` (exact) |
|---|---|
| `Catalog.Register` without `Node` | `Must provide node` |
| `Catalog.Register` with `Node`, no `Address`, `SkipNodeUpdate` false | `Must provide address if SkipNodeUpdate is not set` |
| `Catalog.Register` with a `Service` that has an `ID` but no `Service` name | `Must provide service name (Service.Service) when service ID is provided` |
| `Catalog.Register` with a `Service` that has neither `ID` nor `Service` | `service name (Service.Service) is required; both Service ID (Service.ID) and Service Name cannot be empty` |
| `Catalog.Deregister` without `Node` (body `{}` apart from the query options) | `Must provide node` |

`Catalog.Register` refuses an empty `Node` or `Address` (table above); no limit on the length or characters of `Node`, `Address`, `NodeMeta` and `TaggedAddresses`, or on the number of pairs, was found (tried up to 1 MiB and 32 768 pairs). It refuses a service's `Meta` over 64 pairs, 128-byte keys or 512-byte values, with invalid key characters or with the key prefix `consul-`: the limits, the exact `Error` texts and the other write paths are in `http-api.md` 4.3.1 (`fixtures/server/m4d2-meta/`).

Controls in the same runs: a complete `Catalog.Register` and a `Catalog.Deregister` of its node answered `Error` `""` with the body `{}` after 0.007 to 0.021 s.

**(w) `Operator.ServerHealth` and `Operator.AutopilotState` with their msgpack formats** (`M4c-w-*`; `m4c_probe.py typedcalls`). Sent to the leader, and to a follower default and with `AllowStale`.

- *Who answers.* A default call on a follower returns the leader's reply (the same values, 9.4). A stale call on a follower is answered by the follower: its `LastContact` values differ from the leader's at the same moment.
- *`Operator.ServerHealth`*: a map of `FailureTolerance` (fixint 1), `Healthy` (bool) and `Servers`, an array with one map per server of twelve keys: `Address` (fixstr), `Healthy` (bool), `ID` (raw16), `LastContact`, `LastIndex`, `LastTerm` (integers), `Leader` (bool), `Name` (fixstr), **`SerfStatus` the integer 1** for an alive member (not a string; HTTP shows `alive`), `StableSince` (the 15-byte binary time of `snapshot.md` section 6, zone bytes `0000`), `Version` (fixstr `2.1.1`) and `Voter` (bool). No query meta.
- *A follower's entry in `Operator.AutopilotState`* (the leader's is in 9.16 m): `State` **`voter`**; `Server.IsLeader` false, `NodeStatus` `alive`, `NodeType` `voter`; `Stats` {`LastContact` > 0, `LastIndex`, `LastTerm`}; `Health` {`Healthy` true, `StableSince`}. `Voters` listed the leader first in every reply of both runs.
- **`LastContact` is in nanoseconds**: the RPC values 64 601 980 (run 1), 63 579 144 and 7 133 906 (run 2) of the paused-follower step appear in the HTTP replies of the same leader (`/v1/operator/autopilot/health`, `/state`) as `"64.60198ms"`, `"63.579144ms"` and `"7.133906ms"`. It is the same number in both replies of one moment. The leader's own entry has 0. With a follower paused (`podman pause`) for 3 s, its `LastContact` in both replies was still the value from before the pause: the figures are refreshed periodically, not per call.
- *Integer widths.* Every integer is written in the smallest unsigned form for its value: `LastContact` 0 as positive fixint and 7 133 906 to 73 278 858 as **uint32**; `LastIndex`, `LastTerm`, `FailureTolerance`, `RaftVersion` and `SerfStatus` as positive fixint at these values. No signed form appeared, so the declared width is not visible on the wire (as section 4). Strings use fixstr, or raw16 for the 36-byte IDs.
- *Schema.* `schema/consul-2.1.1.toml` carries these facts: `AutopilotHealthReply` and `AutopilotServerHealth` (the `Operator.ServerHealth` reply, the names and types of the v1.16.1 base) are redefined with this item's evidence, and `AutopilotStateServerStats.LastContact` is typed `time.Duration` (integer nanoseconds). uint32 is only the form these values take; it is not the field's width (a lag above 4.29 s does not fit in 32 bits of nanoseconds).
- *Order.* Three things came **in varying order** between replies of one run: the keys of the `Servers` map of `Operator.AutopilotState` (keyed by server ID; for example 1, 3, 2, then 3, 2, 1), the keys of each `Server.Meta` map (`consul-network-segment` and `consul-version`, both orders within one reply), and the entries of the `Servers` array of `Operator.ServerHealth`. The keys of the other maps were in sorted order every time.

### 9.18 A client agent's streaming health reads against a server whose `0x08` refuses `Subscribe` (M4c-2b2 task 31, item x)

This is what an unsu server did before M10. Since then it answers `Subscribe` (`agent.md` 11).

Runs `M4c-x-1` and `M4c-x-2` (`m4c-probes.sh x RUN`; network `unsu-m4c4`, `10.89.238.0/24`, `--internal`, set by `NET=unsu-m4c4 P=10.89.238 PFX=m4c4` as in 9.8). Method of 9.13: one server (`bootstrap_expect` 1, node `server-1`, `.11`) and one 2.1.1 client agent (`client-1`, `.31`, joined by address); port 8300 of the server, for connections from the client's address, is redirected (nft, in the server's namespace) to a stub in the same namespace. The stub (`m4c_probe.py stub`) relays the client's `0x04` msgpack-RPC to the real server unchanged (`Operator.FeatureGateGet` included). In part **SUB=1** it hands the client's `0x08` connection, without its first byte, to `m4c_h2stub.go`, which speaks HTTP/2 itself, answers every `/subscribe.StateChangeSubscription/Subscribe` call with status 200 and no body, its headers `content-type` `application/grpc`, `grpc-status` `12` and `grpc-message` `unknown method` (the HTTP/2 frames of this answer were not recorded) and would relay any other path to the server (no other path arrived). In the control part **SUB=0** the `0x08` connection is piped to the server unchanged. In each part a node `n-web` with service `web` (one passing check) is registered on the server over HTTP before the client starts; 30 s after the client starts, these HTTP calls go to the client agent: `GET /v1/health/service/web?index=1&wait=2s` and `GET /v1/health/service/web?cached`, twice each in this order (x2); one plain `GET /v1/health/service/web` (an extra control); after 60 s with no call, the `?index=1&wait=2s` call once more (x3); then the same call again for 60 s, 1 s after each answer (x4, 20 calls in SUB=1). The two runs agree unless a paragraph names a difference; they differ in times and Raft indexes (`X-Consul-Index` 20 in every committed part).

**What the agent sends on `0x08`.** The agent opens its `0x08` connection 0.016 s (run 2) and 0.027 s (run 1) after it logs `adding server` and makes no call on it until the first streaming read; it keeps that one connection for the whole part (one connection seen, never closed). Each `Subscribe` call carries `:authority` `server-1` (the server's node name, as 9.14), `content-type` `application/grpc`, `te` `trailers`, no `grpc-timeout`, and one request message of 19 bytes: `08 01`, `2a 08` and the 8 bytes `unsu-ref`, `52 05` and the 5 bytes `0a 03 77 65 62`. By the protobuf wire rules that is field 1 = 1, field 5 = the 8 bytes `unsu-ref`, field 10 = a nested message whose field 1 is `web`; no other field is present (reading, not observed: field 5 carries the datacenter name, which is `unsu-ref`) (the agent's own log names the call `topic=ServiceHealth key=web`). Every retry sent the same 19 bytes.

**HTTP answers with `Subscribe` refused (SUB=1).**

| Call | Run 1 | Run 2 |
|---|---|---|
| x2, `?index=1&wait=2s` and `?cached`, twice each | four times **500**, after 0.049, 0.206, 0.681, 1.129 s | four times **500**, after 0.048, 0.169, 0.524, 0.853 s |
| extra, plain (no `index`, not cached) | 200, the `n-web` entry, `X-Consul-Query-Backend: blocking-query`, `X-Consul-Knownleader: true` | the same |
| x3, `?index=1&wait=2s` after 60 s idle | **500** after 0.465 s | **200 `[]`** after 2.002 s |
| x4, 20 calls of `?index=1&wait=2s` over 60 s | all **200 `[]`**, after 2.001 to 2.003 s (one 2.907 s) | all **200 `[]`**, after 2.001 to 2.015 s |

- *The 500 answer* has `Content-Type: text/plain; charset=utf-8`, the body `unknown method` (the `grpc-message` as sent, with nothing added), and **no** `X-Consul-Index`, `X-Consul-Knownleader`, `X-Consul-Lastcontact`, `X-Consul-Effective-Consistency` or `X-Consul-Query-Backend` header: its only other headers in the run files are `Vary` and `X-Consul-Default-Acl-Policy` (the script drops `Date` and `Content-Length`). `?cached` and `?index=` calls answered the same way.
- *The `200 []` answer* lists no instance, while the plain read in the same part returns the one instance of `web`. In both runs every such answer has `X-Consul-Index: 1`, `X-Consul-Query-Backend: streaming` and the body `[]`, and comes only when the `wait` of 2 s runs out. Run 2's x3 call, the only `200 []` answer whose full headers are in the run files, also shows `X-Consul-Knownleader: false`, `X-Consul-Lastcontact: 0` and `X-Consul-Effective-Consistency: leader`; the x4 lines of both runs keep only the index, the backend and the start of the body. Run 1 gave it from x4 on, run 2 from x3 on: 20 and 21 such answers, and no 500 after the first one in either run.
- *Each 500 came at a refusal.* The agent's `Request error` line for each 500 has the same millisecond as one of its `subscribe call failed` lines, or 1 ms later. The four x2 calls ended at the 1st, 3rd, 4th and 5th refusal; the 2nd came 1 ms after the 1st, before the next call began. Run 1's x3 ended at the 10th refusal, 0.465 s after it began. Run 2's 10th refusal (23:04:14.348) fell in the second in which an x4 call began, and that call answered `200 []` after 2.002 s with no `Request error` line. The one-second time stamps of x4 do not show whether it was already waiting at the refusal.

**No fallback to msgpack-RPC.** In SUB=1 the stub relayed exactly one `Health.ServiceNodes` per run, and it belonged to the extra plain call (`AllowStale` false, `MaxQueryTime` 0, `MinQueryIndex` 0, at the moment of that call). None of the refused or empty streaming reads was followed by a `Health.ServiceNodes`, a `Catalog.ServiceNodes` or any other call on `0x04`: the stub's log in that part holds only the agent's own traffic, of the same kinds as in the control: `Catalog.NodeServiceList` and `Health.NodeChecks` (followed by `Catalog.Register` at the first sync, and again 68 to 119 s later without it), `Coordinate.Update` every 16 to 29 s, the blocking `Operator.FeatureGateGet` of 9.13 and one `Status.Ping`. The agent does **not** fall back to `Health.ServiceNodes` over msgpack-RPC.

**Retries of `Subscribe`.** The first refused read started the subscription; the agent then sent `Subscribe` again by itself, with or without an HTTP call waiting, ten calls per run in all (`failure_count` 1 to 10 in its log). The gaps below are taken from the time stamps of the agent's `subscribe call failed` lines; the stub's own times differ by up to 1 ms (run 1: 0.304 and 0.802 for the second and third gap):

| | Gaps between the ten `Subscribe` calls (s) | After the 10th |
|---|---|---|
| Run 1 | 0.048, 0.305, 0.801, 1.263, 3.085, 6.197, 7.034, 14.712, 29.703 | none in the 67 s until the part ended |
| Run 2 | 0.046, 0.342, 0.680, 1.010, 1.834, 3.679, 7.611, 13.741, 47.235 | none in the 54 s until the part ended |

The gaps grow, roughly doubling with a wide spread. Whether the agent ever sends an 11th call is not settled (9.9).

**Log of the agent (SUB=1).** Each refusal gives one line, `[ERROR] agent.rpcclient.health: subscribe call failed: err="rpc error: code = Unimplemented desc = unknown method" failure_count=<n> key=web topic=ServiceHealth error="rpc error: code = Unimplemented desc = unknown method"` (10 per run). Each 500 gives one line, `[ERROR] agent.http: Request error: method=GET url=<the request path and query> from=<ip:port> error="rpc error: code = Unimplemented desc = unknown method"` (5 in run 1, 4 in run 2). The `200 []` answers give no line. No other `WARN` or `ERROR` line appeared apart from the start-up lines and the failed update check that the control has as well. No line removes the server or marks it failed, and `consul members` showed both nodes `alive`.

**Control (SUB=0).** Every streaming read answered 200 with the `n-web` entry, `X-Consul-Index: 20`, `X-Consul-Knownleader: false`, `X-Consul-Query-Backend: streaming`, within 0.012 s, and `?cached` also with `X-Cache: HIT` and `Age: 0`. x3 and the 58 and 59 calls of x4 answered the same at once (0.001 to 0.003 s). The plain read answered `blocking-query` with `X-Consul-Knownleader: true` (as http-api.md 3.4.4). The only `Health.ServiceNodes` on `0x04` was again the plain read's.

So, for an unsu server whose `0x08` answers `Subscribe` with `grpc-status` 12: a 2.1.1 client agent with default settings answers `GET /v1/health/service/<name>` with `?index=` or `?cached` first with HTTP 500 `unknown method`. By 64 to 65 s after the first such read (when the first `200 []` came in both runs; no call was made in the 60 s before) it answers instead with HTTP 200, an empty list and `X-Consul-Index: 1` after the full wait (reading, not observed: a caller takes this as a service with no instances). It never asks the server with `Health.ServiceNodes` instead. Plain reads and the agent's own traffic are unaffected (no write through the agent was made in these runs). (Whether a client agent with `use_streaming_backend` set to false avoids this was not tried.)

### 9.19 `Status.RaftStats` (M4d task 1, item a)

Runs `a-1` and `a-2` in `fixtures/server/m4d/logs/` (`fixtures/server/m4d/run.sh a RUN`; `--internal` network `unsu_m4d1`, `10.89.250.0/24`; three servers `.11` to `.13` with `bootstrap_expect` 3, datacenter `unsu-ref`, probe `.50`; everything is removed at the end). The probe (`fixtures/server/m4d/m4d_probe.py raw`, on top of `rpc_probe.py`) opens one `0x04` connection, sends each call on a new yamux stream, and writes the request header `{Seq, ServiceMethod}` followed by the body bytes exactly as given. On the leader and then on a follower it sent four bodies: nil (`c0`), an empty map (`80`), `{"Datacenter": "other"}` and `{"Datacenter": "unsu-ref"}`; then, once more, nil on each. The two runs agree apart from the Raft index (26 to 28), the leader's address and the follower's `LastContact` values.

**Bytes (obs, run `a-2`, leader, nil body).** Request: `82 a3 Seq 01 ad ServiceMethod b0 Status.RaftStats`, then `c0`. Reply header: `83 a5 Error a0 a3 Seq 01 ad ServiceMethod b0 Status.RaftStats`, so the keys come in the order `Error`, `Seq`, `ServiceMethod` and `Error` is the empty string. Reply body: `83 ab LastContact a1 "0" a9 LastIndex 1a a8 LastTerm 02`. The full hex of every request and reply is in the run files.

**Reply (obs, every call of both runs).**

- The body is a map of exactly three keys, always in the order `LastContact`, `LastIndex`, `LastTerm`.
- `LastContact` is a msgpack string (`fixstr` in every reply). On the leader it is the one-character string `0`, not `0s`. On a follower it is a duration written with a unit, with up to six decimals: `6.747239ms`, `10.872673ms`, `33.723801ms`, `79.008071ms`. Every follower value seen was in milliseconds, from 6.7 to 79.0 ms. `consul info` on the same follower prints its `last_contact` in the same form (`38.875105ms`, `2.894842ms`). Values of one second or more, and a server that has never heard from a leader: see the M4d-2 runs below. *Open:* the form of values under one millisecond.
- `LastIndex` and `LastTerm` are unsigned integers, written as `positive fixint` (`LastIndex` 26 to 28, `LastTerm` 2). *Open:* the msgpack width Consul uses for values of 128 and above. Reading, not observed: they would follow the integer forms of section 4.
- In each run, the leader's and the follower's `LastIndex` and `LastTerm` were the same when asked within the same second.
- Each reply came within 0.001 s.

**Body and `Datacenter` (obs).** Each of the four bodies got the same answer, with an empty `Error`. A nil body and an empty map are both accepted. `Datacenter` is not read: `other`, a datacenter that does not exist, was answered locally by the server called, with its own stats, and not with the `No path to datacenter` error of 9.16 and 9.17 r. Nor is the call forwarded: a follower answered with its own `LastContact`, not the leader's.

**Who calls it (obs, item b; `logs/b-1-mimic.txt`, `b-2-mimic.txt`).** Every 2.1.1 server, followers as well as the leader, opened a `0x04` connection to a member registered as a server (the mimic of 8.7) about every 4 s (now and then after 2 s). On it they sent `Status.RaftStats` with the body `80` (an empty map) on yamux stream 1, then again on stream 3, within the 2 s for which the listener kept the connection open. That was so in 327 of the 363 connections of both runs; in the other 36, the second request had not fully arrived when the listener closed. Each request is the header `{Seq, ServiceMethod}` and then `80`, in one data frame after a window update with SYN. Each server logged `[WARN] agent: error getting server health from server: server=<name> error=...` for each failure: `context deadline exceeded` and `rpc error making call: EOF` (721 and 715 lines in the two runs together), `rpc error making call: session shutdown` (4), and once each `rpc error making call: stream closed` (in `b-1`) and `rpc error making call: write tcp <addr>-><addr>: write: broken pipe`. `server.md` section 9.1, taken from v1.16.1 source, said that the leader asks every server. These runs show that the followers call it too (section 9.1 is corrected in M4d-2 task 16, whose runs `bc-1` and `bc-2` add that a voter follower and a non-voter log a failed poll of a killed server about every 2 s, as the leader does). Reading, not observed: the leader's autopilot uses the answers, and the followers' calls are what section 9.4 saw on the follower-to-leader connection every 2 s.

**`LastContact` forms (obs, M4d-2 task 16 item a; runs `a-1` and `a-2` in `fixtures/server/m4d2/logs/`).** Method: `fixtures/server/m4d2/run.sh a RUN` (`--internal` network `unsu_m4d2`, `10.89.254.0/24`, datacenter `unsu-ref`, probe `.50`; `m4d2_probe.py at` makes the `raw` call of `m4d_probe.py` at set times, each on a new `0x04` connection). The two runs agree in every form and differ only in the digits.

- *A server that has never heard from a leader.* `m4d2-solo` (`.21`, `bootstrap_expect` 3, joins nobody, so it never has a leader; `consul info` shows `state = Follower`, `term = 0`, `last_contact = never`). At 3, 10, 30 and 75 s after its start, with a nil body, and once more with body `80`, every reply was `83 ab LastContact a5 "never" a9 LastIndex 00 a8 LastTerm 00`: `LastContact` is the five-character string `never`, whatever the time since start, and `LastIndex` and `LastTerm` are 0. The reply header had an empty `Error`.
- *One second or more.* Three servers `s1` to `s3`; the leader (`s3` in both runs) was stopped with `podman pause` for 4 s, and a follower (`s2`) was asked with a nil body. 1 s before the pause: `16.017267ms` and `86.864835ms`. About 1.5 s into it: `1.482114936s` and `1.490517817s`; about 3 s into it: `2.981990616s` and `2.990041249s`. So the values seen from 1.4 to 3.0 s are in seconds with nine decimals (nanoseconds), where milliseconds carry up to six. Reading, not observed: larger values (a minute or more) and round values, which may be trimmed, were not seen. Every one was a `fixstr`; `LastIndex` (27) and `LastTerm` (2) did not change during the pause.
- *After the pause* (context, not a form): 0.4 s after the leader resumed the follower answered `424.598326ms` and `423.550946ms`, and 3 s after it `2.924349957s` and `2.923667001s`; in both runs `consul operator raft list-peers` right after that call named `s1` the leader, and `s2` was at term 3. Reading, not observed: the resumed leader reached the follower once and then gave up its leadership (its log has `stopped routine` lines at that moment, 07:21:53.494 and 07:23:49.257).

### 9.20 A stalled request on `0x04`, and the Serf bind addresses (M5 task 1, F17)

Runs `f17-1`, `f17-2`, `f17-split-1` and `f17-split-2` in `fixtures/api/server-agent/logs/` (`run.sh f17 RUN`).

**A stalled request.** One server, one session per case, a `Status.Leader` sent in parts:

| Sent on the stream | Result |
|---|---|
| 1 byte, half, or all but the last byte of the header; a header at one byte every 2 s | the server ends the **stream** (`FIN`, no reply) **5.0 s after the first byte**. Further bytes do not extend it. |
| the whole header, then no body, half a body, or a body at one byte every 2 s | the same, 5.0 s |
| 1 byte of the next header on a stream that has answered a call | the same, 5.0 s |
| nothing, on a new stream or after an answered call | the stream is still open after 180 s, and then answers |
| 300 streams opened in one burst with 1 byte each | streams 1 to 513 (257 of them) stay; 515 and later get `RST`. After that a new stream answers. |

The session and its other streams go on. The server logs `[ERROR] agent.server.rpc: RPC error: ... error="i/o deadline reached"` for a stalled header and `error="rpc: server cannot decode request: i/o deadline reached"` for a stalled body. **Header and body share one deadline** (`f17-split-*`): with the header in two parts 3 s apart the stream still ends 5.0 s after the first byte, with a body on its way or not. This corrects 9.2, which let the body's 5 s start at the end of the header.

**`serf_lan` and `serf_wan`.** Two servers with address A (`10.89.22x.*`) and address B (`10.89.21x.*`) each, joined at B unless it says otherwise:

| Configuration | Serf LAN listens on | Advertised for LAN (`Member.Addr`, `SerfAdvertiseAddrLAN`) | Result |
|---|---|---|---|
| `bind_addr` A, `serf_lan` B | B:8301 | **A:8301** | broken: the other server is `failed` in `consul members`, reads answer `Raft leader not found in server lookup mapping` or a leader without the other server's tagged addresses |
| the same, joined at A | B:8301 | A:8301 | the join fails: nothing listens on A:8301 |
| `bind_addr` A, `advertise_addr` B, `serf_lan` B | B:8301 | B:8301 | the pool is healthy, but RPC is advertised as B:8300 and listens on A:8300: no leader |
| `bind_addr` A, `serf_lan` `0.0.0.0` | all, 8301 | A:8301 | works |
| `bind_addr` `0.0.0.0`, `advertise_addr` A, `serf_lan` B | B:8301 | A:8301 | as the first row |
| `bind_addr` A, `serf_wan` B | A:8301 (WAN on B:8302) | A:8301 (WAN A:8302) | LAN works, the WAN pool stays at one member |

So **`serf_lan` and `serf_wan` set where the agent listens and never what it advertises**. The advertised address is `advertise_addr` (`config.md` 9.10), also when nothing listens there.

### 9.21 A client agent with `use_streaming_backend = false` (M5 task 1, F18)

Runs `f18-1` and `f18-2` (`run.sh f18 RUN` with `UNSU_BIN`): one unsu server (`v0.1.0`, checksum in `PROVENANCE`; its `0x08` refuses `Subscribe`) and one 2.1.1 client agent, asked over HTTP.

| Read through the client agent | `use_streaming_backend = false` | `true` (default) |
|---|---|---|
| `health/service/:s` plain, `?stale`, `?consistent`, `?passing`; `health/checks`, `node`, `state`, `connect`; `catalog/service` | 200, right | 200, right |
| `health/service/:s?cached` | 200, `X-Cache` `MISS`, then `HIT` | 500 `unknown method /subscribe.StateChangeSubscription/Subscribe` |
| `health/service/:s?index=N&wait=...`, with and without `cached` | 200, `X-Consul-Query-Backend: blocking-query`; woken at once by a write, or 200 after the wait | the same 500; after some refusals `200 []` with `X-Consul-Query-Backend: streaming` (9.18) |

So `use_streaming_backend = false` on the client agents is a complete workaround as long as a server refuses `Subscribe`. Since M10 unsu's servers answer it, and the default works (`agent.md` 11.7).

### 9.22 `Txn.Read` (M9 task 12)

Runs `txr-1` and `txr-2` (`fixtures/server/m9/txnread.py RUN`, logs in `fixtures/server/m9/logs/`): three 2.1.1 servers and one 2.1.1 client agent, asked over HTTP, their RPC port tapped. The runs differ in Raft indexes and in `LastContact` only.

**When.** An agent sends `PUT /v1/txn` as `Txn.Read`, not as `Txn.Apply`, if no operation writes. Seen for the KV verbs `get`, `get-tree`, `get-or-empty`, `check-index`, `check-session`, `check-not-exists` and one that does not exist (`frobnicate`), for `get` of a node, a service and a check, and for an empty list. One `set` beside a `get` makes it `Txn.Apply`. A follower sends the same method on to the leader; so does a server that is asked over HTTP and does not lead.

**Request.** `Datacenter`, `Ops` (the list of `Txn.Apply`; nil for an empty one) and the query options of the other reads, flattened: `?stale` is `AllowStale`, `?consistent` is `RequireConsistent`, `?index` and `?wait` are `MinQueryIndex` and `MaxQueryTime`, `?cached` is `UseCache`; `?dc` and the token as elsewhere.

**Reply.** `Results`, `Errors` and the query meta (section 5).

| Case | `Results` | `Errors` | `Index`, `KnownLeader` |
|---|---|---|---|
| reads that succeed | as those of `Txn.Apply` (`http-api.md` 4.7) | nil | 1, true |
| an empty list; `check-not-exists` that holds | `[]`, not nil | nil | 1, true |
| a key or node that is not there, a check that fails | nil | the texts of `Txn.Apply`: `key "t/none" doesn't exist`, `node "nope" doesn't exist`, `failed index check for key "t/a", current modify index 24 != 1`, `failed session check for key "t/a", current session "" != "s"`, `key "t/a" exists` | 1, true |
| an unknown KV verb, alone or between a `get` and a `get` of a missing key | nil | only `unknown KV operation: frobnicate` | 0, false |

- `Index` is 1 whatever the state, so `MinQueryIndex` 1 with a wait of 1 s is answered at once.
- `AllowStale` is answered by the server that is asked, with its `LastContact` (0 to 81 ms here).
- Two of three servers frozen: `No cluster leader`; with `AllowStale` 200, `KnownLeader` false and `LastContact` the time since the leader was heard from.
- A datacenter that does not exist: `No path to datacenter`.

*Open*: what a server does with an operation that writes in `Txn.Read` (no agent sends one), and the limit of operations over RPC.

### 9.23 A stale `KVS.Get` without a token, default policy `deny`

Runs `stalekv-1` and `stalekv-2` (`fixtures/server/m16/stalekv.py RUN`, logs in `fixtures/server/m16/logs/`): three 2.1.1 servers and one 2.1.1 client agent with `acl { enabled = true, default_policy = "deny" }`, an agent token, no rights for the anonymous token. Asked at the leader and at a follower; then two servers were killed and the third was asked 1 to 60 s later, once with a follower left and once with the former leader left. The key `here` exists, `none` does not. Load 9 to 18. The runs agree.

**Without a token: an error, and no query meta.** The answer is the same for both keys, with a leader and without one, at the leader, a follower, and the one server left, each time at once (at most 22 ms):

| Asked | Answer |
|---|---|
| RPC `KVS.Get`, `AllowStale` true, `Token` "" | `Error` `Permission denied: anonymous token lacks permission 'key:read' on "here". The anonymous token is used implicitly when a request does not specify a token.` (or `"none"`), and as body the **empty map**: `KnownLeader`, `LastContact` and `Index` are not in it |
| `GET /v1/kv/<key>?stale` at a server | **403**, the same text without a newline; headers `Content-Type: text/plain; charset=utf-8`, `Vary: Accept-Encoding`, `X-Consul-Default-Acl-Policy: deny`, `Content-Length`; **no** `X-Consul-Index`, `X-Consul-Knownleader`, `X-Consul-Lastcontact` |
| the same at a client agent | **403**, the same headers, the text with `rpc error making call: ` before it. The agent sends `KVS.Get` with `AllowStale` true and an empty `Token`, and gets the error and the empty map of the first row |

**With a token that may read** (the management token), at the same moments: `Error` "", and the meta is filled for both keys. For `none`, `Entries` is nil and the meta is that of `here`.

| State | `KnownLeader` | `LastContact` | `Index` |
|---|---|---|---|
| The leader | true | 0 | that of the write of `here`, the only KV write |
| A follower with a leader | true | 3 to 79 ms | the same |
| 1 s after the kill, a follower left | **true** | 1.8 and 2.1 s | the same |
| 1 s after the kill, the former leader left | **true** | 0 | the same |
| 19 to 60 s after the kill, either one left | **false** | rises with the clock: at a follower from the kill of the leader on, at the former leader from about 2 s after the second kill on | the same |

Over HTTP, at the server and at the client agent, these are `X-Consul-Knownleader`, `X-Consul-Lastcontact` (whole milliseconds) and `X-Consul-Index`. When `KnownLeader` changes between 1 s and 19 s was not measured.

**Without `AllowStale` and without a token.** With a leader, the same refusal; a follower that forwards puts `rpc error making call: ` before it, a client agent one more. Without a leader the refusal does not come: the call is held for 7.3 to 11.3 s (9.3), then `No cluster leader` with the empty map, over HTTP 500.

**The client agent just after the kill.** It goes round the servers, so some requests meet a dead one: 500 after up to 10.0 s with `rpc error getting client: failed to get conn: dial tcp <agent>:0-><server>:8300: i/o timeout` or, once, `rpc error getting client: failed to get conn: rpc error: lead thread didn't get connection`. Eight of the twelve stale requests of the first 22 s, with and without a token; none later. The addresses of killed containers do not answer, so nothing refuses the connection.
