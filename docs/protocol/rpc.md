# Consul RPC wire protocol

Status: Phase 0 draft, 2026-12-20. Covers connection types, yamux multiplexing, msgpack-RPC framing, codec settings, the methods seen in one client agent to server capture, the snapshot stream connection, and (section 8, M6) what else arrives on the server RPC port: internal gRPC (`0x08`), server-to-server connections, `0x03` TLS and native TLS with ALPN. Per-method schemas beyond the observed field names, blocking-query behaviour, the Raft transport framing and the gossip stream type are *open* (marked below).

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

Nothing at v2.1.1 outside the captures and the binary's build info was read. The v1.16.1 structs are a base: the 2.1.1 wire shape was checked against the capture, and every difference is listed in section 5.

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

Streams are reused for sequential calls and are not one-per-call: 20 calls ran over stream 1 and 2 over stream 3 (22 requests in all). The client agent keeps a separate stream for its blocking query: stream 3 carried two `Operator.FeatureGateGet` requests, the first answered at once (index 8), the second sent with `MinQueryIndex` 8 and `MaxQueryTime` 60 s and unanswered when the capture ended. `Seq` is one counter for the whole session: 1 on stream 1, 2 and 3 on stream 3, 4 to 22 on stream 1.

## 3. msgpack-RPC framing

Each call is a request header value followed immediately by a request body value; each response is a response header followed by a body. Values are consecutive msgpack objects with no length prefix (observed; `net-rpc-msgpackrpc` codec writes header and body, then flushes).

| Message | Header (map) | Body |
|---|---|---|
| Request | `Seq` (uint), `ServiceMethod` (string) | The request struct (map) |
| Response | `Error` (string, empty on success), `Seq`, `ServiceMethod` | The reply value; on an error the body is still present (*open*, no error was captured) |

Header keys are sorted byte-wise, so the response header writes `Error` first. The body of a reply may be a map (struct), a bool (`KVS.Apply`), a string (`Session.Apply`), or an empty map `0x80` (`Catalog.Register`, `Catalog.Deregister`).

Build info of the 2.1.1 binary (`go version -m`, Go go1.26.11): `github.com/hashicorp/yamux v0.1.2`, `github.com/hashicorp/go-msgpack/v2 v2.1.5`, `github.com/hashicorp/consul-net-rpc v0.0.0-20260422052036-0160352460d6`. v1.16.1 required yamux `v0.0.0-20211028200310-0bc27b27de87` and consul-net-rpc `v0.0.0-20221205195236-156cfab66a69` (with its own `go-msgpack/codec`).

## 4. Codec settings compared with ronin's `rpc.md` section 3 (commit fc89c6f)

The decoding handle in v1.16.1 sets only: raw msgpack strings decode as strings (`RawToString`), and untyped maps decode as `map[string]interface{}`. Encoding settings are defaults. Observed over all 43 header-plus-body messages of `conns/000` (22 requests, 21 responses; the 24 client and 23 server yamux frames include window updates and the unanswered blocking request):

| Topic | Consul 2.1.1 (observed) | Versus ronin (Nomad 2.0.7) |
|---|---|---|
| Strings | Old-spec raw: fixraw `a0`-`bf`, raw16 `da` (12 times). No `d9` (str8), no `c4`-`c6` (bin), no ext | Same |
| Byte slices (`DirEnt.Value`) | Written as raw strings (`world` is `a5 ...`); nil is `c0` | Not covered by ronin |
| Unsigned integers | Not observed: no unsigned field above 127 occurs (all indexes are fixint, no `cc`). Rule assumed from ronin: smallest unsigned form | Not observed; ronin rule |
| Positive signed integers | **Unsigned forms** (signedness inferred from the v1.16.1 field types: `Port` is `int`, the others `time.Duration`; 2.1.1 types not read): `Port` 8080 is `cd 1f 90`; `MaxStaleDuration` 2 s (int64 ns) is `ce`; `MaxQueryTime` 60 s and `LockDelay` 15 s are `cf` | **Different.** ronin: signed positive above 127 takes the smallest signed form (300 is `d1 01 2c`). Not observed here: negative integers, so the signed form for negatives is *open* |
| Floats | None in the capture | *open* |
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
| `Txn.Apply` | workload (20) | `TxnRequest` | `TxnResponse` | `Ops`: list of {`Check`, `Intention`, `KV` {`DirEnt`, `Verb`}, `Node`, `Service`, `Session`}; `Verb` seen: `set`, `get`, `delete`. Reply `Results` list of {`Check`, `KV`, `Node`, `Service`}, `Errors` nil |
| `Operator.FeatureGateGet` | agent, stream 3 (2, 3) | *not in v1.16.1* | *not in v1.16.1* | New in the 2.x line (*open*: struct names). Request fields: the query options plus `Name`, `Node`, `NodeMetaFilters`, `Source`. Reply `Features`: list of {`BeforeMinimumVersion`, `DefaultEnabled`, `Description`, `DesiredEnabled`, `EffectiveEnabled`, `Eligible`, `MinVersion`, `Name`, `Owner`, `PolicyIndex`, `Reason`, `Source`, `Stage`, `StatusIndex`} plus query meta and `Uninitialized`. Two features listed: `api-gateway-upstream-routing`, `localized-dns` (both `Stage` experimental, `EffectiveEnabled` false) |

Query meta fields in every read reply (`QueryMeta` flattened): `Index`, `LastContact`, `KnownLeader`, `ConsistencyLevel`, `NotModified`, `Backend`, `ResultsFilteredByACLs`. Query options in every read request (`QueryOptions` flattened): `Token`, `MinQueryIndex`, `MaxQueryTime`, `AllowStale`, `RequireConsistent`, `UseCache`, `MaxAge`, `StaleIfError`, `MaxStaleDuration`, `MustRevalidate`, `Filter`, `AllowNotModifiedResponse`. Write requests carry `Datacenter` and `Token`.

Differences between v1.16.1 field lists and the 2.1.1 capture:

| Struct | Extra field(s) seen in 2.1.1 |
|---|---|
| `ServiceSpecificRequest` (`Health.ServiceNodes`) | `APIGateway`, `HealthFilterType` (value 2 for `passing=true`), `PortName`, `SamenessGroup` |
| `Operator.FeatureGateGet` reply | whole method new (`Uninitialized` is not in v1.16.1 `QueryMeta`) |

Every other request and reply field set matched v1.16.1 exactly (checked by name for all structs in the table above, including `DirEntry`, `Session`, `TxnOp`, `TxnResult`, `TxnKVOp`). Embedded and nested payloads (`Service`, `HealthCheck`, `CheckDefinition`, `NodeService`) have their own field lists in `conns/000`; they are the input to the schema work, not repeated here. The schema (`schema/consul-2.1.1.toml`) compares them with v1.16.1. It records 2.1.1 additions in the nested types: `QuerySource.DisableNode`, `NodeService.AI` and `Ports`, `HealthCheckDefinition.SessionName` and `TCPUseTLS`, and `ConnectProxyConfig.LocalServicePorts`.

## 6. Snapshot connection (type 0x05)

Observed on `conns/001`, a `consul snapshot save`:

1. Client sends byte `0x05`, then a single msgpack map (no framing, no `Seq`): `AllowStale` false, `Datacenter` `unsu-ref`, `Op` 0, `Token` empty. Four keys, sorted. 45 bytes including the type byte. Struct: `SnapshotRequest`; `Op` 0 is `SnapshotSave`, 1 is `SnapshotRestore` (v1.16.1). The v1.16.1 comment calls the header JSON; on the wire it is msgpack.
2. Server answers with one msgpack map: `Backend` 0, `ConsistencyLevel` "", `Error` "", `Index` 30, `KnownLeader` true, `LastContact` 0, `NotModified` false, `ResultsFilteredByACLs` false. Struct: `SnapshotResponse` (`Error` plus flattened `QueryMeta`), 104 bytes.
3. Immediately after the header the server streams the snapshot archive (3651 bytes) until it closes the connection. The streamed bytes equal `fixtures/wire/rpc/consul-2.1.1/snapshot.snap` byte for byte. The archive is gzip (`1f 8b 08`) holding a tar of `meta.json`, `state.bin` and `SHA256SUMS`; its layout is in `snapshot.md`.

From v1.16.1 (not observed): the server may forward the request to the leader (unless `AllowStale`) or to another datacenter. For `SnapshotRestore` the client sends the header, then the archive bytes, then half-closes the write side; the server restores, then answers with the response header and an empty stream. A non-empty `Error` in the header means failure. Restore with `AllowStale` is refused. All operations need a management-level ACL token when ACLs are on (v1.16.1).

## 7. Open items

- Inner type byte of a `0x03` connection and the `0x07` flow on 2.1.1 (encrypted; v1.16.1 only, section 8.4). Native TLS from a real Consul dialer (only probes were observed; v1.16.1 uses it for WAN federation through mesh gateways).
- Types `0x00`, `0x06`, `0x09` on 2.1.1; the Raft transport framing after `0x01`; gossip transports.
- Why a nft rule in the dialling client agent's namespace (`fixtures/wire/capture.sh`) does not redirect the client's `0x08` connection (section 8.6).
- Server-opened streams to client agents.
- Error responses (`Error` non-empty and what the body is), blocking-query wake-ups, `NotModified` replies.
- Negative integers and floats in Consul 2.1.1 (`time.Time` is settled: `snapshot.md` section 6).
- The unsigned-forms difference to ronin: cause (codec fork or handle).
- `Operator.FeatureGateGet` and other 2.x-only methods: struct names and schemas.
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
