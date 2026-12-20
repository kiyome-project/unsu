# Consul RPC wire protocol

Status: Phase 0 draft, 2026-12-20. Covers connection types, yamux multiplexing, msgpack-RPC framing, codec settings, the methods seen in one client agent to server capture, and the snapshot stream connection. Per-method schemas beyond the observed field names, blocking-query behaviour, forwarding, TLS and the Raft/gossip/gRPC connection types are *open* (marked below).

## Sources (CR-1)

| Source | Licence | Used for |
|---|---|---|
| Recording of a Consul 2.1.1 client agent to server connection through a TCP proxy, `fixtures/wire/rpc/consul-2.1.1/` (`conns/000.*`, `conns/001.*`, `snapshot.snap`, `workload.log`, `PROVENANCE`; image `docker.io/hashicorp/consul:2.1.1@sha256:a88c5e1c766c8060c70310127b045ab9073b97e7bbeb81da63906c8e23738e04`) | observed | Every "observed" fact: framing, field names, values, integer and string encodings |
| `/bin/consul` of the pinned 2.1.1 image, build info only. Reproduce: `podman create --name c <image>`, `podman cp c:/bin/consul ./consul`, `./dev go version -m ./consul` (run twice, same result: go1.26.11) | observed | Module versions in section 3 |
| `hashicorp/yamux` `spec.md` | MPL-2.0 | Frame header layout in section 2, cross-checked against the capture |
| `hashicorp/consul` at tag v1.16.1 (MPL-2.0 per `docs/protocol/licenses.md`): `agent/pool/conn.go`, `agent/pool/pool.go`, `agent/consul/rpc.go`, `agent/consul/snapshot_endpoint.go`, `agent/structs/snapshot.go`, `agent/structs/structs.go`, `agent/structs/txn.go`, `agent/consul/catalog_endpoint.go`, `agent/consul/health_endpoint.go`, `agent/consul/kvs_endpoint.go`, `agent/consul/session_endpoint.go`, `agent/consul/txn_endpoint.go`, `go.mod` | MPL-2.0 | Connection type bytes, dispatch rules, yamux use, codec handle, snapshot connection flow, endpoint method signatures, struct names and field lists |
| `hashicorp/consul-net-rpc` at `156cfab66a69` (the module version `go.mod` of v1.16.1 requires), `net-rpc-msgpackrpc/codec.go`. Nearest `LICENSE`: `net-rpc-msgpackrpc/LICENSE.md` (opened: MIT, "Copyright (c) 2013 HashiCorp, Inc."). Repo root `LICENSE` (opened): MPL-2.0. The vendored `go-msgpack/LICENSE` (opened, header and clauses): BSD-3-Clause, "Copyright (c) 2012, 2013 Ugorji Nwoke"; no file under `go-msgpack/` was read | MIT | Request/response framing: header then body, buffered writes |
| ronin `docs/protocol/rpc.md` at commit fc89c6f (Nomad 2.0.7 capture, Phase 0 codec spike; `git -C ../ronin show fc89c6f:docs/protocol/rpc.md`) | project document | Structural model; the codec comparison in section 4 |

Nothing at v2.1.1 outside the capture and the binary's build info was read. The v1.16.1 structs are a base: the 2.1.1 wire shape was checked against the capture, and every difference is listed in section 5.

## 1. Connection types by first byte

A client opens a TCP connection to the server RPC port (8300 in the reference cluster) and sends one type byte. The values come from v1.16.1; 2.1.1 observed only `0x04` and `0x05`.

| Byte | Name | Meaning | Status |
|---|---|---|---|
| `0x00` | RPCConsul | Plain msgpack-RPC on the raw connection | from v1.16.1; not observed |
| `0x01` | RPCRaft | Raft transport | from v1.16.1; not observed |
| `0x02` | RPCMultiplex | Old muxado multiplexing, no longer supported | from v1.16.1 |
| `0x03` | RPCTLS | TLS upgrade, then another type byte inside TLS | from v1.16.1; not observed (*open*) |
| `0x04` | RPCMultiplexV2 | yamux session carrying msgpack-RPC streams | **observed** (`conns/000`) |
| `0x05` | RPCSnapshot | One snapshot save or restore per connection | **observed** (`conns/001`) |
| `0x06` | RPCGossip | Stream-level only: not a connection type. Inside a `0x04` session a stream starting with `0x06` is routed to a gossip handler; in v1.16.1 that handler is enterprise code and CE closes the stream and logs an unrecognised RPC byte. How CE federation works instead (native TLS/ALPN, section 1) is *open*. The config key `connect.enable_mesh_gateway_wan_federation` exists in CE (`config.md`) | from v1.16.1 (`agent/consul/rpc.go`); not observed |
| `0x07` | RPCTLSInsecure | Like `0x03` but incoming-verify is disabled for that call (used by auto-encrypt sign only) | from v1.16.1; not observed |
| `0x08` | RPCGRPC | Internal gRPC | from v1.16.1; not observed (*open*) |
| `0x09` | RPCRaftForwarding | Raft forwarding | from v1.16.1; not observed |

Values 0 to 9 are reserved so that they never collide with the first byte of a TLS record; a server with mutual-TLS capability peeks the first byte to tell native TLS from a type byte (v1.16.1). Native TLS with ALPN names also exists (*open*).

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

- Native TLS, ALPN protocol names, mutual TLS, `RPCTLS`/`RPCTLSInsecure` flow (WIRE-006).
- Types `0x00`, `0x01`, `0x06`, `0x08`, `0x09` on 2.1.1; gossip and Raft transports; server-to-server forwarding.
- Server-opened streams to client agents.
- Error responses (`Error` non-empty and what the body is), blocking-query wake-ups, `NotModified` replies.
- Negative integers and floats in Consul 2.1.1 (`time.Time` is settled: `snapshot.md` section 6).
- The unsigned-forms difference to ronin: cause (codec fork or handle).
- `Operator.FeatureGateGet` and other 2.x-only methods: struct names and schemas.
- Per-method schemas beyond those listed: see `schema/` (`schema/README.md`).
