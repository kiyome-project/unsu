# Snapshot format

Status: Phase 0 draft, 2026-12-20. Observed from one capture of the Consul 2.1.1 reference (single server, one client agent). Type names come from MPL-2.0 sources at v1.16.1.

## Sources (CR-1)

| Source | Licence | Used for |
|---|---|---|
| `consul snapshot save` output of the 2.1.1 capture cluster: `fixtures/wire/rpc/consul-2.1.1/snapshot.snap` (image digest in the sibling `PROVENANCE`) | observed | Archive layout, metadata, checksums, record framing, counts, field names |
| `hashicorp/consul` v1.16.1, `agent/structs/structs.go` (message-type constants) | MPL-2.0 (root `LICENSE`, `docs/protocol/licenses.md`) | Names of the type IDs |
| `hashicorp/consul` v1.16.1, `agent/consul/fsm/snapshot.go`, `snapshot_oss.go` (which IDs the snapshot writer emits and restorer accepts) | MPL-2.0 | Header presence and the list of persisted/restored types |

No file at v1.16.5 or later, and no BUSL path at v2.1.1, was read. Record field names are read from the capture itself, not from source.

## 1. Archive

A gzip-compressed tar archive with three members (all mode 0600, owner 0/0), in this order:

| Member | Size (capture) | Contents |
|---|---|---|
| `meta.json` | 253 | Raft snapshot metadata, section 2 |
| `state.bin` | 8314 | The FSM state, section 4 |
| `SHA256SUMS` | 152 | Checksums, section 3 |

## 2. `meta.json`

One JSON object, ending in `}` plus a newline (the 253 bytes include the newline):

```json
{"Version":1,"ID":"2-30-1797794284728","Index":30,"Term":2,
 "Peers":"kbExMC44OS4yMzEuMTA6ODMwMA==",
 "Configuration":{"Servers":[{"Suffrage":0,"ID":"00000000-0000-4000-8000-000000000001","Address":"10.89.231.10:8300"}]},
 "ConfigurationIndex":1,"Size":8314}
```

- `ID` is `<term>-<index>-<unix millis>`; `Index` and `Term` repeat its first two parts.
- `Size` equals the byte length of `state.bin`.
- `Peers` is base64 of a msgpack array of peer addresses (`91 b1 "10.89.231.10:8300"`), the legacy Raft peer encoding.
- `Configuration.Servers[]` has `Suffrage` (0 = voter), `ID`, `Address`.

## 3. `SHA256SUMS`

`sha256sum` text format, two lines, each `<64 hex>␠␠<name>` with a trailing newline, in the order `meta.json`, `state.bin`. The hashes are over the raw member bytes; verified against the capture.

## 4. `state.bin`

A msgpack-encoded header followed by records until end of file; there is no record count and no trailer.

```
header   : msgpack map {LastIndex: uint}          (capture: 81 a9 "LastIndex" 1e = 30, 12 bytes)
record*  : [type u8][msgpack value]
```

- `LastIndex` equals `Index` in `meta.json`.
- The type byte is a raw byte, not part of a msgpack value. The value that follows is one msgpack value; maps are keyed by Go field name (see `rpc.md` for the msgpack rules).
- The capture parses to exactly the end of file with this framing (42 records after the header).
- Record order in the capture: 0 x5, 2, 5, 5, 9, 31 (first SystemMetadata, `feature-gates-state`), 13, 14, 15, 30, 31 x4, 16 x23, 29.
- Type 0 appears once per node/service/check: the capture holds 5 records for 2 nodes (a node-only record, a record carrying one check in `Check`, and for the server also a record carrying the `consul` service in `Service`). Each record is a registration request shape (section 6).

## 5. Type ID table

Names are the v1.16.1 message-type constants. "Count" is the number of records of that ID in the capture.

| ID | Name (v1.16.1) | Count | Stored value |
|---|---|---|---|
| 0 | RegisterRequestType | 5 | Catalog registration (node, service, check) |
| 2 | KVSRequestType | 1 | KV entry |
| 5 | TombstoneRequestType | 2 | KV entry (deleted-key tombstone) |
| 9 | AutopilotRequestType | 1 | Autopilot configuration |
| 13 | ConnectCARequestType | 1 | Connect CA root |
| 14 | ConnectCAProviderStateType | 1 | CA provider state |
| 15 | ConnectCAConfigType | 1 | CA configuration |
| 16 | IndexRequestType | 23 | Table index `{Key, Value}` |
| 29 | ChunkingStateType | 1 | Raft chunking state |
| 30 | FederationStateRequestType | 1 | Federation state request wrapper |
| 31 | SystemMetadataRequestType | 5 | System metadata `{Key, Value, CreateIndex, ModifyIndex}` |

IDs 1, 3, 4, 6 to 8, 10 to 12, 17 to 28, 32 to 43 are named in v1.16.1 but absent from this capture (no sessions, ACLs, config entries, intentions, peerings, prepared queries, coordinates, ...). Of these, the v1.16.1 snapshot writer emits 32, 33, 35, 38, 40 and 42 among others, but none is present in this capture.

Every observed ID has a v1.16.1 name; no *open (2.x addition)* ID occurs in this capture. v1.16.1 defines IDs up to 43; whether 2.1.1 defines higher IDs is *open*.

## 6. Observed field names

Facts from the capture (key order as stored: alphabetical).

- **Type 0** keys: `Address`, `Check`, `Checks`, `CreateIndex`, `Datacenter`, `ID`, `Locality`, `ModifyIndex`, `Node`, `NodeMeta`, `PeerName`, `Service`, `SkipNodeUpdate`, `TaggedAddresses`, `Token`. `Check` holds a check object (`CheckID`, `CreateIndex`, `Definition`, `ExposedPort`, `Interval`, `ModifyIndex`, `Name`, `Node`, `Notes`, `Output`, `PeerName`, `ServiceID`, `ServiceName`, `ServiceTags`, `Status`, `Timeout`, `Type`); `Service` holds a service object (`AI`, `Address`, `Connect`, `CreateIndex`, `EnableTagOverride`, `ID`, `Kind`, `Locality`, `LocallyRegisteredAsSidecar`, `Meta`, `ModifyIndex`, `PeerName`, `Port`, `Ports`, `Proxy`, `Service`, `SocketPath`, `TaggedAddresses`, `Tags`, `Weights`). `Check` and `Service` are null when absent. `NodeMeta` carries `consul-version` and `consul-network-segment`.
- **Types 2, 5** keys: `CreateIndex`, `Flags`, `Key`, `LockIndex`, `ModifyIndex`, `Session`, `Value` (Value is null for tombstones; tombstones have `CreateIndex` 0).
- **Type 9** keys: `CleanupDeadServers`, `CreateIndex`, `DisableUpgradeMigration`, `LastContactThreshold` (ns), `MaxTrailingLogs`, `MinQuorum`, `ModifyIndex`, `RedundancyZoneTag`, `ServerStabilizationTime` (ns), `UpgradeVersionTag`.
- **Type 13** keys: `Active`, `CreateIndex`, `ExternalTrustDomain`, `ID`, `IntermediateCerts`, `ModifyIndex`, `Name`, `NotAfter`, `NotBefore`, `PrivateKeyBits`, `PrivateKeyType`, `RootCert`, `RotatedOutAt`, `SerialNumber`, `SigningCert`, `SigningKey`, `SigningKeyID`. `NotAfter`/`NotBefore` are msgpack strings holding binary time bytes (layout below).
- **Type 14** keys: `CreateIndex`, `ID`, `IntermediateCert`, `ModifyIndex`, `PrivateKey`, `RootCert` (the capture contains a PEM private key; fixture is a throwaway cluster).
- **Type 15** keys: `ClusterID`, `Config` (`LeafCertTTL`, `IntermediateCertTTL`, `RootCertTTL`), `CreateIndex`, `ForceWithoutCrossSigning`, `ModifyIndex`, `Provider`, `State`.
- **Type 16** keys: `Key` (table name), `Value` (Raft index). Observed table names: `checks`, `config-entries`, `connect-ca-builtin`, `connect-ca-builtin-serial`, `connect-ca-roots`, `connect-intentions`, `federation-states`, `kind_service_names.typical`, `kvs`, `nodes`, `peer.~:checks`, `peer.~:node.<name>`, `peer.~:nodes`, `peer.~:service.<name>`, `peer.~:service_kind.typical`, `peer.~:service_last_extinction`, `peer.~:services`, `service_kind.typical`, `services`, `sessions`, `system-metadata`, `tombstones`. Records are sorted by name.
- **Type 29** keys: `ChunkMap` (empty map in the capture).
- **Type 30** keys: `Datacenter`, `Op` (`upsert`), `State`, `Token`; `State` holds `CreateIndex`, `Datacenter`, `MeshGateways`, `ModifyIndex`, `PrimaryModifyIndex`, `UpdatedAt` (binary time string as above). So the record stores a request wrapper, not the bare state.
- **Type 31** keys: `CreateIndex`, `Key`, `ModifyIndex`, `Value`. Keys observed: `feature-gates-state`, `feature-gates-version`, `intention-format`, `virtual-ips`, `virtual-ips-term-gateway`. `feature-gates-state` and `feature-gates-version` are presumed 2.x additions, and the `virtual-ips*` keys are likewise unchecked against v1.16.1 (*open*); the `Value` of `feature-gates-state` is a JSON string with `Policy`, `Status`, and per-feature entries. Other values as observed: `virtual-ips` and `virtual-ips-term-gateway` are `"true"`, `intention-format` is `"config-entry"`.

- Binary time (`time.Time`, observed): a msgpack raw string of 15 bytes (`af`), laid out as one version byte `01`, int64 big-endian seconds since 0001-01-01 UTC, int32 big-endian nanoseconds, int16 big-endian zone offset in minutes where `ffff` (-1) is the UTC marker. The zero time is `af 01 00 00 00 00 00 00 00 00 00 00 00 00 ff ff` (seen in `RotatedOutAt`); `NotBefore` had seconds 63933391079 (hex ending `20 e7`), nanoseconds 0, offset `ff ff` (2026-12-20 19:17:59 UTC). Decoded from `fixtures/wire/rpc/consul-2.1.1/snapshot.snap` (`state.bin`, 4 occurrences of the 15-byte form).

## 7. *Open*

- Record shapes of types absent here are not observed: sessions, ACL tokens/policies/roles, config entries, prepared queries, coordinates, intentions, and IDs 32, 33, 35, 38, 40, 42 (virtual IPs, peerings, trust bundles, peering secrets, resource operations); need a richer capture.
- Whether 2.1.1 adds type IDs above 43, and whether restore tolerates unknown IDs.
- The set of system-metadata keys written by 2.x beyond the five observed, and their JSON schema.
