# Snapshot format

Status: Phase 1 M2 task 5, 2026-12-21 (sections 5, 5.1, 5.2, 8, 9 and the open list added; sections 1 to 4 and 6 are the Phase 0 draft of 2026-12-20). Observed from two captures of the Consul 2.1.1 reference: the Phase 0 one (single server, one client agent) and the Phase 1 one (section 8, three servers, one client agent, every Phase 1 table populated). Type names come from MPL-2.0 sources at v1.16.1.

## Sources (CR-1)

| Source | Licence | Used for |
|---|---|---|
| `consul snapshot save` output of the 2.1.1 capture cluster: `fixtures/wire/rpc/consul-2.1.1/snapshot.snap` (image digest in the sibling `PROVENANCE`) | observed | Archive layout, metadata, checksums, record framing, counts, field names |
| `hashicorp/consul` v1.16.1, `agent/structs/structs.go` (message-type constants) | MPL-2.0 (root `LICENSE`, `docs/protocol/licenses.md`) | Names of the type IDs |
| `hashicorp/consul` v1.16.1, `agent/consul/fsm/snapshot.go`, `snapshot_oss.go` (which IDs the snapshot writer emits and restorer accepts) | MPL-2.0 | Header presence and the list of persisted/restored types |
| `hashicorp/consul` v1.16.1, `agent/structs/structs.go` (the constant block, the `IgnoreUnknownTypeFlag` constant, the type-to-label map) | MPL-2.0 | Full ID list 0 to 43, the flag value, the labels `snapshot inspect` prints |
| `hashicorp/consul` v1.16.1, `agent/consul/fsm/commands_oss.go`, `fsm.go` (the apply registration list, the apply and restore dispatch) | MPL-2.0 | Which IDs have an apply handler, which request struct each decodes, the ignore-unknown rule, the restore rejection of unknown IDs |
| `fixtures/snapshot/consul-2.1.1/snapshot.snap`, `oracle.json`, `oracle.raw.json`, `inspect.txt`, `inspect.json` (Phase 1 recording; image digest in `PROVENANCE`; `consul snapshot inspect` run in the reference client container) | observed | Counts, record order, field values and the SNAP-001 oracle of section 8 |
| `fixtures/snapshot/consul-2.1.1-acl/` and `fixtures/server/m8/` (`g2.sh`, `records.py`, `logs/`): black-box runs of 2.1.1, 2026-12-30 | observed | Sections 10 and 11 |

No file at v1.16.5 or later, and no BUSL path at v2.1.1, was read. Record field names are read from the capture itself, not from source. Go type names in sections 5 and 5.2 are quoted as names of wire shapes (what a message decodes into); no code or comment text is copied. The log and error strings quoted in section 5.1 are runtime messages taken from the v1.16.1 source; they were not observed on 2.1.1.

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

- `LastIndex` equals `Index` in `meta.json` in two of the three committed snapshots (`fixtures/wire/rpc/consul-2.1.1`: 30 and 30; `fixtures/snapshot/consul-2.1.1`: 55 and 55). In `fixtures/wire/rpc/consul-2.1.1-phase1/snapshot.snap` the header says 49 and `meta.json` says 50 (verified from the bytes, `81 a9 "LastIndex" 31`). A reader must therefore accept `LastIndex` ≤ `Index`; why they differ is *open*.
- The type byte is a raw byte, not part of a msgpack value. The value that follows is one msgpack value; maps are keyed by Go field name (see `rpc.md` for the msgpack rules).
- The capture parses to exactly the end of file with this framing (42 records after the header).
- Record order in the capture: 0 x5, 2, 5, 5, 9, 31 (first SystemMetadata, `feature-gates-state`), 13, 14, 15, 30, 31 x4, 16 x23, 29.
- Type 0 appears once per node/service/check: the capture holds 5 records for 2 nodes (a node-only record, a record carrying one check in `Check`, and for the server also a record carrying the `consul` service in `Service`). Each record is a registration request shape (section 6).

## 5. Type ID table

IDs and names are the v1.16.1 message-type constants (`agent/structs/structs.go`). "Label" is the name `consul snapshot inspect` prints (v1.16.1 label map; every label seen in the 2.1.1 captures matches it). "Apply struct" is what the Raft log entry body decodes into (`fsm` apply registration, v1.16.1); "none" means no apply handler is registered in the OSS FSM. "Snapshot value" is what the v1.16.1 writer encodes after the type byte and what the restorer decodes; "not persisted" means the writer never emits the ID and the restorer has no handler for it. Phase 1: **yes** = a Phase 1 table, **support** = needed so restored state is consistent, **no** = not Phase 1 (a restore must still not choke on these if they occur; see section 5.2).

| ID | Name (v1.16.1) | Label | Apply struct | Snapshot value | Phase 1 |
|---|---|---|---|---|---|
| 0 | RegisterRequestType | Register | RegisterRequest | RegisterRequest (one record per node, per service, per check; section 6) | yes |
| 1 | DeregisterRequestType | Deregister | DeregisterRequest | not persisted | yes (apply only) |
| 2 | KVSRequestType | KVS | KVSRequest | DirEntry | yes |
| 3 | SessionRequestType | Session | SessionRequest | Session | yes |
| 4 | DeprecatedACLRequestType | ACL | handler returns an error (legacy ACL removed) | not persisted | no |
| 5 | TombstoneRequestType | Tombstone | TombstoneRequest | DirEntry carrying only `Key` and `ModifyIndex` | yes |
| 6 | CoordinateBatchUpdateType | CoordinateBatchUpdate | Coordinates (list) | Coordinates (a list of one) | yes |
| 7 | PreparedQueryRequestType | PreparedQuery | PreparedQueryRequest | PreparedQuery | yes |
| 8 | TxnRequestType | Txn | TxnRequest | not persisted | yes (apply only) |
| 9 | AutopilotRequestType | Autopilot | AutopilotSetConfigRequest | AutopilotConfig (omitted if unset) | yes |
| 10 | AreaRequestType | Area | none (Enterprise) | not persisted | no |
| 11 | ACLBootstrapRequestType | ACLBootstrap | ACLTokenBootstrapRequest | not persisted | no |
| 12 | IntentionRequestType | Intention | IntentionRequest | Intention (legacy intentions) | no |
| 13 | ConnectCARequestType | ConnectCA | CARequest | CARoot | no |
| 14 | ConnectCAProviderStateType | ConnectCAProviderState | none | CAConsulProviderState | no |
| 15 | ConnectCAConfigType | ConnectCAConfig | none (snapshot only) | CAConfiguration | no |
| 16 | IndexRequestType | Index | none (snapshot only) | IndexEntry `{Key, Value}` | support |
| 17 | ACLTokenSetRequestType | ACLToken | ACLTokenBatchSetRequest | ACLToken | no |
| 18 | ACLTokenDeleteRequestType | ACLTokenDelete | ACLTokenBatchDeleteRequest | not persisted | no |
| 19 | ACLPolicySetRequestType | ACLPolicy | ACLPolicyBatchSetRequest | ACLPolicy | no |
| 20 | ACLPolicyDeleteRequestType | ACLPolicyDelete | ACLPolicyBatchDeleteRequest | not persisted | no |
| 21 | ConnectCALeafRequestType | ConnectCALeaf | CALeafRequest | not persisted | no |
| 22 | ConfigEntryRequestType | ConfigEntry | ConfigEntryRequest | ConfigEntryRequest | no |
| 23 | ACLRoleSetRequestType | ACLRole | ACLRoleBatchSetRequest | ACLRole | no |
| 24 | ACLRoleDeleteRequestType | ACLRoleDelete | ACLRoleBatchDeleteRequest | not persisted | no |
| 25 | ACLBindingRuleSetRequestType | ACLBindingRule | ACLBindingRuleBatchSetRequest | ACLBindingRule | no |
| 26 | ACLBindingRuleDeleteRequestType | ACLBindingRuleDelete | ACLBindingRuleBatchDeleteRequest | not persisted | no |
| 27 | ACLAuthMethodSetRequestType | ACLAuthMethod | ACLAuthMethodBatchSetRequest | ACLAuthMethod | no |
| 28 | ACLAuthMethodDeleteRequestType | ACLAuthMethodDelete | ACLAuthMethodBatchDeleteRequest | not persisted | no |
| 29 | ChunkingStateType | ChunkingState | none (handled before the dispatch table) | chunking state `{ChunkMap}`, written last | support |
| 30 | FederationStateRequestType | FederationState | FederationStateRequest | FederationStateRequest | no |
| 31 | SystemMetadataRequestType | SystemMetadata | SystemMetadataRequest | SystemMetadataEntry `{Key, Value}` plus indexes | yes |
| 32 | ServiceVirtualIPRequestType | ServiceVirtualIP | none | ServiceVirtualIP | no |
| 33 | FreeVirtualIPRequestType | FreeVirtualIP | none | FreeVirtualIP | no |
| 34 | KindServiceNamesType | KindServiceName | none | not persisted | no |
| 35 | PeeringWriteType | Peering | PeeringWriteRequest (protobuf message) | Peering | no |
| 36 | PeeringDeleteType | PeeringDelete | PeeringDeleteRequest | not persisted | no |
| 37 | PeeringTerminateByIDType | (no label in the map) | PeeringTerminateByIDRequest | not persisted | no |
| 38 | PeeringTrustBundleWriteType | PeeringTrustBundle | PeeringTrustBundleWriteRequest | PeeringTrustBundle | no |
| 39 | PeeringTrustBundleDeleteType | PeeringTrustBundleDelete | PeeringTrustBundleDeleteRequest | not persisted | no |
| 40 | PeeringSecretsWriteType | PeeringSecret | SecretsWriteRequest | PeeringSecrets | no |
| 41 | RaftLogVerifierCheckpoint | RaftLogVerifierCheckpoint | none (no-op on the FSM; used by the log verifier) | not persisted | no |
| 42 | ResourceOperationType | Resource | opaque bytes handed to the resource storage backend | opaque bytes, one per resource | no |
| 43 | UpdateVirtualIPRequestType | UpdateManualVirtualIPRequestType | ServiceVirtualIP | not persisted | no |
| 45 | *not in v1.16.1* | (no label seen) | the feature gates, `agent-operations.md` 11.3 (2.1.1, in the Raft log with the flag of 5.1: byte `0xad`) | not as 45: kept as type 31, `feature-gates-state` | yes |

The v1.16.1 source marks the constants as stored in snapshots: IDs are append-only, so an ID never changes meaning. 4 and 10 are named but have no working handler in OSS; 41 is a Raft log marker. The ID list ends at 43 in v1.16.1.

**IDs seen in 2.1.1 data that v1.16.1 lacks: 45, in the Raft log only.** Every type byte in both captures of snapshots (0, 2, 3, 5, 6, 7, 9, 13, 14, 15, 16, 29, 30, 31) is in the table. Whether 2.1.1 defines more IDs above 43 is *open (2.x)*: the black-box data cannot show an ID the server never wrote, and no 2.x source is allowed. Do not assume 2.1.1 stops at 43.

Persist order in v1.16.1 (the order records appear in `state.bin`): service and free virtual IPs (32, 33); per node: its Register records (node, then each service, then each check; section 6), then all coordinates (6); sessions (3); ACL token, policy, role, binding rule, auth method (17, 19, 23, 25, 27); KV (2); tombstones (5); prepared queries (7); autopilot (9); legacy intentions (12); CA roots (13); CA provider state (14); CA config (15); config entries (22); federation states (30); system metadata (31); index entries (16); peerings, trust bundles, secrets (35, 38, 40); resources (42); finally chunking state (29). The 2.1.1 captures follow this order with one exception: one SystemMetadata record (`feature-gates-state`) precedes the CA records in both captures. *Open (2.x)*: the writer that places it there. The order matters little (restore handles records in any order) but a byte comparison of snapshots would see it.

### 5.1 The "ignore unknown" flag bit (FSM-2)

- **Bit and value:** the flag is `0x80` (128). It is OR-ed into the first byte of a Raft log entry, ahead of the msgpack-encoded request body. The message type is the byte with the flag cleared (`byte & ~0x80`); OSS IDs are below 64 (restore rejects 64 and above, next bullets), so none collides with the flag.
- **Apply rule (Raft log entries):** the server tests the bit, clears it, and looks the ID up in the apply table. A known ID is applied normally, flag or not. An unknown ID with the flag set is skipped: a warning ("ignoring unknown message type, upgrade to newer version") is logged and the apply result is nil. An unknown ID without the flag makes the server panic, so that state never diverges silently. Raw first bytes that are known IDs with the bit set are therefore applied as the known type.
- **Snapshots do not use the flag.** The type byte in `state.bin` is the plain ID. The restorer does not clear bit 7 and has no skip path: an unknown ID fails the restore ("Unrecognized msg type"), and an ID of 64 or more fails with a message that it is an Enterprise log entry that OSS cannot restore. Consequences for an implementation: a restore that sees an ID it does not know must fail loudly (FSM-2's first half does not apply to snapshots).
- Source: `structs.go` constant and `fsm.go` apply and restore dispatch, v1.16.1. Not observed against the 2.1.1 binary (it would need a hand-built Raft entry; *open*). 2.1.1 still sets `0x80`: on type 45 (`agent-operations.md` 11.3). Whether it has other flag bits is *open (2.x)*.

### 5.2 Which IDs are Phase 1

| Phase 1 table | IDs | Section 8 coverage |
|---|---|---|
| Catalog (nodes, services, checks) | 0 (snapshot), 0 and 1 (log) | 21 Register records |
| KV | 2 | 8 entries |
| Sessions | 3 | 2 sessions, 3 locks held |
| Txn | 8 (log only; effects land in KV, sessions and checks) | none persisted |
| Coordinates | 6 | 6 batches |
| Prepared queries (incl. templates) | 7 | 2 (one template) |
| Autopilot | 9 | 1, non-default |
| Tombstones | 5 | 3 |
| System metadata | 31 | 5 |
| Supporting | 16 (table indexes), 29 (chunking state) | 31 and 1 |

13, 14, 15, 30 are written by every 2.1.1 cluster (CA, federation state), so a Phase 1 server that restores a real snapshot has to accept them even though it does not model them: keep the bytes or skip the record, not fail (design choice; *open* for the spec owner). 32, 33, 35 to 40, 42 occur only with service mesh virtual IPs, peering or the resource API; none is in the Phase 1 snapshot.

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

### 6.1 Node names in mixed case (2.1.1)

Runs `names-1` and `names-2` in `fixtures/server/m4d3-nodeid/logs/` (`run.sh names RUN`): one server `solo`, three catalog nodes registered in the order `Bb`, `aa`, `Cc`, each with a service `web`, a node check, a service check, a coordinate and a session; then `Bb` and `aa` registered again with the same ID as `BB` and `AA`; the archive of `GET /v1/snapshot` read before and after. Both runs agree in every name and order; session IDs, and with them the order of the session records, and Raft index values differ. Uppercase letters sort before lowercase ones byte by byte, so `Bb`, `Cc`, `aa` would be the byte order.

| Where | Three nodes | After `Bb` to `BB` and `aa` to `AA` |
|---|---|---|
| `/v1/catalog/nodes` | `aa`, `Bb`, `Cc`, `solo` | `AA`, `BB`, `Cc`, `solo` |
| Type 0 records, by node (node-only, service, checks) | `aa`, `Bb`, `Cc`, `solo` | `AA`, `BB`, `Cc`, `solo` |
| Type 16 per-node records | `peer.~:node.aa`, `peer.~:node.Bb`, `peer.~:node.Cc`, `peer.~:node.solo` | `peer.~:node.AA`, `peer.~:node.BB`, `peer.~:node.Cc`, `peer.~:node.solo` |
| Type 6 records | `aa`, `Bb`, `Cc` | unchanged, old spelling |

- The order is that of the names without regard to case. This was seen for ASCII letters only.
- A per-node index record is named with the node's current spelling. After the change of spelling no record under the old one remains.
- The type 0 records of a respelled node have the new spelling in their top-level `Node`; the check object inside `Check` keeps the old one in `Check.Node` (`server.md` 5.6).
- After this archive is restored into the same server, `/v1/health/node/BB` shows the checks' `Node` as `Bb`, and `/v1/catalog/service/web` shows the entries' `Node` as `AA`, `BB` (before the restore: `aa`, `Bb`). A restore therefore keeps `Check.Node` and gives a service its node record's name.

## 7. *Open*

- Record shapes of types absent from both captures are not observed: config entries, intentions, and IDs 32, 33, 35, 38, 40, 42 (virtual IPs, peerings, trust bundles, peering secrets, resource operations); need a richer capture. Sessions, prepared queries and coordinates are observed in section 8, the ACL types in section 10.
- Whether 2.1.1 adds type IDs above 43 *open (2.x)*, and whether 2.1.1 restore tolerates unknown IDs (v1.16.1 does not, section 5.1).
- Whether the `0x80` flag still has the same meaning in 2.1.1 and whether a Raft entry with an unknown flagged type is skipped there (section 5.1) *open (2.x)*; needs a hand-built entry.
- Why one SystemMetadata record is written before the CA records (section 5, persist order) *open (2.x)*.
- The set of system-metadata keys written by 2.x beyond the five observed, and their JSON schema.

## 8. The Phase 1 snapshot

`fixtures/snapshot/consul-2.1.1/snapshot.snap` was saved with `GET /v1/snapshot` from the reference cluster (3 servers, 1 client agent, datacenter `unsu-ref`, ACLs off) after `populate.sh` built a state with every Phase 1 table. Raft index 55, term 2; `meta.json` lists the three servers (as section 2) and `Peers` decodes to three addresses. Layout, framing and checksums are as in sections 1 to 4: 3 tar members (480, 22490, 152 bytes), 84 records after the header, parsed to the end of file. `PROVENANCE` has the image digest.

### 8.1 What `populate.sh` builds

| Table | Content |
|---|---|
| Nodes | the 4 cluster members plus `ext-1` and `ext-2` (catalog registrations, no agent behind them, fixed node IDs, node meta, tagged addresses) |
| Services | `consul` on each server, `web` (`web-1` tags v1/primary, `web-2` tag v2), `api-1`, `db-1`; weights, meta, `EnableTagOverride` on `web-1` |
| Checks | 4 `serfHealth` (members), node check `disk`, service checks `web-http` (critical, with an HTTP definition), `web-tcp` (passing), `db-lag` (warning) |
| KV | 8 live keys: plain, `Flags` 42 and 7, an empty value, a binary value (`00 ff 0a`), 3 keys under `locks/` held by a session |
| Tombstones | `tmp/x`, `gone` (single deletes) and `tmp/z/` (one recursive delete) |
| Sessions | `holder` on `client-1` (release, lock delay 20 s, no TTL; holds `locks/leader` and `locks/second`) and `ttl-delete` on `server-1` (delete, lock delay 5 s, TTL 3600 s; holds `locks/ephemeral`) |
| Prepared queries | `web-q` (tags, only-passing, near `_agent`, failover to nearest 2 and datacenter `dc9`, DNS TTL 10 s) and the name-prefix template `geo-` (regexp `^geo-(.*)$`, service and tag built from the template variables, DNS TTL 30 s) |
| Coordinates | the 6 nodes: 4 reported by the agents themselves, 2 set through `PUT /v1/coordinate/update` |
| Autopilot | every field away from the default: dead-server cleanup off, 300 ms contact threshold, 500 trailing logs, min quorum 2, 20 s stabilisation, redundancy zone tag `az`, upgrade migration disabled, upgrade version tag `build` |

### 8.2 Record counts per ID

| ID | Label | Phase 0 capture (section 4) | Phase 1 snapshot |
|---|---|---|---|
| 0 | Register | 5 | 21 (6 node-only, 7 with a service, 8 with a check) |
| 2 | KVS | 1 | 8 |
| 3 | Session | 0 | 2 |
| 5 | Tombstone | 2 | 3 |
| 6 | CoordinateBatchUpdate | 0 | 6 (one coordinate each) |
| 7 | PreparedQuery | 0 | 2 |
| 9 | Autopilot | 1 | 1 |
| 13 | ConnectCA | 1 | 1 |
| 14 | ConnectCAProviderState | 1 | 1 |
| 15 | ConnectCAConfig | 1 | 1 |
| 16 | Index | 23 | 31 |
| 29 | ChunkingState | 1 | 1 |
| 30 | FederationState | 1 | 1 |
| 31 | SystemMetadata | 5 | 5 |
| Total | | 42 | 84 |

Counts come from a throwaway decoder run over `state.bin` and agree with `inspect.txt` (section 9). The 31 Index records name the tables `checks`, `config-entries`, `connect-ca-builtin`, `connect-ca-builtin-serial`, `connect-ca-roots`, `connect-intentions`, `coordinates`, `federation-states`, `kind_service_names.typical`, `kvs`, `nodes`, `prepared-queries`, `sessions`, `system-metadata`, `tombstones`, `services`, `service_kind.typical` and the `peer.~:` variants (`checks`, `nodes`, `services`, `service_kind.typical`, and per node `node.<name>` and per service `service.<name>`). New against section 6 (tables only the new data creates): `coordinates`, `prepared-queries`, and `peer.~:node.<name>` / `peer.~:service.<name>` per catalog node and service.

### 8.3 Observed record shapes (new IDs)

Keys as stored (alphabetical), from the snapshot.

- **Type 3 (session):** `Behavior` (`release` or `delete`), `Checks` (null), `CreateIndex`, `ID` (UUID string), `LockDelay` (nanoseconds, integer: 20000000000), `ModifyIndex`, `Name`, `Node`, `NodeChecks` (list, `["serfHealth"]`), `ServiceChecks` (null), `TTL` (string as given: `"0s"`, `"3600s"`). The HTTP list shows `LockDelay` the same way. No `Partition` or `Namespace` key appears.
- **Type 2 (KV) with a lock:** `Session` holds the session UUID, `LockIndex` is 1 for a key locked once; unlocked keys have `Session` `""` and `LockIndex` 0. `Value` is a msgpack binary or string; an empty value is nil (null), not an empty string. `CreateIndex` equals `ModifyIndex` for keys written once.
- **Type 5 (tombstone):** as section 6, and `Key` is the deleted key. A recursive delete (`DELETE /v1/kv/tmp/z/?recurse`) wrote **one** tombstone with the prefix as the key (`tmp/z/`), not one per deleted key. `ModifyIndex` is the Raft index of the delete.
- **Type 6 (coordinate):** a one-element list of `{Coord, Node, Partition, Segment}`; `Coord` has `Adjustment`, `Error`, `Height`, `Vec` (8 floats). `Partition` is `""`.
- **Type 7 (prepared query):** `CreateIndex`, `DNS` (`TTL` string), `ID`, `ModifyIndex`, `Name`, `Service`, `Session`, `Template`, `Token`. `Service` has `Connect`, `Failover` (`Datacenters`, `NearestN`, `Targets`), `IgnoreCheckIDs`, `Near`, `NodeMeta`, `OnlyPassing`, `Peer`, `SamenessGroup`, `Service`, `ServiceMeta`, `Tags`. `Template` is `{Regexp, RemoveEmptyTags, Type}`, all empty for a plain query; the template `Service.Service` keeps the unexpanded `${name.suffix}`.
- **Type 9 (autopilot):** as section 6; the non-default values are stored as written, with durations in nanoseconds (`LastContactThreshold` 300000000, `ServerStabilizationTime` 20000000000). `CreateIndex` is 4 and `ModifyIndex` is that of the update (45).
- **Type 0 (register):** one node-only record, then one per service, then one per check, per node, as in the v1.16.1 writer; nodes come out in node-name order (`client-1`, `ext-1`, `ext-2`, `server-1` to `server-3`).
- **Type 31:** the same five keys as the Phase 0 capture.

### 8.4 The SNAP-001 oracle

`oracle.raw.json` is the object `{route: response body}` for 31 GET routes, taken from the cluster seconds before the save (the last write before the oracle is the autopilot update, and no write follows it other than agent-driven coordinate and check updates). `oracle.json` is the same after normalisation, so two runs of `populate.sh` on fresh clusters compare equal. Routes: `/v1/catalog/{datacenters,nodes,services,node/ext-1,node/server-1,service/web,service/web?tag=v2,service/consul}`, `/v1/health/{node/ext-1,node/ext-2,service/web,service/web?passing,checks/web,state/any,state/critical}`, `/v1/kv/{?recurse,?keys,locks/leader,app/config/b}`, `/v1/session/{list,node/client-1,info/<id>}`, `/v1/query`, `/v1/query/<id>` for both queries, `/v1/query/web-q/execute`, `/v1/query/geo-db/execute`, `/v1/query/geo-db/explain`, `/v1/coordinate/{nodes,datacenters}`, `/v1/operator/autopilot/configuration`.

Normalisation (written out in `populate.sh`):

1. Session and query IDs (random UUIDs) become `<session:NAME>` and `<query:NAME>`, also where an ID is a KV `Session` value or part of a route name.
2. `CreateIndex` and `ModifyIndex` become `"<index>"`. Raw indexes depend on how many agent-driven writes happen during the run.
3. Every `Coord` object becomes `"<coord>"`. Vivaldi values change with every probe.
4. Only these arrays are sorted: the lists of sessions and queries (by `Name`), the coordinate lists (by `Node`) and the tag lists of `/v1/catalog/services`, because their server order is not stable. Every other array keeps the server's order, and an implementation must reproduce that order.
5. Object keys are sorted (`jq -S`).

`LockIndex`, `Flags`, `Session` links, check output and statuses, tags and metadata are kept as returned. Determinism evidence: three fresh-cluster runs (the cluster taken down with `-v` and brought up each time) gave a byte-identical `oracle.json`. The oracle compares response bodies only: headers such as `X-Consul-Index` are not recorded, and the `Index` field of the query execute responses reads 1 in all runs and is kept as returned. Not covered: the raw oracle and the snapshot are one cluster's state at slightly different moments, so only coordinate values and `serfHealth` timing can differ between them; the raw indexes of everything the script wrote match the snapshot (checked for the KV key `app/config/b`, ModifyIndex 26, and the sessions, CreateIndex 23 and 24).

Gaps of the oracle:
- `geo-db/execute` returns `Nodes: []` because no instance carries the tag `db`, so the template substitution is checked only through the stored `Service` and `/explain`. *Open*: a template execute with a non-empty result is not recorded.
- Phase 1 read routes not in the oracle: `/v1/catalog/connect/*`, `/v1/health/connect/*`, `/v1/catalog/node-services/*`, `/v1/coordinate/node/*`, `/v1/kv/*?raw`.

Secrets: `snapshot.snap` contains the reference cluster's throwaway Connect CA EC private key (type 14, section 6). The cluster was destroyed after recording, so the key protects nothing; secret scanners may flag it. ACLs are off: the snapshot and the oracle hold no ACL tokens or SecretIDs.

## 9. `snapshot inspect`

`consul snapshot inspect` and `-format=json` were run on the snapshot inside the reference client container (file copied in); output is in `fixtures/snapshot/consul-2.1.1/inspect.txt` and `inspect.json`. Facts:

- Plain output: a header (`ID`, `Size`, `Index`, `Term`, `Version`, from `meta.json`), then a table `Type`, `Count`, `Size` sorted by size descending, then a total row. Types are shown by label (section 5), not ID. `Size` is human formatted (`14.3KB`, `925B`); the total is `22KB`.
- JSON output: `Meta` (`ID`, `Size`, `Index`, `Term`, `Version`), `Stats` (list of `{Name, Sum, Count}`, same order, `Sum` in bytes), `StatsKV` (null here), `TotalSize` (22490, equal to the `state.bin` size and the `Size` in `meta.json`), `TotalSizeKV` (0). JSON is indented with 3 spaces.
- The per-type counts equal section 8.2 (Register 21, ConnectCA 1, ConnectCAProviderState 1, CoordinateBatchUpdate 6, Index 31, SystemMetadata 5, KVS 8, PreparedQuery 2, Session 2, Tombstone 3, Autopilot 1, ConnectCAConfig 1, FederationState 1, ChunkingState 1). `Sum` is the byte size of the type's records including the type byte. `Register` is 12 bytes above its records' own size (14666), which is the size of the FSM header: the header is counted in the first row, so the `Sum`s add up to the file size.
- `inspect.txt` and `inspect.json` change with every snapshot (the `ID` has a timestamp); they describe the committed `snapshot.snap` only.

## 10. A cluster with ACLs (M8 G1)

`fixtures/snapshot/consul-2.1.1-acl/`, recorded 2026-12-30 by its `populate.sh`: a cluster of its own (3 servers, 1 client agent, `server.hcl`: `acl { enabled = true, default_policy = "deny" }`), the state of section 8.1, and before it the ACL objects below. 106 records.

| Object | Content |
|---|---|
| Tokens (7) | the bootstrap token (`PUT /v1/acl/bootstrap`); `agents`, which the four agents use; `limited` (policy `app-read`); `expiring` (the same policy, `ExpirationTime` 2126-01-01); `local` (`Local` true, a role and a service identity); one from `POST /v1/acl/login`; `Anonymous Token`, which Consul makes |
| Policies (4) | `app-read` (with `Datacenters`: keys `app/` but not `app/config/b`, nodes `ext-`, service `web`, queries `web`), `agents`; Consul makes `global-management` and `builtin/global-read-only` |
| Role | `app`: a policy, a service identity, a node identity and a templated policy (`builtin/service`) |
| Auth method, binding rules | `jwt` with a static RSA key; a rule to the role `app` with a selector and one to a service with `${value.name}` |

- **Records.** The types new against section 8.2, in the order of the file: after the sessions 17 (ACLToken) x7, 19 (ACLPolicy) x4, 23 (ACLRole), 25 (ACLBindingRule) x2, 27 (ACLAuthMethod), then the keys. This is the order of section 5. Type 31 has a sixth key, `server-management-token`.
- **Fields.** 17: `AccessorID AuthMethod CreateIndex CreateTime Description ExpirationTTL ExpirationTime Hash IDPLogoutURL Local ModifyIndex Name NodeIdentities Policies Roles SecretID ServiceIdentities TemplatedPolicies`. 19: `CreateIndex Datacenters Description Hash ID ModifyIndex Name Rules`. 23: `CreateIndex Description Hash ID ModifyIndex Name NodeIdentities Policies ServiceIdentities TemplatedPolicies`. 25: `AuthMethod BindName BindType BindVars CreateIndex Description ID ModifyIndex Selector`. 27: `Config CreateIndex Description DisplayName MaxTokenTTL ModifyIndex Name TokenLocality TokenNameFormat Type`. Times are Go's 15-byte binary form as a string, `Hash` is 32 raw bytes, `ExpirationTime` is nil without an expiry; an expiry given as `ExpirationTTL` is stored as `ExpirationTime`, and `ExpirationTTL` 0. A link to a policy or role is `{ID, Name}`.
- **The oracle** is four files. `oracle.json` holds the routes of section 8.4 and `oracle-acl.json` 21 ACL routes, both asked with the bootstrap token; `oracle-limited.json` and `oracle-none.json` hold both lists asked with the token `limited` and with none. An answer that is not 200 is `{"status", "body"}`. `populate.sh` lists what is masked beyond 8.4. Three runs gave the same four files, byte for byte. The SecretIDs that a test needs are in `oracle-acl.raw.json` (`/v1/acl/tokens`).
- **With no token** the lists are empty (`[]`, `{}`), a node is `null`, a key and an ACL route 403; `/v1/kv/?recurse` is 404, `/v1/kv/?keys` 200 `[]`. `/v1/catalog/datacenters`, `/v1/coordinate/datacenters` and `/v1/acl/replication` answer everybody.
- **With `limited`** the nodes `ext-1` and `ext-2` come without `ID`, `Meta` and `TaggedAddresses` on the catalog routes (`""` and `null`).
- **Expiry of a token** (`fixtures/server/m8/logs/g2-expired-{1,2}.txt`): at least one minute, `ExpirationTime cannot be less than 1m0s in the future (was 59s)`; no upper limit was found (2 000 000 hours are taken). `0s` is no expiry.

## 11. What Consul does with a restored archive (M8 G2)

`fixtures/server/m8/g2.sh` restores an archive with `PUT /v1/snapshot` into one fresh server `fresh` (`bootstrap_expect = 1`), which leads already, and compares the records and the oracle's answers after 10, 60 and 150 s. Logs `g2-{plain,acl,expired}-{1,2}.txt`: the archive of section 8, that of section 10, and one of the second kind whose token `expiring` had expired before the restore. In run 1 the restore came 5 s, in run 2 30 s after the server led.

- **Ready:** the request answers 200 with an empty body after 0.07 to 0.19 s; a `?consistent` read had the new state after 0.07 to 0.18 s. The leader stays the leader. While the restore runs, a plain read can still get the old state (404, or 403 `ACL not found` with a token of the archive); the next read, or one with `?consistent`, has the new one.
- **The first pass of the leader over its members, 60 s after the server began to lead and every 60 s,** removes what belongs to the old cluster; the restore does not start this time anew, so it came 55 s (run 1) and 30 s (run 2) after it. Gone are the nodes that have a check `serfHealth` and are no members now (`client-1`, `server-1` to `server-3`) with their services, checks and coordinates; **and the sessions on them, so their locks**: `locks/leader` and `locks/second` lose their `Session` (behaviour `release`), `locks/ephemeral` is deleted and leaves a tombstone (behaviour `delete`). The nodes `ext-1` and `ext-2` stay whole.
- **Until that pass** the records are those of the archive but for:
  - with ACLs, the value of `server-management-token` and its Index record; an expired token;
  - of the oracle's answers, `/v1/coordinate/datacenters`, which lists the servers that are members (only `fresh`), and `ResolvedByAgent` of an expanded token.
  - In a run that is not kept, `fresh` was in the catalog 0.2 s after the restore: its agent happened to synchronise then. A comparison has to allow for the node `fresh` at any time.
- **What Consul adds with that pass or its agent's next synchronisation:** the node `fresh` with `serfHealth`, the service `consul` and its coordinate (with ACLs the coordinate is refused until the agent has a token), and the Index records of the tables written.
- **Never changed** in any run, after 150 s: keys without a lock, prepared queries, Autopilot, the three CA records (their Index records can: in CI on 2026-12-30 `connect-ca-builtin-serial` once had another index 15 s after a restore, and no log says why), `FederationState`, all ACL policies, roles, binding rules, auth methods and tokens but for the one that had expired, and the other SystemMetadata.
- **ACLs after the restore.** The tokens of the archive are valid at once, with the policies they had; that of the fresh cluster is gone (`token does not exist: ACL not found`), and `PUT /v1/acl/bootstrap` is refused, `Permission denied: ACL bootstrap no longer allowed (reset index: 30)`. Consul draws a new `server-management-token` at every restore. An expired token is deleted 0.1 s after the restore.
- **For a comparison:** ask within the time before the first pass (start the server and restore at once), or leave out by name the four nodes above, `fresh`, and the two sessions with their three keys. The Index records of the tables touched change with the pass.

The order of the tags in `/v1/catalog/services` changes from one answer to the next (as in 8.4).

Not tried: a restore into a cluster of three, or into one that has other nodes of its own; whether the login still works with a restored auth method.
