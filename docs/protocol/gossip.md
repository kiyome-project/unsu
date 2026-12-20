# Consul gossip delta (Serf over memberlist)

Status: Phase 0 draft, 2026-12-20. This is a **delta** to ronin's `docs/protocol/gossip.md` at commit fc89c6f (Nomad 2.0.7); "ronin" below always means that commit. Anything not listed here is the same as there: memberlist message types, msgpack encoding, encryption framing, compression, push/pull, packet framing, Serf tag encoding. Gaps are marked *open*.

## Sources (CR-1)

| Source | Licence | Used for |
|---|---|---|
| ronin `docs/protocol/gossip.md` at commit fc89c6f (`git -C ../ronin show fc89c6f:docs/protocol/gossip.md`) | project document | Base this document differs from |
| `/bin/consul` of `docker.io/hashicorp/consul:2.1.1@sha256:a88c5e1c766c8060c70310127b045ab9073b97e7bbeb81da63906c8e23738e04`, build info only (`go version -m`, method as in `rpc.md` section 3; Go go1.26.11) | observed | Module versions, section 1 |
| Private cluster of that image on a podman network (one dc1 server, one dc2 server joined over WAN, one dc1 client; no published ports): `consul members [-wan] -detailed`, `/v1/agent/members[?wan=1]`, `/v1/agent/self`, `/v1/coordinate/nodes`, `/v1/coordinate/datacenters`, `consul keyring`, `consul event`, `/v1/event/list`, `consul info`, `consul rtt`, agent logs. A second cluster with `-encrypt` and a plaintext client | observed | Sections 2 to 7; `fixtures/wire/gossip/consul-2.1.1-*.json` (recorded twice, normalised copies identical) |
| `hashicorp/consul` at tag v1.16.1 (MPL-2.0 per `docs/protocol/licenses.md`): `agent/consul/server_serf.go`, `agent/consul/client_serf.go`, `agent/consul/merge.go`, `agent/consul/merge_oss.go`, `agent/consul/segment_oss.go`, `agent/consul/config.go`, `agent/consul/server.go` (constants), `agent/metadata/server.go`, `agent/metadata/build.go`, `agent/keyring.go`, `agent/user_event.go`, `lib/serf/serf.go` | MPL-2.0 | Tag names and conditions, merge rules, user-event name prefix, keyring file names, Serf/memberlist settings. A base only: 2.1.1 behaviour was checked against the observations, and differences are listed |
| `hashicorp/serf` v0.11.0 (the version in the 2.1.1 binary): `serf/internal_query.go`, `serf/config.go`, `serf/serf.go`, `serf/messages.go`, `serf/keymanager.go` | MPL-2.0 | Internal query names, Serf defaults, tag encoding |

Nothing at v2.1.1 outside the binary's build info and black-box behaviour was read. memberlist v0.7.0 source was not re-read: ronin's document already covers that version.

## 1. Library versions

Same as Nomad 2.0.7 in ronin's document (observed, `go version -m`): `github.com/hashicorp/memberlist v0.7.0`, `github.com/hashicorp/serf v0.11.0`, `github.com/hashicorp/go-msgpack/v2 v2.1.5`. Also present: `go-sockaddr v1.0.7`, `golang-lru v1.0.2` and `v2.0.7`. So the wire format of ronin's document applies unchanged; only the settings and tags below differ.

## 2. Ports and pools

Observed from listening sockets and `/v1/agent/self`:

| Pool | Bind | Port | Transport | Who |
|---|---|---|---|---|
| LAN | agent bind address | **8301** | TCP and UDP | servers and clients |
| WAN | agent bind address | **8302** | TCP and UDP | servers only (a client has no 8302 listener) |

Differences from Nomad: Consul runs **two** Serf pools in a server (LAN and WAN) on separate ports, Nomad one port. The server's RPC port (8300) is not gossip. As in `rpc.md` section 1: byte `0x06` is a stream-level marker inside a yamux session (routed to a gossip handler). v1.16.1 hands such streams to enterprise code and CE closes them with an unrecognised-byte log. The key `connect.enable_mesh_gateway_wan_federation` exists in CE. Not observed. The native-TLS ALPN names on the RPC port, including `consul/wan-gossip/packet` and `consul/wan-gossip/stream`, are in `rpc.md` section 8.4 (negotiation observed with probes; a federation dialer not observed).

- **Node names.** LAN: the node name (`gs1`). WAN: `<node>.<datacenter>` (`gs1.dc1`), as Nomad uses `<name>.<region>`.
- **Join.** WAN join (`-retry-join-wan`) targets a server's 8302. A LAN member advertises its WAN port in the tag `wan_join_port` (section 4).
- **Segments.** Not in CE: v1.16.1 rejects (LAN merge) any member with a non-empty `segment` tag, and a configured segment fails startup. 2.1.1 behaviour *open*.
- **Merge rules (v1.16.1; 2.1.1 not tested).** LAN: members must not share a node `id` tag with another non-left member, and a member's datacenter (`dc`) must equal the local one, else the join fails with an error naming the member. WAN: every member must be a server (`role=consul`), else `Member '<name>' is not a server`. Observed: a plaintext client joining an encrypted LAN failed with `encryption is configured but remote state is not encrypted`.

## 3. Memberlist and Serf settings

| Setting | LAN | WAN | Source |
|---|---|---|---|
| gossip interval | 200 ms | 500 ms | observed (`/v1/agent/self`) |
| gossip nodes | 3 | 3 | observed |
| probe interval | 1 s | 5 s | observed |
| probe timeout | 500 ms | 3 s | observed |
| retransmit mult | 4 | 4 | observed |
| suspicion mult | 4 | 6 | observed |
| reconnect timeout (dead member kept) | 72 h (v1.16.1) | 72 h | v1.16.1; Serf default is 24 h; the observed `ReconnectTimeoutLAN`/`WAN` show `0s` = unset in the agent config |
| dead node reclaim time | 30 s | 30 s | v1.16.1 |
| `GossipVerifyIncoming/Outgoing` | true | true | observed (`EncryptVerifyIncoming`, `EncryptVerifyOutgoing`) |
| Serf protocol (`ProtocolMin/Max/Cur`, `DelegateMin/Max/Cur` of every member) | `1/5/2` and `2/5/4` | same | observed |
| anti-entropy interval | not read | | *open* (memberlist default 30 s assumed) |

The Serf protocol is **4** (delegate current) as with Nomad (`Vsn` `[1 5 2 2 5 4]`). Consul's own protocol (`vsn` 2, range `vsn_min` 2 to `vsn_max` 3) is separate and carried in tags; v1.16.1 maps both to Serf protocol 4. Serf defaults relevant to compatibility (v0.11.0): user event name plus payload limit 512 bytes, query and query response size limit 1024 bytes, coordinates enabled, name-conflict resolution on.

## 4. Serf tags

Encoding as in ronin section 6 (`0xff` + msgpack `map[string]string`, 512-byte limit). Recorded in `fixtures/wire/gossip/consul-2.1.1-{lan-server,lan-client,wan-server}-tags.json` from `/v1/agent/members`, identical across two clusters (ids masked).

| Tag | LAN server | LAN client | WAN server | Value and meaning | Condition (v1.16.1 source) |
|---|---|---|---|---|---|
| `role` | `consul` | `node` | `consul` | agent kind; the filter for "is a server" | always |
| `dc` | `dc1` | `dc1` | `dc1` | datacenter | always |
| `segment` | empty | empty | empty | network segment name (empty = default) | always, empty in CE |
| `id` | node UUID | node UUID | node UUID | node ID (`-node-id`, else generated) | always |
| `vsn` | `2` | `2` | `2` | Consul protocol in use | always |
| `vsn_min` | `2` | `2` | `2` | lowest Consul protocol spoken | always |
| `vsn_max` | `3` | `3` | `3` | highest Consul protocol spoken | always |
| `build` | `2.1.1:294ca169` | same | same | version, then `:` and the 8-character revision | always |
| `raft_vsn` | `3` | | `3` | Raft protocol | servers |
| `port` | `8300` | | `8300` | server RPC port | servers |
| `acls` | `0` | | `0` | `0` with ACLs disabled (observed); the enabled value was not observed | servers |
| `ft_fs` | `1` | | `1` | feature flag: federation state | servers |
| `ft_si` | `1` | | `1` | feature flag: service intentions | servers |
| `grpc_tls_port` | `8503` | | `8503` | gRPC TLS port | servers, if port > 0 |
| `grpc_port` | absent | | absent | gRPC plaintext port | servers, if port > 0; observed absent: the 2.1.1 default is -1 (`GRPCPort`) |
| `wan_join_port` | `8302` | | absent | WAN Serf port | LAN pool of a server only |
| `bootstrap` | `1` | | `1` | server runs in bootstrap mode | observed with `-bootstrap-expect=1`, which the agent logs as equivalent to bootstrap |
| `expect` | absent | | absent | `bootstrap_expect` value | when it is non-zero; not observed (only value 1 tried) |
| `nonvoter`, `read_replica` | not seen | | | both `1` | read replicas; from v1.16.1, not observed |
| `use_tls` | not seen | | | `1` | internal RPC CA configured; from v1.16.1 |
| `rc_tm` | not seen | | | duration string | advertised reconnect timeout; from v1.16.1 |

Differences and caveats:

- A client carries only `role, dc, segment, id, vsn, vsn_min, vsn_max, build` (observed), no `port`.
- WAN server tags are the LAN server tags minus `wan_join_port` (observed). The WAN pool's `segment` is empty.
- The CLI (`consul members -detailed`) also shows `ap=default` on every member and renders an empty `segment` as `<all>` (server) or `<default>` (client). The API's `Tags` map has **no** `ap` key (observed), so whether `ap` is a Serf tag in 2.1.1 or a CLI rendering is *open*. v1.16.1 has no `ap` tag in CE and rejects a non-empty one.
- The JSON also carries the server's Serf `Status` (1 = alive) and the protocol numbers of section 3.
- Servers are recognised by `role=consul`; a tag set without `port`, a parseable `vsn` or `raft_vsn` is refused when v1.16.1 builds its server record, so mimic servers need `role dc id port vsn raft_vsn` at least (*open*: exact 2.1.1 minimum untested).

## 5. User events and queries

- **User events.** Consul names Serf user events `consul:event:<name>` (v1.16.1); the API strips the prefix (observed: `consul event -name=deploy` appears as `Name: "deploy"` in `/v1/event/list`, with `Version 1`, an `LTime`, empty `NodeFilter/ServiceFilter/TagFilter`, base64 `Payload`). The raw prefixed name was not seen on the wire (*open*). The name `_rexec` (remote exec) is special-cased by the agent (v1.16.1); the filters (node, service, tag) are carried in the payload body, not in the name (encoding *open*). Events reach all agents; every agent keeps them in memory (observed: the same event listed by a server and a client).
- **Serf internal queries** (`_serf_` prefix, v0.11.0): `_serf_ping`, `_serf_conflict`, `_serf_install-key`, `_serf_use-key`, `_serf_remove-key`, `_serf_list-keys`. Consul adds no query names of its own that were found; Consul's own server queries are RPC, not gossip.
- **Keyring.** `consul keyring -list`, `-list-primary`, `-install`, `-use`, `-remove` (and `-local-only`, `-relay-factor` up to 5) are implemented with the four key queries above, on both pools: observed output groups `WAN`, `dc1 (LAN)`, `dc2 (LAN)` with `[answered/total]` per key. Without gossip encryption `keyring -list` fails with `Keyring is empty (encryption not enabled)` per node (observed). The keyring is persisted in `<data-dir>/serf/local.keyring` and `serf/remote.keyring`, and the Serf snapshots in `serf/local.snapshot`, `serf/remote.snapshot` (v1.16.1).

## 6. Coordinates

Network coordinates are on (Serf `DisableCoordinates` false). Observed `/v1/coordinate/nodes` (LAN pool, per-segment `Segment ""`): `{Node, Segment, Coord{Vec[8 floats], Error, Adjustment, Height}}`; `/v1/coordinate/datacenters` lists `{Datacenter, AreaID "wan", Coordinates[...]}` per server. Eight dimensions. Initial values: `Vec` zeros, `Error` 1.5, `Height` 0.00001 (observed on the WAN member that had not yet pinged). Clients reported coordinates only after the first sync (about 15 s, `SyncCoordinateIntervalMin`); `consul rtt` uses them. The coordinate travels in the ack payload of memberlist pings (ronin: ackResp `Payload`), not in tags. Update batching and the exact config (dimensionality, adjustment window) *open*.

## 7. Gossip encryption

Same AES-GCM scheme as ronin section 3. Observed:

- `consul keygen` prints a base64 32-byte key (44 characters). `-encrypt <key>` turns on encryption for both pools; `consul info` then shows `encrypted = true` for `serf_lan` and `serf_wan` (`false` without).
- With a key and verify-incoming on, a plaintext peer's push/pull is rejected: `memberlist: failed to receive: encryption is configured but remote state is not encrypted`, and the peer logs `couldn't join` (observed on the LAN).
- A single configured key is used as primary and is the only key listed; the same key serves LAN and WAN.
- No label is set (*open*: not verified on the wire).

## 8. Open items

- Whether `ap` is a Serf tag in 2.1.1 (section 4), and the `acls` tag value when ACLs are enabled.
- Segments, partitions: CE rejection in 2.1.1.
- Exact required tag subset for a server to be accepted into the LAN and WAN pools.
- The `consul:event:` prefix and the filter encoding on the wire, `_rexec` payload.
- WAN gossip over RPC byte `0x06`; the CE federation path (native TLS/ALPN).
- Leave and force-leave intent messages, reaping timings, flood of WAN joins (`SerfFloodInterval` 60 s in v1.16.1: servers join the other servers of their datacenter into the WAN pool).
- Pcap-level verification of message bytes (the Serf wire is assumed identical to Nomad's because the library versions match).

## 9. How to reproduce the tag fixtures

*Reconstructed* from the task report and the flags named above; the original shell history was not kept, so each step marked (r) is rebuilt, not copied. Image: `docker.io/hashicorp/consul:2.1.1@sha256:a88c5e1c766c8060c70310127b045ab9073b97e7bbeb81da63906c8e23738e04`.

1. `podman network create unsu-gossip` (private; publish no ports, leave `reference` and ports 8500/8600 alone).
2. dc1 server: `podman run -d --network unsu-gossip --name server1 <image> agent -server -bootstrap-expect=1 -node=server1 -datacenter=dc1 -client=0.0.0.0` (r). `-bootstrap-expect=1` yields tag `bootstrap=1` and no `expect` tag.
3. dc2 server `server2` (`-datacenter=dc2`, same flags), then, once server2 answers (poll `consul members` in a short loop), `consul join -wan server1` from it (r). dc1 client: `agent -retry-join=server1 -node=client1` (r).
4. Wait until `consul members` shows all members alive and the WAN pool holds both servers (r).
5. Record: `podman exec server1 curl -s localhost:8500/v1/agent/members` (LAN), the same with `?wan=1` for the WAN member; keep the member object per fixture name (`lan-server`, `lan-client`, `wan-server`) (r).
6. Normalise: each fixture is a wrapper with `member` (the member object from `/v1/agent/members`: `Name` kept, `Addr` dropped, the `id` tag masked as `<node-id>`), `normalised` (a note on what was changed) and `source` (image and request) (r). Repeat on a second fresh cluster and require identical files.
7. `podman rm -f` the containers and `podman network rm unsu-gossip`.
