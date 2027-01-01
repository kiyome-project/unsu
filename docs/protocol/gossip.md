# Consul gossip delta (Serf over memberlist)

Status: M5b, 2026-12-26: section 12.4 records the push/pull state of a pool with failed, leaving and left members. M4d task 1, 2026-12-23: section 4 records a member with the extra tag `unsu` (observed, answers M4d-Q10). Phase 0 draft 2026-12-20; extended 2026-12-21 (M4a task 1; M4b task 2 adds the observed Serf datagrams, member status values and old-event replay) with the memberlist and Serf behaviour a full member needs (sections 8 to 15). Sections 1 to 7 are a **delta** to ronin's `docs/protocol/gossip.md` at commit fc89c6f (Nomad 2.0.7); "ronin" below always means that commit. Sections 8 to 15 restate what a full implementation needs, so they can be read without ronin's document. Gaps are marked *open*. The Go library versions are the same as Nomad's, so one implementation serves both products (`kiyome-gossip`).

## Sources (CR-1)

| Source | Licence | Used for |
|---|---|---|
| ronin `docs/protocol/gossip.md` at commit fc89c6f (`git -C ../ronin show fc89c6f:docs/protocol/gossip.md`) | project document | Base this document differs from |
| `/bin/consul` of `docker.io/hashicorp/consul:2.1.1@sha256:a88c5e1c766c8060c70310127b045ab9073b97e7bbeb81da63906c8e23738e04`, build info only (`go version -m`, method as in `rpc.md` section 3; Go go1.26.11) | observed | Module versions, section 1 |
| Private cluster of that image on a podman network (one dc1 server, one dc2 server joined over WAN, one dc1 client; no published ports): `consul members [-wan] -detailed`, `/v1/agent/members[?wan=1]`, `/v1/agent/self`, `/v1/coordinate/nodes`, `/v1/coordinate/datacenters`, `consul keyring`, `consul event`, `/v1/event/list`, `consul info`, `consul rtt`, agent logs. A second cluster with `-encrypt` and a plaintext client | observed | Sections 2 to 7; `fixtures/wire/gossip/consul-2.1.1-*.json` (recorded twice, normalised copies identical) |
| `hashicorp/consul` at tag v1.16.1 (MPL-2.0 per `docs/protocol/licenses.md`): `agent/consul/server_serf.go`, `agent/consul/client_serf.go`, `agent/consul/merge.go`, `agent/consul/merge_oss.go`, `agent/consul/segment_oss.go`, `agent/consul/config.go`, `agent/consul/server.go` (constants), `agent/metadata/server.go`, `agent/metadata/build.go`, `agent/keyring.go`, `agent/user_event.go`, `lib/serf/serf.go` | MPL-2.0 | Tag names and conditions, merge rules, user-event name prefix, keyring file names, Serf/memberlist settings. A base only: 2.1.1 behaviour was checked against the observations, and differences are listed |
| `hashicorp/serf` v0.11.0 (the version in the 2.1.1 binary): `serf/internal_query.go`, `serf/config.go`, `serf/serf.go`, `serf/messages.go`, `serf/keymanager.go` | MPL-2.0 | Internal query names, Serf defaults, tag encoding |
| `hashicorp/memberlist` tag v0.7.0, commit `4e3e17fc20e38ac48982ab6f65fec243fd139ef9` (the version in the 2.1.1 binary). `LICENSE` opened first: Mozilla Public License 2.0 ("Copyright IBM Corp. 2013, 2026"). Read: `config.go`, `net.go`, `net_transport.go` (buffer constants only), `label.go`, `security.go`, `keyring.go`, `util.go`, `state.go`, `memberlist.go`, `awareness.go`, `suspicion.go`, `broadcast.go`, `queue.go`, `alive_delegate.go` (alive hook; with `state.go` and `net.go` re-read for where it runs) | MPL-2.0 | Sections 8 to 11 and the keyring in section 8.5 |
| `hashicorp/serf` tag v0.11.0, commit `fe2acb9e90d89e27409a88d086553a2ad429cb8b`. `LICENSE` opened first: Mozilla Public License 2.0 ("Copyright IBM Corp. 2013, 2026"). Read: `serf/messages.go`, `serf/lamport.go`, `serf/config.go`, `serf/serf.go`, `serf/delegate.go`, `serf/broadcast.go`, `serf/ping_delegate.go`, `serf/query.go`, `serf/event.go`, `serf/event_delegate.go`, `serf/merge_delegate.go`, `serf/internal_query.go`, `serf/snapshot.go`, `coordinate/config.go`, `coordinate/client.go`, `coordinate/coordinate.go`; `serf/merge_delegate.go` and `serf/serf.go` re-read for the alive hook (section 13.8) | MPL-2.0 | Sections 12 to 15 |
| `hashicorp/consul` tag v1.16.1, commit `e0ab4d29fc4482fbdddd9811b2b4c4a0a38f38fc`. `LICENSE` at that tag opened first: Mozilla Public License 2.0 (matches `licenses.md` section 3). Added to the files listed above: `lib/serf/serf.go`, `agent/consul/config.go` (Serf and memberlist settings only), `agent/consul/server_serf.go` and `agent/consul/client_serf.go` (the Serf settings and tags), `agent/agent.go` (only the lines that copy the gossip settings into the Serf configs); for section 13.8 `agent/consul/merge.go`, `agent/consul/merge_oss.go` and the merge-check lines of `server_serf.go` and `client_serf.go` | MPL-2.0 | Which Serf and memberlist settings Consul overrides (section 9); merge check (section 13.8). A base only, as above |
| Private cluster 2 (2026-12-21): four 2.1.1 agents on a podman `--internal` network `10.89.242.0/24` with static IPs and no published ports (dc1: one server and two clients; dc2: one server joined over WAN), trace-level logs; this one run gave every timing, push/pull interval, framing probe and push/pull capture in this document (an earlier three-agent start-up check without trace logs only read `/v1/agent/self`); a throw-away python container on the same network sending hand-built datagrams and streams. Fixtures: `fixtures/wire/gossip/consul-2.1.1-wire/` (`PROVENANCE` there). Observed: framing cases (bare, CRC, compound, compress), ping ack and its coordinate payload, push/pull request and reply with the Serf user state, 8 kill-and-restart trials for failure timing, push/pull log intervals, reconnect log spacing, `consul leave`, `consul force-leave [-prune]`, name-conflict logs for a client and a server | observed | Sections 8 to 15. Everything the text marks (obs) |
| Black-box runs of 2.1.1, M4d task 1, 2026-12-23: `fixtures/server/m4d/` (`run.sh` drives them; `m4d_probe.py` on top of `rpc_probe.py` and `m4c_probe.py`; the `mimic/` program, a `kiyome-gossip` pool; output in `logs/`; `PROVENANCE`). Three podman `--internal` networks `10.89.250.0/24`, `10.89.251.0/24`, `10.89.252.0/24`, static addresses, nothing published | observed | Section 4, the extra tag |
| Black-box runs of 2.1.1, M7 F18, 2026-12-29: `fixtures/server/m7-wan/` (`compose.yaml`, `run.sh`, `tap.py`, `logs/`, `PROVENANCE`) | observed | Section 2.1 |

memberlist v0.7.0 and Serf v0.11.0 sections were written from the files named above. Behaviour that Consul 2.1.1 shows is marked (obs); the rest is library source at those tags and is assumed to hold in 2.1.1 because the binary embeds those exact versions (section 1). Nothing at v2.1.1 outside the binary's build info and black-box behaviour was read.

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
- **Merge rules (v1.16.1; 2.1.1 not tested).** LAN: members must not share a node `id` tag with another non-left member, and a member's datacenter (`dc`) must equal the local one, else the join fails with an error naming the member. WAN: every member must be a server (`role=consul`), else `Member '<name>' is not a server`. The same rules also drop single `alive` messages (gossiped or merged) through memberlist's alive hook (sections 10.6 and 13.8). Observed: a plaintext client joining an encrypted LAN failed with `encryption is configured but remote state is not encrypted`.

### 2.1 The WAN pool of one datacenter (obs, F18)

`fixtures/server/m7-wan/` (`run.sh ITEM RUN`, two runs of each item): three 2.1.1 servers `s1` to `s3`, `retry_join` with the three LAN addresses, no `retry_join_wan`.

- **All three are in the WAN list of each of the three** [`default`]. `GET /v1/agent/members?wan=1` and `consul members -wan` show `s1.dc1`, `s2.dc1`, `s3.dc1`, all alive (`Status` 1), with the WAN address and port 8302. Tags: the LAN tags without `wan_join_port` (section 4).
- **It needs no configuration and comes with the LAN join.** A server lists itself alone until it knows another one over LAN. The full list stood 0.08 to 0.36 s after the start of the last container, and at most 0.06 s after the LAN list of the same server was full (asked every 50 ms) [`default`, `late`]. A server that starts 20 s later is there as fast [`late`].
- **On the wire** (packets of each server): a server that learns another server over LAN opens a TCP connection to **that server's LAN address, at the port in its tag `wan_join_port`**, and exchanges a push/pull with `Join` true, as for any join (10.10). No connection to port 8300 began with the gossip byte `0x06`; what the others there carried was not read. Both sides do it at about the same time, so most pairs join twice; a server does not dial one that is in its WAN list by then (in `default-2` `s3` dialled nobody). UDP between the WAN ports follows, and a push/pull with `Join` false every 60 s.
- **The address dialled is not the one advertised** [`other`]: `s2` with `ports.serf_wan = 9302` is dialled and listed at 9302. `s3` with `advertise_addr_wan = "10.92.79.99"`, which nobody has, is dialled at its LAN address 10.92.79.13:8302 and listed as 10.92.79.99:8302; the others then find it failed after 40 s.
- **Every 60 s, counted from the start of the server, it dials again each LAN server that its WAN list does not show as alive** [`other`]: `s1` and `s2` joined the failed `s3` again 60.0 s after their start (four of four), and in run 1, where it had failed once more, 180.0 s after it, but not at 120 s, when it was alive. A dial that is refused at first has no quick second try [`shut`: `s2` listens on 127.0.0.1 for WAN; it still gets into all lists by its own dials].
- **`ports.serf_wan = -1`** on all three [`off`]: `?wan=1` is 200 `null` at each of them, `consul members -wan` prints nothing and exits 2, and the LAN members have no tag `wan_join_port`. On `s2` alone [`off-one`]: `s2` answers so, `s1` and `s3` list each other and never `s2`; nobody dials it and it dials nobody.
- **Order.** Over HTTP it changes from one request to the next, for WAN and LAN: do not rely on any. `consul members -wan` sorts by name.

Not tried: a clean `leave` or a restart of one server, encryption, TLS, a second datacenter.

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
| push/pull (anti-entropy) interval | 30 s | 60 s | observed: the initiator's log lines are 30.0 s (LAN, 12 gaps) and 60.0 s (WAN, 5 gaps) apart; section 10.10 for the scaling by member count |

The complete constant set, with the memberlist and Serf settings this table lacks, is in section 9.

The Serf protocol is **4** (delegate current) as with Nomad (`Vsn` `[1 5 2 2 5 4]`). Consul's own protocol (`vsn` 2, range `vsn_min` 2 to `vsn_max` 3) is separate and carried in tags; v1.16.1 maps both to Serf protocol 4. Serf defaults relevant to compatibility (v0.11.0): user event name plus payload limit 512 bytes, query and query response size limit 1024 bytes, coordinates enabled. Name-conflict resolution is on by default in Serf; Consul turns it off for servers (v1.16.1 `server_serf.go`) and leaves it on for clients; both observed in 2.1.1 (section 13.7).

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
| `expect` | absent | | absent | `bootstrap_expect` value | when it is non-zero; not observed (only value 1 tried; now observed in `server.md` section 3: tag `expect = "N"` with `bootstrap_expect` N) |
| `nonvoter`, `read_replica` | not seen | | | both `1` | read replicas; from v1.16.1, not observed |
| `use_tls` | not seen | | | `1` | internal RPC CA configured; from v1.16.1 |
| `rc_tm` | not seen | | | duration string | advertised reconnect timeout; from v1.16.1 |

Differences and caveats:

- A client carries only `role, dc, segment, id, vsn, vsn_min, vsn_max, build` (observed), no `port`.
- WAN server tags are the LAN server tags minus `wan_join_port` (observed). The WAN pool's `segment` is empty.
- The CLI (`consul members -detailed`) also shows `ap=default` on every member and renders an empty `segment` as `<all>` (server) or `<default>` (client). The API's `Tags` map has **no** `ap` key (observed), so whether `ap` is a Serf tag in 2.1.1 or a CLI rendering is *open*. v1.16.1 has no `ap` tag in CE and rejects a non-empty one.
- The JSON also carries the server's Serf `Status` (0 none, 1 alive, 2 leaving, 3 left, 4 failed; section 13.1) and the protocol numbers of section 3.
- Servers are recognised by `role=consul`; a tag set without `port`, a parseable `vsn` or `raft_vsn` is refused when v1.16.1 builds its server record, so mimic servers need `role dc id port vsn raft_vsn` at least (*open*: exact 2.1.1 minimum untested).

**An extra tag (M4d task 1, item b; obs; runs `b-1`, `b-2` in `fixtures/server/m4d/logs/`, method in `rpc.md` section 8.7).** Two members, each a `kiyome-gossip` pool, joined a three-server 2.1.1 LAN pool. The first carried the LAN server tags of the fixture, without `bootstrap`, with its own `id`, the cluster's `dc` and an extra tag `unsu` = `0.0.0`. The second carried the LAN client tags of the fixture with its own `id` and `dc` and the same `unsu` tag.

- Both joined at once and were listed by `/v1/agent/members` on server `s1` with `Status` 1 (alive) and every tag as sent, `unsu` included. The server-tagged member was listed at every sample over 180 s, until its graceful leave, after which it was listed with `Status` 3 (left), tags unchanged. The client-tagged member was listed 20 s after its start. Both runs agree.
- No log line of the three Go servers that names either member mentions the tag (the run files keep every such line, DEBUG included). For the client-tagged member the only INFO lines are `EventMemberJoin` and `member joined, marking health alive`. The server-tagged member also gets the server and Raft lines of `rpc.md` section 8.7.
- The server tag set used (the fixture's LAN server tags without `bootstrap`, so `role dc segment id vsn vsn_min vsn_max build raft_vsn port acls ft_fs ft_si grpc_tls_port wan_join_port`, no `expect`) was enough for 2.1.1 to treat the member as a server of the datacenter. It was added to the Go Raft configuration as a non-voter (`rpc.md` section 8.7). This answers half of the minimum-tag question above: this set is accepted. Whether a smaller set is accepted is still *open*.
- **M4d-Q10 (the `unsu` tag): answered.** A 2.1.1 server keeps a LAN member that carries the extra tag `unsu`, server or client, and shows the tag unchanged. The ruling's "if wrong" case (Go agents refuse a member with an unknown tag) did not happen. Not tested: the WAN pool (the mimic had no WAN pool), a 2.1.1 client agent as the observer, and a tag value other than `0.0.0`.

## 5. User events and queries

- **User events.** Consul names Serf user events `consul:event:<name>` (v1.16.1); the API strips the prefix (observed: `consul event -name=deploy` appears as `Name: "deploy"` in `/v1/event/list`, with `Version 1`, an `LTime`, empty `NodeFilter/ServiceFilter/TagFilter`, base64 `Payload`). The raw prefixed name is seen on the wire (obs, section 13.4): the Serf event name is `consul:event:<name>` and the Serf payload is a msgpack map `{ID, n, p, v}` (not the user's bare payload). The name `_rexec` (remote exec) is special-cased by the agent (v1.16.1); the filters (node, service, tag) are carried in the payload body, not in the name (encoding with non-empty filters: section 13.4). A server also emits the event `consul:new-leader` (payload: the leader's node name) when it wins an election (obs, section 13.4). Events reach all agents; every agent keeps them in memory (observed: the same event listed by a server and a client).
- **Serf internal queries** (`_serf_` prefix, v0.11.0): `_serf_ping`, `_serf_conflict`, `_serf_install-key`, `_serf_use-key`, `_serf_remove-key`, `_serf_list-keys`. Consul adds no query names of its own that were found; Consul's own server queries are RPC, not gossip.
- **Keyring.** `consul keyring -list`, `-list-primary`, `-install`, `-use`, `-remove` (and `-local-only`, `-relay-factor` up to 5) are implemented with the four key queries above, on both pools: observed output groups `WAN`, `dc1 (LAN)`, `dc2 (LAN)` with `[answered/total]` per key. Without gossip encryption `keyring -list` fails with `Keyring is empty (encryption not enabled)` per node (observed). The keyring is persisted in `<data-dir>/serf/local.keyring` and `serf/remote.keyring`, and the Serf snapshots in `serf/local.snapshot`, `serf/remote.snapshot` (v1.16.1).

## 6. Coordinates

Network coordinates are on (coordinates enabled). Observed `/v1/coordinate/nodes` (LAN pool, per-segment `Segment ""`): `{Node, Segment, Coord{Vec[8 floats], Error, Adjustment, Height}}`; `/v1/coordinate/datacenters` lists `{Datacenter, AreaID "wan", Coordinates[...]}` per server. Eight dimensions. Initial values: `Vec` zeros, `Error` 1.5, `Adjustment` 0, `Height` 0.00001 (observed on the WAN member that had not yet pinged; derived from the Serf constants in section 15). Clients reported coordinates only after the first sync (about 15 s, `SyncCoordinateIntervalMin`); `consul rtt` uses them. The coordinate travels in the ack payload of memberlist pings (ronin: ackResp `Payload`), not in tags. The ack payload layout, the Vivaldi update rule and every constant are in section 15. Consul's batching of coordinate updates into Raft (`ConsulCoordinateUpdatePeriod` 5 s, batch size 128, up to 5 batches, observed in `/v1/agent/self`) belongs to the server, not to gossip.

## 7. Gossip encryption

Same AES-GCM scheme as ronin section 3. Observed:

- `consul keygen` prints a base64 32-byte key (44 characters). `-encrypt <key>` turns on encryption for both pools; `consul info` then shows `encrypted = true` for `serf_lan` and `serf_wan` (`false` without).
- With a key and verify-incoming on, a plaintext peer's push/pull is rejected: `memberlist: failed to receive: encryption is configured but remote state is not encrypted`, and the peer logs `couldn't join` (observed on the LAN).
- A single configured key is used as primary and is the only key listed; the same key serves LAN and WAN.
- Consul 2.1.1 has **no gossip label setting** (obs: `consul validate` of `gossip_lan.label` and `gossip_label` reports `invalid config key`; the public 2.1.x configuration pages for the gossip and Serf parameters, fetched 2026-12-21 from `https://developer.hashicorp.com/consul/docs/reference/agent/configuration-file/gossip` and `.../serf`, list none). A label cannot be set on either pool; datagrams without a label header were accepted and answered (obs, section 8.3).

## 8. memberlist wire

Source: memberlist v0.7.0 (`net.go`, `util.go`, `label.go`, `security.go`, `keyring.go`). "(obs)" marks a behaviour seen against Consul 2.1.1 with the probes in `fixtures/wire/gossip/consul-2.1.1-wire/`.

### 8.1 Message types and encoding

One type byte, then a msgpack map (struct fields keyed by name, alphabetical, `omitempty` fields left out when empty or zero). The table lists every body, so sections 8 to 15 can be read without ronin's document (ronin section 2 agrees with it).

| Value | Name | Body (field: type) |
|---|---|---|
| 0 | ping | `SeqNo` u32, `Node` string, `SourceAddr` bytes?, `SourcePort` u16?, `SourceNode` string? |
| 1 | indirectPing | `SeqNo` u32, `Target` bytes, `Port` u16, `Node` string, `Nack` bool, `SourceAddr`?, `SourcePort`?, `SourceNode`? |
| 2 | ackResp | `SeqNo` u32, `Payload` bytes |
| 3 | suspect | `Incarnation` u32, `Node` string, `From` string |
| 4 | alive | `Incarnation` u32, `Node` string, `Addr` bytes (4 or 16), `Port` u16, `Meta` bytes, `Vsn` bytes (6) |
| 5 | dead | `Incarnation` u32, `Node` string, `From` string (`From` equal to `Node` means the node left) |
| 6 | pushPull | stream only, section 10.10 |
| 7 | compound | section 8.2 |
| 8 | user | delegate (Serf) payload. In a packet the Serf message follows directly. On a stream a `{UserMsgLen}` header precedes the raw bytes |
| 9 | compress | `Algo` u8 (0 = LZW), `Buf` bytes |
| 10 | encrypt | stream framing, section 8.5 |
| 11 | nackResp | `SeqNo` u32 |
| 12 | hasCrc | packet prefix, section 8.3 |
| 13 | err | `Error` string (stream reply to a request that could not be read) |
| 244 | hasLabel | label prefix, section 8.3 |

`?` marks `omitempty`. `Vsn` holds the memberlist protocol min, max and current, then the delegate (Serf) min, max and current: `[1 5 2 2 5 4]` for every Consul 2.1.1 member (obs, push/pull node list, section 3). The member list `State` values are 0 alive, 1 suspect, 2 dead, 3 left.

Encoding facts observed on the 2.1.1 wire:

- Strings and byte slices use the old raw family only (fixraw, `da`, `db`): `Vsn` is `a6 01 05 02 02 05 04`, an IPv4 `Addr` is `a4 0a 59 f2 0d`, `Meta` is `da 00 75 ff ...` (the `0xff` Serf tag magic, section 12.2).
- Go `int` fields (`Nodes`, `UserStateLen`, `State`) are written as signed integers: 656 is `d1 02 90`. Unsigned fields use the unsigned forms: port 8301 is `cd 20 6d`. Small values are fixints. A decoder must accept every integer width.
- Map keys come out in alphabetical order (`Algo`, `Buf`; `Join`, `Nodes`, `UserStateLen`; `Payload`, `SeqNo`).
- A port of 0 in an `alive` message or a push/pull node entry means "the receiver's own bind port" (also always so when the local memberlist protocol is below 2).

### 8.2 Packet receive path (UDP)

In this order:

1. If the first byte is 244: read `[len u8][label]`; a length of 0 or a truncated header drops the packet. The label must equal the configured label, and an unconfigured (empty) label accepts only unlabelled packets. Else drop.
2. If the keyring holds a key: decrypt (section 8.5) with the label as additional data. If decryption fails and incoming verification is off, the bytes are used as they are; otherwise the packet is dropped.
3. If the first byte is 12 and at least 5 bytes follow: the next 4 bytes are a big-endian IEEE CRC32 of everything after them. A mismatch drops the packet. Only this outermost position is checked. A CRC prefix inside a compress or compound part is an unsupported type.
4. Dispatch on the first byte. Anything not listed is logged and ignored.
   - **compound** `[7][n u8][n x length u16 BE][bodies...]`: each body is dispatched on its own. If the data ends early the complete leading parts are still handled.
   - **compress**: decode `{Algo, Buf}`, decompress (section 8.4), dispatch the result as a new message. Any `Algo` other than 0 drops it.
   - **ping, indirectPing, ackResp, nackResp**: handled at once (section 10).
   - **alive, suspect, dead, user**: queued for a handler task, alive in a high-priority queue and the other three in a low-priority queue. Each queue holds 1024 entries and drops new arrivals when full. The handler takes from the high queue first and newest first within a queue.

Observed (obs): a bare ping, a CRC-prefixed ping, a compound of two pings (two acks), an LZW compress message, and a CRC over a compress over a compound of two pings were all answered. A bad CRC got no answer. A ping whose `Node` differs from the local name got no answer. See `udp-frames.txt`.

Observed in the M4b captures (run 1 and run 2 agree; `gossip-summary.txt`, `enc-target-cases.txt`, `plain-target-cases.txt`):

- **Label on an unlabelled agent (obs).** A datagram `[244][1]x` + ping got no answer (log: `discarding packet with unacceptable label "x"`). `[244][0]` + ping (log: `label header cannot be empty when present`) and a truncated header `[244][5]x` (log: `cannot decode label; packet has been truncated`) got none either. An unlabelled ping was answered.
- **Encrypted datagrams (obs).** An encryption-on agent answered a sealed ping (version 1, AAD empty). It dropped, with no answer, a ping sealed with AAD `x`, a ping sealed with another key and a plaintext ping (each logged `Decrypt packet failed: no installed keys could decrypt the message`; verification is on), and a sealed ping with a label header (`unacceptable label`). An agent without keys dropped a sealed ping.
- **Piggybacked messages (obs).** The acks Consul sent were often a `compress` over a `compound` of two or three messages (the ack first, then queued broadcasts), without a CRC. Its pings carried the same way: `compound` of a ping and one broadcast, with no CRC, or `compress` over `compound` of ping, alive and user. The probe's own CRC-less ack of section 8.3 therefore describes only an idle queue.
### 8.3 Packet send path, CRC and label

A message or compound is processed in this order:

1. Compress, when compression is on and the compressed message (with its `compress` wrapper) is shorter than the original.
2. Prefix `[12][crc32 IEEE BE u32 of the bytes that follow]` when the target is a known member whose `Vsn` protocol max is 5 or more. In v0.7.0 the single-message sends (acks, pings, user messages) look the target up by its host string in a table keyed by node name, so they find no member and send **no** CRC. Gossip packets, the probe's ping-plus-suspect compound and best-effort user sends name the target and carry it. The 2.1.1 ack replies had no CRC (obs). An implementation may always omit the CRC. It must verify one when present.
3. Encrypt, when the keyring holds a key and outgoing verification is on (section 8.5).
4. Prefix the label header `[244][len u8][label]` when a label is set. A label is 1 to 255 bytes.

The Consul 2.1.1 pools have no label and none can be set (obs, section 7).

Observed on the gossip datagrams a joined probe received (run 1 and run 2, `gossip-summary.txt`):

- In run 1, single alive, suspect and dead messages from the gossip tick arrived as `[12][crc]` + the message (`crc(ok)`): `alive` of a new agent (185 to 187 bytes, `Vsn` `01 05 02 02 05 04`), `suspect` after a `podman kill` (46 bytes), `dead` (46 bytes), `dead` with `From` equal to `Node` after `consul leave`, and `suspect`/`dead` about the probe itself (44 bytes).
- Several messages travelled as `[12][crc]` + `compound`, and in run 2 as `[12][crc]` + `compress` + `compound` of seven parts: the compound is compressed first and the CRC covers the compress message, as steps 1 and 2 above order them.
- The prober's **ping plus suspect** compound (section 10.3 step 2) was `[12][crc]` + `compound(2)` of a `ping` (`Node` = the probe, `SourceAddr`/`SourcePort`/`SourceNode` of the prober) and a `suspect` about the probe (`From` = the prober). Four per run, all after the probe stopped answering. An ordinary ping with a piggybacked broadcast has no CRC.

Replies to a ping go to `SourceAddr:SourcePort` when both are present, and otherwise to the datagram's source address.

### 8.4 Compression

- `compress` carries `{Algo 0, Buf}`. `Buf` is a Go `compress/lzw` stream: least-significant-bit-first packing, 8-bit literals, so codes start at 9 bits, 256 clears, 257 ends, and codes widen up to 12 bits (the GIF-style variable width). Checked against 2.1.1 (obs): a decoder written for that layout decodes the push/pull reply, and a literal-only stream (clear, each byte as a 9-bit code, end) is accepted by Consul as a compressed ping.
- **Code widths, full table, end code (memberlist v0.7.0 packs with Go `compress/lzw`; **source, raw file read**: Go go1.26.11 `src/compress/lzw/reader.go`, functions `decode` and `readLSB`, BSD-3-Clause LICENSE read first; obs where marked).**
  - The decoder counts table slots from 257 (the end code) and adds one for **every** code it reads, including the first code after a clear (that first code adds no entry; its slot is filled by the next). When the count reaches `1 << width` the width grows by one bit. So the widths are: 9 bits for the first 255 codes after a clear, then 10 bits up to 767 codes, then 11 bits up to 1791 codes, then 12 bits. Black box (obs, two runs): a literal-only stream of 300 bytes with the switch at the 256th code was accepted, the same stream with the switch one code earlier or one code later was dropped, and streams of 1100 and 5000 literals with the exact switches were accepted.
  - **Table full.** After 3839 codes since the clear the count would reach 4096 at 12 bits; from then on every code is read at 12 bits, adds no table entry and makes the decoder forget the previous code (source, raw file read: in the decoder's width-growth step, at the maximum width it undoes the slot increment and forgets the previous code instead of widening). It neither clears nor fails (obs: 5000 literals without a clear were accepted). A clear code (256) resets the width to 9 and the count to 257 whenever it arrives, and the end code 257 stops the decode.
  - **A stream without the end code 257 is invalid.** The decoder turns an end of input before the end code into an unexpected-end error (source, raw file read: the decode loop reports an end of input as an unexpected end, not as a normal end), and memberlist drops the message (obs: a compress message without 257 got no answer, for 40 bytes and for 5000 literals, two runs; with 257 the same messages were acked). Bytes decoded before the end are not used.
- The decompressed message starts with its own type byte.
- Datagrams are compressed only when that makes them smaller. Stream messages are wrapped whenever compression is on, even when the result is larger. The 2.1.1 push/pull reply (obs) was a `compress` message of 730 bytes holding 1343 bytes.
- A decompressed result larger than 40 MiB (twice the 20 MiB state limit) is refused.

### 8.5 Encryption and keyring

- **Cipher.** AES-GCM with a 12-byte random nonce and a 16-byte tag. The key length picks AES-128, 192 or 256 (keys are 16, 24 or 32 bytes). Version byte 0 pads the plaintext with PKCS#7 to 16 bytes before sealing, version 1 does not pad. A sender uses version 1 unless its memberlist protocol is 1. A receiver accepts both. Overhead: 29 bytes (version 1) or 45 bytes (version 0, worst case) per datagram. Layout: `[version u8][nonce 12][ciphertext][tag 16]`.
- **Datagrams.** The sealed bytes are the whole packet after the CRC step and before the label. Additional data: the label bytes (empty without a label).
- **Streams.** `[10][length u32 BE][sealed]` where the length is the size of the sealed part. Additional data: the five header bytes followed by the label bytes. The plaintext is a whole message (usually `compress`). A length above 20 MiB is refused (a warning above 60 % of it).
- **Observed (obs, run 1 and run 2, `encrypted-*.hex`, `enc-target-cases.txt`).**
  - Consul's ack to a version-1 sealed ping was version 1, `[1][nonce 12][ciphertext][tag 16]`: length = plaintext + 29 (421 = 392 + 29 in run 1). A version-0 (padded) request was accepted and also answered with version 1. The 95-byte sealed ping held a 66-byte ping. The AAD was empty: sealing with the AAD `x` made the agent drop it (no answer).
  - Stream: `[10][len][sealed]` with the AAD of the five header bytes was accepted, for an uncompressed request (63 bytes: `0a 00 00 00 3a` + 58) and for a sealed `compress` message. The reply was `[10][len 505][sealed]`, and its plaintext was a 476-byte `compress` message holding the 954-byte push/pull reply. A request sealed with the wrong AAD (a different byte string) or with another key got an `err` reply `no installed keys could decrypt the message`; the `err` reply was itself sealed with the same AAD rule (header, then label) and is the reply type of section 8.6. A plaintext push/pull got the sealed `err` reply `encryption is configured but remote state is not encrypted`. With the label header `x` in front the stream was closed with no reply (the agent logs `discarding stream with unacceptable label "x"`).
  - Overhead is 29 bytes (version 1) in both directions; the 45-byte worst case of version 0 was not seen from Consul, which always sent version 1.
- **Keys are tried in keyring order** until one opens the message (primary first).
- **Verification flags.** Incoming verification on (Consul default, obs): a stream that is not encrypted is refused with `encryption is configured but remote state is not encrypted`. An encrypted stream sent to a node without keys is refused with `remote state is encrypted and encryption is not configured` (obs: the `err` reply was a plaintext `compress` message). With outgoing verification off the node sends in plaintext.
- **Keyring.** An ordered list of keys: the first entry is the primary and encrypts. Add appends a key that is not yet present and makes it primary only when the keyring was empty. Use moves a present key to the front and fails when it is absent. Remove refuses the primary key and ignores an unknown key. A key must be 16, 24 or 32 bytes. A keyring built from a key list needs a primary key.
- **Keyring file** (Serf's keyring-file option; Consul `serf/local.keyring` and `serf/remote.keyring`, section 5): a JSON array of the standard-base64 keys in keyring order (primary first), mode 0600. Two writers, two forms (obs, `keyring-cases.txt`, two runs): the **first start** with `-encrypt` writes compact JSON on one line, no trailing newline (`["<key>"]`, 48 bytes for one key; the same in `serf/local.keyring` and `serf/remote.keyring`); every **rewrite after a `consul keyring` install, use or remove** is indented by two spaces, one key per line, `[`, `\n`, `  "<key>",` ..., `\n]`, again without a trailing newline (102 bytes for two keys, 52 for one). Install appends, use moves the key to the front, remove deletes it. A restart with the same `-encrypt` flag left the rewritten file unchanged.
- **Config key.** `consul keygen` and `-encrypt` carry one base64 key (obs, section 7). When both a key and a keyring are given the key is added and made primary.

### 8.6 Streams (TCP)

- A stream carries one request and at most one reply. The initiator writes the label header (if any), then the request. A request or reply is `[type][msgpack...]`, wrapped in `compress` when compression is on, and that in `encrypt` when keys are set (section 8.5).
- The listener sets a deadline of the TCP timeout (section 9) from accept. At most 128 push/pulls run at once; the next is dropped.
- Types accepted on a stream: **pushPull** (section 10.10), **user** (`[8]` then `{UserMsgLen int}` then that many raw bytes, at most 20 MiB) and **ping**. A stream ping is answered with an `ackResp` with the same `SeqNo` and an **empty payload**: a TCP ack never carries a coordinate. A ping whose `Node` is not empty and differs from the local name is dropped. Other types are logged and the stream is closed.
- When the request cannot be read (decrypt, decompress or decode failure), the listener replies `err` with the text, unless the stream simply ended. The initiator turns it into `remote error: <text>`.
- A push/pull initiator aborts on a reply that is not pushPull.
- **Label on a stream** (the label rules rest on memberlist v0.7.0 `net.go` and `label.go` for the cases Consul cannot be made to show; obs where marked).
  - The listener reads the label header first. An initiator writes `[244][len][label]` before the request, a label of 1 to 255 bytes. The listener removes it when the first byte is 244, otherwise it sees no label. An empty stream (end of stream before any byte) is no label and nothing to do.
  - A header with length 0 or a truncated header closes the stream with no reply (obs for length 0: no bytes, log `failed to receive and remove the stream label header: label header cannot be empty when present`; truncation: source, `cannot decode label; stream has been truncated`).
  - The label must equal the configured label exactly, and no label is configured as the empty label, so an unlabelled listener refuses a labelled stream and a labelled listener refuses an unlabelled one. A mismatch closes the stream with **no** reply (obs for a labelled stream sent to Consul's unlabelled listener: no bytes, log `discarding stream with unacceptable label "x"`; the other direction, source). The check precedes everything else, so no `err` reply follows.
  - After a match, errors in the request (decrypt, decompress, decode) get the `err` reply of this section.
  - A **reply carries no label header** (*inferred from source; the call site that writes the header on an initiator was not seen*, and no labelled Consul exists to observe it). In `net.go` every reply (ping ack, `err`, push/pull) goes out through the one stream-send function, which applies compression and encryption only; the label enters an encrypted reply solely as AAD (five header bytes, then label), as for the request. **What `kiyome-gossip` does:** it seals replies without a label header but with the label in the AAD, and this is tested only against the crate itself, never against Consul.

### 8.7 Limits

| Item | Value |
|---|---|
| Node meta (`Meta`, Serf tags) | 512 bytes |
| Label | 255 bytes |
| Compound parts | 255 per compound, each at most 65535 bytes |
| Push/pull state, encrypted stream body | 20 MiB; at most 1 048 576 node entries |
| Stream user message | 20 MiB |
| Decompressed message | 40 MiB |
| UDP receive buffer | 65 536 bytes (the kernel receive buffer is requested at 2 MiB) |
| UDP send budget | 1400 bytes (section 11) |

### 8.8 Malformed datagrams (obs)

Each case was sent twice in each of two runs against a plaintext 2.1.1 server and gave the same verdict (`malformed-cases.txt`, `malformed-log-server1.txt`, run 1 and `run2/`; `probe-malformed.py`). A ping counts as accepted when an `ackResp` returns; an alive message counts as accepted when the node is then listed by `/v1/agent/members`. For alive, Consul's own check (Serf tags, node id) is part of the verdict, so a control with valid tags was sent first and accepted.

| Case | Result |
|---|---|
| ping with no `SourceAddr`, `SourcePort`, `SourceNode` | acked (to the datagram's source) |
| ping with no `SourceNode`, or no `SourceAddr` (`SourcePort` present) | acked |
| ping with no `SeqNo` | acked with `SeqNo` 0 |
| ping with no `Node` | acked |
| ping followed by 1 extra byte, by 16 extra bytes, or by a second ping body | acked; the extra bytes are ignored (the ack carried the first body's `SeqNo`) |
| alive with `Vsn` of 7 bytes | accepted |
| alive with `Vsn` of 5, 3 or 0 bytes, or msgpack nil | ignored, log `ignoring alive message for '<name>' (<addr>:8301) because Vsn is not present`: the bytes must be at least 6 |
| alive with `Addr` nil or of 5 bytes | ignored, log `ignoring alive message for '<name>': IP byte length is invalid: <n> bytes is not either 4 or 16` |
| alive with `Meta` nil (`c0`) | accepted (listed with status alive; Consul's tag check did not reject it) |

## 9. Constants for a Consul member

"obs" = observed in `/v1/agent/self`, logs or probes of 2.1.1. "lib" = library default at memberlist v0.7.0 or Serf v0.11.0. "c1.16" = set by Consul in v1.16.1 source (not re-verified in 2.1.1). The WAN column is the server-only WAN pool. Values the 2.1.1 agent does not show were not observed; they are the library or v1.16.1 values (listed in the open items).

### 9.1 memberlist

| Setting | LAN | WAN | Source |
|---|---|---|---|
| Gossip interval | 200 ms | 500 ms | obs |
| Gossip nodes per tick | 3 | 3 | obs (the library's WAN default is 4; Consul copies its own setting) |
| Probe interval | 1 s | 5 s | obs |
| Probe timeout | 500 ms | 3 s | obs |
| Indirect probe peers | 3 | 3 | lib |
| Retransmit multiplier | 4 | 4 | obs |
| Suspicion multiplier | 4 | 6 | obs |
| Suspicion maximum multiplier | 6 | 6 | lib |
| Awareness maximum multiplier | 8 | 8 | lib |
| TCP stream timeout (dial, request, reply) | 10 s | 30 s | assumed (library WAN profile; c1.16 uses that profile for the WAN pool; not observed) |
| Push/pull interval | 30 s | 60 s | obs |
| Gossip-to-the-dead window | 30 s | 60 s | LAN lib; WAN assumed (library WAN profile; not observed) |
| Dead node reclaim time | 30 s | 30 s | c1.16 |
| Compression | on | on | lib |
| Verify incoming / outgoing | true / true | true / true | obs |
| Hand-off queue depth (per queue) | 1024 | 1024 | lib |
| UDP send budget | 1400 B | 1400 B | lib |
| TCP fallback ping | on | on | lib (c1.16 turns it off only for cross-datacenter nodes with mesh-gateway WAN federation) |
| Node names required in addresses | no | no | lib (c1.16 sets it only with mesh-gateway WAN federation) |
| Memberlist protocol (min, max, current) | 1, 5, 2 | 1, 5, 2 | obs (`Vsn`) |
| Label | none, not settable | none, not settable | obs (section 7) |
| First incarnation of a node | 1 | 1 | lib; obs (every member showed 1) |

### 9.2 Serf

| Setting | Value | Source |
|---|---|---|
| Serf protocol (min, max, current) | 2, 5, 4 | obs (`Vsn`); Serf 2 to 5 all map to memberlist protocol 2 |
| Broadcast timeout (leave, force-leave, tag update wait) | 5 s | lib |
| Leave propagate delay | 3 s | c1.16 (library default 1 s) |
| Reap interval | 15 s | lib |
| Reconnect interval | 30 s | obs (ticks 30 s apart in the logs) |
| Reconnect timeout (failed members are kept this long) | 72 h; a member may advertise another value in tag `rc_tm` | c1.16 (section 3) |
| Tombstone timeout (left members are kept this long) | 24 h | lib; not overridden in the c1.16 files read; not observed |
| Recent intent timeout | 5 min | lib |
| Flap timeout (metrics only) | 60 s | lib |
| Event buffer, query buffer | 512 slots each | obs (512-slot `Events` array in the push/pull user state), lib |
| User event limit (name plus payload, and whole encoded message) | 512 bytes (hard cap 9216) | lib |
| Query and query response limit | 1024 bytes each | lib |
| Query timeout multiplier | 16 | lib |
| Queue depth warning, minimum depth, maximum depth | 1 000 000, 4096, 4096 (the maximum is unused once a minimum is set) | c1.16, lib |
| Queue check interval | 30 s | lib |
| Name conflict resolution | clients on, servers off | obs (section 13.7) |
| Rejoin after leave | off | obs |
| Snapshot minimum compaction size | 128 KiB | lib |
| Coordinates | on, 8 dimensions | obs |
| WAN flood interval (Consul layer, out of scope for M4) | 60 s | c1.16, obs (2.1) |

## 10. Member behaviour (memberlist)

Source: memberlist v0.7.0 `state.go`, `memberlist.go`, `awareness.go`, `suspicion.go`, `util.go`, `net.go`. Timing values are section 9.

### 10.1 State kept per member

`Name`, address and port, `Meta`, the six `Vsn` bytes, `Incarnation` (u32), a state (alive, suspect, dead, left) and the time of the last state change. The list is kept in a random order, new entries inserted at a random position. A new entry begins in the dead state and the alive handler then flips it. The local member is in the list (as alive) and is skipped by probing, gossip and push/pull. The local node starts with incarnation 1 and announces itself with an `alive` message.

The member count `n` used by the formulas below is the length of that list (it includes dead and left members until they are dropped, section 10.2).

### 10.2 Probe schedule

- A timer fires every probe interval, started after a random delay between 0 and one interval. Each tick probes **one** member.
- Members are probed in round-robin over a shuffled list. A pass skips the local member and dead or left members. After a pass the list is rebuilt: dead and left members whose last state change is older than the gossip-to-the-dead window are dropped from the list and the member table, and the rest is shuffled again.
- Suspect members are still probed.

### 10.3 One probe

1. The probe deadline is the probe interval multiplied by (awareness score + 1) (section 10.4). The first-stage wait uses the plain probe timeout (not scaled).
2. Send a UDP `ping` `{SeqNo, Node = target name, SourceAddr/SourcePort = own advertise address, SourceNode = own name}`. `SeqNo` is a u32 counter shared by all pings, first value 1. If the target is not alive (suspect), the ping goes together with a `suspect` message about the target (incarnation as known, `From` = own name) in one compound, so the target can refute it.
3. Wait up to the probe timeout for the ack. An ack with a matching `SeqNo` completes the probe. If the ack carries a payload it is passed to the delegate together with the measured round-trip time (ack arrival minus send time), section 15. Awareness score falls by 1.
4. If the send fails with a network write or dial error, or no ack arrives in time, continue with 5.
5. Indirect probe: pick up to **3** (indirect checks) random members that are alive and are neither the local node nor the target. Send each an `indirectPing` `{SeqNo (same as the ping), Target = IP of the target, Port, Node, Nack = peer's protocol max >= 4, Source* = own}`. In parallel, when TCP pings are on and the target's protocol max is 3 or more, open a stream to the target and run the stream ping (section 8.6) with the same deadline.
6. Wait for an ack (from a relay, with the same `SeqNo`) until the probe deadline. An ack completes the probe. Otherwise, if the stream ping succeeded, the probe succeeds and a warning is logged (UDP is probably broken). The stream ack carries no payload.
7. Otherwise the probe failed: awareness score rises by the number of expected nacks (peers asked with `Nack`) that did not arrive, or by 1 when no peer asked for a nack. Then the local node handles a `suspect {Incarnation = target's, Node = target, From = own name}` (section 10.6).

Observed (run 1 and run 2, `gossip-summary.txt`): probers of a killed client sent the probe `indirectPing` with `Nack` true (`SeqNo`, `Target` = the 4-byte address, `Port` 8301, `Node`, `SourceAddr`/`SourcePort`/`SourceNode` of the prober), bare (no CRC) in run 1 and bare or in a compound in run 2. A probe's own `indirectPing` with `Nack` true to Consul for an address that did not answer got `nackResp {SeqNo}` (bare) **0.501 s** later in run 1 and **0.502 s** in run 2 (the probe timeout, section 9.1). The same request for a live member got `ackResp {SeqNo, Payload nil (c0)}` within 1 ms, bare.

Handling an `indirectPing` (relay side): it sends its own `ping` to `Target:Port` with a fresh `SeqNo` and itself as source, and on that ack replies `ackResp {SeqNo = the requester's, Payload empty}` to the requester (`SourceAddr:SourcePort` if present, else the datagram's source). If `Nack` was set and no ack arrived within its probe timeout, it sends `nackResp {SeqNo}`. A protocol below 2 or `Port` 0 means its own bind port.

Handling a `ping`: if `Node` is non-empty and differs from the local name, drop it; else send `ackResp {SeqNo, Payload}` to the reply address. `Payload` is whatever the delegate offers: for Serf, the coordinate (section 15).

### 10.4 Health awareness

A score between 0 and (awareness maximum multiplier - 1), so 0 to 7. It starts at 0.

| Event | Change |
|---|---|
| Probe completed by a direct, relayed or TCP ack | -1 |
| Probe failed | +1 per missing nack, or +1 if no nack was expected |
| The local node refutes a suspect or dead message or a conflicting alive message | +1 |

The score multiplies the probe deadline (not the probe timer's period).

### 10.5 Suspicion

On the first `suspect` for a member (section 10.6), a timer starts:

- **Minimum timeout.** `scale` is the fractional base-10 logarithm of `n`, floored at 1 (`n` below 1 counts as 1). It is truncated toward zero to whole thousandths, `scale_milli` (an integer, so 1000 stands for 1.0). Then `min = suspicion mult x scale_milli x probe interval / 1000`, computed in integer nanoseconds (the final division truncates again, and is exact for whole-second intervals). `max = suspicion max mult x min`; `k = suspicion mult - 2`, and `k = 0` when `n - 2 < k`. **Source, raw file read** (memberlist v0.7.0 `util.go`, function `suspicionTimeout`, MPL-2.0 LICENSE read first; the facts are restated here in our own notation). The retransmit limit of section 11.1 rounds up instead (same file, function `retransmitLimit`). Worked values for mult 4, interval 1 s (the LAN setting), recorded by running that function under go1.26.11 (`suspicion-timeout-go1.26.11.txt`): n = 3: `scale_milli` 1000, `min` 4 s; n = 50: log10 = 1.6989700043360187, `scale_milli` 1698, `min` 6.792 s; n = 100: 2000, 8 s; n = 1000: 3000, 12 s (n = 11: 4.164 s; n = 999: 11.996 s). With mult 6 and interval 5 s (the WAN setting): 30 s at n = 3, 50.94 s at n = 50, 60 s at n = 100, 90 s at n = 1000.
- Initial timeout: `max` when `k >= 1`, else `min`.
- The `From` of the first message is recorded as its first confirmer and does not count toward `k`. A further `suspect` for the same member from a **new** `From` (while the timer runs) counts as a confirmation `c` (until `c = k`, then ignored) and is **re-broadcast**. The timeout becomes `max(min, max - (ln(c + 1) / ln(k + 1)) x (max - min))`, rounded down to a millisecond, and counts from the first suspicion: remaining time is that value minus the elapsed time (zero or less fires at once).
- When the timer fires and the member is still suspect from the same state change, the local node handles a `dead {Incarnation = member's, Node, From = own name}`.

Observed (obs, 3-member LAN pool, `n = 3`): `k = 0`, so the timeout is fixed at `4 x 1 x 1 s = 4 s` and the log reads "0 peer confirmations". Over 8 kill trials (15 observer logs; one trial lost one log) the two observers marked the member dead at the same instant in each of the 7 trials where both logs were captured, 4.000 s after the first suspicion in the pool. An observer's own suspect line came 4.000 s before its dead line in 8 of 15 logs; in the other 7 it came 2.4 to 3.6 s before, because a peer's suspect message had started the timer earlier. From the container kill to the dead mark (per observer): min 5.1 s, median 5.8 s, max 6.9 s. From the kill to the first local suspect: min 1.1 s, median 2.2 s, max 3.9 s.

With 100 LAN members the formula gives `min = 8 s` and `max = 48 s`. The fractional scale is source plus a recorded run of the function; a pool of 12 or more members was not run against Consul.

### 10.6 State change rules

Let `inc` be the incarnation in a message and `own` the local member.

**alive** (`Addr, Port, Meta, Vsn` from the message):

- Dropped when the local node has left and the message is about itself.
- Dropped when `Vsn` has at least 3 bytes and the protocol min or max is 0, or min is above max.
- **Alive hook** (only when one is configured; Serf configures it exactly when it has a merge check, section 13.8, and Consul always does). Dropped when `Vsn` is shorter than 6 bytes (log WARN `ignoring alive message for '<name>' ... because Vsn is not present`). Otherwise the hook gets one node built from the message: name, address, port, `Meta`, the six `Vsn` values; no incarnation, and the state is the default (alive). If it refuses, the message is dropped (log WARN `ignoring alive message for '<name>': <error>`): nothing is stored or added, no suspicion timer is cancelled, no rebroadcast, no conflict hook, no refutation.
  - The hook sees **every** `alive` that reaches this handler: gossiped ones, every alive entry of a push/pull merge (join and periodic, section 10.10 step 3), refreshes of known members, messages that the steps below would drop anyway (old incarnation, address conflict), and the local node's own start-up `alive` and metadata update (the "bootstrap or update" case below; section 10.8). Only the refutation `alive` (section 10.7) does not pass here: it is queued directly.
  - A gossiped `alive` has already passed the inbound checks of the packet path (sender allowed; the address inside the message passes the address filter, when one is set) before it reaches this handler.
- A new member is added (address filter, if any, applies). For a known member whose address or port differ: if its state is left, or dead for longer than the dead node reclaim time (30 s), the address is replaced and the message is applied even at an old incarnation. Otherwise the message is a conflict (section 10.11) and is dropped.
- For another member: ignored unless `inc` is **greater** than the stored one (or the address was just replaced).
- For the local member: ignored when `inc` is below ours. Otherwise, unless it is the node's own bootstrap or update, it is refuted (section 10.7) unless `inc` equals ours and `Meta` and the six `Vsn` bytes are identical to ours.
- Applying it: cancel any suspicion timer, queue the message for rebroadcast (replacing any queued message about this member), store `Vsn`, incarnation, `Meta`, address, set state alive (state-change time updates only when the state changed). Events: join when the old state was dead or left, update when `Meta` bytes changed.

**suspect:**

- Ignored for unknown members, when `inc` is below the stored incarnation, and when the member is not alive and has no timer.
- If a suspicion timer exists, the message is a confirmation (section 10.5).
- If the member is the local node: refute (section 10.7); the local node never marks itself suspect.
- Otherwise: rebroadcast, store `inc`, set state suspect, start the timer.

**dead** (also the "left" announcement when `From` equals `Node`):

- Ignored for unknown members and when `inc` is below the stored incarnation. A `dead` at an **equal** incarnation applies. Ignored when the member is already dead or left. Cancels the suspicion timer.
- If the member is the local node and it has not left: refute and do nothing else. If it has left: rebroadcast with a completion signal (this is the leave broadcast, section 10.8).
- Otherwise rebroadcast. Store `inc`; state becomes **left** when `From` equals `Node`, else **dead**. Event: leave.

**Push/pull merge** feeds node entries into the same handlers: alive as `alive`; left as `dead` with `From` = the node; dead and suspect as a `suspect` from the local node (a remote "dead" is only treated as a suspicion).

### 10.7 Refutation

When refuting a message with incarnation `a`, the local node takes the next incarnation `i` (its stored one plus 1); if `a >= i` it jumps to `a + 1`. It stores it, raises its awareness score by 1 and broadcasts `alive {Incarnation, Node, Addr, Port, Meta, Vsn}` for itself.

### 10.8 Leave

`Leave` marks the local node as left (so later `alive` messages about it are ignored), handles a `dead {Incarnation = own, Node = own, From = own}` and, if any other member is alive, waits until that broadcast has left the queue (it is sent the retransmit limit times, section 11) or the caller's timeout passes (Serf passes its broadcast timeout, 5 s). Peers then record the member as **left**; it stays in their member list until the gossip-to-the-dead window passes and a probe pass drops it. Metadata updates (tag changes) re-announce with `alive` at the next incarnation and wait the same way.

### 10.9 Gossip tick

Every gossip interval (random start offset): pick up to `gossip nodes` random members that are not the local node and are alive or suspect, or dead for less than the gossip-to-the-dead window (left members are never chosen). Selection: with fewer than 3 x `k` members, shuffle and take the first `k` that qualify; otherwise draw random positions up to 3 x `n` times, skipping duplicates and non-qualifying members. For each target, fetch queued messages that fit the packet budget (section 11); stop the whole tick when nothing is queued; send one message directly or, for several, as compounds of at most 255 parts.

### 10.10 Push/pull and join

- **Periodic.** Every push/pull interval (random start offset), scaled up by member count: unchanged up to 32 members, above that `interval x (ceil(log2 n - log2 32) + 1)`. The tick picks one random member that is alive and not the local node, opens a stream and exchanges state with `Join` false. Observed (obs): LAN initiator lines are 30.0 s apart, WAN lines 60.0 s apart.
- **Join** (`-join`, `retry_join`, Serf reconnect): an address is `[name/]host[:port]` (default port: the local bind port; the optional `name/` prefix is the expected node name). A host name resolves to every address it has. For each address, run an exchange with `Join` true. The call succeeds when at least one exchange does.
- **Exchange.** The initiator sends `[6]` then the header map `{Join, Nodes, UserStateLen}`, then `Nodes` consecutive node-state maps, then `UserStateLen` raw bytes (no framing). The listener reads that, replies in the same shape with its own state (`Join` copied from the request), and then merges. The initiator merges the reply.
  Node-state map: `{Addr bytes, Incarnation u32, Meta bytes, Name string, Port u16, State int, Vsn bytes}`. The whole message is wrapped as in section 8.6.
- **Merge, in order.** (1) Verify protocol ranges (below). (2) When `Join` is true and a merge delegate is set, the delegate may reject the set (Consul: datacenter and node-id rules, section 2; the exchange then fails and nothing is merged). The set holds every remote entry in any state, with its state. (3) Apply the node states (section 10.6). Each alive entry passes the alive hook of section 10.6 on its own, also when `Join` is false, so with Serf the merge check runs again per alive entry (section 13.8); a refused entry is skipped and the rest of the merge goes on. (4) Hand the user state to the delegate (`join` flag passed). A node with `Join` false skips step 2 (obs: a probe with `Join` false and no nodes was answered with the full state and no side effect).
- **Protocol verification.** Over all alive members of both sides compute the largest protocol min and the smallest protocol max, for the memberlist protocol and for the delegate protocol. Every member's current protocol (remote and local, any state) must lie inside those ranges; otherwise the merge fails with an error that names the member, its protocol and the allowed range (for the memberlist protocol and, separately, the delegate protocol).
- **`Join` echo (obs).** A hand-built push/pull with `Join` true and one node entry (the probe, `State` 0, `Incarnation` 1, client tags, `Vsn` `01 05 02 02 05 04`) advertising its own address was answered with `Join` **true**: the reply copies the request's `Join`. The reply held the four pool members and 673 bytes of user state; the probe then appeared in the other members' lists as alive (gossip `alive`, section 8.3). The reply to the probe's request was the usual `compress` message (`pushpull-join-{request,response}.hex`, both runs).
- **Reply content (obs).** A 3-member pool's reply held 3 node entries (`State` 0, `Incarnation` 1) and 656 bytes of Serf user state (section 12.4).

### 10.11 Address conflicts and name conflicts

When an `alive` message for a known name arrives with a different address or port and section 10.6 does not allow replacing it, memberlist logs `Conflicting address for <name>` and calls the conflict hook once per message (Serf, section 13.7). Replacing an address is allowed when the old state is left, or dead for more than the reclaim time (30 s); this lets a restarted node reuse its name on a new address.

## 11. Broadcast queue and packet packing

Source: memberlist v0.7.0 `queue.go`, `broadcast.go`, `util.go`, `net.go`, `state.go`; Serf v0.11.0 `delegate.go`, `broadcast.go`.

### 11.1 Queue

A queue holds messages to be gossiped, each with a transmit count (starts at 0), a length and an insertion id.

- **Retransmit limit** `= retransmit mult x ceil(log10(n + 1))`. A message leaves the queue when it has been taken `limit` times (the completion signal fires then). Examples with mult 4: `n` 1 to 9 gives 4, 10 to 99 gives 8, 100 to 999 gives 12. `n` is the member count: for memberlist's own queue the length of its member list, for Serf's three queues the number of Serf members of any status.
- **Order.** Lowest transmit count first; within the same count the **longer** message first; within the same length the newer one first.
- **Picking for one packet** (`overhead`, `limit` bytes): start at the lowest transmit count present. Free space `= limit - used - overhead`. Take the first message at that count whose length fits (the longest that fits, newest first on ties); add `length + overhead` to `used`; repeat at the same count until none fits; then move to the next count; stop when free space is 0 or less. A taken message has its count incremented (or leaves the queue at the limit). Taken messages are re-inserted only after the pick, so one message is taken at most once per pick.
- **Replacement.** memberlist's own messages are named by the member name: queueing a message about a member removes any queued message about the same member (its completion signal fires). Serf's messages are unnamed and never invalidate each other.
- **Pruning.** memberlist's queue is never pruned. Serf checks each of its three queues every 30 s; when a queue holds more than `max(2 x members, minimum depth 4096)` messages, it drops from the most-transmitted, shortest, oldest end until it fits.

### 11.2 Packet budget and packing

The UDP budget is 1400 bytes. Fixed costs: compound header 2 bytes (type and count), 2 bytes per part (the length), label header `2 + label length`, and when keys are set the encryption overhead (29 bytes, or 45 for encryption version 0; section 8.5). The CRC prefix (5 bytes) is **not** counted in the budget. Compression happens after packing and can only shrink the packet.

- **How a limit is spent (source, raw file read: memberlist v0.7.0 `queue.go`, the queue's fetch of broadcasts, and `net.go` / `state.go`, MPL-2.0 LICENSE read first).** The fetch takes a limit and a per-message overhead (2). A queued message is taken only when its length is at most the bytes still free minus 2, where the bytes used so far include 2 plus the length of every message already taken. So the taken messages together satisfy: sum over them of (2 + length) is at most the limit.
- **Gossip tick.** `limit = 1400 - 2 - label cost - encryption cost` (label cost `2 + label length`; encryption cost 29, or 45 for version 0, whenever keys are set). One message goes out alone, several as one compound whose size is the 2-byte header plus the sum above, so the compound plus label plus encryption is **at most 1400 bytes** (exact).
- **Piggyback on a probe or ack.** A single message M (ping, indirectPing, suspect+ping compound, ackResp) goes with extra messages taken under `limit = 1400 - length of M - 2 - label cost - encryption cost` (encryption cost only when keys are set **and** outgoing verification is on). The limit deducts the 2-byte compound header but **not the 2-byte length entry that M itself gets** in the compound. With no extras M goes alone, otherwise as one compound `[M, extras...]`. The compound size is then 2 + (2 + length of M) + the sum above, at most `1402 - label cost - encryption cost`: **the reference can send a datagram up to 2 bytes over the 1400 budget** (source reading; no captured datagram came near it: the largest datagram any Consul sent to a probe in the committed captures was 843 bytes, so this is not observed). An implementation that also deducts the 2 bytes never exceeds 1400 and differs from the reference only when an extra would fit exactly into those last 2 bytes. The probe's ping-plus-suspect compound is sent without extras.
- **Order of extras.** memberlist's own queue (alive, suspect, dead) first. Then, if more than 3 bytes of the budget remain, the Serf delegate fills the rest with `overhead + 1` per message: each Serf message is sent as `[8][serf type byte][msgpack]`. Serf's order: join and leave intents, then queries, then user events, each limited by the bytes left.
- **Serf rebroadcast.** A Serf message that the handler accepts as new is queued again with the **received bytes unchanged**, in the queue of its kind (intents, events, queries).

## 12. Serf wire

Source: Serf v0.11.0 `serf/messages.go`, `serf/delegate.go`, `serf/serf.go`, `serf/query.go`, `serf/internal_query.go`. Serf encodes with the same msgpack settings as memberlist (section 8.1); every field is always written (no `omitempty`).

### 12.1 Carriage

- Gossip messages: a memberlist `user` message (type 8) whose payload is `[serf type][msgpack body]`. Query responses and relays are sent the same way, directly to one address, as a best-effort datagram (no piggybacked extras). Observed (obs, section 12.5): a user event or query arrives as a gossip single (`[12][crc]` then `[8][3 or 4][body]`, sometimes inside a compound); a query response, an ack and a relay arrive as a bare `[8][5 or 9][body]` datagram with no CRC and no compound, alone in its (sealed) datagram.
- Push/pull: the Serf state is the push/pull user state: `[2][msgpack]` (section 12.4).
- Size limits: a user event name plus payload at most 512 bytes before and 512 after encoding (hard cap 9216), a query at most 1024 bytes encoded, a response at most 1024 bytes encoded (the type byte counts).

### 12.2 Message types and bodies

| Value | Name | Body |
|---|---|---|
| 0 | leave | `{LTime u64, Node string, Prune bool}` |
| 1 | join | `{LTime u64, Node string}` |
| 2 | pushPull | `{LTime u64, StatusLTimes map[string]u64, LeftMembers []string, EventLTime u64, Events []userEvents, QueryLTime u64}` |
| 3 | userEvent | `{LTime u64, Name string, Payload bytes, CC bool}` (`CC` = may be coalesced) |
| 4 | query | `{LTime u64, ID u32, Addr bytes, Port u16, SourceNode string, Filters [][]byte, Flags u32, RelayFactor u8, Timeout i64 (nanoseconds), Name string, Payload bytes}` |
| 5 | queryResponse | `{LTime u64, ID u32, From string, Flags u32, Payload bytes}` |
| 6 | conflictResponse | not a gossip message: first byte of the payload of a `_serf_conflict` response; the rest is a msgpack member (section 13.7) |
| 7 | keyRequest | payload of a key query: `{Key bytes}` (`agent-operations.md` 8.1) |
| 8 | keyResponse | payload of a key response: `{Keys, Message, PrimaryKey, Result}` (`agent-operations.md` 8.1) |
| 9 | relay | `[9]` + msgpack `{DestAddr {IP bytes, Port int, Zone string}, DestName string}` + the inner message as `[type][msgpack]` |

- Query `Flags`: bit 0 (value 1) asks for an ack; bit 1 (value 2) means "do not rebroadcast". An ack is a `queryResponse` with flag 1 and no payload.
- Query `Timeout` is a Go duration (int64 nanoseconds). **Observed: 9 bytes (one value, 3.2 s)**: Consul wrote it as `d3` + 8 bytes (msgpack int64): the `consul keyring -list` query of a 4-member LAN pool had `Timeout` 3.2 s = `d3 00 00 00 00 be bc 20 00` (3 200 000 000 ns; the smallest unsigned form would be `ce be bc 20 00`). Only that one value is in these captures; the WAN pool has 8 s, `d3 00 00 00 01 dc d6 50 00` (`agent-operations.md` 8.1); a reader must accept every msgpack integer width. Other widths seen (section 12.5): `LTime`, `Flags` and `RelayFactor` as smallest unsigned form (fixint, `cd`, `ce`), `ID` as `ce` + 4 bytes (a 31-bit random number), `Port` as `cd` + 2 bytes, `Addr` as a 4-byte string (`a4`, not `c4`), `Filters` nil (`c0`) when there are none, and an empty `Payload` of an ack as nil (`c0`).
- A query filter is a byte string `[filter type][msgpack]`: type 0 is a msgpack array of node names, type 1 is `{Tag string, Expr string}` (a regular expression).
- Node names: no restriction by default. Serf has an option that, when on, allows only letters, digits, `-` and `.` and at most 128 characters; it is off by default and the Consul files read do not turn it on.
- Tags (`Meta`): `[0xff]` + msgpack map of strings when the Serf protocol is 3 or more (section 4). A `Meta` without that first byte is read as the single tag `role`.

### 12.3 Lamport time

A clock is a u64 counter. `time()` reads it, `increment()` adds 1 and returns the new value, `witness(v)` leaves it unchanged when `v` is below the counter and otherwise sets it to `v + 1`. Serf keeps three independent clocks: members (join and leave intents), events and queries. Each starts at 0, is incremented once at start-up, and then witnesses the value restored from the snapshot (section 14).

### 12.4 Push/pull user state

The `UserStateLen` bytes of a memberlist push/pull are `[2][msgpack]` of the pushPull body. Observed (obs, a server, 3 members, 1 event so far; `fixtures/.../pushpull-response.plain.hex`):

```
{EventLTime 2, Events [512 slots: nil, {LTime 1, Events [{Name "consul:new-leader", Payload "gobs1"}]}, nil ...],
 LTime 3, LeftMembers [], QueryLTime 1, StatusLTimes {gobs1 0, gobs3 2, gobs2 1}}
```

- `LTime`, `EventLTime`, `QueryLTime`: the current value of the three clocks.
- `StatusLTimes`: the status time of every known member (any status). Observed (obs, six captured push/pull replies of 3 or 4 alive members, `Join` true and false, plaintext and encrypted; `pushpull-response.plain.hex`, `pushpull-join-response.plain.hex` and `run2/` of it, `serf-run{1,2}/encrypted-pushpull-join-response.plain.hex`): in a pool where all are alive **every alive node entry of the memberlist node list has a `StatusLTimes` key, and the key set is exactly the node-name set** (no extra and no missing key; the server's own entry is present with value 0). 
- `LeftMembers`: names of members in the left state.
- **Failed, leaving and left members** (obs, 2026-12-26, two runs with two leaves each; item `w20` of `fixtures/api/server-agent/`, `logs/w20-{1,2}.txt`): two servers and three client agents; `client-3` was killed, then `client-2` left, then `client-1` (`PUT /v1/agent/leave`). The replies of the leaving agent to a push/pull request, asked every 50 ms:

  | Moment | Own entry in the node list | Own `StatusLTimes` | Own name in `LeftMembers` |
  |---|---|---|---|
  | leaving, its intent sent (seen in three of the four leaves) | alive | the time of the leave intent (`LTime` - 1) | **no** |
  | from 0.1 to 0.3 s after the request | **left** | the same | **yes** |
  | from 3.3 to 3.5 s | the port is closed | | |

  - `StatusLTimes` holds **every** member all the time: alive, failed, leaving, left, and the leaving agent itself.
  - A failed member is `dead` in the node list and is not in `LeftMembers`; a member that left before is `left` and in `LeftMembers`.
  - The other agents answer the same after the leave (`client-1`, `s1`).
  - **The node list forgets first**: later the replies of `s1` had no entry for `client-3`, and in one run none for `client-2`, while `StatusLTimes` had both and `LeftMembers` still had `client-2`. So the two key sets are equal only while nobody is gone for long.
  - *Not recorded:* a push/pull that the leaving agent starts itself (these are its replies), a server that leaves, and the state after a force-leave.
- `Events`: the whole event buffer, one slot per event time modulo 512; a slot is nil or `{LTime, Events [{Name, Payload}]}`. An absent slot is msgpack nil (`c0`). Array length 512 (obs).
- Merging a received state (`witness` values are below):
  1. Witness `LTime - 1`, `EventLTime - 1` and `QueryLTime - 1` on the three clocks (only when the value is above 0).
  2. For each name in `LeftMembers`: apply a leave intent with `LTime = StatusLTimes[name] + 1`.
  3. For each other name in `StatusLTimes`: apply a join intent with that time.
  4. If this is a join and the node itself runs a join that was asked to ignore old events: set the minimum accepted event time to `max(current, EventLTime)`. `EventLTime` is the clock value (one above the newest event), so every event of the remote buffer is then dropped. **Which Consul paths ask for it (obs, section 13.6):** a join by `-retry-join`, `-join` or `consul join` does; the rejoin from the snapshot at start-up and the receiving end of another member's reconnect do not.
  5. Replay every event of every non-nil slot through the user event handler (section 13.4).
- A state that cannot be decoded is logged and ignored; the memberlist join still succeeds.

### 12.5 Observed datagrams (obs, M4b task 2)

`fixtures/wire/gossip/consul-2.1.1-wire/probe-serf.py` joined an **encrypted** LAN pool (one server, two clients, key `unsu-test-key-not-a-secret-00001`, section 7) with a sealed push/pull whose `Join` is true (Consul accepted it and answered with a sealed `compress` message: the encrypted join exchange of section 16 is closed; `encrypted-pushpull-join-*.hex`), answered pings, and logged every datagram it received, opened (`serf-datagrams.jsonl`, summary `serf-summary.txt`, two runs in `serf-run1/` and `serf-run2/`; the nonces and the uuids differ per run, the structure and the hand-built messages do not). Every body below has its keys in alphabetical order, like memberlist's (section 8.1). Hex is of the opened datagram.

| What | Observed |
|---|---|
| User event, `consul event -name=probe-ev hi` | Arrives from each of the three agents, one or two copies each (rebroadcast): a gossip single `[12][crc]` + `08 03 84 a2 CC c2 a5 LTime 02 a4 Name b5 "consul:event:probe-ev" a7 Payload da 00 3e <62 bytes>` (119 bytes opened). Bodies `{CC false, LTime, Name, Payload}`; bytes are written as strings (`da` str16 for the payload). The payload is the msgpack map `84 a2 ID d9 24 <uuid, 36 chars> a1 n a8 "probe-ev" a1 p c4 02 "hi" a1 v 01`: `ID` as str8, `p` as bin8. Event LTime 2: LTime 1 was the server's `consul:new-leader`. With `-node=client1 -service=web -tag=v1`: map of 7 with `nf`, `sf`, `tf` (section 13.4). |
| Query, `consul keyring -list` | `[12][crc]` + `08 04 8b a4 Addr a4 <4 address bytes> aa Filters c0 a5 Flags 00 a2 ID ce <u32> a5 LTime 01 a4 Name af "_serf_list-keys" a7 Payload a7 07 81 a3 Key a0 a4 Port cd 20 6d ab RelayFactor 00 aa SourceNode a7 "server1" a7 Timeout d3 00 00 00 00 be bc 20 00` (143 bytes). **`Timeout` is `d3` + int64** (3.2 s). Flags 0 (no ack asked), `RelayFactor` 0, `Filters` nil, `Payload` is `[7]` + msgpack `{Key ""}` (the keyRequest of section 12.2). The `Addr` is the sender's address as a 4-byte string (`a4`). Seen from each of the three agents. The CLI printed `3/4 nodes reported success` because the probe did not answer. |
| queryResponse ack | Bare, 45 bytes: `08 05 85 a5 Flags 01 a4 From a7 "server1" a2 ID cd 1b 58 a5 LTime 02 a7 Payload c0` (the probe's own `_serf_ping` query, ID 7000, ack flag set). Sent by each agent as soon as the query reached it (server1: 6 ms after the probe sent it), straight to `Addr:Port`, alone in its datagram (no CRC, no compound). The empty `Payload` is nil (`c0`). |
| queryResponse with payload | Bare, 177 bytes: the same five-field body with `Flags 00` and `Payload` = `[8]` + msgpack `{Keys [..], Message "", PrimaryKey .., Result true}` (a keyResponse; Phase 2). It followed the ack in a second datagram (the probe's `_serf_list-keys` query had the ack flag set). |
| relay (`RelayFactor` 2) | Bare, 94 bytes: `08 09 82 a8 DestAddr 83 a2 IP a4 <4 bytes> a4 Port d1 20 6d a4 Zone a0 a8 DestName a5 "probe"` then the inner message as `05 85 a5 Flags 01 a4 From a7 "server1" a2 ID cd 1b 59 a5 LTime 03 a7 Payload c0` (no length in front of the inner message). The IP is a 4-byte string, the port an int16 (`d1`). Seen from all three agents, 5 and 6 relays in the two runs. A relay target forwards the inner message: the probe also received the inner `08 05 ...` from the **relay target's** address (From still names the responder). |

Behaviour seen with the probe's `_serf_ping` queries (`LTime` taken from the join state: `QueryLTime` + 1, `ID` 7000 and up, `Timeout` 5 s sent as `d3`; accepted although hand-built): each of the three agents sent one direct ack to the probe at `Addr:Port` and rebroadcast the query (the probe saw the query again as a gossip single `[12][crc]` + the same body, 127 bytes, from each agent), and with `RelayFactor` 2 each agent also sent relays to two other alive members (the probe received 5 and 6 relays in the two runs). `Filters` nil and an empty payload sent as `a0` were accepted.

## 13. Serf behaviour

### 13.1 Member status

Status values, which are also the `Status` of `/v1/agent/members` (obs; source: Serf v0.11.0 `serf/serf.go`, `MemberStatus` constants in this order, MPL-2.0 LICENSE read first): **0 none, 1 alive, 2 leaving, 3 left, 4 failed**. 0 is never listed (a member that is in the table has another status); 1, 2, 3 and 4 were observed: a poll of `/v1/agent/members` on a server about every 10 ms showed `consul leave` of a client as 1, then 2, then 3 (the 2 lasted less than a second: it was seen in both runs between two polls in the same wall-clock second as the 3), and a client stopped with `podman kill` as 1, then 4 (about 20 s later, the failure detection time of section 10.5). Section 13.7 sends the same integers in the `conflictResponse` `Status`. Each member keeps its **status time** (a Lamport time) and the wall time of its last leave or failure. Intents that arrive before the memberlist join of their node are kept for up to 5 min (the recent-intent map holds one intent per node: whichever of join or leave has the highest `LTime`).

### 13.2 Events from memberlist

| memberlist event | Rule |
|---|---|
| join (state was dead, left or unknown) | New member: status alive; status time from a recent join intent if one is held; a held recent **leave** intent instead makes it `leaving` with that time. Known member: status alive, leave time cleared, address, port and tags refreshed; removed from the failed or left list. Always: the six `Vsn` bytes stored. Emits member-join. |
| leave (dead or left) | `leaving` becomes **left** (kept for the tombstone timeout; emits member-leave). `alive` becomes **failed** (kept for the reconnect timeout; emits member-failed). Other statuses are ignored. |
| update (`Meta` changed) | Address, port, tags and `Vsn` refreshed. Emits member-update. |

So a graceful leave is distinguished by the leave intent arriving **before** the memberlist `dead` message (obs: on `consul leave` both peers logged member-leave 0.4 s after the first intent reached them). A node that stops without an intent is **failed**.

### 13.3 Join and leave intents

- **Join intent** (`join {LTime, Node}`): witness `LTime` on the member clock. Unknown node: remember it as recent intent when newer than the one held, and rebroadcast if remembered. Known node: ignored when `LTime` is not above its status time; otherwise status time = `LTime`, status `leaving` goes back to `alive`, rebroadcast.
- **When a join intent is sent.** After a successful join (at least one memberlist exchange succeeded): the node sends `join {LTime = clock, Node = own name}`, witnesses that time itself (clock becomes `LTime + 1`), applies it locally and queues it.
- **Leave intent** (`leave {LTime, Node, Prune}`): witness `LTime`. Unknown node: remember as for joins. Known node: ignored when `LTime` is not above the status time. If the node is the **local** node and still alive, it **refutes** by sending a join intent at the current clock (and does not rebroadcast). Otherwise the status time is set and: `alive` becomes `leaving` (and prune is scheduled if `Prune`); `failed` becomes **left** at once (emits member-leave, "forced"); `leaving` and `left` stay (prune if asked). All of these are rebroadcast.
- **Prune.** With `Prune` set the member is erased from the member table (emits member-reap, "forced") at once when it is failed or left, or, when it was alive, after the broadcast timeout plus the leave propagate delay (8 s with Consul's values).
- **Graceful leave** (`consul leave`): the leaving node moves its state to leaving, appends `leave` to its snapshot, sends `leave {LTime = clock, Node = own name}` and increments the clock, applies it locally, and if another member is alive, queues it and waits until it has been fully retransmitted or 5 s pass. Then memberlist leaves (section 10.8, same 5 s), a 3 s pause (the leave propagate delay) follows, and the node is `left`. Observed (obs): 8 s after `consul leave` returned, a server listed the node as `left`; each peer logged the intent several times (every node rebroadcasts it once, so it arrives from several senders) and then member-leave about 0.4 s after the first one.
- **force-leave** (`consul force-leave [-prune] <node>`): the node that handles it sends `leave {LTime = clock, Node = target, Prune}`, increments the clock, applies it locally and, if any member is alive, queues it and waits up to 5 s for it to be sent. Observed (obs): a failed member became `left` on the issuing server and peers logged member-leave (forced); with `-prune` the member vanished from the list and `EventMemberReap (forced)` was logged. Forcing leave on an alive node is just a leave intent that its own node refutes by a join intent.

### 13.4 User events

- **Send.** Reject if `len(name) + len(payload)` exceeds 512 (hard cap 9216), or if the encoded message exceeds the same limit. The message `{LTime = event clock, Name, Payload, CC}`; the clock is incremented; the event is applied locally and queued in the event queue.
- **Receive.** Witness `LTime` on the event clock. Drop if `LTime` is below the minimum accepted time (snapshot restore, or join with ignore-old). Drop if the event clock is above 512 and `LTime` is more than 512 behind it. The event buffer has 512 slots: slot `LTime mod 512`. If the slot holds the same `LTime` and an identical (name, payload) pair, drop as duplicate; if it holds a different `LTime` the slot is replaced; otherwise the pair is appended. Accepted events are delivered and rebroadcast.
- **Consul wire names (obs, section 5).** `consul event -name=probe-ev hi` (obs) produced the Serf name `consul:event:probe-ev` and a payload that is a msgpack map `{ID "<uuid>", n "probe-ev", p bytes "hi", v 1}` (Consul's own encoding: strings may use `d9`, bytes use `c4`). `ID` equals the `Event ID` the CLI printed. Elected servers emit `consul:new-leader` with the leader's node name as the payload (obs: LTime 1 on a one-server datacenter). **Filters (obs, M4b task 2):** `consul event -name=probe-filt -node=client1 -service=web -tag=v1 hi2` produced the payload map `{ID, n "probe-filt", nf "client1", p "hi2", sf "web", tf "v1", v 1}` (seven keys in this order: node filter `nf`, service filter `sf`, tag filter `tf`, each a plain string). A filter that is not set is absent (the unfiltered event has the four keys `ID`, `n`, `p`, `v`). Every agent received and rebroadcast the event; the filters are applied by the receiving agent's event handler, not by Serf. How they are matched: `events.md` 2.1. The datagram layouts are in section 12.5.

### 13.5 Queries

- **Send.** Needs Serf protocol 4 or more. `ID` is a random non-negative 31-bit number. `LTime` is the query clock read **before** the local handling, which then witnesses it (so the clock moves to `LTime + 1`). `Addr`, `Port`, `SourceNode` are the sender's advertise address and name. Default timeout `= gossip interval x 16 x ceil(log10(alive members + 1))` (LAN, 3 members: 3.2 s). The encoded query must fit 1024 bytes. A pending-response record is kept until the timeout.
- **Receive.** Witness `LTime` on the query clock. Drop below the minimum accepted time, or when more than 512 behind (same rules as events). The 512-slot buffer holds the list of IDs seen at each `LTime mod 512`; a repeated (`LTime`, `ID`) is dropped. The query is rebroadcast unless the no-broadcast flag is set, **even if the local filters do not match**.
- **Filters.** All filters must match: a node filter needs the local node name in its list; a tag filter needs `Expr` to match (as a regular expression, unanchored) the local value of the tag (the empty string when absent). An unknown filter type or one that does not decode makes the query not apply here.
- **Ack.** If the ack flag is set and the filters match, the node immediately sends a `queryResponse {LTime, ID, From = own name, Flags 1}` to `Addr:Port` and relays it.
- **Response.** The application answers at most once, before `now + Timeout`, with `queryResponse {LTime, ID, From, Flags 0, Payload}` (encoded size at most 1024), sent directly to the query's `Addr:Port` (best effort) and relayed.
- **Relay** (`RelayFactor` above 0). If at least `RelayFactor + 1` members are known, pick that many random members that are alive, have Serf protocol max 5 or more and are not the local node, and send each a `relay` message that wraps the response (size at most 1024). A relay target forwards the inner message to `DestAddr`. This protects against loss of the single direct datagram. Observed (section 12.5): with `RelayFactor` 2 on a pool of one server, two clients and the probe, every responding agent sent its ack directly and a relay to two other members, so the probe got up to three copies of each ack (one direct, the others forwarded by the relay targets from their own addresses as bare `[8][5]...` datagrams, and relays addressed to the probe itself).
- **Receiving responses** (origin): looked up by `LTime`, the `ID` must match, and only while the query has not finished (timeout or closed). A response or ack from a node already counted is dropped as duplicate.
- **Internal queries** (`_serf_` prefix, not shown to the application): `_serf_ping` (acked, no response), `_serf_conflict`, and the four key queries `_serf_install-key`, `_serf_use-key`, `_serf_remove-key`, `_serf_list-keys` (out of scope for M4).

### 13.6 Reap and reconnect

- **Reap** every 15 s: failed members whose failure time is older than the reconnect timeout (72 h; the per-member override is read from the member's tag `rc_tm`: a Go duration string, 0 or unparsable means no override) and left members older than the tombstone timeout (24 h; the same `rc_tm` override applies to them) are erased: removed from the member table, their coordinate forgotten, member-reap emitted. Recent intents older than 5 min are dropped.
- **Reconnect** every 30 s (obs: 30.0 s apart): if there are failed members, `p = failed / (members - failed - left)` (the divisor is 1 when it would be 0). With probability `p` pick one failed member at random and run a memberlist join to `name/ip:port` (the join flag set; Serf's own reconnect path does not ask to ignore old events). Otherwise skip. Observed (obs): with one failed member among three, about half of the ticks attempted and the others logged `forgoing reconnect for random throttling`.
- **Rejoin at start.** With a snapshot (section 14) and previously alive nodes, in random order: join `name/address` until one succeeds. Only one needs to.
- **Old events on join and on reconnect (obs, M4b task 2, two runs; `/v1/event/list` of the agent, `serf-run{1,2}/replay-*.txt`).** Pool of one server and two clients, events `old-1` and `old-2` fired first.
  - A new agent started after them and joined with `-retry-join`, with `consul join` after start, or with `-join` listed **no** event (all three, both runs): a join that the agent starts itself ignores old events (section 12.4 step 4).
  - An agent killed and started again (same data directory, so with its snapshot) never listed events from before its snapshot (`old-1`, `old-2`, every restart, both runs). For events fired while it was down: an agent without `-retry-join`, which rejoined from the snapshot only (`c2`, one event missed), listed it in both runs, so the snapshot rejoin does not ignore old events and the state merge replays the buffer above the restored minimum time. An agent with `-retry-join` as well (`c1`, two events missed) listed both in run 1 and only the later one in run 2 (two uncommitted trial runs showed both events and none). When both rejoins run, the outcome depends on which one finishes first, because a join that ignores old events raises the minimum time and later replays are dropped (the order was not logged, so this is an inference).
  - A **fresh** agent with the same name and address as a failed member, started without any join and contacted only by the reconnect attempt of the surviving server (every 30 s tick attempts when one of two members is failed; here the attempt came 14.2 s (run 1) and 15.1 s (run 2) after the start command: `serf-run{1,2}/events.txt` line `rc-fresh-start` against the `attempting reconnect to d2` line of `serf-run{1,2}/log-d1.txt`), listed **both** events (`rc-1` from before the kill and `rc-2` fired during the outage), in both runs: the receiving end of a reconnect does not ignore old events, and the full buffer is replayed to it.
  - The observed values for the M4b-Q15 options: ignore old events in every join the product itself starts from configuration or API (`retry_join`, `-join`, the join call); do not ignore them in the snapshot rejoin, in the reconnect, and for the receiving end of a join.

### 13.7 Name conflicts

memberlist (section 10.11) reports a conflict between its own entry and a claimant. Serf acts only when the existing entry is **the local node** (otherwise it logs a warning). The local node logs `Node name conflicts with another node at <addr>. Names must be unique!` and, if name conflict resolution is on, starts a `_serf_conflict` query whose payload is its own name. Each receiver (except one with that name) responds with `[6]` + msgpack of its member record for that name (nil when unknown): `{Name, Addr bytes, Port, Tags map, Status int (the values of section 13.1), ProtocolMin, ProtocolMax, ProtocolCur, DelegateMin, DelegateMax, DelegateCur}`. The node counts responses naming its own address and port as matches. With `responses` replies and `matching` matches it stays when `matching >= responses / 2 + 1` (integer division) and otherwise shuts its Serf down (`minority in name conflict resolution`).

Observed (obs): a **client** started with another client's name logged `Resolution enabled: true` and `minority in name conflict resolution` with 0 of 2 matching; a **server** with the same condition logged `Resolution enabled: false` and kept running. The existing members logged `Name conflict for '<name>' both <addr> and <addr> are claiming`.

**The agent of 2.1.1 goes on running after that** (obs, M9 task 12: three 2.1.1 servers and a client agent that is killed with SIGKILL and started again at once with another address and its old data): 3 s after the join it logged `minority in name conflict resolution, quiting [0 / 3]` and `Shutdown without a Leave`, and in the 100 s after that its process was still there and its new address never in the catalog.

### 13.8 Merge check

A Serf merge check (Consul: section 2, merge rules) is one user function that gets a list of members and may refuse it with an error. When it is configured, Serf registers it with memberlist twice; without it, neither hook is set.

- **Join set** (section 10.10 step 2): only when `Join` is true. Every remote push/pull entry becomes a member; status **left** (3) for a left entry, otherwise **none** (0). A refusal fails the whole exchange.
- **Single alive** (section 10.6, alive hook): every `alive` handled, gossiped or merged, joined or periodic, also the local node's own. The list holds one member built from the message, status **none** (0). A refusal drops only that message.
- **Member fields** in both cases: name, address, port, tags decoded from `Meta`, protocol min, max, current and delegate min, max, current. In the join set the six protocol values are 0 when the entry's `Vsn` is shorter than 6 bytes; the single alive never gets that far (section 10.6).
- **Serf's own checks first**, in both cases, with the same effect as a refusal: address not 4 or 16 bytes; `Meta` above 512 bytes; with Serf's node-name validation on (off by default; whether Consul turns it on is not covered here), a name with characters other than letters, digits, `-` and `.`, or longer than 128.
- **Consul v1.16.1** passes both cases to the same function with no difference. With a one-member list, the rule "two members share a node `id`" cannot fire, but the other rules can: a member whose `id` tag equals the local node's ID under another name (left members excepted), a datacenter other than the local one, a non-empty `fips`, `ap` or `segment` tag (all LAN); a non-server, or with WAN federation disabled a server of another datacenter (WAN). So a node refused at join by any of these rules is also kept out when its `alive` arrives by gossip or by a later push/pull; only a pairwise `id` clash inside one join set is checked at join alone.

## 14. Snapshot file

Source: Serf v0.11.0 `serf/snapshot.go`. Consul writes `serf/local.snapshot` (LAN) and `serf/remote.snapshot` (WAN) in the data directory (section 5), not in dev mode.

A text file, one record per line, appended during operation:

| Line | Meaning |
|---|---|
| `alive: <name> <ip:port>` | A member joined. The address is `ip:port` (IPv6 in brackets). Replay splits at the last space. |
| `not-alive: <name>` | A member left or failed. |
| `clock: <u64>` | Member clock minus 1, written when it exceeds the last written value (checked every 500 ms and after each member event). |
| `event-clock: <u64>` | The `LTime` of a user event delivered, when above the last written. |
| `query-clock: <u64>` | The same for queries. |
| `leave` | The node left on purpose. |
| `# ...` | Comment. `coordinate: ...` lines from old versions are ignored. Anything else is logged and skipped. |

Rules:

- Writes are buffered and flushed at most every 500 ms; the file is synced on leave and at shutdown (a 250 ms flush window).
- **Compaction.** When the file exceeds `max(2 x 128 bytes x alive members, 128 KiB)` it is rewritten: one `alive:` line per alive member, then `clock:`, `event-clock:` and `query-clock:`, to `<path>.compact`, synced, then renamed over the original. A failed append triggers a compaction attempt, at most every 30 s.
- **On `leave`**: the line is written and synced, and nothing more is recorded. Unless rejoin-after-leave is set, the alive list is cleared.
- **Replay at start** reads every line: `alive`/`not-alive` build the alive set, the clock lines set the three last values, `leave` clears the alive set and the three clocks to 0 unless rejoin-after-leave is set (then it is ignored; both seen with agents, `agent.md` 9.1). After replay the three Serf clocks witness the restored values, the minimum accepted event and query times become `event-clock + 1` and `query-clock + 1`, and the alive set is the rejoin list of section 13.6.

## 15. Coordinates

Source: Serf v0.11.0 `coordinate/config.go`, `coordinate/client.go`, `coordinate/coordinate.go`, `serf/ping_delegate.go`. The coordinate client is created with the library's default configuration; Consul does not change it (v1.16.1 files read), and the 2.1.1 initial values match (section 6).

### 15.1 Constants

| Name | Value |
|---|---|
| Dimensionality | 8 |
| Error cap, also the initial error | 1.5 |
| CE (error weight) | 0.25 |
| CC (movement weight) | 0.25 |
| Adjustment window size | 20 |
| Height minimum, also the initial height | 0.00001 (`10.0e-6`) |
| Latency filter size | 3 |
| Gravity rho | 150.0 |
| Zero threshold (vector length, error sum and RTT floor) | `1.0e-6` |
| Largest accepted RTT | 10 s |

A coordinate is `{Vec [8]f64, Error f64, Adjustment f64, Height f64}`. Initial: `Vec` all 0, `Error` 1.5, `Adjustment` 0, `Height` 0.00001. All distances and times below are in seconds. The origin is the initial coordinate.

### 15.2 Distance

`raw(a, b) = |a.Vec - b.Vec| + a.Height + b.Height` (Euclidean norm of the vector difference). `distance(a, b) = raw + a.Adjustment + b.Adjustment` when that sum is above 0, otherwise `raw`. The result is converted to nanoseconds for display. Two coordinates with a different number of dimensions are incompatible.

### 15.3 Taking the RTT sample

- The sample is taken in the probe (section 10.3 step 3): the time from sending the UDP ping to receiving the **first** ack, for the ack that arrives within the probe timeout. Acks relayed by an indirect probe or received over TCP carry no coordinate and give no sample.
- The ack payload is `[0x01][msgpack coordinate]`: the version byte 1, then the map `{Adjustment, Error, Height, Vec}` with floats as msgpack float64 (`cb`) and `Vec` as an array of 8. Observed (obs, `ping-ack.hex`): a 130-byte payload (`da 00 82`), `01 84 aa Adjustment cb... a5 Error cb... a6 Height cb... a3 Vec 98 cb...`, inside `ackResp {Payload, SeqNo}`.
- A payload that is empty is ignored; a version byte other than 1 is logged and ignored; a map that does not decode is ignored. The sender of a ping always attaches its **current** coordinate to the ack.

### 15.4 Update rule

Applied for each accepted sample from node `j` with RTT `r` and the coordinate `c_j` received, to the local coordinate `c`. Reject (no change, counted as rejected) when `c_j` has another dimensionality or a non-finite number, or when `r` is negative or above 10 s. `r = 0` is accepted.

1. **Latency filter.** Keep the last 3 RTT samples per node `j`; use the median of the kept samples (the element at index `len / 2` of the sorted list: with 1 sample that sample, with 2 samples the larger, with 3 the middle one). Call it `r`.
2. **Vivaldi step.**
   - `r = max(r, 1.0e-6)`; `d = distance(c, c_j)`; `wrong = |d - r| / r`.
   - `total = c.Error + c_j.Error`, at least `1.0e-6`; `w = c.Error / total`.
   - `c.Error = CE x w x wrong + c.Error x (1 - CE x w)`; capped at 1.5.
   - `force = CC x w x (r - d)`; apply the force with respect to `c_j` (section 15.5).
3. **Adjustment.** `sample = r - raw(c, c_j)` with `r` the filtered value (before the floor of step 2) and `c` the coordinate after step 2. Store it in a ring of 20 values (initially 0), advance the index modulo 20, and set `c.Adjustment = sum(ring) / (2 x 20)`.
4. **Gravity.** `d0 = distance(origin, c)`; `force = -(d0 / 150)^2`; apply the force with respect to the origin.
5. If the result contains a non-finite value, the coordinate is reset to the initial one and a reset counter rises.

### 15.5 Applying a force `f` with respect to a point `p`

- `u` = unit vector from `p.Vec` to `c.Vec` (`(c.Vec - p.Vec)` divided by its length `m`). When `m` is at most `1.0e-6` the direction is random: each component is drawn uniformly from -0.5 to 0.5 and normalised, and `m` is treated as 0 (if that vector is also tiny, the first axis is used).
- `c.Vec = c.Vec + u x f`.
- When `m` is above `1.0e-6`: `c.Height = max(0.00001, c.Height + (c.Height + p.Height) x f / m)`. When it is not, the height is unchanged.

### 15.6 Cache

Serf keeps the latest coordinate received from each node, and the local one, by node name. Consul reads these through its own agent code; how Consul batches and sends them to servers is out of scope for gossip (section 6).

## 16. Open items

Closed by this work (M4a, M4b tasks 1 and 2): the anti-entropy interval, the leave and force-leave intents, the reap, reconnect and tombstone timings (sources in section 9), the raw `consul:event:` wire name, the Vivaldi constants and update rule, and the label state of the LAN pool.

- **Not observed in 2.1.1, taken from library or v1.16.1 values** (section 9): indirect probe peers (3), suspicion maximum multiplier (6), awareness maximum (8), TCP stream timeout (10 s, 30 s), gossip-to-the-dead window (30 s, 60 s), tombstone timeout (24 h), reap interval (15 s), leave propagate delay (3 s), queue depth limits, UDP budget (1400 bytes), dead node reclaim (30 s). The 2.1.1 reconnect timeout shows `0s` in the agent config (unset) and the 72 h value comes from v1.16.1.
- **Server-side name conflict with name resolution on or off in the WAN pool** was not probed; the LAN client (on) and LAN server (off) were observed.
- **Required M4b follow-ups.** Captured in M4b task 1 (sections 8.2, 8.3, 8.5, 8.6, 8.8, 10.3, 10.10; `consul-2.1.1-wire/`, two runs): an encrypted datagram and stream, the wrong-AAD refusals, labels (Consul has no label setting, so a labelled Consul exists nowhere; the label rules rest on source and on the refusals of an unlabelled agent), the UDP datagrams alive, suspect, dead, dead with `From` = `Node`, indirectPing, nackResp and the compound ping+suspect, a push/pull with `Join` true, and malformed input. **Still open:** a label on the WAN pool (none settable); the version-0 worst-case overhead from Consul (it always sent version 1). **Closed by M4b task 2** (sections 12.2, 12.5, 13; `consul-2.1.1-wire/serf-run{1,2}/`, two runs): the Serf user-event, query, queryResponse, ack and relay datagrams, the msgpack width of the query `Timeout` (`d3` + int64), an encrypted push/pull with `Join` true, the Serf member status values, and the replay of old events on join, restart and reconnect (section 13.6). Still unseen on the wire, each with its method: (1) a relay that a **receiver** is asked to forward by a hand-built relay message: send a hand-built relay message (type 9 with the target `Addr` and the inner Serf message) to one agent and observe the datagram that reaches the target; the IPv6 form of the relay `Addr` is not observed either, and needs the same test with a 16-byte address; (2) a query with node or tag filters: make an agent send a filtered query (or hand-build one to it) and observe the `Filters` bytes of the datagram a probe member receives; (3) the msgpack width of a `Timeout` other than 3.2 s written by Consul, that is, whether Consul writes `d3` + 8 bytes for every value or a smaller form for a value that fits one (open; only 3.2 s was seen): elicit a Consul-written query with another timeout (a different `-timeout`) and observe the width of `Timeout`; (4) the `nf`, `sf` and `tf` matching: send hand-built queries with filters that match and that do not match, and observe which agents answer; (5) `_rexec`: send a user event named `_rexec` and observe whether and how an agent reacts.
- **Event filters** (methods: items 4 and 5 above). How an agent matches the `nf`, `sf` and `tf` filters (their encoding is in section 13.4), and the special name `_rexec` (section 5).
- **Tags.** Whether `ap` is a Serf tag in 2.1.1 (section 4) and the `acls` value with ACLs enabled; the exact set of tags a server needs to be accepted into the LAN and WAN pools.
- **Segments and partitions** in 2.1.1 CE (section 2).
- **WAN pool.** Gossip over RPC byte `0x06`, the CE federation path (native TLS and ALPN, `rpc.md` section 8.4), the WAN flood join (recorded in 2.1 for one datacenter), and WAN label and node-name rules.
- *Closed:* the payloads of the keyring queries and their answers, `Timeout` 8 s in the WAN pool, and a node that is away: `agent-operations.md` 8 (E3).
- **Observation-only timings** (suspicion, reconnect, push/pull) were taken on a 3-member LAN. Suspicion with `k >= 1` (clusters of 5 or more LAN members) and the push/pull scaling above 32 members come from source only.

## 17. How to reproduce

**17.1 Tag fixtures.** *Reconstructed* from the task report and the flags named above; the original shell history was not kept, so each step marked (r) is rebuilt, not copied. Image: `docker.io/hashicorp/consul:2.1.1@sha256:a88c5e1c766c8060c70310127b045ab9073b97e7bbeb81da63906c8e23738e04`.

1. `podman network create --internal unsu-gossip` (private, no egress; publish no ports, leave `reference` and ports 8500/8600 alone).
2. dc1 server: `podman run -d --network unsu-gossip --name server1 <image> agent -server -bootstrap-expect=1 -node=server1 -datacenter=dc1 -client=0.0.0.0` (r). `-bootstrap-expect=1` yields tag `bootstrap=1` and no `expect` tag.
3. dc2 server `server2` (`-datacenter=dc2`, same flags), then, once server2 answers (poll `consul members` in a short loop), `consul join -wan server1` from it (r). dc1 client: `agent -retry-join=server1 -node=client1` (r).
4. Wait until `consul members` shows all members alive and the WAN pool holds both servers (r).
5. Record: `podman exec server1 curl -s localhost:8500/v1/agent/members` (LAN), the same with `?wan=1` for the WAN member; keep the member object per fixture name (`lan-server`, `lan-client`, `wan-server`) (r).
6. Normalise: each fixture is a wrapper with `member` (the member object from `/v1/agent/members`: `Name` kept, `Addr` dropped, the `id` tag masked as `<node-id>`), `normalised` (a note on what was changed) and `source` (image and request) (r). Repeat on a second fresh cluster and require identical files.
7. `podman rm -f` the containers and `podman network rm unsu-gossip`.

**17.2 Wire probes and timings (2026-12-21).** Not reconstructed: these commands were run as written.

1. `podman network create --internal --subnet 10.89.242.0/24 unsu-gossip-obs`. Image `docker.io/hashicorp/consul:2.1.1@sha256:a88c5e1c766c8060c70310127b045ab9073b97e7bbeb81da63906c8e23738e04`. Start the agents with `podman run -d --name <n> --network unsu-gossip-obs --ip <ip> docker.io/hashicorp/consul:2.1.1@sha256:a88c5e1c766c8060c70310127b045ab9073b97e7bbeb81da63906c8e23738e04 agent [-server -bootstrap-expect=1] -node=<n> -bind=<ip> -advertise=<ip> -client=0.0.0.0 -data-dir=/tmp/d -log-level=trace [-retry-join=<server ip>] [-datacenter=dc2]`. Join dc2 with `consul join -wan <dc1 server ip>`.
2. Framing and push/pull: run `fixtures/wire/gossip/consul-2.1.1-wire/probe-udp-frames.py <target> <own ip> <target node name>` and `probe-pushpull.py <target>` with `python -I` in a `python:3.15-slim` container started with `--network unsu-gossip-obs --ip <free ip>`; decode with `decode-pushpull.py`.
3. Failure timing: `podman kill` a client, wait 14 s, read the other agents' logs for `Suspect <node> has failed` and `Marking <node> as failed`, `podman start` it and wait for `consul members` to show it alive. Kill-to-dead is the host clock time taken just before `podman kill` subtracted from the agent log timestamp (same host, millisecond resolution) of the `Marking ... as failed` line. Repeat 8 times; the figures in section 10.5 reads the log lines of two observers. Reconnect spacing: leave a member dead for 200 s and read `attempting reconnect` and `forgoing reconnect` lines.
4. Push/pull spacing: `Initiating push/pull sync` lines in each agent's log, watched for about 7 minutes (13:57 to 14:04 UTC; 12 LAN and 5 WAN gaps on the first server).
5. Leave and force-leave: `consul leave` on a client; `consul force-leave [-prune] <node>` on a server after a `podman kill`.
6. Name conflict: a second agent with another member's `-node` name, as client and as server, on a free IP.
7. `podman rm -f` every container and `podman network rm unsu-gossip-obs`.

**17.3 M4b task 1 captures (2026-12-21).** `fixtures/wire/gossip/consul-2.1.1-wire/capture.sh <outdir>` and `capture-malformed.sh <outdir>` run the whole procedure on their own `--internal` network (`10.89.246.0/24`, static IPs, no published ports, removed on EXIT, INT and TERM) and were run twice; `PROVENANCE` lists the files and the fields that vary. `python3 -I decode-gossip.py <dir>` prints the datagram summary.

**Evidence status.** The raw agent logs of these runs (failure timings of section 10.5, push/pull and reconnect spacing, the leave and name-conflict logs of section 13) were not kept and the containers are gone; the figures and log lines quoted in this document are *transcribed, not committed*. Only the wire captures of `fixtures/wire/gossip/consul-2.1.1-wire/` are committed. Re-run the steps above to regenerate them.

**17.4 M4b task 2 captures (2026-12-21).** `fixtures/wire/gossip/consul-2.1.1-wire/capture-serf.sh <outdir>` runs the whole procedure on its own `--internal` network (`10.89.248.0/24`, static IPs, no published ports, removed on EXIT, INT and TERM) and was run twice (`serf-run1/`, `serf-run2/`). Phase A: an encrypted pool (server, two clients, key of section 7), the probe `probe-serf.py`, `consul event` with and without filters, `consul keyring -list`, hand-built queries with and without relay; a fourth client leaves (`consul leave`) and a second client is killed while a loop inside the server polls `/v1/agent/members`. Phase B: events fired, then a new agent per join kind, then restarts of agents with a snapshot. Phase C: a killed client replaced by a fresh agent that joins nothing. `python3 -I decode-serf.py <dir>` prints `serf-summary.txt`.
