# Consul server leader behaviour

Status: M8 task 1, 2026-12-30 (section 9.8 is new). Phase 1 M4a task 3, 2026-12-21; M4d-2 task 18b, 2026-12-23 (section 9.2 gains what the answers show for a killed server: figures kept, `StableSince` unmoved; 9.1 and 11 corrected to match); M4d-2 task 16, 2026-12-23 (section 9.1 corrected: every server polls `Status.RaftStats`; section 9.3 gains `OptimisticFailureTolerance` with non-voters and failed servers, observed on 2.1.1; section 11 updated); M4d-3, 2026-12-23 (new section 5.6: a node name that comes back with another node ID, observed on 2.1.1). What a Consul server leader does besides serving RPC: bootstrap, the member reconciler and `serfHealth`, sessions (TTL timers, lock delay, invalidation), tombstone GC, coordinate batching and Autopilot. It closes the "Carried from M2" and "Carried from M3" items of the Phase 1 plan that name these subsystems. Rules are marked **(v1.16.1)** when they come from the MPL source at that tag and **(obs: RUN)** when the 2.1.1 reference binary showed them; where both exist, the observation decides. Gaps are marked *open*, with the method that would close them (section 11).

## 1. Sources (CR-1)

| Source | Licence | Used for |
|---|---|---|
| `hashicorp/consul` at tag v1.16.1. `LICENSE` opened first: "Copyright (c) 2013 HashiCorp, Inc." and "Mozilla Public License, version 2.0" (matches `licenses.md` section 3). Files read: `agent/consul/{leader.go, server_oss.go, session_ttl.go, session_endpoint.go, kvs_endpoint.go, txn_endpoint.go, coordinate_endpoint.go, autopilot.go, autopilot_oss.go, server_serf.go, stats_fetcher.go, status_endpoint.go, snapshot_endpoint.go, config.go}`, `agent/consul/state/{session.go, kvs.go, graveyard.go, tombstone_gc.go}`, the session, check and node invalidation parts of `agent/consul/state/catalog.go`, `agent/consul/fsm/commands_oss.go` (the tombstone case only), `agent/structs/{structs.go, catalog.go}` (constants), `agent/metadata/server.go`, `agent/config/{default.go, builder.go}`, `agent/agent.go` (`sendCoordinate`) and `lib/cluster.go`. Each begins with the `MPL-2.0` SPDX header; none is generated or vendored. | MPL-2.0 (root `LICENSE`, `licenses.md` section 5: "whole tree of v1.16.0 to v1.16.3") | Every rule marked (v1.16.1). The 2.1.1 binary embeds a newer version of the same code, so each rule was checked against the binary where a run is named. *Where it was not checked, it is source-only and says so.* |
| Consul documentation, fetched 2026-12-21 with a page-to-text tool that summarises (so everything taken from them is paraphrase, not checked against the raw pages): <https://developer.hashicorp.com/consul/docs/manage/scale/autopilot>, `.../docs/automate/session`, `.../docs/reference/agent/configuration-file/{general,bootstrap,gossip}` | public docs | Autopilot health definition, stabilisation, dead-server cleanup; session TTL contract, lock delay range, invalidation causes; `session_ttl_min`, `reconnect_timeout`, `bootstrap_expect`. The `gossip` page holds none of the coordinate or tombstone keys. |
| `hashicorp/raft-autopilot` v0.1.6, see "Added in fix round 1" below the table | MPL-2.0 | Health rule, promotion, dead-server removal, `FailureTolerance`, `StableSince` |
| Consul 2.1.1 reference binary as a black box (image pinned by digest in `devenv/compose.yaml`), runs of section 2 | observed | Everything marked (obs: RUN) |
| `fixtures/snapshot/consul-2.1.1/oracle.json`, `fixtures/config/golden/server.json` | observed (project fixtures) | The `serfHealth` check shape (every field, `Name` `Serf Health Status`); the 2.1.1 values of `ConsulCoordinateUpdate*`, `SyncCoordinate*`, `Autopilot*`, `BootstrapExpect` |
| `docs/protocol/{http-api,gossip,snapshot,config,feature-delta}.md` | project documents | Context and cross references |

**Added in fix round 1 (controller ruling R5).** `hashicorp/raft-autopilot` tag **v0.1.6**, the version the 2.1.1 binary embeds (`go version -m` of `/bin/consul`, method of `rpc.md` section 3: `hashicorp/raft-autopilot v0.1.6`, `hashicorp/raft v1.8.0`). `LICENSE` opened first: Mozilla Public License Version 2.0. Files read: `reconcile.go`, `state.go`, `types.go`, `stable_promoter.go`, `raft.go`, `run.go`, `autopilot.go` (constants). MPL-2.0 dependency of Consul, read under spec 02's clause for MPL/MIT/BSD/Apache dependencies. A rule marked (autopilot v0.1.6) comes from there; it is what the library does, and 2.1.1 wraps it in its own (BUSL, unread) code, so one observation that differs is recorded as such (`StableSince`, 9.2). `hashicorp/raft` itself was not read.

No BUSL source was read. Nothing from the 2.1.1 repository was opened, only the binary was run.

## 2. Observation method

Every run: the 2.1.1 image on private podman networks created with `--internal` and static IPs, no published ports, no agent on a network with egress (the Python client container sits on the same internal networks). Agents run with `log_level = "debug"`, `retry_join` by static IP and pinned `node_id`. The host clock stamps every line (containers share it), millisecond resolution. Scripts, configurations, the drivers' raw output and the filtered agent logs are in `fixtures/server/` (`PROVENANCE`). `fixtures/server/teardown.sh` removes every container (`m4t3-*`) and the networks `unsu_m4t3`, `unsu_m4t3b`, `unsu_m4t3c`. The `reference` profile was not used, because the experiments kill servers and change their configuration.

| Cluster | Members | Network | Notes |
|---|---|---|---|
| **M** | servers `s1` to `s3` (`bootstrap_expect = 3`), client `c1`; later `s4`, `s5` | `unsu_m4t3` 10.89.243.0/24 | Main cluster. `s4` and `s5` carry node IDs ending 04 and 05, and `c1` already had 04: a **collision** (my mistake). It was in force from `s4`'s first join at 15:10:50 (Serf logged the conflict at 15:11:51) until `s4` was removed at 15:12:19; again from 15:13:09 to its removal at 15:13:39 (AP7); and from its rejoin at 15:30:36 on. Runs **inside** a window: AP5, AP6 and AP7 (marked below), and `r1.py` at 15:34 (discarded). AP5 and AP7 read Raft and Autopilot state only, and agree with the source rules of 9.5 and 9.6. AP6 was rerun on a clean cluster (AP6b). S1, S2 and TX ran after 15:30, but they create sessions on server node `s2` and read KV and session state only, never `c1` or `s4`, and none depends on a catalog write for `c1` or `s4`, so they are unaffected (S1 and S2 first ran at 14:52 to 14:54 with the same numbers). The other runs (E2, E3, AP1 to AP4, LV, RP, R1 first run, R2 first run) lie outside the windows |
| **F** | servers `f1` to `f5` (`bootstrap_expect = 5`), unique node IDs | `unsu_m4t3c` 10.89.245.0/24 | Clean rerun of AP6 (AP6b) |
| **A** | one server `ta` (`bootstrap_expect = 1`) | `unsu_m4t3b` 10.89.244.0/24 | Tombstone run T1 and `session_ttl_min` run SM |
| **B** | servers `b1` to `b3`, client `bc`; `reconnect_timeout = "60s"` on the servers | `unsu_m4t3b` | Tombstone run T2 (leader change), reap run RP |
| **D**, **E** | `d1` to `d4`; `e1`, `e2` | `unsu_m4t3` | Bootstrap runs BS |

Run letters (all 2026-12-21; `n` is the number of samples; one sample is one event unless said):

| Run | What | Method | Files |
|---|---|---|---|
| **T1** | Tombstone reap timing and prefix index | Cluster A. Three prefixes with keys `a`, `b`, `c`; delete the highest key of `tb1/`, the lowest of `tb2/` (same second) and the middle one of `tb3/` 60 s later; poll prefix reads (`?recurse`, a missing key, the root) every second for 19 min | `t1.py`, `t1.log` |
| **T2** | The same after a leader change | Cluster B. Delete at t0, `POST /v1/operator/raft/transfer-leader` at t0 + 300 s, a second delete at t0 + 360 s; poll for 26 min | `t2.py`, `t2.log` |
| **E2** | Client failure, leave, force-leave | Cluster M. `podman kill`, `podman start`, `podman stop` (SIGTERM, a client leaves by default), `consul force-leave`; watcher polls `/v1/health/node/c1`, `/v1/catalog/node/c1`, `/v1/agent/members` every 0.2 s | `watch.py`, `e2a`-`e2d.log` |
| **E3** | Server failure and rejoin | Cluster M. `podman kill m4t3-s3` (the server has no leave on SIGKILL), then `podman start`; watcher polls serfHealth, catalog, Raft configuration and autopilot health every 0.3 s | `watch2.py`, `e3a.log`, `e3b.log`, `agent-logs/s1.txt` |
| **S1** | Session TTL expiry | 5 sessions with TTL 10 s, one with 20 s and one with 30 s, no renew, `session/info` polled every 50 ms. Two runs (n = 10 at 10 s) | `s1.py`, `s1.log` (second run; the first run's numbers are in 6.2) |
| **S2** | Lock delay and renew | Sessions with `LockDelay` 10 s (release and delete), TTL 10 s, 120 s; a second session on another key polls `?acquire` every 100 ms. Two runs | `s2.py`, `s2.log` |
| **S3**, **S3b** | Invalidation by a check, by a deleted check, by a deleted node | A catalog-only node `ext1` with `serfHealth` and `chk1`; session with `Checks: ["chk1"]` on it, lock delay 8 s, a second session on `s2` polls `?acquire`. S3b starts 2 s after the leader's reconcile tick so that the reconciler cannot remove `ext1` during the run | `s3b.py`, `s3b.log`, `s3-first-run.log` |
| **S4** | A session on a node whose agent is killed | Session on `c1` holding a key, lock delay 8 s; `podman kill m4t3-c1` | `s4.py`, `s4.log` |
| **S5** | Leader change with a TTL session | TTL 10 s, `transfer-leader` at 12 s | `s5.py`, `logs/s5-first-run.txt` |
| **S6** | Snapshot restore with a TTL session | TTL 10 s, `consul snapshot save` at 2 s, `consul snapshot restore` at 8 s | `s6.py`, `s6.log` |
| **SM** | `session_ttl_min` | Cluster A restarted with `session_ttl_min = "30s"` | in this document (*transcribed, not committed*: the raw output of SM was not kept and the containers are gone; only `conf/ta.hcl` and the table in section 6.1 remain) |
| **TX** | Lock delay in a transaction | `lock` verb of `PUT /v1/txn` during and after a delay | `tx.py`, `tx.log` |
| **C1** | Coordinate batch latency and the agent's sync interval | Update for a catalog-only node `ext9` through `PUT /v1/coordinate/update`, read `coordinate/node/ext9` every 20 ms until the value shows (n = 24, random gaps); in parallel a blocking watch on `/v1/coordinate/nodes` records when each agent's coordinate changes | `c1.py`, `c1.log` |
| **C2** | Coordinate batch size and overflow | Cluster A, 700 catalog nodes; N updates in under 0.4 s, wait 7.5 s, difference of `last_log_index` and number of coordinates holding the new value | `c2.py`, `c2.log`, `agent-logs/ta.txt` |
| **AP1** to **AP8**, **AP6b** | Autopilot: AP1 `last_contact_threshold` 1 ms; AP2 `max_trailing_logs` 0 under about 120 PUTs/s; AP8 the same load with the default 250 (control); AP3 `cleanup_dead_servers` false; AP4 `min_quorum`; AP5 `server_stabilization_time` 30 s with three joining servers; AP5, AP6 and AP7 **ran during the node-ID collision** (Raft and Autopilot state only; AP6 is superseded by AP6b); AP6 five voters, two killed at once; AP6b the same on clean cluster F (two trials); AP7 a dead non-voter (`s4`, in the collision) | Cluster M. `operator autopilot set-config`, `podman kill` and `podman start`; watchers poll `/v1/operator/autopilot/health` and `/v1/operator/raft/configuration` every 0.25 to 0.4 s and print every change | `ap.py`, `ap5.py`, `watch2.py`, `load.py`, `ap1`-`ap8.log`, `ap6b.log`, `load.log`, `load2.log`, `agent-logs/s1.txt`, `s2.txt`, `s3.txt`, `f2.txt` |
| **LV1**, **LV2** | `consul leave` of a follower and of the leader | Cluster M | `lv1.log`, `lv2.log` |
| **RP** | Reap after `reconnect_timeout` (n = 1) | Cluster B, `podman kill m4t3-bc` | `reap1.log` |
| **R1**, **R2** | Periodic and leader-change reconcile | Delete a client's `serfHealth` (or the node) and time its return; delete it and transfer leadership 2 s later | `r1.py`, `r2.py`, `logs/r1-first-run.txt`, `logs/r2-first-run.txt` |
| **BS-A** to **BS-E** | Bootstrap | Clusters D and E, section 3 | `agent-logs/{d1..d4,e1,e2}.txt` |
| **NI-R** | The same node name with another node ID, and the same ID with another name (two runs) | One server, catalog-only nodes, `PUT /v1/catalog/register` and `Catalog.Register` | `fixtures/server/m4d3-nodeid/`: `logs/register-{1,2}.txt` |
| **NI-X** | Further catalog cases: a rename onto a taken name, `SkipNodeUpdate`, requests with services and checks, name case, `PUT /v1/txn`, sessions and coordinates; cases `X-a` to `X-h` (two runs) | One server, catalog-only nodes, `PUT /v1/catalog/register` | the same: `logs/extra-{1,2}.txt` |
| **NI-C** | A client that lost its data directory: killed, or after `consul leave`, and started empty under the same name (two runs) | Three servers, clients `c1` to `c5`, 5.6 | the same: `logs/client-{1,2}.txt` |
| **NI-S** | The same for a follower server, at the same address, at once and 20 s after the kill (two runs each) | Three servers, 5.6 | the same: `logs/server-{quick,failed}-{1,2}.txt` |
| **NI-M** | Change of case, folding, further renames, `txn`, `SkipNodeUpdate`, sessions across a rename (two runs) | One server, catalog-only nodes | the same: `logs/more-{1,2}.txt` |
| **NI-F** | Controls for name folding (two runs) | One server, catalog-only nodes | the same: `logs/fold-{1,2}.txt` |
| **NI-N** | Mixed-case names in archives and lists (two runs) | One server, catalog-only nodes, `snapshot.md` 6.1 | the same: `logs/names-{1,2}.txt` |
| **NI-H** | `SkipNodeUpdate` with an ID another node holds; delete sessions and lock delay across an ID change (two runs) | One server, catalog-only nodes | the same: `logs/held-{1,2}.txt` |
| **NI-I** | A configured `node_id` that differs from the stored one (two runs) | One or three servers, a client, a kept data volume | the same: `logs/{nodeid,nodeid3,client_id,follower_quick,follower_removed}-{1,2}.txt` |
| **NI-A** | A real agent restarted on its data under a new `-node` (two runs) | Three servers, four clients | the same: `logs/rename-{1,2}.txt` |

## 3. Bootstrap

**The `expect` tag.** A server with `bootstrap_expect = N`, N not 0, advertises the Serf tag `expect = "N"`; it is also read on every member (v1.16.1 `agent/metadata/server.go`; obs: `logs/members-tags.txt`: `expect: "3"` on all three servers of M, none on the client). The tag stays after the cluster is bootstrapped. This closes `gossip.md` section 4's open "value other than 1 not observed". `bootstrap = true` is the tag `bootstrap` (`gossip.md` section 4).

**When a server tries (v1.16.1 `server_serf.go`).** `maybeBootstrap` runs on every server whose in-memory `BootstrapExpect` is non-zero, each time a LAN server (segment empty) joins, including itself. In this order:

1. The Raft store's last index is not 0: log `Raft data found, disabling bootstrap mode`, set `BootstrapExpect = 0`, stop. (obs BS-C: all three restarted servers logged it within 5 ms of start, before any election; election after a restart took 5.3 s: the randomised heartbeat timeout.)
2. For each known server: another datacenter is ignored with a warning; a member whose `expect` tag is non-zero and differs from this server's `BootstrapExpect` logs the error `Member has a conflicting expect value. All nodes should expect the same number.` and the function returns **without** disabling itself (it tries again on the next join); a member with the `bootstrap` tag logs `Member has bootstrap mode. Expect disabled.` and returns.
3. Fewer voters than `BootstrapExpect`: return. (Read replicas do not count; they are Enterprise, `feature-delta.md`.)
4. Ask every known server `Status.Peers` (an RPC; retried with a pause that doubles each attempt, constant not read): if any answers with a non-empty list, log `Existing Raft peers reported by server, disabling bootstrap mode`, set `BootstrapExpect = 0`, stop.
5. Log `Found expected number of peers, attempting bootstrap` with the addresses, call Raft `BootstrapCluster` with every known server (voter, or non-voter for a read replica; the server ID is the node ID tag), set `BootstrapExpect = 0`.

Observed (obs BS-A, BS-B, BS-C, BS-D):

| Case | Result |
|---|---|
| 2 of 3 servers (`expect = 3`) up for 25 s | No election: `no known peers, aborting election` (WARN), `/v1/status/leader` is `""` and `/v1/status/peers` is `[]` on both |
| the third starts | `d1` (running) and `d3` (the new server, 0.4 s after its start, 15:17:00.024) log `Found expected number of peers, attempting bootstrap` with the three addresses (the logs of `d2` were not kept); a leader (`d2`) is elected 3.4 to 3.6 s later after a short election race (`d1` logged `lost leadership because received a requestVote with a newer term`). Terminal output: `logs/bs-a-terminal.txt` |
| expects 3, 3, 2 | `conflicting expect value` errors on all (15:17:27.0, within 0.7 s of the start); no leader after 40 s; `/v1/status/leader` `""`. The third restarted with `expect = 3`: `d3` alone logged `Found expected number of peers` (15:18:14.144) and was elected 8.0 s later (15:18:22.145); the other two saw a tag update, not a join, and logged nothing, as the join trigger of step 2 says |
| restart of all three with data | `Raft data found, disabling bootstrap mode`; leader after 5.3 s |
| a fourth server, empty data, `expect = 3`, joins the running cluster | `Existing Raft peers reported by server, disabling bootstrap mode: server=d3`; it joins as a non-voter and is promoted (sections 9.4 and 9.5) |
| `bootstrap = true`, one server | Starts as follower, `heartbeat timeout reached, starting election` 9.26 s after start (the timeout is randomised, `config.md` section 9.7), `votesNeeded=1`, leader, one voter in `list-peers`; log `bootstrap = true: do not enable unless necessary` |
| `bootstrap = true` on a second server that joins the first | The leader refuses the Raft peer: `Two nodes are in bootstrap mode. Only one node should be in bootstrap mode, not adding Raft peer.` (v1.16.1 `joinConsulServer`; obs on both servers). The second server elected itself leader of its own Raft 6.3 s after joining (a split: the leader's catalog lists it, `list-peers` does not) |

An implementation needs: the `expect` and `bootstrap` tags, steps 1 to 5 on each join, the peers query, and the refusal of a second bootstrap server. `bootstrap_expect = 1` behaves as `bootstrap` (`config.md` section 3).

**Default Autopilot configuration** is written by the first leader after the barrier if the state holds none (`getOrCreateAutopilotConfig`, v1.16.1), through a Raft apply of an `AutopilotRequestType` entry with the server's configuration (`config.md`: the `autopilot` keys count at bootstrap only). `CreateIndex` 4 on a fresh cluster is `http-api.md` section 7.4.

## 4. The leader loop

(v1.16.1 `leader.go`.) On leadership the server starts a loop that:

1. Sends the user event `consul:new-leader` with its node name as payload.
2. Applies a Raft barrier (timeout 2 min). On failure it waits and retries after the interval below.
3. On the first success runs `establishLeadership`. In this order (Phase 1 items): enable tombstone GC and hint the last Raft index (section 7); rebuild the session timers from the state (section 6.2); write the default Autopilot configuration if absent; enable Autopilot's periodic work. The remainder (ACL bootstrap, config entry and CA work, peering) is outside Phase 1. If it fails, the server revokes leadership and tries to transfer it.
4. Runs a full reconcile (section 5.7).
5. Then waits on: the reconcile timer (60 s, restarted at every reconcile), the reconcile channel (one Serf member event at a time; an event is **dropped** when the channel is full, the periodic reconcile repairs it), the tombstone channel (`go reapTombstones(index)`), and `reassertLeaderCh`.

On loss of leadership (`revokeLeadership`): tombstone GC is disabled and its timers dropped; every session timer is stopped; Autopilot's periodic work stops. **A snapshot restore** (`Snapshot.Restore` through the leader) signals `reassertLeaderCh`, which runs `revokeLeadership` then `establishLeadership` again: session timers and tombstone clock restart as after a leader change (obs S6, 6.2; source for the tombstone part).

## 5. The member reconciler

The leader keeps the catalog in step with the LAN Serf pool. Serf member events (join, leave, failed, update, reap) for members of this datacenter (role `node`, or role `consul` with an empty segment; (v1.16.1) `shouldHandleMember`) go to `reconcileMember`, which acts on the member status:

| Member status | Handler | Catalog effect |
|---|---|---|
| alive | `handleAliveMember` | register, section 5.1 |
| failed | `handleFailedMember` | `serfHealth` critical, section 5.2 |
| left, or reaped | `handleLeftMember`, `handleReapMember` | deregister the node, section 5.3 |
| leaving | none | nothing is written; `serfHealth` stays passing (obs E2c: `leaving` with `passing` for 0.4 s) |

Handler errors are logged (`failed to reconcile member`), never returned to the loop.

### 5.1 Alive

If the member is a server, the leader first runs `joinConsulServer`: a server with the `bootstrap` tag is refused when another member also has it (section 3); otherwise Autopilot's `AddServer` is called (section 9.4). An error ends the handler before the register.

The leader then skips the write when the node exists with the same address and, for a server, the `consul` service exists with the same `Meta`, and `serfHealth` is passing (the node ID is not part of this test, 5.6). Otherwise it applies a `RegisterRequest` (log `member joined, marking health alive`):

| Field | Value |
|---|---|
| `Node`, `ID`, `Address` | the member name, the `id` tag, the member's address |
| `NodeMeta` | `{consul-version: <build>}` only, where `<build>` is the version from the `build` tag (obs: `2.1.1`). When the node already exists, `TaggedAddresses` and `NodeMeta` are copied from it instead |
| `Check` | `{Node, CheckID: "serfHealth", Name: "Serf Health Status", Status: "passing", Output: "Agent alive and reachable"}` and nothing else (`Notes`, `ServiceID`, `Definition` empty; obs, `oracle.json`) |
| `Service` (servers only) | `ID` and `Service` `consul`, `Port` the `port` tag (obs 8300), `Weights {Passing 1, Warning 1}`, `Address` empty, no tags, `Meta`: `non_voter` and `read_replica` (`"true"` when the tag `nonvoter` or `read_replica` is `1`), `raft_version`, `serf_protocol_current`, `serf_protocol_min`, `serf_protocol_max` (the member's Serf protocol numbers), `version` (the build version), and `grpc_port` and `grpc_tls_port` when the tags give a value above 0 |

Observed (cluster M, `/v1/catalog/node/s1`): service `Meta` `{grpc_tls_port: "8503", non_voter: "false", raft_version: "3", read_replica: "false", serf_protocol_current: "2", serf_protocol_max: "5", serf_protocol_min: "1", version: "2.1.1"}`; no `grpc_port` (`gossip.md`: the tag is absent). Right after the leader registers a member that is not yet synchronised by its own agent the node has `Meta` `{consul-version}` and `TaggedAddresses` null (obs BS-E: node `e2` on `e1`'s catalog); once the agent's anti-entropy runs the node carries `TaggedAddresses` `lan`, `lan_ipv4`, `wan`, `wan_ipv4` and `Meta` with `consul-network-segment` too. Those two are the agent's writes, not the leader's.

### 5.2 Failed

If the node is not in the catalog, nothing is written (log `ignoring failed event`). If it exists with the same address and `serfHealth` already critical, nothing is written. Otherwise a `RegisterRequest` with the node, the `id` tag, the address and one check `serfHealth` with `Status` `critical`, `Output` `Agent not live or unreachable`, and `SkipNodeUpdate` true (the node's other fields are not touched). Other checks and services of the node are **not** changed (obs E3: the `consul` service stayed registered while `serfHealth` was critical). Sessions that list `serfHealth` are invalidated by that write (section 6.4; obs S4).

Timings (obs E2a, E3a): kill to `serfHealth` critical 6.0 s (client) and 5.6 s (server); the member events come from `gossip.md` section 10.

### 5.3 Left and reaped

If the member is the leader itself, nothing is done (log `deregistering self should be done by follower`); the next leader finishes it (obs LV2: the old leader was removed 4.96 s after its leave command, by the new leader). For a server, Autopilot's `RemoveServer` is called first (a Raft `RemoveServer`, immediately; obs LV1: `removing server by ID` and the Raft configuration change in the same millisecond as the leave event). Then, if the node exists, `DeregisterRequest{Node}`: the node, all its services, all its checks (including `serfHealth`) are removed, and sessions on the node are invalidated (log `deregistering member`, `reason` `left` or `reaped`). A `left` node has **no** `serfHealth` check (obs E2c, E2d: `catalog:absent`, no checks).

Timings: client `podman stop` to deregistered 0.66 s (E2c); `consul force-leave` of a failed client to deregistered 0.48 s (E2d, the member becomes `left`; it stays in `/v1/agent/members` as `left` until reaped, and `-prune` removes it from the list); follower server `consul leave` to removed 5.07 s by polling (LV1: the leader's log has the leave event 4.78 s after the command, which includes the leave propagation delay, 3 s, `gossip.md` sections 9.2 and 13.3; the Raft removal and the deregistration followed within 8 ms).

**Reap.** A failed member is reaped after the reconnect timeout (default 72 h, `gossip.md` section 13.6): the Serf reap event gives status `-1`, handled as a deregister with reason `reaped`. 2.1.1 does **not** enforce the documented minimum of 8 hours (the public configuration pages (sources list: `general`, `bootstrap`, `gossip`) state a minimum of 8 hours; paraphrase): a server with `reconnect_timeout = "60s"` reaped a killed client 73.1 s after its failure (obs RP: failed 15:23:49.04, `EventMemberReap` and `deregistering member ... reason=reaped` 15:25:02.13; the Serf reap tick is 15 s, `gossip.md` section 13.6). `config.md` section 9.2 recorded `1h` validating; this run shows the timer works at 60 s.

### 5.4 Force-leave

`consul force-leave <node>` (`/v1/agent/force-leave`) turns a failed member into `left` in Serf; the leader's handler then deregisters it as in 5.3. Autopilot's dead-server removal uses the same call without prune (`RemoveFailedNode(name, false)`, section 9.6).

### 5.5 Full reconcile

`reconcile()` (v1.16.1 `server_oss.go`) runs at leadership establishment (after the barrier) and then every 60 s. For every LAN Serf member of the pool it calls the handler for the member's status; then `reconcileReaped` looks at every `serfHealth` check in the catalog whose node is **not** a Serf member: it synthesises a member (role `node`, or role `consul` with the `port` of the node's `consul` service when it has one) and runs the reap handler, so a node that has a `serfHealth` check and no Serf member is deregistered. Effects observed:

| Run | Result |
|---|---|
| R1 | A client's `serfHealth` check deleted through the catalog returned 28.8 s later, at the next tick (15:21:39.768); a deregistered client node and its check returned at the following tick (15:22:39.735), **59.7 s after the delete**. The two ticks are 59.97 s apart (the 60 s timer restarts after each reconcile, which takes a few milliseconds) |
| R2 | Deleting `serfHealth` and transferring leadership 2 s later restored it 0.07 s after the transfer request returned: the new leader reconciles at once |
| S3 | A catalog-only node `ext1` with a `serfHealth` check was deregistered by the leader at the next tick, `reason=reaped` (14:55:36.43 and 14:58:36.43), taking its sessions with it (the first S3 run lost its "warning" session this way) |

### 5.6 A node name that comes back with another node ID

This is an agent or server that lost its data directory. Runs NI-R, NI-X, NI-C, NI-S, NI-M, NI-F, NI-N, NI-H, NI-I and NI-A (section 2); `index-{1,2}.txt` too; both runs of each agree unless both figures are given. Files are under `fixtures/server/m4d3-nodeid/logs/`. Case labels of NI-X carry `X-` here; the logs print them without it.

**The same name with another ID (NI-R, `register-{1,2}.txt`; NI-X, `extra-{1,2}.txt`).** `PUT /v1/catalog/register` and `Catalog.Register` behaved alike in NI-R. A registration of an existing node name with another, non-empty ID **that no other node holds** (without `SkipNodeUpdate`) is **refused exactly when the old node has a non-empty ID and a `serfHealth` check that is not `critical`** (`passing` and `warning` were tried), in every case tried. Other checks did not matter (`passing` and `critical` ones were tried). The `serfHealth` sent with the new request does not count: neither a passing one (`a3`) nor a critical one against a stored passing one (`X-d1`). The refusal leaves the old node as it was; the text is that of `rpc.md` 9.12 (HTTP: status 500, the same text as body).

| Old node | Registration with another ID, held by no node |
|---|---|
| `serfHealth` passing or warning | refused |
| `serfHealth` critical | accepted |
| no check, or only another check (passing or critical) | accepted |
| no ID (with no check, or `serfHealth` passing or critical) | accepted |

An ID that another node holds makes the registration a rename, with its own rule: an existing node of the requested name refuses it while its `serfHealth` is passing or warning, whether or not it has an ID ("Further renames" below).

Accepted means the node takes the new ID and address and **keeps its services and checks** with their statuses, a critical `serfHealth` included; a service and checks sent in the same request are added to them (`X-c1`). A registration with **no** ID on a node with an ID and a passing `serfHealth` is also accepted: the address changes and the node is left **without an ID**.

**`SkipNodeUpdate: true` with another ID** (`X-b`, `X-d2`) is accepted with `serfHealth` passing and critical alike. The node's ID and address stay as they were, but **the checks in the request are written**: in `X-d2` a passing `serfHealth` turned `critical`. (Inference from this and the table, not run as one sequence: a following registration with that other ID would then be accepted.) This is the form of the leader's `failed` write (5.2).

**The same ID with a new name** (`r1` to `r5`, `X-h1`, `X-h2`, `X-c2`) was accepted, when the new name was free, with `serfHealth` passing (same and new address), warning (same), critical (same and new), absent (same), and with only another check (same). The old name is gone at once with **all its services and checks**; the new node has only what the rename request carried (nothing, or with `X-c2` its own service and checks).

**A rename onto a name another node holds** (`X-a`: node `N` with ID `A`, node `M` with ID `B`, register `M` with ID `A`) follows **`M`'s** `serfHealth`; `N`'s was passing in all three runs of the case.

| `M`'s `serfHealth` | Result |
|---|---|
| passing | refused, with the new address in the text: `...Error while renaming Node ID: "<A>" (<new address>): Node name M is reserved by node <B> with name M (<M's address>)` |
| critical, or no check of that name | accepted: `N` is gone with its services and checks; `M` has ID `A`, the new address and `M`'s own services and checks |

**Names differing only in case** (`X-e`) are one node: a catalog lookup finds it under either spelling, and there is one entry in `/v1/catalog/nodes`. A registration under the other spelling follows the rules above: with the same ID it is accepted, with another ID it is refused while `serfHealth` passes (the text is `Node name <request spelling> is reserved by node <old id> with name <stored spelling>`) and accepted when it is critical. When accepted, the node takes **the new spelling** and the new address and keeps its services and checks. The services and checks themselves keep the old spelling (below, NI-M).

**`PUT /v1/txn`, node `set`** (`X-f`) behaved the same for an ID change (`serfHealth` passing: status 409, `Errors[0].What` is the text without `failed inserting node: `; critical: accepted, services and checks kept) and for a rename (accepted with passing and critical; the old name is gone with its services and checks).

**Sessions and coordinates** (`X-g`; each node had a session holding a KV key and a coordinate). After an accepted **ID change** (`serfHealth` absent or critical, session created with `NodeChecks: []`) the session, its hold on the key and the coordinate are still there 8 s later. After a **rename** (`serfHealth` passing with a default session, or absent with `NodeChecks: []`) the session is gone, the key stays with no `Session`, and neither the old nor the new name has a coordinate.

**`SkipNodeUpdate` (NI-M, `fixtures/server/m4d3-nodeid/logs/more-{1,2}.txt`, both runs agree).** A `SkipNodeUpdate: true` registration of a **new** node name `M` with the ID of node `N` is accepted and is a rename: with `N`'s `serfHealth` passing, critical or absent, `N` is gone with its services and checks (these nodes had no session or coordinate), and `M` has the request's ID and address (and the request's service and check, when it carries them). On an **existing** node with another ID, a service and check in the request are written and the node's ID and address stay (`serfHealth` passing and critical).

The same holds when **another node `N` holds that ID** (NI-H, `held-{1,2}.txt`): a `SkipNodeUpdate` registration of the existing node `M` with `N`'s ID, a service and a check is accepted with `serfHealth` passing and critical on `N` and on `M` (all four pairs). It is no rename and nothing is refused: `M` and `N` keep their IDs and addresses, `N` is unchanged, and the service and check are written on `M`.

**`CreateIndex` of a renamed node, and an ID in upper case (`index-{1,2}.txt`, both runs agree).** After an accepted rename, change of case or ID change, over `PUT /v1/catalog/register` and `PUT /v1/txn` alike, the node **keeps its `CreateIndex`** and gets a new `ModifyIndex`. After a rename onto a taken name the one entry left has the `CreateIndex` of the node that was **renamed** (the holder of the ID, not the earlier holder of the name), the request's name, ID and address. (The `txn` results of `extra-{1,2}.txt` case `f` agree but do not show the old node's index.)

An `ID` that differs from the stored one only in the case of its hex digits is **the same ID**: with `serfHealth` passing it is accepted under the same name, and under another name it is a rename (the old name is gone); `register` and `txn` alike. The catalog then shows the ID as the last request spelled it.

**Sessions with `Behavior` `delete`, lock delay and prepared queries across an ID change (NI-H).** A node without `serfHealth` held a `delete` and a `release` session (`LockDelay` 20 s) with one key each, and a third session with a prepared query. After an accepted ID change all three sessions, both keys' holders and the query are there at once and 22 s later, and another session is refused both keys.

**What keeps the old spelling after a change of case (NI-M, `more-{1,2}.txt`; NI-N, `names-{1,2}.txt`).** Nodes with a service, checks, a session and a coordinate, registered again in other case.

| Object | After the accepted change of case |
|---|---|
| node (`/v1/catalog/node`, `/v1/catalog/nodes`, the per-node index record) | new spelling |
| a check **written by that request** (re-sent or new) | the request's spelling in `Node` |
| other checks | **old** spelling in `Node`, also after a save and restore of the archive |
| services (`Node` of `/v1/catalog/service/<name>`) | old spelling while the server runs; **new** spelling after a restore |
| sessions; coordinates in `/v1/coordinate/nodes` and in the archive | old spelling, also after a restore |
| `GET /v1/coordinate/node/<name>` | the **request's** spelling in `Node`, whatever is stored (`names-{1,2}.txt`: `Bb` gives `Bb`, `BB` gives `BB`) |

A session or coordinate written later under a third spelling stores that one, and the coordinate replaces the node's earlier one. A `SkipNodeUpdate` registration under another spelling leaves the node's spelling, and the check it adds carries the request's.

**Which names are one (NI-M, NI-F `fold-{1,2}.txt`).** Node names, service IDs, service names (in lookups) and check IDs are compared without case, **not only for ASCII**:

| Pair | One node? |
|---|---|
| `É1`/`é1`, `Σ2`/`σ2`, `Ü-6`/`ü-6`, U+212A `4`/`k4`, `İ5`/`i5` | yes |
| `Σ3`/`ς3` | **no** |

This fits mapping each character by itself to one lower-case character: `İ` (U+0130) to `i` alone, not the full lower-casing `i` plus U+0307 (inference; full case folding would also join `ς` and `σ`). Service IDs `svc`/`SVC` and `é`/`É` on one node are one service, and check IDs `chk`/`CHK` and `é`/`É` one check; the later registration's spelling is stored, and a deregistration with another spelling removes it, as a node deregistration does. `/v1/catalog/service/<name>` answers under any spelling with all of them, while `/v1/catalog/services` lists both spellings of a name that instances spell differently (`web` and `Web`, `é` and `É`). A session's `NodeChecks` finds a check in another spelling. **One exception:** a check registration naming an existing service in another spelling (`ServiceID` `svc` or `Svc` for `SVC`), without a service in the same request, is refused with `Unknown service ID '<id>' for check ID '<check>'`.

**Further renames (NI-M).** `M` is the taken name, `N` (ID `A`, `serfHealth` passing) the node renamed onto it; `PUT /v1/catalog/register` and `PUT /v1/txn` behaved alike.

| `M` | Result |
|---|---|
| no ID, `serfHealth` passing or warning | **refused** (the text has an empty ID: `...is reserved by node  with name M (<address>)`) |
| no ID, `serfHealth` critical or absent | accepted |
| with an ID, `serfHealth` warning | refused (passing: refused; critical or absent: accepted, as `X-a`) |

So the rule does not depend on whether `M` has an ID. Over `PUT /v1/txn` also: a change of case with the same ID is accepted (`serfHealth` passing, warning, critical); with another ID it is refused while passing or warning (the text has no ` (<address>)`) and accepted when critical. Setting an ID on a node without one is accepted with `serfHealth` passing, warning, critical or absent. On a node with no `serfHealth`, another ID, a rename and a `set` without an ID are accepted (the last leaves the node without an ID).

**Sessions with `Behavior` `delete`, lock delay and prepared queries across a rename (NI-M).** A node held a `delete` and a `release` session (`LockDelay` 20 s) with one key each, and a third session with a prepared query bound to it. A rename and, as control, `PUT /v1/catalog/deregister` of the node gave the same result: all sessions gone; the `delete` session's key deleted, with a tombstone; the `release` session's key kept without a `Session`; both keys refused to a new session 0, 10 and 18 s after and granted 22 s after; the prepared query gone (`GET /v1/query/<id>`: 404 `Query not found`).

**Client agent (NI-C; `client-{1,2}.txt`).** In `c1` (and in the server's `quick` case below) the new member is alive, `serfHealth` passes, the ID differs from the catalog's, and the leader writes nothing (compare the skip test of 5.1). The other outcomes agree with the rules above applied to the leader's writes and the agent's anti-entropy (inference).

| Case (new agent) | Members | Catalog (`/v1/catalog/node`, `/v1/health/node`) |
|---|---|---|
| same address, at once after the kill (`c1`) | the new ID is `alive` 0.7 to 0.8 s after the start; never `failed` | **keeps the old ID, the old services and a passing `serfHealth` for the whole watch** (over 3 min). The new agent's services never appear. Its syncs are refused about every 16 to 29 s; the leader writes nothing |
| same address, 20 s after the kill, member seen `failed` (`c2`) | `alive` with the new ID within 0.6 s | new ID and passing `serfHealth` at once; the old service is replaced by the new one within 0.8 s. No refusal |
| new address, at once (`c3`) | the old member goes `failed` 5 to 6 s after the kill and stays listed, with the old address and ID. The new agent logs `serf: minority in name conflict resolution, quiting [0 / 3]` 3 s after its start and **never joins** (its process keeps running) | refused while `serfHealth` passes; then the agent's own sync takes the node over (new ID, address and services) 0.8 s and 18 s after `serfHealth` turned critical. `serfHealth` **stays critical** for the rest of the watch; the leader logs `member failed, marking health critical` again every 60 s, which does not change the ID back |
| new address, 20 s after the kill (`c4`) | the servers refuse the new address at first (`Conflicting address for c4 ... Old state: 2`); the new member is `alive` 60 s and 39 s after its start (`gossip.md` 10.6 and 10.11: another address is taken only for a member that is `left` or has been dead longer than the reclaim time, 30 s; both runs agree with that) | new ID, address and services 1.6 to 2.7 s after the start, with `serfHealth` still critical; passing when the join succeeds |
| same address, after `consul leave` (`c5`) | `leaving`, `left`, then `alive` with the new ID | deregistered 0.6 to 0.7 s after the leave; registered with the new ID within 1 s of the new start. No refusal |

The leader's lines: in `c1` and before `serfHealth` turns critical in `c3`, `[WARN] agent.fsm: EnsureRegistration failed: error="...is reserved by node..."`. **Every server logs that line**, not only the leader (it comes from applying the Raft entry). In `c3` and `c4` the servers also log `[ERROR] ... memberlist: Conflicting address for <name>` and `[WARN] ... serf: Name conflict for '<name>' both ... are claiming`. No `WARN` or `ERROR` line on a server is about `c2` or `c5` (run 2 has one about `c4` inside the time of `c5`). The client's own lines end in the same text behind one `rpc error making call: ` when its server is the leader and two through a follower.

**Server (NI-S; `server-{quick,failed}-{1,2}.txt`).** A follower was killed and replaced under the same name and address.

| Case | Raft configuration | Catalog and members |
|---|---|---|
| replaced at once (`quick`; the member never `failed`) | on the new member's join the leader runs `RemoveServer` for the old ID (`removed server with duplicate address`) and adds the new one as non-voter, within 0.7 s of the start; voter 11 s and 18 s after the start | members shows the new ID, but the **catalog keeps the old ID with a passing `serfHealth` for the whole 5 min watch**, while Raft lists only the new one. Every sync of the new server is refused |
| replaced 20 s after the kill (`failed`) | Autopilot's dead-server removal (9.6) removes the old ID first: gone 12.4 s and 9.9 s after the kill. The new one joins as non-voter; voter 16 s and 20 s after its start | member `failed` about 6 s after the kill; `serfHealth` seen `critical` then in run 2 only (run 1 shows it passing until the node is gone, although the leader logged `marking health critical`); node deregistered with the Raft removal, member `left`. The new server is registered with the new ID within 1 s. No refusal |

The leader's `WARN` and `ERROR` lines in `quick` are the refusals, `failed to appendEntries`, `appendEntries rejected, sending older logs` and `error getting server health from server`; `failed` has no refusal, and has the Raft heartbeat and contact errors and `unable to get address for server, using fallback address`.

**A configured `node_id` that differs from the stored one (NI-I; `nodeid-{1,2}.txt`, `nodeid3-{1,2}.txt`, `client_id-{1,2}.txt`; `-node-id` on the command line, the data directory kept).** No start in these runs was refused. A configured ID is **not written** to `<data_dir>/node-id`: an agent started only with `-node-id` has no such file, and a file from an earlier generated ID stays as it is. A start without `-node-id` uses the file, or generates and writes a new ID when there is none.

| Server or client | Next start with ID `B` | Result |
|---|---|---|
| single server with Raft data (first ID `A` configured, or generated) | `B` | runs, **no leader** (`not part of a stable configuration or a non-voter, not triggering a leader election`); every catalog and KV read answers `No cluster leader` for as long as watched (about 45 s) |
| the same, then started without `-node-id` | the file's | first ID generated (still in the file): leader again, KV intact. First ID `A` configured (no file): a new random ID, still no leader |
| single server, `raft/` removed | `B` | runs and leads as `B`, KV empty |
| follower of three, Raft data kept, restarted **before** the old member was declared `failed` (at once; `follower_quick-{1,2}.txt`) | `B` | the leader removes the old Raft entry (`removed server with duplicate address`), adds `B` as non-voter and promotes it. The **catalog keeps the old ID** for the 90 s watched and the leader logs `EnsureRegistration failed` about every 27 s (as `quick` below) |
| the same, restarted **after** autopilot's dead-server removal had dropped the old Raft entry (`follower_removed-{1,2}.txt`) | `B` | the old node was deregistered with that removal (`reason=left`); `B` joins as non-voter and is promoted; the **catalog shows `B`**, no refusal |
| client, restarted after a graceful stop | `B` | joins; members and catalog show `B` |

What decides between the two follower rows is whether the old Raft entry had been removed, and the old member deregistered, before the new one joined. (A member that is `failed` and not yet removed was not run.) `nodeid3-{1,2}.txt` restarted the follower after a 5 s pause, which is near that limit, and fell one each way (run 1 removed first, run 2 not).

(`nodeid3-{1,2}.txt` end with a client that offers `B` while server `s2` holds `B`: it did not join. Inference: a member with a held ID is not let in; the cause was not checked.)

**A real agent restarted on its data under a new `-node` (NI-A; `rename-{1,2}.txt`).** Three servers; a client with a service was restarted on its data directory with the same `-node-id` under another `-node`. Cases: `f` killed and restarted after 20 s (old member `failed`), same address; `m` the same at another address; `q` killed and restarted a few seconds later (the old member was marked `failed` within a second of the new one's join), same address; `l` stopped with SIGTERM (old member `left`). All four ended alike: the new member is `alive` at once, the catalog has no entry for the old name from the first poll (about 1 s after the join), and the new name has a passing `serfHealth` and then, within 4 s, the new service. It stayed so for the 4 minutes watched: the old member stayed listed as `failed` (`left` in `l`) and the leader did not register it again. No refusal and no `agent.fsm` line.

**Not observed:** a new `-node` while the old member is still `alive` throughout; a leader (not a follower) replaced; a server at a new address, after a graceful leave, or replaced while still `failed` and not yet removed (that lasted some seconds); `cleanup_dead_servers = false`; whether the stuck cases (`c1`, `quick`, the follower with a new `node_id` restarted at once) ever resolve later; the cases of NI-X and NI-M over RPC; sessions and coordinates after a rename onto a taken name; case comparison beyond the characters listed, and Unicode normalisation; whether a follower of three with a new `node_id` can be started back without `-node-id`; `node_id` given in a config file instead of the flag; ACLs.

## 6. Sessions

### 6.1 Create, validation and renew

`Session.Apply` (v1.16.1) validates in this order; the first failure is the answer. Errors are plain `500` texts. An error that comes from the Raft apply carries the prefix `apply failed: ` (obs S3); a request that a follower forwarded to the leader carries `rpc error making call: ` in front (obs S1, second run); the follower adds it to the msgpack-RPC `Error` itself, the leader's own reply is bare (`rpc.md` 9.4, `I3-follower-error-prefix.txt`).

| Check | Text |
|---|---|
| destroy without ID | `Must provide ID` |
| create without node | `Must provide Node` |
| operation other than `create` and `destroy` | `Invalid session operation "<op>"` |
| behavior not `release` or `delete` (empty means `release`) | `Invalid Behavior setting '<b>'` |
| TTL unparsable | `Session TTL 'abc' invalid: time: invalid duration "abc"` (obs S1) |
| TTL not 0 and below `session_ttl_min` or above 24 h | `Invalid Session TTL '5000000000', must be between [10s=24h0m0s]` (obs S1: the first number is the nanoseconds; the range is the minimum and `24h0m0s` as Go durations) |

Observed TTL boundaries (obs S1): `5s`, `9s`, `9.9s` refused; `10s`, `1h`, `86400s` accepted; `86401s` refused; `0s` and an empty TTL accepted, with no timer. `session_ttl_min` set to `30s` (obs SM, cluster A) moves the lower bound: `10s` and `29s` answer `Invalid Session TTL '10000000000', must be between [30s=24h0m0s]`, `30s` is accepted. The default is 10 s (the text above). The `Session TTL` of the API stays a string (`"10s"`, `http-api.md` section 4.6).

The ID is generated by the endpoint before the apply (M3 ruling R6). The state write then checks (obs S3): the node exists; every check in `Checks`, `NodeChecks` and `ServiceChecks` is registered. **The leader adds none itself**: `serfHealth` comes from the HTTP layer of the agent that takes the create, which puts it into `NodeChecks` when the body does not name `NodeChecks` and does not send an empty `Checks` (`"Checks":["chk1"]` becomes `Checks` `["chk1"]` and `NodeChecks` `["serfHealth"]`; the whole rule, the texts and which check ends which session: `http-api.md` section 9.14). A check that is not there is refused with `Missing check '<id>' registration` (the same text for a node without `serfHealth`, `http-api.md` section 3.4.2); a check in critical state refuses the create with `Check '<id>' is in critical state`; a check in warning state does not.

`Session.Renew` reads the session from the local state, resets its timer and answers it (v1.16.1). A session unknown to the server answers an empty list (`http-api.md` 404). A session without a TTL is a no-op reset.

### 6.2 TTL timers

(v1.16.1 `session_ttl.go`.) The leader holds one timer per session with a TTL, started after the create apply returns and reset on every renew, with the duration **TTL × 2** (`SessionTTLMultiplier`). At expiry the leader proposes `SessionRequest{Op: destroy, ID}` through Raft (a retry loop: up to 6 attempts, a pause of 10 s doubling each attempt; source only). The destroy then behaves as an explicit destroy: behavior, lock delay, checks, prepared queries (6.3).

Timer start after a leader change: `establishLeadership` calls `initializeSessionTimers`, which starts a **full** 2 × TTL timer for every session with a TTL in the state, whatever its age. Followers hold none. The same happens after a snapshot restore (section 4).

| Run | Observed |
|---|---|
| S1 (n = 10 at TTL 10 s, 2 runs) | The session disappeared 20.012 to 20.065 s after the create returned (ratio 2.001 to 2.006; the poll is 50 ms). TTL 20 s: 40.041 and 40.060 s; TTL 30 s: 60.023 and 60.056 s |
| S2 | Renew at 12.0 s: gone 20.040 and 20.047 s after the renew (32.04 s after create) |
| S5 | Leader transfer 12.0 s after create: gone 32.077 s after create, 20.077 s after the transfer |
| S6 | The restore command returned 8.15 s after create: gone 28.108 s after create, 19.96 s after the restore returned |

This settles `http-api.md` section 4.6's open "2x TTL": **the multiplier is exactly 2, the timer starts at create, renew, leader establishment and restore, and the expiry write follows within about 65 ms.** The public page's contract (the sessions API page: the TTL is a lower bound, and the timer is renewed on create, on renew and on leader failover; paraphrase) agrees; it does not state the multiplier.

### 6.3 Lock delay

(v1.16.1 `state/session.go`, `kvs_endpoint.go`.) Every session deletion goes through `deleteSessionTxn`, the one place that sets the delay. For each key the session holds, with `delay = min(LockDelay, 60 s)` and `delay > 0`: the key's delay expires at `now + delay`, where `now` is the wall clock of **the server that applies the entry** (each server computes its own; the table is in memory and is not in the snapshot, `snapshot.md` section 5). The key's own change depends on the behavior: `release` clears `Session` (`LockIndex` is kept, obs S2), `delete` deletes the key and leaves a tombstone.

Which events call it, observed (obs S2, S3b, S4): explicit `PUT /v1/session/destroy`, TTL expiry, a check of the session going critical, a check deleted, the node deregistered, and `serfHealth` of the node going critical (killing the agent). **`?release=<sid>` does not set a delay**: a second session acquired the key 0.016 s after the holder released it (run S2, `LockDelay` 10 s on the holder).

The check is made by the **leader's endpoint before the proposal**, with the leader's clock: a KV `lock` operation (`?acquire`) in delay is answered `false` after a `WARN` (`Rejecting lock of key due to lock-delay`, with the expiry time); a `lock` verb in a transaction fails the transaction: `409` with the body `{"Results": null, "Errors": [{"OpIndex": 0, "What": "failed to lock key \"txd/k\" due to lock delay"}]}` (obs TX). A key with no entry in the table has no delay. After a leader change the new leader's table holds only what its own FSM applied (*open*: after a restore or a restart; section 11).

Observed delays (the polls are 100 ms apart, the reference time is the destroy request or the observed end of the session):

| Cause | `LockDelay` | Second session acquired after |
|---|---|---|
| destroy, `release` behavior | 10 s | 10.025 s (S2, run 1), 10.053 s (run 2) |
| destroy, `delete` behavior | 10 s | 10.115 s, 10.062 s |
| TTL expiry (end of the session seen by the poll) | 10 s | 10.047 s, 10.095 s |
| check set to critical | 8 s | 8.068 s (S3b) |
| check deleted | 8 s | 8.064 s |
| node deregistered | 8 s | 8.076 s |
| `serfHealth` critical after killing the agent | 8 s | 8.071 s after the session vanished (S4) |
| destroy, `LockDelay` 120 s | 120 s | 60.050 s, 60.067 s: **clamped to 60 s** |
| transaction `lock` after destroy | 8 s | 8.054 s (TX; `409` until then) |

The delay therefore runs from the apply of the invalidating entry. **Hand-off:** M3's `unsu-state` does not clamp the lock delay to 60 s when it applies a destroy (the clamp is in `deleteSessionTxn`); M4a Task 9 fixes it. **Input forms of `LockDelay`** (obs S2, v1.16.1 `UnmarshalJSON`): a string is a Go duration; a number is nanoseconds, but a value below 1000 is taken as seconds (`5` stores `5000000000`, `500` stores `500000000000`, `1000` stores `1000`); absent means 15 s (`15000000000`); `0` and `"0s"` mean none. The stored value is not clamped (`120s` is stored as given); only the use is.

### 6.4 Invalidation by checks and nodes

(v1.16.1 `state/catalog.go`; obs S3b, S4.) Inside the write that causes it, in the same Raft entry, all sessions that list the check are deleted with `deleteSessionTxn`:

| Event | Session | Observed |
|---|---|---|
| a listed check is registered with `Status` `critical` | deleted | gone 0.010 s after the request returned (the next poll; 20 ms resolution) |
| a listed check is deleted | deleted | 0.010 s |
| the node is deregistered | all sessions of the node deleted | 0.010 s |
| a listed check goes to `warning` | **kept** | alive 8 s after the create and still there 10 s after the status was set to warning (S3b) |
| the node's `serfHealth` goes critical (member failed) | deleted, if it lists `serfHealth` | S4: gone 5.36 s after `kill`, at the failure |

M3's ruling (critical only) is confirmed. A check going back to `passing` does not recreate anything. `ServiceChecks` end a session in the same way, and `serfHealth` ends only a session that lists it (`http-api.md` section 9.14, item `w19`).

## 7. Tombstone GC

(v1.16.1 `state/tombstone_gc.go`, `graveyard.go`, `leader.go`.) Every KV delete inserts a tombstone `{Key, Index}` with the delete's Raft index, and tells the GC (`Hint(index)`). Only the **leader's** GC is enabled. For a hint the leader computes `expires = now + 15 min` (`TombstoneTTL`) and rounds it **up** to the next multiple of 30 s (`TombstoneTTLGranularity`) of the Unix epoch, that is to the next `:00` or `:30` of the wall clock (a value already on a multiple is moved to the next one); hints with the same `expires` share a timer and keep the **highest index**. When a timer fires, that index goes into a channel of capacity 1; the leader loop proposes `TombstoneRequest{Datacenter, Op: "reap", ReapIndex: index}` (an `apply` that failed is logged and not retried); the FSM deletes every tombstone whose `Index <= ReapIndex`. The KV table index is not changed by the reap.

On establishing leadership the server enables the GC and hints the current last Raft index, so **every tombstone that exists then is reaped one TTL after the leader change** (rounded up as above), whatever its age. The GC is cleared on revoke. A restore does the same (section 4).

The key sets used by the prefix index: for `?recurse` and `?keys` on a non-empty prefix the index is the highest of the entries' `ModifyIndex` and the highest tombstone index under the prefix; with no entry, the table index (`http-api.md` section 3.4.2).

Observed (obs T1, cluster A; polls every second):

| Prefix and delete | Index before reap | After the reap |
|---|---|---|
| `tb1/`: highest key `c` deleted 14:44:37.36 (index 29, remaining keys at 20 and 21) | 29 | **21** at 15:00:00.695 (923.3 s after the delete) |
| `tb2/`: lowest key `a` deleted 14:44:37.37 (index 30; `b` 24, `c` 25) | 30 | **25** at the same poll |
| `tb3/`: middle key `b` deleted 14:45:37.86 (index 36; `a` 26, `c` 28) | 36 | **28** at 15:01:00.169 (922.3 s after) |

(`tb1/c` read after the delete, and the root recursive read, answered the KV table index 36 throughout.) The first reap took both tombstones of the first bin (indexes 29 and 30) and left the one of 36: `ReapIndex` was the bin's highest index, between 30 and 35 (inferred; the Raft entry itself was not read). The reaps fall on `:00` and `:30` as the rule says: 14:44:37.36 + 15 min = 14:59:37.36 rounds up to 15:00:00; 14:45:37.86 + 15 min rounds up to 15:01:00.

Obs T2, cluster B, with a leader change: `tb1/c` deleted at 14:45:25.09 (index 37); leadership transferred at 14:50:25.49. The prefix index fell from 37 to 32 at **15:05:30.63** (905.1 s after the transfer, 20 min 5 s after the delete): the old leader's clock was dropped and the new leader's started at its establishment (14:50:25.5 + 15 min rounds up to 15:05:30). A key deleted at 14:51:25.71 (index 100, after the transfer) went from 100 to 35 at 15:06:30.84. So: **the prefix index goes down at the reap, and a leader change restarts the clock.**

The 2.1.1 configuration has no key for the TTL (`config.md` section 9.2: `tombstone_gc` and `tombstone_ttl` are `invalid config key`; the `DebugConfig` of `fixtures/config/golden/server.json` has no tombstone field). Fixed values: 15 min and 30 s. The M2/M3 item "tombstone GC timing and the prefix index after reaping (BQ-2)" is closed.

## 8. Coordinates

### 8.1 Server batching

(v1.16.1 `coordinate_endpoint.go`, keys `consul.coordinate.update_period`, `update_batch_size` and `update_max_batches` in `agent/config/default.go`; confirmed values in `fixtures/config/golden/server.json`: `ConsulCoordinateUpdatePeriod` `5s`, `ConsulCoordinateUpdateBatchSize` `128`, `ConsulCoordinateUpdateMaxBatches` `5`.) `Coordinate.Update` forwards to the leader, rejects an invalid coordinate (a NaN or infinite value; `invalid coordinate`) and one with other dimensions than the local LAN coordinate (`incompatible coordinate`), then stores the update **in memory** under the key `partition/node:segment`; a later update for the same key replaces the earlier. A loop on the leader wakes every `CoordinateUpdatePeriod` (`time.After(5 s)` armed again after each flush) and:

1. Takes the whole pending map.
2. Limits it to `BatchSize × MaxBatches` = 640 updates; the excess is discarded, with the `WARN` `Discarded coordinate updates` and `number_discarded=N`. Which updates are dropped is the map's iteration order (unspecified).
3. Applies the rest in slices of 128, each a separate Raft entry of type `CoordinateBatchUpdate` with the flag `IgnoreUnknownType` set (so older servers skip it).

An update for a node that is not in the catalog is accepted and never appears (obs, `http-api.md` section 7.1). Each flush is one write per slice, not per update; the coordinate table's index moves on the batch (`http-api.md` section 3.4.2).

| Run | Observed |
|---|---|
| C1 (n = 24) | The update became readable 0.047 to 4.733 s after the PUT returned, median 2.498 s: uniform between 0 and 5 s, as the loop's phase is independent of the request |
| C2 | 10 and 128 updates: `last_log_index` +1; 129 and 256: +2; 640: +6, 641: +5, 700: +7 (the extra 1 or 2 are other writers, the agent's own sync and anti-entropy); after 641 updates 640 coordinates held the new value and the log showed `number_discarded=1`; after 700, 640 and `number_discarded=60` |

So the batch period is 5 s, 128 per entry, at most 5 entries per period. `http-api.md` section 3.4.2's "at most 6 s" is replaced by "0 to 5 s after the request, plus the apply".

### 8.2 The agent's sync interval

(v1.16.1 `agent.go`, `lib/cluster.go`; 2.1.1 `DebugConfig`: `SyncCoordinateIntervalMin` `15s`, `SyncCoordinateRateTarget` `64`.) Each agent, client or server, loops: `interval = max(min, members / rate_target seconds)` (the rate rule applies when `rate_target` is above 1/86400 per second, else `min`); `interval += random in [0, interval)`; wait; skip when some server does not understand protocol 3; send one `Coordinate.Update` per segment with its current coordinate. With 4 members `4/64 s` is below the minimum, so the interval is **15 s plus a random 0 to 15 s**. Obs C1: the coordinate of each of the four members changed at 15.0 to 30.1 s intervals (`c1`: 25.0, 20.0, 20.0, 25.0, 15.0, 20.0, 25.1, 25.0, 25.1; `s1`: 20.0, 30.0, 25.1, 20.0, 30.1, 15.0, 30.1, 25.1; `s2` and `s3` the same range; 36 intervals), always a multiple of 5 s because the batch quantises the visible change. `gossip.md` section 6's "about 15 s" is this minimum.

## 9. Autopilot

(Public pages for the definitions; v1.16.1 `autopilot.go` for the wiring; `raft-autopilot` v0.1.6 for the rules, as read in fix round 1; observations to check them.)

### 9.1 Loop

Autopilot runs on the leader (`EnableReconciliation` at establishment, disabled at revoke). Two cadences (v1.16.1 `config.go` defaults; `consul.server.health_interval` exists in `agent/config/builder.go` but is not on the public pages, the membership interval has no key): **server health is recomputed every 2 s** (`ServerHealthInterval`) and **membership work runs every 10 s** (`AutopilotInterval`: removal of dead servers and promotion). Source (autopilot v0.1.6 `run.go`): one ticker of `ReconcileInterval` runs `reconcile` (promotion, demotion) and then `pruneDeadServers`; `pruneDeadServers` also runs at once when a server is added (`AddServer` signals it; the public page: "Autopilot also triggers the cleanup process automatically whenever a new server successfully joins the datacenter."). Observed: each removal and promotion happened at a multiple of 10 s from the leader's first tick (e.g. 15:11:29.297, 15:12:09.287, 15:12:19.287; 15:51:39.709, 15:51:49.709, 15:52:29.709, 15:53:09.709), so the phase is fixed when the leader starts Autopilot.

Servers come from the Serf member list (role `consul`): a member `left` is `left`, `alive` and `leaving` are alive (a leaving server is not removed early), `failed` is failed. Every server, followers included, asks each server member for `Status.RaftStats` (obs, `rpc.md` §9.19: a `0x04` connection about every 4 s per member with two calls; v1.16.1 source shows only the leader's polls; obs, M4d-2 runs `bc-1` and `bc-2` in `fixtures/server/m4d2/logs/`: after a server was killed, the leader, a voter follower and the non-voter `s4` each logged a failed poll of it about every 2 s) and gets `{LastContact, LastIndex, LastTerm}` of **that server's** Raft (`LastContact` as the Raft library's string); one RPC in flight per server, bounded in time. A failed RPC logs `error getting server health from server` (WARN) and brings no new stats; for a killed server, the case observed, 2.1.1 then answers its earlier figures, not empty ones (obs, 9.2).

### 9.2 The health rule

Public page (autopilot, "Server health"): a server is healthy when its `SerfHealth` status is `Alive`, its time since last contact with the leader is below `LastContactThreshold`, its latest Raft term matches the leader's, and the number of log entries it trails by does not exceed `MaxTrailingLogs`. Exact rule (autopilot v0.1.6 `types.go isHealthy`), in this order, the first failure makes it unhealthy: leader last index is 0 or the leader's term is 0 (Raft not up); node status is not alive; `LastContact > LastContactThreshold` or `LastContact < 0`; the server's `LastTerm` differs from the leader's; `server.LastIndex + MaxTrailingLogs < leader last index` (so a server trailing by exactly `MaxTrailingLogs` is healthy). The overall `Healthy` is false when any server in the Raft configuration is unhealthy, voter or not. The leader's own values come from its Raft directly (last contact 0). Observed:

| Run | Result |
|---|---|
| AP1 | `last_contact_threshold = 1ms` made the **followers** unhealthy within 1.2 s (set 15:06:14.25, `s1` and `s3` `Healthy: false` at 15:06:15.49), the answer became `429`, `FailureTolerance` 0; the leader (`LastContact` `0s`) stayed healthy. Restored 15:06:26.44: all healthy at 15:06:27.56 (1.1 s). With the default 200 ms the largest follower `LastContact` seen in 40 s was 90.8 ms (AP1) and 143 ms under write load (AP8) |
| AP2, AP8 | `max_trailing_logs = 0` with 2474 PUTs in 20 s: followers flapped unhealthy three times (15:07:05, :13, :21, about 2 s each), `429`. The same load (1762 PUTs) with the default 250: no flap in 35 s. So trailing entries count; the boundary was not measured (*open*) |
| E3a, AP3 | A killed server: `Healthy: false` for it, `SerfStatus` `failed`, `429`, about 2 s after Serf marked it failed (the next health update) |
| AP7 | A dead **non-voter**: its entry `Healthy: false`, `429`, `FailureTolerance` unchanged at 1 |
| AP5 | A joining server is unhealthy until its first stats arrive: `s5` showed `Healthy: false` for 2.0 s (15:10:51.35 to 53.37), `429` for that long, `FailureTolerance` 0 |
| AP7 (n = 1) | When a server was killed, **two healthy followers** showed `Healthy: false` for 2 s (15:13:32.39), probably a slow statistics fetch; not reproduced |

The health answer's `LastContact` is a Go duration string (`65.975037ms`, `900.253µs`, `0s` for the leader). `StableSince` in the health answer has whole seconds (*transcribed, not committed*: the output of the `ss.py` runs was not kept; `scripts/ss.py` is the driver and no log of it exists), in `/operator/autopilot/state` nanoseconds (`http-api.md` section 7.4). Rule (autopilot v0.1.6 `state.go`, comment "the last time this server's Healthy value changed" in Consul's `structs/autopilot.go` v1.16.1): `StableSince` is set to the current time when a server is first seen and each time its `Healthy` value flips, and kept otherwise; a new leader starts from an empty state, so every server is "new" then. **2.1.1 differs:** `ss.py` (n = 2 runs) showed `s1` with `Healthy: false` and `StableSince` still 15:15:12, the time of a restart 13 min earlier, and the value did not move at the leader changes of 15:22:50 and 15:34:03 either (`s2` 15:20:52 after its restart at 15:20:50). The 2.1.1 value is therefore not recomputed from the flips as the library does; its own rule is *open* (method in section 11).

**A killed server keeps its figures and its `StableSince`** (obs, runs `bc-1` and `bc-2` in `fixtures/server/m4d2/logs/`, method in 9.3: `s5` and then `s3` killed with SIGKILL, the "last full answers" of each phase, all read on `s1`). `/operator/autopilot/state`, `/operator/autopilot/health` and `Operator.ServerHealth` agree:

| Run, server | `LastContact`, `LastIndex`, `LastTerm` with `Healthy` false | Leader's `LastIndex` in the same answers | `StableSince` (state), before and after the kill |
|---|---|---|---|
| `bc-1` `s5` | `37.333672ms`, 91, 2 in three answers over 63 s | 97, 101, 108 | `07:39:27.235885903Z`, unchanged |
| `bc-1` `s3` | `65.874921ms`, 98, 2 (one answer) | 101 | `07:34:09.236333625Z`, unchanged |
| `bc-2` `s5` | `55.371152ms`, 88, 2 in three answers over 62 s | 93, 100, 106 | `07:47:10.101473778Z`, unchanged |
| `bc-2` `s3` | `28.72975ms`, 93, 2 (one answer) | 100 | `07:41:48.101978273Z`, unchanged |

- The figures are not cleared, and those of `s5` do not age: `LastContact` stays below the 200 ms threshold, so it is not a sign of life. *Reading:* they are those of the last poll that succeeded (the polls themselves were not recorded), and the entry is unhealthy by its node status, the earlier step of the rule above.
- `StableSince` did not move when `Healthy` went from true to false, which agrees with the `ss.py` runs above and not with the library's rule. The step back to true was not run here.

**429.** `GET /v1/operator/autopilot/health` answers `200` when `Healthy` is true and `429` with the same body when it is false. `Healthy` is false when any server, **voter or non-voter**, is unhealthy (obs AP1, AP3, AP5, AP7, E3a). This closes `http-api.md` section 7.4's "429 case beyond start-up".

### 9.3 FailureTolerance

Rule (autopilot v0.1.6 `state.go`, `raft.go`): `FailureTolerance = healthyVoters − requiredQuorum(voters)` when `healthyVoters > requiredQuorum`, else 0, with `requiredQuorum(n) = n / 2 + 1` (integer division); voters are the servers whose Raft state is voter or leader, non-voters count in neither number. The public page gives no definition. The runs fit it: the nine distinct observations of runs E3a, AP1, AP4 to AP7 and AP8: `FailureTolerance = healthy voters − quorum` with `quorum = voters / 2 + 1` (integer division), and 0 when that is negative. Samples (voters / healthy voters / value): 3/3/1, 3/2/0, 2/2/0 (a non-voter beside two voters), 5/5/2, 5/4/1, 4/3/0, 3/3/1, 2/2/0 (after a removal), 3/3/1 with a non-voter present (non-voters do not count). The source clamps at 0, as seen (3/2/0). `OptimisticFailureTolerance` was 1 with three healthy voters and a healthy non-voter, and 0 with `FailureTolerance` 0 (`/operator/autopilot/state`).

**`OptimisticFailureTolerance` (obs, M4d-2 task 16 item b; runs `bc-1` and `bc-2` in `fixtures/server/m4d2/logs/`).** Method: `fixtures/server/m4d2/run.sh bc RUN` (`--internal` network `unsu_m4d2`, `10.89.254.0/24`, static addresses, joins by address). Servers `s1` to `s3` (`bootstrap_expect` 3); `PUT /v1/operator/autopilot/configuration` with `{"ServerStabilizationTime": "300s", "CleanupDeadServers": false}` (the `GET` after it shows `5m0s`, `false` and the other fields at their defaults); `s4` and `s5` join 310 s after the leader was seen, so that the young-state exception of 9.5 does not promote them. Both stayed non-voters to the end of each run (the leader logged `AddNonvoter` for each; `Status` `non-voter`, Raft `Voter` false). The probe read `/v1/operator/autopilot/state`, `/v1/operator/autopilot/health`, the Raft configuration (all on `s1`) and `Operator.ServerHealth` over `0x04` about every 0.3 s, and printed every change. The leader was `s2` in both runs, so the killed voter was `s3`. Values, the same in both runs:

| Phase | Voters / healthy voters / healthy non-voters | `Healthy` | `FailureTolerance` | `OptimisticFailureTolerance` |
|---|---|---|---|---|
| all five up, all healthy | 3 / 3 / 2 | true | 1 | 1 |
| `s5` (non-voter) killed, Serf `failed` | 3 / 3 / 1 | false (health `429`) | 1 | 1 |
| `s3` (voter) killed too, Serf `failed` | 3 / 2 / 1 | false | 0 | 0 |
| after `consul force-leave -prune s3` | 2 / 2 / 1 | false | 0 | 0 |

`OptimisticFailureTolerance` equalled `FailureTolerance` at every change printed in both runs. Healthy non-voters did not raise it: two of them beside three healthy voters left it at 1, and one beside two healthy voters out of three left it at 0. The first read that showed a kill came 1.1 to 2.7 s after the leader's `EventMemberFailed` for it. Reading, not observed: a state in which the two values differ is not known; until one is seen, `OptimisticFailureTolerance` is `FailureTolerance`.

### 9.4 Non-voters

Open source Consul 2.1.1 has no permanent non-voters (`read_replica` is Enterprise, `feature-delta.md`), but a **new server always joins as a non-voter** and is promoted later (OQ-07 settled for the part unsu needs; autopilot v0.1.6 `AddServer` adds a non-voter and the stable promoter promotes it). The leader's `joinConsulServer` (5.1) calls Autopilot `AddServer`, which makes Raft run `AddNonvoter` (log `updating configuration: command=AddNonvoter`; obs E3b, AP5; also a server that was removed earlier and comes back). While non-voter the server is in `raft/configuration` with `Voter: false`, replicates and is health-checked, and `autopilot/state` shows `Status: "non-voter"` with `NodeType: "voter"` and `ReadReplica: false`; `Voters` lists the others only. The service `Meta` `non_voter` follows the tag (v1.16.1), not this state.

### 9.5 Promotion and stabilisation

Public pages (paraphrase): the autopilot page says a new server must first wait and stay healthy and stable before it can become a voter; the `bootstrap` page says `server_stabilization_time` only takes effect when all servers run Raft protocol 3 or higher. Rule (autopilot v0.1.6 `stable_promoter.go`, `reconcile.go`): at each tick every server whose Raft state is non-voter, that is healthy, and whose `now − StableSince >= ServerStabilizationTime` is promoted (`Promoting server`, Raft `AddVoter`); **all qualifying servers in the same tick**; if any promotion was applied the tick does no demotions. **Exception:** while the Autopilot state is younger than `ServerStabilizationTime` (since the leader started it) the stabilisation time counts as 0, so servers that are healthy are promoted at the first tick after a leader change. Observed:

| Run | Result |
|---|---|
| E3b (10 s) | joined 14:50:41.256 as non-voter, first healthy report 14:50:43.1, promoted 14:50:58.972 (the second tick after the join, the first being 7.7 s after it; 17.7 s) |
| AP5 (30 s, **during the ID collision**; Raft state only) | `s3`, `s4`, `s5` joined at 15:10:50.6, .84 and 51.09 and were promoted in **one tick**, 15:11:29.30 (38.7 s after the first join) |
| rejoin of `s4` (10 s, M) | joined 15:30:36.5, `Promoting server` 15:30:52.305 |

The observations agree with the rule: first tick at which the server has been healthy for the stabilisation time (the first healthy report is the `StableSince` of a new server). Two further data points on the clean cluster F (AP6b, stabilisation 10 s): `f4` and `f5` rejoined as non-voters at 15:52:12.97 and 15:52:13.06 and were promoted together at 15:52:29.709 (16.7 s after the join). The clock to compare is the library's, with the 2.1.1 `StableSince` difference of 9.2 *open*.

**The ticks count from the start of the server, not from its election** (H1, `fixtures/server/m16/logs/h1autopilot.txt`, two runs, three servers that start one after the other, 10 s each). Every server logs `autopilot is now running` some milliseconds after its start, as a follower too. Each of the four promotions came 10.000 to 10.001 s after that line of the server that led at the time, though it had become leader 1.5 s, 7.1 s, 1.8 s and 7.6 s after it. So a server that joins right after a change of leader is a voter at the new leader's next tick, here 2.1 to 2.4 s after its join; with ticks that begin with the leadership it would take 10 s.

### 9.6 Dead servers

Rule (autopilot v0.1.6 `reconcile.go pruneDeadServers`), per tick and when a server is added, only if `cleanup_dead_servers` is true: with `voters` the number of voters in the Raft configuration (dead ones included) at the start, `maxRemoval = (voters − 1) / 2`: (1) every **failed non-voter** (node status not alive, `left` included, and in the Raft configuration) is removed, no limit and no `min_quorum` check; (2) servers in the Raft configuration that Serf does not know are removed likewise (non-voters first); (3) each failed or unknown **voter**, in ID order, is removed unless `voters − 1 < min_quorum` (log `will not remove server as it would leave less voters than the minimum number allowed`) or `maxRemoval < 1` (log `...removal of a majority of servers is not safe`); each removal decrements both `voters` and `maxRemoval`. Autopilot calls the server's `RemoveFailedNode(name, prune = false)`, which is a force-leave (the member becomes `left`, log `EventMemberLeave (forced)`), removes it from Raft (`RemoveServer`) and the leader's reconcile then deregisters the node (reason `left`, 5.3). Observed:

| Run | Result |
|---|---|
| E3a (default, 3 voters, 1 killed) | failed seen 14:48:35.36; `Attempting removal of failed server node` at the next tick 14:48:38.972 (3.6 s later, 9.05 s after the kill); catalog node gone by 14:48:39.2 |
| AP3 (`cleanup_dead_servers = false`) | killed 15:07:50.7: still in Raft as a voter, `failed`, `429` for 41 s; setting it to true removed it at the next tick, 3.7 s later (15:08:39.5) |
| AP4 (`min_quorum`) | 3 voters, one killed: with `min_quorum = 3` **not removed** for 31 s (three ticks); after `min_quorum = 2`, removed at the next tick (9.6 s later, 15:10:29.3) |
| AP6 (5 voters, 2 killed at once; **during the ID collision**) | `s5` removed 15:12:09.287, `s4` 15:12:19.287: superseded by AP6b |
| **AP6b** (clean cluster F, 5 voters, `f4` and `f5` killed together; 2 trials) | Trial 1 (killed 15:51:32.6): Serf failed `f4` 15:51:38.495 and `f5` 15:51:42.496 (4 s apart: detection is independent per member); `f4` removed at the tick 15:51:39.709, `f5` at the next tick 15:51:49.709. Trial 2 (killed 15:53:02.2): both failed at 15:53:07.996 and **both removed at the same tick, 15:53:09.709** (within 13 ms), `FailureTolerance` 2 then 0 then 1. So the apparent "one per tick" of AP6 was the two detection times, not a limit; the rule above allows `(5 − 1) / 2 = 2` per tick |
| AP7 (**during the ID collision**) | a dead non-voter (killed 15:13:29.5) was removed at the tick 15:13:39.5 |
| LV1, LV2 (`consul leave`) | removal is **not** tick-bound: the leader removes the server in the same millisecond as the leave event (5.3) |

`min_quorum`: the public `bootstrap` page says pruning of dead servers stops when this minimum is reached, and the autopilot page (`MinQuorum` row) describes it as the minimum number of healthy voters needed to keep quorum (paraphrases) The code compares the voter count **after** the removal: a removal is allowed when `voters − 1 >= min_quorum` (AP4: 3 voters, minimum 3 blocks, minimum 2 allows; matches). The per-tick limit is the quorum rule `(voters − 1) / 2`, not one server.

### 9.7 Leader leave

A leader that runs `consul leave` transfers leadership first (LV2: a new leader 0.11 s later) and is removed by its successor 4.96 s later. A follower's `leave` is removed as in 5.3.

### 9.8 A server that was frozen and removed comes back, and the next leader is lost (M8 G6)

Three servers with the default Autopilot configuration; `consul` on the leader `A` is frozen with SIGSTOP for 40 s and let go; 2 s later the next leader `B` is killed, and started again 90 s after that. The third one is `C`. Three runs, and three with `autopilot { min_quorum = 3 }`; each server's `raft/configuration?stale`, `status/leader`, Raft state and `kv?consistent` ten times a second (`fixtures/server/m8/raft.py g6 | g6-min3`, `logs/g6-{1,2,3}.txt`, `logs/g6-min3-{1,2,3}.txt`; the network is an `--internal` one).

| | Default | `min_quorum = 3` |
|---|---|---|
| A new leader after the freeze | 9.3 to 13.9 s | 10.8 to 13.3 s |
| `A` in the Raft configuration | **removed by `B` 6.6 to 8.3 s later** (`Attempting removal of failed server node`) | stays a voter |
| After SIGCONT | `A` steps down and is **added at once as a non-voter** (`AddNonvoter` within 0.1 s, on its join) | `A` follows again at once |
| `B` killed 2 s later (3.6 s in one run on the right) | voters are `B` and `C`: **no leader and no consistent read for the 90 s until `B` was started** (`No cluster leader`) | **a new leader after 11.1 to 12.1 s**, a consistent read after 11.2 to 12.5 s |
| `B` started | **`C` leads after 0.2, 4.6 and 5.1 s**, consistent reads after 0.6 to 5.6 s; `A` becomes a voter 8 to 10 s after that | `B` follows |

So the outage of the first column **ends only with the server that was lost last**, although two of three servers run all the time. During it `C` stays a candidate with one vote of two; `A`, the non-voter, never stands (`not part of stable configuration, aborting election`) and stays in the configuration as `(non-voter)`. A leader change without a removal costs one election in both columns. The rules of 9.4 to 9.6 explain all of it. *Not run:* a wait for the promotion before `B` is lost, five servers, a `B` that is stopped with SIGTERM or that never comes back.

## 10. Constants for M4d

| Name | Value | Source |
|---|---|---|
| reconcile interval | 60 s (the timer is armed again at each reconcile) | (v1.16.1) `ReconcileInterval`; obs R1: ticks 59.97 s apart |
| barrier timeout | 2 min | (v1.16.1) `barrierWriteTimeout` |
| session TTL multiplier | 2 | (v1.16.1) `SessionTTLMultiplier`; obs S1 |
| `session_ttl_min` default, maximum | 10 s, 24 h | (v1.16.1); obs S1 |
| maximum lock delay, default lock delay | 60 s, 15 s | (v1.16.1) `MaxLockDelay`; obs S2 |
| session invalidate retries | 6, pause 10 s doubling | (v1.16.1) `maxInvalidateAttempts`, `invalidateRetryBase`; source only |
| tombstone TTL, granularity | 15 min, 30 s | (v1.16.1) `config.go`; obs T1, T2 |
| coordinate update period, batch size, maximum batches | 5 s, 128, 5 | (v1.16.1); 2.1.1 `DebugConfig`; obs C1, C2 |
| agent coordinate sync | `max(15 s, members / 64 s)` plus random 0 to the same | 2.1.1 `DebugConfig`; (v1.16.1) `RateScaledInterval`; obs C1 |
| autopilot health interval, membership interval | 2 s, 10 s | (v1.16.1) `config.go`; obs 9.1 |
| autopilot defaults | cleanup true, last contact 200 ms, max trailing logs 250, min quorum 0, stabilisation 10 s | `http-api.md` section 7.4; 2.1.1 `DebugConfig` |
| raft protocol | 3 | `gossip.md` section 4 |
| `serfHealth` | `CheckID` `serfHealth`, `Name` `Serf Health Status`, outputs `Agent alive and reachable`, `Agent not live or unreachable` | (v1.16.1) `structs/catalog.go`; obs E2, `oracle.json` |
| `consul` service Meta keys | section 5.1 | (v1.16.1); obs M |

## 11. Open items

**2.1.1 against v1.16.1.** Every rule that was both read and run agreed with the source: the multiplier 2, the lock delay set only on invalidation and clamped to 60 s, the tombstone clock, the 5 s batch with 128 per entry and at most 5 entries, the `serfHealth` outputs, the `expect` tag, the non-voter join. The differences found are against the **public pages**: `reconnect_timeout` below 8 hours is accepted and works (5.3), and the pages state no session TTL multiplier, no tombstone TTL and no coordinate batch values.

Each has a method.

- **Autopilot (after fix round 1):** the rules now come from `raft-autopilot` v0.1.6 (9.2 to 9.6). Still open: the 2.1.1 `StableSince` (not recomputed when a server turns unhealthy, 9.2, committed runs `bc-1` and `bc-2`, nor at a leader change, `ss.py` only, as the library does: probably Consul's own handler or wrapper; method: kill and restart one server, then read `StableSince` on three successive leaders), and a state in which `OptimisticFailureTolerance` differs from `FailureTolerance` (not in the library `State`; Consul's wrapper computes it; M4d-2 item b found them equal with healthy and failed non-voters and a failed voter, 9.3). Settled in M4d-2 task 16: the `LastContact` of `Status.RaftStats` has the form of `consul info`'s `last_contact` in the two cases compared, `never` and milliseconds (`rpc.md` 9.19; values of one second or more were not compared); every server polls (9.1). New: a forced leave of a failed voter removes it from the Raft configuration at once, even with `CleanupDeadServers` false, and from the autopilot answers at their next update, so a dead server's `NodeStatus` `left` was never seen (`http-api.md` 7.4); whether another path (a graceful leave with `CleanupDeadServers` false and the leader unable to remove it) shows `left` is open.
- **Trailing logs boundary:** the comparison is now known from the source (`LastIndex + MaxTrailingLogs < leader last index`); the run still needs a follower that answers the stats RPC but lags. Method: a privileged container with `tc` or `iptables` dropping Raft replication traffic (port 8300 from the leader to the follower) while the RPC path stays.
- **`ReapIndex`** is inferred. Method: read the Raft log of a stopped server with a Raft log inspection tool, or take a snapshot just before and after a reap and compare the tombstone records (`snapshot.md` section 5, type 5).
- **Lock delay across restart, restore and leader change**: whether the table survives; the new leader has only what it applied. Method: destroy a session with a 60 s delay, restart or transfer within 10 s, try `?acquire`.
- A TTL expiry racing a destroy: not run. (Service checks: `http-api.md` section 9.14.)
- **Which coordinate updates are dropped on overflow** (map order): not specified, not needed for compatibility.
- **`Status.Peers` retry count and delays** in the bootstrap step 4, and the `Raft` bootstrap of `bootstrap = true` (source `server.go`, not read): the observed outcome is in section 3.
- **Session invalidate retry** (failure path of the destroy proposal): source only.
- **Node ID collisions:** two members with one node ID (an accident in cluster M: `s4` and `c1`) made Serf refuse the push/pull merge (`Member 's4' has conflicting node ID '...' with member 'c1'`) and left the leader re-registering both at every tick without restoring a deleted `serfHealth` of `c1` for 220 s; not characterised.
- **`consul-network-segment` and `TaggedAddresses` of a leader-registered node** are the agent's anti-entropy, not the leader's (5.1); the anti-entropy interval is `gossip.md`'s.

## 12. How to reproduce

`fixtures/server/PROVENANCE` lists the files. The scripts are Python 3 with the standard library, run with `python -I` in the pinned `python:3.15-slim` image on the same internal network as the agents. `conf/*.hcl` are the agent configurations (static IPs). Create the network (`podman network create --internal --subnet 10.89.243.0/24 unsu_m4t3`), start the agents with the pinned image and a mount of one file to `/consul/config/a.hcl`, as in `PROVENANCE`. Remove every container and both networks when done.
