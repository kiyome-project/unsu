# Fixtures

Recorded black-box behaviour of the reference Consul 2.1.1 binary. These are facts captured by the
protocol team under the clean-room rules (`docs/spec/02-clean-room.md`, CR-2); they contain no
Consul source code. Recording is protocol-team work (CR-3, `CONTRIBUTING.md`).

| Path | Contents |
|---|---|
| `api/scenarios/*.toml` | Request sequences with capture and normalisation rules: `status`, `kv-smoke` (M3), `agent-node`, `agent`, `catalog`, `health`, `kv`, `session`, `txn`, `conventions` (M4) and `agent-self`, `coordinate`, `coordinate-cluster`, `near-node-meta`, `operator-autopilot`, `operator-autopilot-health`, `operator-raft`, `query`, `snapshot` (Phase 1 M2) and `index-tables` (Phase 1 M2 task 2) (`docs/protocol/http-api.md`) |
| `api/recorded/*.json` | Normalised recordings from the reference cluster |
| `api/record.sh` | Records scenarios, each against a fresh reference cluster. `TARGET=server` asks `server-1` while it leads and writes `api/recorded-server/` |
| `api/recorded-server/*.json` | The same scenarios against a server agent (M5 task 1, `docs/protocol/http-api.md` 9.13) |
| `api/compat.sh`, `api/compat-known-failures.txt` | `compat-api`: replays the scenarios against three unsu servers and a Consul client agent (compose profile `compat`) and compares them with `api/recorded-server/`. What may differ is on the list, one `scenario/step # reason` a line; anything else fails, and so does a line that nothing needs any more |
| `api/server-agent/` | Raw HTTP answers of 2.1.1 server agents (M5 task 1, `docs/protocol/http-api.md` section 9): `run.sh` (one item, one run), `probe.py`, `conf/`, `logs/`, `PROVENANCE` |
| `wire/gossip/consul-2.1.1-{lan-server,lan-client,wan-server}-tags.json` | Serf tag sets and protocol numbers of a LAN server, LAN client and WAN server member from `/v1/agent/members` (ids masked; recorded twice on private clusters, see `docs/protocol/gossip.md`) |
| `wire/gossip/consul-2.1.1-wire/` | memberlist probes and captures against a private Consul 2.1.1: framing, push/pull, and (M4b task 1) encrypted datagram and stream, label refusals, gossip datagrams received by a joined probe, a `Join` true push/pull, malformed input; and (M4b task 2) `serf-run1/`, `serf-run2/` with `capture-serf.sh`, `probe-serf.py` and `decode-serf.py`: Serf user-event, query, queryResponse, ack and relay datagrams from an encrypted pool, a sealed `Join` true push/pull, member `Status` values from `/v1/agent/members`, and the replay of old events on join, restart and reconnect. Two full runs (top level and `run2/`), scripts `capture.sh` and `capture-malformed.sh`, field notes in `PROVENANCE` (steps: `docs/protocol/gossip.md` section 17) |
| `wire/rpc/consul-2.1.1/` | Raw client to server RPC recording (`conns/NNN.c2s`, `.s2c`), a snapshot (`snapshot.snap`), the workload log and `PROVENANCE` |
| `snapshot/consul-2.1.1/` | Phase 1 snapshot of a fully populated reference cluster (`snapshot.snap`), the HTTP state recorded right before the save (`oracle.raw.json`, and `oracle.json` normalised so runs compare equal), `snapshot inspect` output (`inspect.txt`, `inspect.json`), `populate.sh` and `PROVENANCE` (`docs/protocol/snapshot.md` sections 8 and 9). Run `populate.sh [OUTDIR]` on a fresh `reference` cluster (`down -v`, `up -d`, `ready.sh`) |
| `wire/rpc/consul-2.1.1-phase1/` | Client agent to server recording of a workload that sends one HTTP request per Phase 1 route (`conns/` msgpack-RPC, snapshot save and restore; `direct/` the internal gRPC connection), `snapshot.snap`, `workload.log` and `PROVENANCE` |
| `wire/capture.sh`, `wire/swap.sh`, `wire/swap_test.sh`, `wire/capture/` | Records `wire/rpc/consul-2.1.1/`, and with `phase1` `wire/rpc/consul-2.1.1-phase1/` (see "RPC capture") |
| `wire/rpc-port/consul-2.1.1/` | Raw server RPC port recordings other than the M3 capture: internal gRPC (`0x08`), server to server (`0x01`, `0x04`, `0x08`), `0x03` TLS; `workload.log` (workload, probe results, server log lines) and `PROVENANCE` |
| `wire/capture-rpc-port.sh`, `wire/probe-0x55.py` | Records `wire/rpc-port/consul-2.1.1/` and, with `probe55`, its `probe-0x55.log` (see "RPC port capture") |
| `wire/rpc-port/rpc_probe.py`, `rpc-behaviour.sh`, `capture-forwarding.sh`, `tapproxy.py`, `decode_tap.py`, `storm_stats.py`, `wire/rpc-port/consul-2.1.1/rpc-behaviour/`, `forwarding/`, `forwarding-run2/`, `forwarding-run3/` | Server-side RPC behaviour of Consul 2.1.1 (Phase 1 M4a task 4, `docs/protocol/rpc.md` section 9): `rpc_probe.py` sends hand-built msgpack-RPC and yamux to port 8300 from a container on a private `--internal` network (`rpc-behaviour.sh up/probe/down`); one output file per run in `rpc-behaviour/` (RPC-layer errors, limits, no-leader holds, blocking timing, `NotModified`, restore half-close). `capture-forwarding.sh` records a client agent's and a follower's connections on the accepting server with a timestamping proxy (`tapproxy.py`); `forwarding*/` hold the decoded summaries of three runs (raw recordings, 2.7 MB each, are not committed; the script regenerates them) |
| `wire/rpc-port/EVIDENCE.txt` | Development observations without committed captures (client-side DNAT gap, native TLS without ALPN) |
| `feature-delta/probe.sh`, `feature-delta/consul-2.1.1.txt` | CE edition and surface probe of dev-mode agents (CLI command lists, edition errors, start-up warnings, the RPC method list) for `docs/protocol/feature-delta.md` (OQ-07); no network, containers removed on exit |
| `cli/record.sh`, `cli/normalise.py`, `cli/config/`, `cli/golden/` | Golden output of the CLI core (Phase 1 M2 task 4, `docs/protocol/cli.md`): per case `NAME.{cmd,stdout,stderr,code}` (+ `.stdin`), normalised. `record.sh [OUTDIR]` recreates the `reference` cluster, runs the `consul` binary of the client agent's container (`validate` in a `--network none` container on `cli/config/`) and tears the cluster down. Record twice into two directories and `diff -r` them |
| `cli/record-agent.sh`, `cli/agent/` | E1, the commands that operate an agent, events, `watch`, `exec` and the rest of `operator` (`docs/protocol/agent-operations.md` 2): `record-agent.sh OUTDIR [THIRD]` starts two clusters of its own; 213 cases in the form of `cli/golden/`, not yet counted by `compat.sh` |
| `cli/compat.sh`, `cli/compat-known-failures.txt` | `compat-cli`: runs the cases of `cli/record.sh` with `unsu` in the container of an unsu server (compose profile `compat`), through a Consul client agent, and compares them with `cli/golden/`; then those that a server answers as well once more, asked of a server. What may differ is on the list, one `CASE.stdout # reason` (or `.stderr`, `.code`) a line; anything else fails, and so does a line that nothing needs any more |
| `config/record.sh`, `config/cfg/`, `config/golden/` | Server configuration and `consul agent` behaviour (Phase 1 M4a task 2, `docs/protocol/config.md` sections 9 and 10, `cli.md` section 5.1): `consul validate` cases, the whole `DebugConfig` of a `-dev` agent and of a server (`dev.json`, `server.json`), chosen `DebugConfig` fields for precedence, Raft multiplier, addresses and leave defaults (`*.fields`), start-up failures (`fail-*.{code,log}`) and the keyring files (`keyring.txt`). Agents run with `--network none`, the one server on an `--internal` network. Record twice and `diff -r` |
| `config/hcl1/record.sh`, `config/hcl1/cfg/`, `config/hcl1/golden/` | How a config file or `-hcl` fragment is read: repeated names and the whole syntax of HCL and JSON (`docs/protocol/config.md` sections 3.1 and 3.2): one file per case (a directory for two files; some hold CRLF, NUL or invalid UTF-8 on purpose), and per case what `consul validate`, `-config-file` and `-hcl` did with it. About half of the files are refused by Consul on purpose. One container with `--network none`. Record twice and `diff -r` |
| `server/` | Leader and cluster behaviour of the reference (Phase 1 M4a task 3, `docs/protocol/server.md`): `conf/` agent configurations, `scripts/` the experiment drivers, `logs/` raw run output (tombstone reaping, session TTL and lock delay, invalidation, coordinate batching, Autopilot, bootstrap, leave and reap), `agent-logs/` filtered agent logs and `PROVENANCE`. Runs on private `--internal` networks; read `PROVENANCE` for the defects of the runs |
| `snapshot/consul-2.1.1-acl/` | The same state on a cluster with ACLs (M8 G1, `docs/protocol/snapshot.md` 10): `populate.sh` starts and removes that cluster; snapshot, `server.hcl`, the oracle with the management token, with a limited one and with none |
| `server/m8/` | M8, black box. G2, what Consul does with a restored archive (`docs/protocol/snapshot.md` 11): `g2.sh`, `records.py` (the records of two snapshots, compared). G4 to G6, three servers that lose a leader or the quorum (`docs/protocol/http-api.md` 7.3, `server.md` 9.8): `raft.py`. G3, the DNS answers of a server that catches up (`docs/protocol/dns.md` 15.1): `g3.py`. `logs/` |
| `server/m9/` | M9, black box: what a client agent does (`docs/protocol/agent.md`). `aN.py` for case AN, `bN.py` for `Subscribe`, `s2.py` for consul-template and envconsul, `lab.py` with what they share: agents, a reader of the RPC calls from the packets, a watcher of the catalog. `logs/` |
| `server/m10/` | M10, black box: more of `Subscribe` (`docs/protocol/agent.md` 11.1, 11.4 to 11.6), on `server/m9/lab.py`. `b4.py` the number of every field, `b5.py` with `feed.py` (servers that fail on purpose), `b5ping.py` and `b5cut.py` what an agent does when a stream goes wrong, `b6.py` the datacenter, `b7.py` transactions. `logs/` |
| `server/m11/` | M11, black box: what an agent's checks do (`docs/protocol/checks.md`), on `server/m9/lab.py`. `c1*.py` each type against `target.py` (HTTP, HTTPS, gRPC, HTTP/2, UDP by plan) and `fakedocker.py`, `c2*.py` thresholds, scripts, removal of critical services, `c3*.py` a definition sent again and a restart, `bench.py` with what they share. `logs/`. `checks.sh` runs all of them with agents of unsu, `compare.py` puts that beside the logs of Consul's, and `unsu-known.txt` has what is another way on purpose, with its ruling |
| `server/m12/` | M12, black box: the agent's cache and `?hash=` (`docs/protocol/cache.md`), on `server/m9/lab.py`; `d1*.py` the cache over HTTP and DNS, with and without a server, `d2.py` the hash, `common.py` what they share. `logs/`. `cache.sh` runs all of them with unsu's agent, `compare.py` puts that beside the logs of Consul's, and `unsu-known.txt` has what is another way on purpose, with its ruling |
| `server/m13/` | M13, black box: the routes that operate an agent (`docs/protocol/agent-operations.md`), on `server/m9/lab.py`; `e2*.py` the routes, monitor, metrics, debug and reload, `e3.py` the keyring on the wire (needs `wire/gossip/consul-2.1.1-wire/gossiplib.py`), `e4*.py` usage and feature gates between agents, log files, checks across a reload, `check_output_max_size`; `unknown.py` makes a server answer as one that does not know a method; `ops.py` and `stream.py` what they share, `logs/` what the runs saw |
| `server/m14/` | M14, black box: events, watches and `exec` (`docs/protocol/events.md`), on `server/m9/lab.py`; `f1events.py`, `f1watch.py` (its HTTP handlers are `server/m11/target.py`), `f1exec.py`, `f1acl.py`, `f2rpc.py` (the RPC, raw calls by `wire/rpc-port/rpc_probe.py`), `f2pattern.py`, `f2job.py`; `eye.py` notes keys, sessions and events as they come (packets by `server/m13/e3.py tap`); `logs/` what the runs saw |
| `server/m15/` | M15, black box: cloud auto-join (`docs/protocol/auto-join.md`). `clouds.py` answers for AWS, Azure, GCE and Kubernetes inside the namespace of a container without a network; `g1.py RUN` starts one agent for each `retry_join`, `g1.py RUN order` tries several credentials at once; `g2.py RUN` keeps the signed requests whole in `vectors/`, beside AWS's published examples, `g2.py check` signs them again; `logs/` what the agent asked and logged |
| `server/m16/` | M16, black box, on `server/m9/lab.py`: `h1txn.py` a check and its service in one transaction (`docs/protocol/http-api.md` 9.21), `h2files.py` and `h2dir.py` the files of an agent (`docs/protocol/agent.md` 5.5, 5.6), `h3rejoin.py` `rejoin_after_leave` (9.1), `stalekv.py` a stale KV read without a token under `deny` (`docs/protocol/rpc.md` 9.23). `data/` is the data directory of an agent with every type of check and kind of service. `logs/` |
| `sdk/` | S1, the tests of the Go `api` module as a black box (`docs/protocol/agent.md` 13): `run.sh` fetches them to a directory outside the repository and runs them against Consul or unsu, `shim*/` stand in the path as `consul`, `phases.py` makes `results.tsv`; `PROVENANCE` |
| `server/m7-wan/` | The WAN pool of three 2.1.1 servers that join over LAN only (`docs/protocol/gossip.md` 2.1): `compose.yaml`, `run.sh` (one item, one run), `tap.py` (packets and `/v1/agent/members` of each server), `logs/`, `PROVENANCE` |
| `dns/setup.sh`, `dns/queries.txt`, `dns/shuffle.txt`, `dns/variants.txt`, `dns/query.py`, `dns/normalise.py`, `dns/record.sh` | DNS recordings: registers test data and prepared queries, queries the client agent's DNS port (UDP and TCP) from a pinned python image, normalises, records twice |
| `dns/variants/*.hcl` | `dns_config` variants: each file configures one extra client agent (static IP on `unsu_ref`, no ports) that `dns/record.sh` starts and removes |
| `dns/recorded/queries.jsonl`, `dns/recorded/ordering.jsonl`, `dns/recorded/variant-*.jsonl` | Raw request/response hex plus decoded form per query; orderings seen over repeats |
| `dns/compat.sh`, `dns/compat-known-failures.txt` | `compat-dns`: asks three unsu servers (compose profile `compat`) the same queries, in a fresh cluster for the default and for each variant, and compares the answers with `dns/recorded/`. What may differ is on the list, one `FILE/QUERY # reason` a line; anything else fails, and so does a line that nothing needs any more |
| `snapshot/oracle.sh`, `snapshot/oracle-acl.sh`, `snapshot/compat.sh`, `snapshot/compat-known-failures.txt` | `compat-snapshot`: unsu restores the archive of `snapshot/consul-2.1.1/`, and in a second round that of `snapshot/consul-2.1.1-acl/`, writes and saves; Consul 2.1.1 restores that, saves and is restarted (compose profile `snapshot`). Compares what they answer (`oracle.sh` and `oracle-acl.sh`, which the two `populate.sh` call too) and every record of the archives by its hash. No token stays in the output. What may differ is on the list, one `NAME # reason` a line; anything else fails, and so does a line that nothing needs any more |

`status`, `kv-smoke` and the capture proved the tools in M3. The HTTP API core scenarios (M4 Task 7) and the Phase 1 groups (coordinate, prepared queries, operator raft and autopilot, snapshot, agent self/members/host, `near` and `node-meta`) are described in `docs/protocol/http-api.md`; section 6 there lists the covered routes. The remaining groups (ACL, config entries, connect, event, peering, ...) are not recorded yet.

## The reference environment

`./dev compose --profile reference up -d` starts Consul 2.1.1 (image pinned by digest in
`devenv/compose.yaml`) as datacenter `unsu-ref`: three servers and one client agent, with pinned
node IDs so the catalog order is stable. No ACLs, TLS or gossip encryption. The client publishes
HTTP 8500, DNS 8600 and gRPC 8502 on 127.0.0.1 only. `devenv/reference/ready.sh [--timeout N]`
waits until there is a leader, four members are alive, four `serfHealth` checks pass and the datacenter is `unsu-ref`
(`devenv/reference/ready_test.sh` tests its parsers).

## Recording

```sh
fixtures/api/record.sh                                  # all scenarios, each on a fresh cluster
fixtures/api/record.sh /cache/target/rec status.toml    # one scenario into another directory
fixtures/wire/capture.sh                                # the RPC capture
fixtures/wire/capture.sh phase1                         # the Phase 1 RPC capture
fixtures/wire/capture-rpc-port.sh probe55               # the 0x55 probes
```

`record.sh` takes the cluster down (`-v`) and up again before each scenario, because state left
by one scenario changes later responses, and waits with `ready.sh`. It runs a copy of the `reference` profile in a compose
project and a subnet of its own (`unsu-record`, 10.92.240.0/24), so a reference cluster that is up stays as it is; the
recordings have the addresses of the profile. No port is published and no agent has a route out (the network is
`internal`), so the recorder joins that network and targets the client agent by its static address; no name is resolved.
The output directory is relative to the repository root, which the dev container mounts at `/work`: a path outside the
repository is written inside the container and lost. By hand, with the `reference` profile up, the command is:

```sh
NETWORK=unsu_ref ./dev cargo xtask fixtures record --target http://10.89.240.31:8500 \
    --out <dir> fixtures/api/scenarios/<name>.toml
```

For a look at the running cluster, `curl http://127.0.0.1:8500/...` on the host works (through `reference-ports`), and so does
`podman exec unsu_consul-client_1 consul ...`. Do not run a recorder while you probe by hand: both talk to the same cluster.
Take the cluster down with `./dev compose --profile reference down -v` when you are done.

Record twice and diff the results to check that the normalisation rules make a recording
deterministic: `./dev cargo xtask fixtures diff <first>.json <second>.json`.

## Scenario format

The format and the normalisation rules are documented in the module docs of `kiyome-xtask`
(<https://github.com/kiyome-project/kiyome-crates/blob/v0.2.0/crates/kiyome-xtask/src/fixtures.rs>);
this repository does not copy them. unsu's scenarios use these `[normalize]` settings:

- `headers`: response headers to keep, always `content-type` and `x-consul-knownleader`
  (and `x-consul-index` where it is deterministic, `kv-smoke`).
- `index_keys` (`kv-smoke` only): `CreateIndex`, `ModifyIndex` and the `x-consul-index` header,
  replaced by their ascending rank. In `status`, where Raft indexes depend on registration order,
  they are `volatile_keys` instead and `x-consul-index` is not recorded.
- `addresses = true` and `volatile_patterns = ['\d+\.\d+\.\d+\.\d+']` (`status` only) for the
  compose network's addresses.
- `volatile_keys`: members' `Name`, `Addr`, `Tags`, `Meta` and `TaggedAddresses` in `status`;
  `/v1/agent/members` lists members in an order that varies between runs, so what identifies a member is
  masked and the shape stays.

The M4 scenarios add these settings (reasons are in the scenario comments and in
`docs/protocol/http-api.md` section 2):

- `volatile_patterns = ['(rpc error making call: )+']` (`catalog`, `kv`, `session`): a forwarded RPC error
  repeats that prefix once or twice, depending on the server the client agent picked.
- `volatile_keys = ["Index"]` (`txn`): the request's `Index` values are captured Raft indexes and the
  answer's own `Index` differs between runs.
- `volatile_keys = ["x-consul-lastcontact"]` (`conventions`): the header is the contact age in milliseconds.
- `agent-node` masks `DebugConfig`, `Coord` and `Stats` as well as the member identity keys.
- Node lists are filtered (`?filter=Node matches "ext-.*"`) to the scenario's own nodes, so that the
  cluster's startup indexes never enter a recording.

The Phase 1 scenarios add these settings (reasons are in the scenario comments and in `docs/protocol/http-api.md` section 7):

- `wait = { pointer = ..., equals = ... }`: repeat a read until a value appears (a coordinate update is applied in a batch a few
  seconds later; `/v1/operator/autopilot/health` answers 429 until the servers have a log index).
- `archive = true` (`snapshot`): the snapshot answer is recorded as its shape (files, `meta.json` keys, version, sums), not its bytes;
  `body_file` sends the archive `wire/rpc/consul-2.1.1/snapshot.snap` for the restore.
- `path_template = true` with `capture` (`query`, `operator-autopilot`): a random query ID or a captured index in a path.
- `volatile_keys` leaf by leaf (`agent-self`: the measured leaves of `Stats`; `operator-autopilot`: `LastContact`, `LastIndex`, ...) so a
  structure keeps its shape; whole-list masking (`Servers` in `operator-raft`, `operator-autopilot-health`) where the order of a list is a Go map order.
- `index-tables` assumes a settled cluster (`devenv/reference/ready.sh`, which `record.sh` runs first), keeps `x-consul-index` as ranks and starts with a write to nodes, services and checks of its own node, so the three catalog tables share one index and the startup indexes do not enter the recording (the rank order is then the same on every run). It leaves coordinates out.
- `x-consul-index` is left out of `coordinate`, `coordinate-cluster`, `near-node-meta` and `snapshot`: coordinate batches and background writes move the index between runs (`near-node-meta` records the ranks of `CreateIndex` and `ModifyIndex` only).

The recorder captures JSON pointers only (`capture = { idx = "/0/ModifyIndex" }`), so a blocking
read takes its index from the body (`kv-smoke`). Each scenario cites the public API page of its
routes in its header comment (CR-1).

## RPC capture (Q1)

`fixtures/wire/capture.sh` records the server RPC traffic (TCP 8300) of one Consul 2.1.1 client
agent into `fixtures/wire/rpc/consul-2.1.1/`. Client agents take no server RPC address from
their configuration: they learn it from LAN gossip. The public agent configuration reference
documents no key that advertises the RPC address apart from the gossip address
(<https://developer.hashicorp.com/consul/docs/reference/agent/configuration-file/address>,
checked on 2026-12-20 for v2.1.x and the v1.12.x, v1.14.x, v1.16.x and v1.20.x archives, and for no
other versions; `advertise_addrs` is not documented, so it is not used).

Mechanism: before the client agent starts, `fixtures/wire/capture/rpc.nft` is loaded into the
client container's network namespace. It rewrites the destination of the client's TCP
connections to `server:8300` to the recording proxy (`xtask wire-capture`), which connects on
to the server. Consul's configuration is unchanged and gossip stays direct, so the client
learns and uses the server's real address. The rule is plain Linux netfilter; no Consul
behaviour beyond "clients dial the server's advertised address on port 8300" is assumed.

Provenance: each run writes `fixtures/wire/rpc/consul-2.1.1/PROVENANCE`, which records the capture
date, the Consul image digest and `consul version`, the dev image digest (the proxy), the
`kiyome-xtask` tag that built the proxy (read from `Cargo.toml`) and the podman version.

Connection types: the first byte of every connection is its type. `conns/000` starts with `0x04`:
multiplexed RPC, yamux after that byte. `conns/001` starts with `0x05`: a snapshot stream, a
msgpack request, a response header, then the snapshot archive; `001.s2c` ends with the bytes of
`snapshot.snap`. `kiyome_testkit::wire::corpus_in` assumes yamux after the first byte, so it cannot
read `0x05` connections; reading them is handled in M5.

The capture holds the client agent's own background RPC interleaved with
the workload in `workload.log`, and bytes, sizes and indexes differ between runs. Consumers must
not expect byte-identical captures; decode them, do not compare them.

Known gap (M6): in development runs this rule did not redirect the client agent's internal gRPC
(`0x08`) connection, so this recording is expected to lack it (`docs/protocol/rpc.md` section 8.6,
`wire/rpc-port/EVIDENCE.txt`). The RPC port capture
below records on the server side instead.

Also tested and rejected: setting the server's `advertise_addr` (same docs page) to the proxy,
with the proxy forwarding gossip (TCP and UDP 8301) unrecorded. It works, but the server then
dials its own advertised address, so its own connections are recorded among the client's.

### Phase 1 workload (M2 task 7)

`fixtures/wire/capture.sh phase1` runs the same set-up with `fixtures/wire/capture/workload-phase1.sh`
and records into `fixtures/wire/rpc/consul-2.1.1-phase1/`. The workload sends one HTTP request per
route of `docs/protocol/http-api.md` section 6 to the client agent, so the recording holds the RPC
method behind each (`docs/protocol/rpc.md` section 5.1). The client agent's gRPC connection
(`0x08`, used by `transfer-leader`) escapes the client-side rule, so in this mode the server's
network namespace also redirects TCP 8300 connections coming directly from the client to a second
recording proxy (`direct/`), the method of the RPC port capture. The snapshot is saved and restored
through the agent (`conns/001`, `conns/002`). Decode with a scratch tool; the number of agent
background calls varies between runs, the sequence of the workload's own calls does not.

## RPC port capture (M6)

`fixtures/wire/capture-rpc-port.sh` records `fixtures/wire/rpc-port/consul-2.1.1/` for
`docs/protocol/rpc.md` section 8. It runs two clusters, one after the other, on the private podman
network `unsu-rpcport` (nothing published, the `reference` profile is not used):

- `plain/`: three servers (server-1 bootstraps and leads, server-2 and server-3 join) and one
  client agent. Workload: a service registration, health queries without and with `?index` /
  `?cached` (msgpack-RPC versus the streaming backend), and on follower server-2 a KV write, a
  Raft peer listing and a peering token (forwarded to the leader).
- `tls/`: one server and one client agent with `verify_incoming`, `verify_outgoing` and
  `verify_server_hostname`. The CA and certificates are generated at run time with `consul tls` in a
  temp directory that is deleted on exit; no key is committed.

Mechanism: recording happens on the accepting server. Before a server starts, an nft rule in its
namespace redirects TCP 8300 from one source address to a local port, where a recording proxy
(`xtask wire-capture`, sharing the namespace) forwards to `127.0.0.1:8300`. One proxy per link:
`client-to-server-N` (N = 1 to 3; only the servers the client agent picked have files),
`server-1-to-server-2`, `server-2-to-server-1`, `tls/client-to-server`. Consul's configuration is
unchanged; the server sees the recorded peers as `127.0.0.1`.

Probes (connections with no byte, `0x02`, `0x16`; on the TLS server plain `0x04` and native TLS with
each ALPN name via `openssl s_client`) run from a separate container and are not recorded; their
results and the servers' `agent.server.rpc` warnings and errors are appended to `workload.log`.

Directory layout: `<cluster>/<link>/NNN.c2s` and `NNN.s2c` as in the M3 capture. The corpus reader of
`kiyome-testkit` assumes yamux after the first byte, so it must not be pointed at this directory.
Per-connection counts are in `docs/protocol/rpc.md` section 8.5.

`capture-rpc-port.sh probe55` starts no capture. It starts three single servers on `unsu-rpcport` (no TLS;
TLS with `verify_incoming`; TLS without it), probes each with the first byte `0x55` (`wire/probe-0x55.py`,
run from the dev image) and writes `rpc-port/consul-2.1.1/probe-0x55.log`: per probe the close timing and
bytes received, and the server's `agent.server.rpc` log lines. Results: `docs/protocol/rpc.md` section 8.7.

## Provenance of the committed recordings

All recordings come from `docker.io/hashicorp/consul:2.1.1@sha256:a88c5e1c766c8060c70310127b045ab9073b97e7bbeb81da63906c8e23738e04`
(`Consul v2.1.1`), recorded on 2026-12-20 with podman 5.4.2.

| Recording | Source |
|---|---|
| `api/recorded/status.json` | `api/scenarios/status.toml` against the `reference` profile; routes from the public status, catalog and agent API docs |
| `api/recorded/kv-smoke.json` | `api/scenarios/kv-smoke.toml` against the `reference` profile; routes from the public KV API docs |
| `api/recorded/{agent-node,agent,catalog,health,kv,session,txn,conventions}.json` | the scenario of the same name, recorded on 2026-12-20, twice, and equal under `fixtures diff`; routes from the public API docs named in each scenario |
| `api/recorded/index-tables.json` | the scenario of the same name, recorded on 2026-12-21 with podman 5.4.2 on the `reference` profile, twice, and equal under `fixtures diff` (`cmp` also identical) |
| `api/recorded/{agent-self,coordinate,coordinate-cluster,near-node-meta,operator-autopilot,operator-autopilot-health,operator-raft,query,snapshot}.json` | the scenario of the same name, recorded on 2026-12-21 with podman 5.4.2 on the `reference` profile, twice, and equal under `fixtures diff`; routes from the public API docs named in each scenario; `snapshot` restores `wire/rpc/consul-2.1.1/snapshot.snap`; in `query` the step `coord-wait-ext3` was moved before the other two on 2026-12-29, here and in `recorded-server/`, without a new recording: all three reads have the same index |
| `api/recorded-server/*.json` | `TARGET=server api/record.sh`: the scenarios of the same names against `server-1` of the `reference` profile while it leads, recorded on 2026-12-25 with podman 5.4.2, twice, and equal under `fixtures diff` |
| `api/recorded/txn.json`, `api/recorded-server/txn.json` | the scenario `txn`, recorded on 2026-12-31 with podman 5.4.2, twice each, and identical under `cmp`: as `record.sh` does it, on a copy of the profile `reference` with the network 10.92.165.0/24 and a compose project of its own. The 20 steps that `txn` had before are byte for byte those of the recording before |
| `wire/rpc/consul-2.1.1/` | `wire/capture.sh`; its `PROVENANCE` file holds the run's date, image digests (Consul and the dev image running the proxy), the `kiyome-xtask` tag and podman version |
| `wire/rpc-port/consul-2.1.1/` | `wire/capture-rpc-port.sh`; its `PROVENANCE` file holds the same fields as the M3 capture's; `probe-0x55.log` is from `probe55` and carries its image digests in its first line |
| `wire/rpc/consul-2.1.1-phase1/` | `wire/capture.sh phase1`; `PROVENANCE` as for the M3 capture |
| `wire/gossip/consul-2.1.1-{lan-server,lan-client,wan-server}-tags.json` | `/v1/agent/members` (and `?wan=1`) of a private cluster of the image above on the podman network `unsu-gossip` (no published ports; one dc1 server with `-bootstrap-expect=1`, one dc2 server joined over WAN, one dc1 client), recorded on 2026-12-20, twice on separate clusters, normalised copies identical; each file wraps `member`, `normalised` and `source`; `Name` is kept, `Addr` is dropped, the `id` tag is masked (`<node-id>`); steps in `docs/protocol/gossip.md` section 9 |
| `cli/golden/` | `cli/record.sh` on the `reference` profile, recorded on 2026-12-21 with podman 5.4.2, twice from fresh clusters, `diff -r` empty; `info` and `version` differ by design (OQ-03) |
| `cli/agent/` | `cli/record-agent.sh`, recorded on 2026-12-31 on 10.92.208.0/24 and 10.92.218.0/24, twice from fresh clusters, `diff -r` empty |
| `feature-delta/consul-2.1.1.txt` | `feature-delta/probe.sh`, recorded on 2026-12-20; intention IDs in it are random per run |
| `dns/recorded/` | `dns/record.sh` against the `reference` profile (twice, asserting agreement); client image `docker.io/library/python@sha256:b70a7fb3e60ceaf202ec9643be7d05cfddd334840ec58c54cda64242d743e41d`; see `docs/protocol/dns.md` ; `dns/normalise.py` masks `10.89.0.0/16` as the compose network, an assumption: the compose file does not pin the subnet |
