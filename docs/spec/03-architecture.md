# 03 — Architecture

## 1. Principles

- **ARC-1** One Cargo workspace producing **one binary** (`unsu`) that runs as CLI, server agent, client agent or dev agent (`unsu agent -dev`), like Consul.
- **ARC-2** **Functional core, imperative shell.** The FSM, ACL evaluation, intention evaluation, discovery-chain compilation, xDS resource generation, DNS answer building, check state transitions and config merging are pure, synchronous and deterministic. I/O (network, disk, OS, clocks, randomness) sits behind traits injected at the edges.
- **ARC-3** Async runtime: **tokio** (multi-threaded). Blocking OS work goes through `spawn_blocking` or a dedicated thread. No other runtime.
- **ARC-4** No `unsafe` outside `unsu-sys` (OS bindings). Every `unsafe` block carries a `// SAFETY:` comment and is covered by a test, including Miri where feasible.
- **ARC-5** Errors: `thiserror` in libraries, `anyhow` only in the binary crate. Any error that reaches the API maps to Consul's HTTP status + body (see [04](04-compatibility.md)).
- **ARC-6** No panics on input paths. Crates enable `clippy::unwrap_used`, `expect_used`, `panic`, `indexing_slicing` as `deny` outside tests.
- **ARC-7** Time, randomness, and IDs come through injected `Clock`, `Rng`, `IdGen` traits (from the shared core crate) so tests and simulation are deterministic.
- **ARC-8** **Share, don't fork** (D-13). Code that is the same for Nomad and Consul (Go wire formats, HashiCorp gossip, Raft glue, MVCC store engine, bexpr, test kit, gates) lives in shared crates. unsu-specific crates never copy shared code; a gap in a shared crate is fixed there.

## 2. Workspace layout

```
unsu/
├─ Cargo.toml                      # [workspace], lints, profiles, shared deps
├─ dev                             # Podman wrapper script (see 13)
├─ devenv/                         # Containerfile or shared-image reference, image.lock, compose.yaml, tests
├─ .devcontainer/                  # devcontainer.json (same image digest)
├─ rust-toolchain.toml             # channel = "1.99.0" (same as ronin)
├─ crates/
│  ├─ unsu/                        # bin: argument dispatch, and the agent's runner (config, log, sockets, signals, exit code; M4d-Q105)
│  ├─ unsu-structs/                # domain model: Node, Service, Check, KV entry, Session, ACL objects,
│  │                               #   config entries, CA roots, intentions; generated from docs/protocol/schema (ADR-0014)
│  ├─ unsu-rpc/                    # Consul RPC port: preamble, mux/TLS, msgpack-RPC endpoints, forwarding (on shared framing)
│  ├─ unsu-fsm/                    # Raft log apply: message types → state mutations; snapshot encode/decode (Consul-compatible)
│  ├─ unsu-state/                  # Consul tables and indexes on the shared MVCC engine; watch sets; tombstones
│  ├─ unsu-server/                 # leader loops, endpoints, autopilot, replication, federation states, rate limits
│  ├─ unsu-acl/                    # rules parse/compile/evaluate, tokens, roles, identities, templated policies, auth methods
│  ├─ unsu-connect/                # pure: CA, leaf signing, SPIFFE IDs, intention evaluation
│  ├─ unsu-ca/                     # CA providers: built-in, Vault, AWS Private CA; rotation, cross-signing
│  ├─ unsu-discochain/             # pure: config entries → compiled discovery chain
│  ├─ unsu-xds/                    # pure: proxy snapshot → Envoy resources; ADS/delta server (tonic); extensions
│  ├─ unsu-grpc/                   # public gRPC services: dataplane, server discovery, ACL, Connect CA, Subscribe, peering
│  ├─ unsu-peering/                # peering tokens, establishment, replication stream, imported catalog
│  ├─ unsu-agent/                  # agent: local state, anti-entropy, agent cache, proxycfg, watches, events, auto-encrypt/config
│  ├─ unsu-checks/                 # check runners: http, tcp, udp, grpc, h2ping, script, docker, ttl, alias, os-service
│  ├─ unsu-dns/                    # DNS server: query parsing, pure answer builder, recursors
│  ├─ unsu-discover/               # cloud auto-join providers (aws, azure, gce, k8s, …)
│  ├─ unsu-sys/                    # OS glue: iptables/nftables redirect for transparent proxy, OS service checks
│  ├─ unsu-http/                   # axum router: /v1 API, blocking queries, consistency modes, auth, compression
│  ├─ unsu-ui/                     # axum routes for /ui: askama templates, htmx 4, vendored Tabler assets
│  ├─ unsu-api/                    # Rust API client (mirror of Go `api` pkg), used by CLI + tests
│  ├─ unsu-cli/                    # all `unsu` subcommands; output formatting compatible with Consul
│  ├─ unsu-config/                 # agent HCL/JSON config parsing, merging, validation, reload
│  ├─ unsu-telemetry/              # metrics (Consul-compatible names), tracing, OTel export
│  └─ unsu-testkit/                # test-only: Consul fixtures, in-process cluster harness (on the shared test kit)
├─ tests/                          # cross-crate integration & compat suites (see 08)
├─ fixtures/                       # protocol team outputs (api/, dns/, wire/, xds/, cli/, snapshot/)
├─ ui/                             # vendored front-end assets + Playwright tests (no bundler)
├─ xtask/                          # thin wrapper over the shared xtask: layers, coverage-gate, exemptions, trace, similarity
├─ coverage.toml                   # coverage thresholds (COV-2/3); coverage-baseline.json (COV-5)
├─ bench/                          # criterion/divan benches + cluster-scale benchmarks
├─ fuzz/                           # cargo-fuzz targets
└─ docs/ (spec, protocol, adr)
```

### 2.1 Shared crates (D-13, ARC-8)

| Shared crate (kiyome-crates) | Used by unsu for |
|---|---|
| `kiyome-core` | `Clock`/`Rng`/`IdGen`, task supervisor |
| `kiyome-codec` | go-msgpack encoding for RPC bodies, Raft log entries, snapshots (Consul's settings are diffed in `protocol/rpc.md`) |
| `kiyome-raft` | openraft + redb log store + stream transport |
| `kiyome-state` | MVCC store engine on `imbl`: snapshots, transactions, table and key indexes, watch sets (STS-1, STS-3); unsu's tables live in `unsu-state` |
| `kiyome-gotypes`, `kiyome-bexpr` | Go-compatible value types; go-bexpr filter grammar and evaluation |
| `kiyome-testkit`, `kiyome-xtask`, dev image | fake clock, in-memory network, turmoil harness, quality gates |
| gossip (memberlist + Serf), rpc (framing: preamble dispatch, yamux, TLS upgrade, msgpack-RPC) | future shared crates, written from unsu's spikes in Phase 1 M4 |
| `ronin-consul` (inverse direction) | ronin's Consul client is tested against unsu as one more consumer (G-1) |

The shared crates live in the separate repository `kiyome-project/kiyome-crates` with product-neutral names; ronin and unsu each pin a version (OQ-05, ADR-0006). unsu does not start crates that duplicate the table above, including the future ones.

Dependency direction: `{shared core, codec, filter}` ← `structs` ← `{state, acl, connect, discochain, dns(answer builder)}` ← `{fsm, rpc, raft, xds}` ← `{server, checks, grpc, peering, ca}` ← `agent` ← `{http, dns, ui}` ← `unsu`. `unsu-connect`, `unsu-discochain`, `unsu-acl` and the `unsu-xds` resource generator MUST NOT depend on tokio or any I/O crate. CI enforces this with `cargo xtask layers` (map in `xtask/layers.toml`).

## 3. Process model

```
                ┌────────────────────────── unsu agent ──────────────────────────┐
 HTTP  :8500 ─▶ │ unsu-http / unsu-ui ──▶ endpoints ──▶ (forward | local | cache)  │
 HTTPS :8501 ─▶ │                                                                  │
 gRPC  :8502 ─▶ │ unsu-grpc / unsu-xds ──▶ xDS (Envoy), dataplane, peering         │
 gRPC  :8503 ─▶ │   (TLS)                                                          │
 DNS   :8600 ─▶ │ unsu-dns ──▶ catalog reads (local cache / RPC to servers)        │
 RPC   :8300 ─▶ │ unsu-rpc (preamble → mux/TLS/raft/gRPC) ──▶ endpoints            │
 Serf  :8301 ◀▶ │ gossip LAN ──▶ membership, serfHealth, events, coordinates      │
 Serf  :8302 ◀▶ │ gossip WAN (servers) ──▶ datacenter routing                      │
                │                                                                  │
                │  SERVER: openraft ─▶ FSM ─▶ StateStore (MVCC) ─▶ watchers          │
                │          leader: reconcile, sessions, tombstones, CA, replication │
                │  AGENT:  local state ─▶ anti-entropy ─▶ catalog                    │
                │          checks ─▶ status ─▶ anti-entropy; proxycfg ─▶ xDS        │
                └──────────────────────────────────────────────────────────────────┘
```

- Ports, defaults and config keys are the same as Consul (8300/8301/8302/8500/8501/8502/8503/8600).
- Each long-running subsystem is a tokio task under the shared **supervisor** with structured cancellation. Shutdown is ordered and tested (leave, deregister per `leave_on_terminate`).
- **Leadership-scoped** subsystems start and stop on openraft leadership-change notifications. One test covers each transition.

## 4. State store

- **STS-1** Immutable snapshots via persistent maps (shared engine). Readers get a consistent `Snapshot` at index N without locks.
- **STS-2** Tables and secondary indexes mirror Consul's queryable surface (nodes, services by name/tag/kind/connect, checks by node/service/state, KV by key prefix, sessions by node, ACL objects, config entries by kind/name, intentions, coordinates, prepared queries, peerings, federation states, CA roots, virtual IPs).
- **STS-3** **Watch sets.** Each table/index key has a notifier. Blocking queries register interest and wake on change or timeout, with Consul's per-table and per-key index semantics (see [04](04-compatibility.md#blocking-queries)).
- **STS-4** KV deletes leave **tombstones** so blocking queries on deleted prefixes see a higher index. Tombstones are reaped by the leader after `tombstone_gc` (FSM message, as in Consul).
- **STS-5** An **event publisher** turns committed changes into topic events (service health, mesh config) for the streaming backend (`Subscribe` gRPC) and for UI live updates.

## 5. Persistence

| Data | Engine | Notes |
|---|---|---|
| Raft log + vote + membership | `redb` 4.x (shared raft crate) | Fsync policy configurable. |
| Raft snapshots | files under `data_dir/raft/snapshots` | Internal format = Consul-compatible snapshot (D-04), so `snapshot save` is a copy plus metadata. |
| Agent local state (services, checks, proxy registrations, ACL token persistence, check status) | `redb` 4.x | Schema-versioned. Restored on restart so checks keep their last status. |
| Serf snapshots (`serf/local.snapshot`, `serf/remote.snapshot`) | shared gossip crate | Format is unsu-internal. |
| Built-in CA private keys | in Raft state, as in Consul | Readable only through ACL-protected RPCs. Snapshots contain them unencrypted, as in Consul OSS, so snapshot files are secrets (SEC-004). |

## 6. Configuration

`unsu-config` parses the agent HCL/JSON config with the same keys as Consul (`server`, `bootstrap_expect`, `retry_join`, `acl {}`, `tls {}`, `ports {}`, `addresses {}`, `dns_config {}`, `connect {}`, `ui_config {}`, `telemetry {}`, `limits {}`, `performance {}`, `service {}`/`services []`, `check {}`/`checks []`, `watches []`, `auto_encrypt {}`, `auto_config {}`, …). Multiple `-config-file`/`-config-dir` sources and `-hcl` fragments merge with Consul's precedence rules. go-sockaddr templates in address fields are evaluated (a small in-house evaluator, spec in `protocol/config.md`). `SIGHUP` and `PUT /v1/agent/reload` reload the reloadable subset. Unknown keys produce the same warning/error behaviour as Consul.
