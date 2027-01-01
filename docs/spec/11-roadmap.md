# 11 — Roadmap

Each phase ends with exit criteria verified by CI and by traceability reports. Phases overlap. The protocol team runs ahead. Work that ronin already did (shared crates, gates, dev image, fixture recorder) is reused, so unsu's Phase 0 is shorter than ronin's.

## Phase 0 — Foundations
- Legal review of the clean-room process for Consul (OQ-01, signed off 2026-12-20) and the per-directory license inventory of the Consul repository (OQ-02). Team assignment (OQ-04).
- Create the shared repository `kiyome-project/kiyome-crates` (OQ-05, ADR-0006) and move the shared crates, `xtask`, the `./dev` wrapper and the dev image from ronin there, renamed to `kiyome-*`; ronin keeps passing all its gates after the move.
- Repo bootstrap: workspace, toolchain pin, lints, CI with all gates live from day one (coverage gate active on empty crates), `./dev`, devcontainer, compose profiles (`reference` = Consul 2.1.1 servers + agent).
- Protocol team: `protocol/http-api.md` + fixtures for catalog/health/kv/session/agent/status, `dns.md`, `rpc.md` (delta to ronin), `gossip.md` (delta to ronin), `snapshot.md`, `config.md`.
- Spikes (each ends with an ADR): shared codec decodes Consul RPC captures and snapshot records, and the types generated from the wire schema round-trip them (ADR-0014); shared gossip joins a Consul 2.1.1 LAN pool with Consul's tags; DNS server on `hickory-proto`; Envoy protos and an ADS server that a real Envoy accepts; Consul RPC preamble/gRPC-on-RPC-port.
- **Exit:** ADRs 0002–0010, 0012, 0013 and 0014 accepted (0001 already is). A fresh machine with only Podman runs `./dev test` green. CI green with gates. Codec decodes 100 % of captured Consul RPC and snapshot fixtures.
- **Status: exit criteria met (2026-12-20).** Evidence:
  - ADRs 0001–0010 and 0012–0015 accepted ([12](12-decisions.md)). The RPC-port spike added ADR-0015.
  - Fresh-machine check (DEV-011) in ADR-0012: an empty Podman store, a fresh clone of `main`, `./dev test` 9/9 green in 91 s.
  - CI: every `ci` job green on the M6 pull request's final head (run 50691953269) and on `main` after the merge (run 50692302511, `main` c70c1e1). The first `nightly` run on `main` (run 50692311982: image, reference-smoke, mutants) is green.
  - Codec: `unsu-structs` `tests/corpus.rs` round-trips all 88 objects of the M3 corpus `fixtures/wire/rpc/` byte-identically: 43 RPC bodies, 42 snapshot records and 3 headers (ADR-0013, ADR-0014). The M6 captures in `fixtures/wire/rpc-port/` are frame-counted, and their client-to-server msgpack-RPC values decode as generic values in `spikes/rpc-mux` (`replays_rpc_port_captures`); typed decoding of them is Phase 1 work.
  - Traceability: `cargo xtask trace` reports 221 requirements, 3 covered by tests so far.
  - Open questions: all Phase 0 questions (OQ-01, 02, 04, 05, 07, 08, 12) are resolved.

## Phase 1 — Single-datacenter control plane
- structs, state, FSM, openraft cluster, autopilot, catalog, health, KV, sessions, txn, coordinates, prepared queries (single DC), status/operator APIs, blocking queries and consistency modes, snapshot save/restore, DNS core (node/service/query/PTR, `recursors`), CLI core (`members`, `catalog`, `services`, `kv`, `lock`, `operator raft|autopilot`, `snapshot`, `info`, `version`, `validate`).
- **Exit:** `compat-api` ≥ 80 % of scenarios pass for covered routes. `compat-dns` ≥ 90 % for covered lookup forms. SNAP-001 passes. Coverage gates hold.
- **Requirements.** An ID belongs to this phase if its text names something of the first line above (M8-Q11). Each has a test with its tag (`cargo xtask trace`), but for `ARC-2`, `ARC-4`, `ARC-5`, `ARC-8`, `COV-*` and `DEP-*`, which the gates and the review check ([08 §4](08-testing.md#4-traceability)). `API-007`, `BQ-3`, `BQ-4` and `STS-5` are Phase 2, `RFT-007` and `API-011` Phase 5. These are built in part, all others of the phase whole:

  | ID | What is left |
  |---|---|
  | ARC-1 | the client agent: Phase 2 |
  | ARC-2 | ACL evaluation, intentions, discovery chain, xDS and check states come with their phases. That FSM, state, config merging and DNS answers are pure is kept by `xtask layers` and by review |
  | AGT-001 | anti-entropy, checks, gRPC for clients and cloud auto-join: Phase 2; auto-encrypt and auto-config: Phase 3 |
  | AGT-002 | `rejoin_after_leave` and the leave of a client agent: Phase 2 |
  | AGT-004 | `node_id`, `bind_addr`, `advertise_addr`, `advertise_addr_wan` and `client_addr` are built. `node_meta` reaches the catalog with anti-entropy (`crates/unsu-agent/src/sync.rs`). Not built: go-sockaddr templates (refused), the node ID of the host, `translate_wan_addrs` |
  | API-001 | the routes of later phases answer 404 |
  | API-004 | `Age` and `X-Consul-ContentHash` came with Phase 2 (M9, M12); tokens and what ACLs add: Phase 3 |
  | API-006 | nothing any more: the agent cache behind `cached` came with Phase 2 (M12) |
  | API-009 | `/v1/agent/metrics`: 404, Phase 2 with the other routes of the agent |
  | CAT-001 | anti-entropy: Phase 2. Registrations of Go agents over RPC are taken |
  | CLI-001 | the other commands say what they wait for |
  | CLI-002, CLI-003 | for the commands that are there |
  | DNS-001 | `connect`, `ingress`, `virtual` and the names of peers: Phase 4 |
  | DNS-003, DNSS-002 | nothing any more: `use_cache` and `cache_max_age` came with Phase 2 (M12) |
  | DNS-006 | what depends on ACLs: Phase 3, as DNS-005 |
  | FSM-1 | the entries of ACLs, config entries, the CA and peering come with their phases; their records are kept (FSM-3) |
  | PQ-001 | ACLs: Phase 3; failover to other datacenters and to peers: Phase 4 |
  | RFT-004 | `retry_join_wan`: Phase 4 |
  | SEC-001 | gRPC, and a reload of certificates: Phase 2; auto-encrypt: Phase 3 |
  | SEC-002 | rotation with `keyring`: Phase 2 |
  | SEC-005 | checks and remote exec: Phase 2 |
  | SEC-009, DNSS-004 | targets for DNS queries, replies of recursors and HTTP bodies. Those of the other parsers, and the campaign: Phase 5 |
  | SNAP-003 | `snapshot decode` waits for a recording |
  | STS-2 | the tables of ACLs, config entries, intentions, peering and the CA come with their phases |
  | WIRE-001 | tokens: Phase 3; leaf certificates and proxies: Phase 4 |
  | WIRE-002, WIRE-003 | only gossip is tested: Phase 2 and Phase 4 |
  | WIRE-006 | auto-encrypt: Phase 3 |
  | WIRE-007 | the types of this phase |
- **Status: exit criteria met (2026-12-30).** Evidence, all but the trial on `main` 540705b: `ci` run 52815085144 and `nightly` run 52815091314 (one mutants shard ran again, as its first machine was too slow for the time limit).
  - `compat-api`: 16 of 20 scenarios pass (80 %). The other four are listed with their reasons: the agent's own services, its cache, the WAN pool, and unsu's own version.
  - `compat-dns`: 427 of 431 recorded queries agree (99 %). `compat-cli`: 158 of 166 cases agree (95 %); 23 more wait for later phases.
  - SNAP-001: a Consul snapshot restores into unsu, and its tests pass. `compat-snapshot` takes two recorded archives from Consul to unsu and back to a real Consul: 883 of 889 answers agree (SNAP-004).
  - Tests: 2128 of 2128 pass, 14 are skipped: they need a running Consul, or they measure. Pools with Consul 2.1.1 are green: `gossip-interop` and `mixed-interop`.
  - Coverage: every crate with code passes its gate. `unsu-server`, the largest, has 97.8 % of the lines and 87.8 % of the branches (gate 90/80); `unsu-state`, `unsu-fsm` and `unsu-dns` have at least 98.1 and 92.3 % (gate 95/90). The mutation score is 97.1 % (gate 85 %).
  - A fresh clone with an empty target volume runs `./dev test` green, 2128 of 2128 in 22 minutes.
  - Traceability: `cargo xtask trace` reports 221 requirements, 71 covered by tests; the table above says what is left of those of this phase.
  - Trial, on 0724c02: it was operated from [operating.md](../operating.md) alone: three servers, Consul client agents, each server stopped, killed and frozen in turn, a backup, a restore and the way back to Consul. No acknowledged write of 2752 was lost. The one severe fault it found (a leader that restarted removed client agents) is fixed in 540705b.
  - Known limits: no ACLs before Phase 3, so whoever reaches a port can read and change everything. After the loss of a leader there are 17 to 20 s without writes (Consul: 10 to 14.5 s). Not for production.
  - Open questions: OQ-03, OQ-06 and OQ-09 are resolved.

## Phase 2 — Agents + mixed clusters
- Client agent: local state, anti-entropy, all check types but OS services, agent cache, streaming backend, DNS on agents, events, watches, `exec`, `maint`, `reload`, cloud auto-join (aws, azure, gce, k8s), gossip keyring. The agent cache serves the HTTP API and DNS; its entries for proxies (CA roots, leaf certificates, discovery chains, intentions) are Phase 4, what a token may see of it is Phase 3.
- Wire compatibility: Go agents → unsu servers and unsu agents → Go servers (WIRE-001/002).
- **Exit:** mixed-cluster suite green. Crash-restart suite green. Go `api` SDK suite ≥ 70 % pass. consul-template and envconsul suites green for KV and catalog.

## Phase 3 — ACL, UI, TLS automation
- Full ACL incl. roles, identities, templated policies, auth methods (kubernetes, jwt, aws-iam), token replication preparation, `login`/`logout`, auto-encrypt, auto-config, `tls` helper commands.
- Web UI (all routes in 07 except mesh-specific views) + Playwright/axe suites.
- **Exit:** ACL matrix 100 % (HTTP, DNS, RPC). UI E2E green with zero axe violations. Terraform provider suite green for non-mesh resources.

## Phase 4 — Service mesh, multi-datacenter, ecosystem
- Connect CA (built-in, Vault, AWS PCA), leaf certificates, intentions, all OSS config entries, discovery chain, proxycfg, xDS for sidecars and all gateway kinds, Envoy extensions, `connect envoy`, transparent proxy, consul-dataplane gRPC services.
- WAN federation (Serf WAN and via mesh gateways), ACL/config-entry/CA replication, cluster peering, prepared-query failover across DCs and peers.
- Mesh UI views (intentions, routing, topology, peers).
- **Exit:** all compat suites ≥ 98 %, `compat-xds` traffic suite 100 %. Terraform provider, consul-template, consul-k8s (kind), Nomad and ronin Connect suites green. Migration playbook (04 §8) validated end-to-end, including a mixed Go/unsu multi-DC setup.

## Phase 5 — Hardening & GA
- Performance NFRs, chaos/linearizability suites, security review/pentest, fuzzing campaign, docs site, packaging. Windows and macOS client agents (no transparent proxy).
- Load spread evenly: subscriptions of agents after a rolling restart (the server that came back last has none), and the reads of all agents at the same moment after a restore.
- Checks of OS services: systemd on Linux, the service manager on Windows (decided by the owner on 2026-12-31).
- A rate for new subscriptions of one address, and refusals of them that end no connection when the message of the call comes late ([operating](../operating.md): `its client asked too much`).
- **Exit (1.0 GA):** 100 % of MUST requirements traced to passing tests. NFR-1…8 met. No open P0/P1 issues. External security audit closed.

## Tracking the baseline
After GA, every Consul 2.1.x fix release is triaged within 2 weeks. The protocol team records behavioural deltas in fixtures, and the implementation follows. A new minor baseline (e.g. 2.2) is a new mini-phase with its own ADR. Supported Envoy versions follow Consul's matrix for the baseline.
