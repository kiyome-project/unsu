# 12 — Decisions & Open Questions

## ADR index

ADRs live in `docs/adr/NNNN-title.md` (MADR format). Several ADRs adopt a ronin ADR; they cite it and record only what differs for Consul.

| ADR | Title | Status |
|---|---|---|
| 0001 | Clean-room two-team process for Consul | Accepted (counsel sign-off 2026-12-20, OQ-01) |
| 0002 | openraft for consensus | Accepted (adopts ronin ADR-0002, 2026-12-20) |
| 0003 | redb for Raft log and agent local state | Accepted (adopts ronin ADR-0003, 2026-12-20) |
| 0004 | Serf/memberlist: the shared implementation | Accepted (LAN pool, plaintext and encrypted); WAN pool, keyring and coordinates still to prove |
| 0005 | Server-rendered UI with askama, htmx 4 and Tabler | Accepted (adopts ronin ADR-0005, 2026-12-20) |
| 0006 | Code shared with ronin | Accepted (OQ-05, 2026-12-20) |
| 0007 | Envoy API types and the ADS server | Accepted (2026-12-20) |
| 0008 | Coverage gates and tooling | Accepted (adopts ronin ADR-0008, 2026-12-20) |
| 0009 | Binary name unsu with CONSUL_* compatibility | Accepted (adopts ronin ADR-0009, 2026-12-20) |
| 0010 | DNS server on hickory-proto | Accepted (2026-12-20, spike result) |
| 0011 | Transparent-proxy traffic redirection | Proposed (decide in Phase 4) |
| 0012 | Podman dev container is the required toolchain | Accepted (adopts ronin ADR-0011, 2026-12-20) |
| 0013 | msgpack codec | Accepted (Phase 0 spike, 2026-12-20) |
| 0014 | Domain types generated from the wire schema | Accepted (Phase 0 spike with ADR-0013, 2026-12-20) |
| 0015 | Server RPC port multiplexing | Accepted (2026-12-20, spike result) |

## Open questions

| ID | Question | Needed by | Proposed default |
|---|---|---|---|
| OQ-01 | Counsel sign-off on the clean-room process for Consul: use of the reference binary for fixtures, running Go suites (`api` tests, consul-k8s acceptance) as black-box CI, AI-assistant use (CR-4), and reuse of ronin's code and team. | Phase 0 end | **Resolved 2026-12-20:** signed off by counsel, covering every point above. Phase 1 is unblocked. |
| OQ-02 | Which tags and directories of the Consul repository are MPL-2.0? Is v1.16.1 the last MPL release? Are `api`, `sdk`, `proto-public`, `envoyextensions`, `troubleshoot` MPL in 2.1.1? Are wire-visible names and `.proto` re-creations acceptable (interface facts)? | Phase 0 | **Resolved 2026-12-20** (`protocol/licenses.md`): last MPL tag v1.16.4 (v1.16.3 unambiguous); v1.16.1 is MPL for root and `agent/structs`; at 2.1.1 only `api`, `sdk`, `proto-public` are MPL-2.0, the rest BUSL-1.1. |
| OQ-03 | Which version should unsu **report** on `/v1/agent/self`, the Serf `build` tag and `unsu version`, since Go agents, consul-k8s and consul-dataplane gate features on it? | Phase 1 | **Resolved 2026-12-30:** `2.1.1` in the Serf tag `build`, on `/v1/agent/self` and in `unsu version`; unsu's own version stands beside it, as `Config.unsu` and `UnsuVersion`. |
| OQ-04 | Who forms the protocol team vs implementation team? Can ronin's implementation team move to unsu while ronin's protocol team records Consul? | Phase 0 | **Resolved 2026-12-20:** team per product and epic (CR-3). In Phase 0 the protocol team (M3, M4, M6 Task 1) and the implementation team (M5, M6 Task 2) worked from separate inputs as the M3–M6 plans record. |
| OQ-05 | Mechanism for code shared with ronin (D-13): (a) a shared `kiyome-project` crates repo with neutral names (`kiyome-codec`, `kiyome-gossip`, …), versioned and published to a git registry; (b) a monorepo with both products; (c) git dependencies on ronin's crates. Same question for the dev image and `xtask`. | Phase 0 | **Resolved 2026-12-20:** (a), the shared repo `kiyome-project/kiyome-crates` with neutral crate names; both products pin a version; one dev image for all kiyome projects (ADR-0006). |
| OQ-06 | Should unsu expose **additions** (OpenAPI doc, OTel tracing, `/v1/openapi.json`) by default or behind a flag? | Phase 1 | **Resolved 2026-12-30:** behind config keys that are off by default. There is no such addition yet; API-011 (OpenAPI) is Phase 5. |
| OQ-07 | Exact feature delta of Consul 2.0/2.1 vs 1.x that affects scope: removed or still-experimental surfaces (v2 resource API, `consul connect proxy`, legacy intentions API), and the OSS/Enterprise boundary in 2.1 (OIDC auth method, rate-limit modes, `-non-voting-server`, sameness groups). | Phase 0 | **Resolved 2026-12-20:** inventory in `protocol/feature-delta.md` (M6 Task 1); its "Consequences for unsu's spec" list feeds Phase 1 planning. |
| OQ-08 | CI platform and privileged runners for system tests (iptables, Envoy, kind). | Phase 0 | **Resolved 2026-12-20:** GitHub Actions on GitHub-hosted runners for every PR gate (Phase 0); self-hosted Linux runners under kiyome-project are added with the first privileged system test (iptables, Envoy, kind). |
| OQ-09 | `/v1/internal/*` endpoints: implement all, only those used by ecosystem tools, or none? | Phase 1 | **Resolved 2026-12-21** (`protocol/http-api.md` section 8): only those used by ecosystem tools (API-010). The inventory of consul-template, envconsul, the Terraform `consul` provider, consul-k8s and the Go `api` package at v2.1.1 finds one route, `PUT /v1/internal/service-virtual-ip` (consul-k8s); implement it, every other `/v1/internal/*` route returns 404. |
| OQ-10 | Should the UI show Enterprise-only pages (namespaces, partitions, license) as disabled stubs, or hide them? | Phase 3 | Hide |
| OQ-11 | Documentation site (mdBook?), and shared with ronin? | Phase 5 | One mdBook site per project, linked from the kiyome site |
| OQ-12 | Registry and name of the dev image. | Phase 0 | **Resolved 2026-12-20** with OQ-05: one `ghcr.io/kiyome-project/kiyome-dev` image |
| OQ-13 | Envoy version support: exactly Consul 2.1.1's matrix, or also newer Envoy releases that appear during 2.1.x? | Phase 4 | Consul's matrix; newer versions only after `compat-xds` passes |
| OQ-14 | Priority of Windows client agents (Consul is common on Windows, Nomad less so). | Phase 2 | Phase 5 as planned; revisit after Phase 2 |
