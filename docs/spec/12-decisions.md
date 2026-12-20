# 12 — Decisions & Open Questions

## ADR index

ADRs live in `docs/adr/NNNN-title.md` (MADR format). Several ADRs adopt a ronin ADR; they cite it and record only what differs for Consul.

| ADR | Title | Status |
|---|---|---|
| 0001 | Clean-room two-team process for Consul (D-05) | Accepted (counsel sign-off 2026-12-20, OQ-01) |
| 0002 | openraft for consensus; no mixed Go/Rust server Raft groups (D-03; adopts ronin ADR-0002) | Proposed |
| 0003 | redb for Raft log and agent local state (adopts ronin ADR-0003) | Proposed |
| 0004 | Serf/memberlist: the shared in-house implementation (adopts ronin ADR-0004) | Accepted (LAN pool proven; WAN, keyring, coordinates pending) |
| 0005 | Server-rendered UI: askama + htmx 4 + Tabler, no SPA (D-10; adopts ronin ADR-0005) | Proposed |
| 0006 | Code shared with ronin: which crates, where they live, how they are versioned (D-13) | Accepted (OQ-05, 2026-12-20) |
| 0007 | Envoy API types (generated from `data-plane-api` vs an existing crate) and the ADS server | Accepted (`envoy-types`) |
| 0008 | Coverage gates and tooling (D-09; adopts ronin ADR-0008) | Proposed |
| 0009 | Binary name `unsu`, `CONSUL_*` env compatibility (D-07) | Proposed |
| 0010 | DNS server on `hickory-proto` with an in-house answer builder | Accepted (spike: 107/107 built-form queries normalised-equal (PTR not built), 102/104 byte-equal, 2026-12-20) |
| 0011 | Transparent-proxy traffic redirection: iptables rules as Consul writes them vs native nftables | Proposed (Phase 4) |
| 0012 | Podman dev container is the required toolchain (D-12; adopts ronin ADR-0011) | Proposed |
| 0013 | msgpack codec: the shared go-msgpack codec with a Consul option (adopts ronin ADR-0013) | Accepted (Phase 0 spike: 88 of 88 captured objects byte-identical) |
| 0014 | Domain types generated from the wire schema (MPL v1.16.1 base + 2.1.1 overlay; adopts ronin ADR-0014) | Accepted (Phase 0 spike: every RPC body and snapshot record round-trips) |
| 0015 | Server RPC port multiplexing | Accepted (Phase 0 spike, Raft byte 0x55) |

## Open questions

| ID | Question | Needed by | Proposed default |
|---|---|---|---|
| OQ-01 | Counsel sign-off on the clean-room process for Consul: use of the reference binary for fixtures, running Go suites (`api` tests, consul-k8s acceptance) as black-box CI, AI-assistant use (CR-4), and reuse of ronin's code and team. | Phase 0 end | **Resolved 2026-12-20:** signed off by counsel, covering every point above. Phase 1 is unblocked. |
| OQ-02 | Which tags and directories of the Consul repository are MPL-2.0? Is v1.16.1 the last MPL release? Are `api`, `sdk`, `proto-public`, `envoyextensions`, `troubleshoot` MPL in 2.1.1? Are wire-visible names and `.proto` re-creations acceptable (interface facts)? | Phase 0 | **Resolved 2026-12-20** (`protocol/licenses.md`): last MPL tag v1.16.4 (v1.16.3 unambiguous); v1.16.1 is MPL for root and `agent/structs`; at 2.1.1 only `api`, `sdk`, `proto-public` are MPL-2.0, the rest BUSL-1.1. |
| OQ-03 | Which version should unsu **report** on `/v1/agent/self`, the Serf `build` tag and `unsu version`, since Go agents, consul-k8s and consul-dataplane gate features on it? | Phase 1 | Report `2.1.1` as compat version + separate `unsu` version field |
| OQ-04 | Who forms the protocol team vs implementation team? Can ronin's implementation team move to unsu while ronin's protocol team records Consul? | Phase 0 | Yes; team per product and epic (CR-3) |
| OQ-05 | Mechanism for code shared with ronin (D-13): (a) a shared `kiyome-project` crates repo with neutral names (`kiyome-codec`, `kiyome-gossip`, …), versioned and published to a git registry; (b) a monorepo with both products; (c) git dependencies on ronin's crates. Same question for the dev image and `xtask`. | Phase 0 | **Resolved 2026-12-20:** (a), the shared repo `kiyome-project/kiyome-crates` with neutral crate names; both products pin a version; one dev image for all kiyome projects (ADR-0006). |
| OQ-06 | Should unsu expose **additions** (OpenAPI doc, OTel tracing, `/v1/openapi.json`) by default or behind a flag? | Phase 1 | Behind config flags, off by default (as ronin) |
| OQ-07 | Exact feature delta of Consul 2.0/2.1 vs 1.x that affects scope: removed or still-experimental surfaces (v2 resource API, `consul connect proxy`, legacy intentions API), and the OSS/Enterprise boundary in 2.1 (OIDC auth method, rate-limit modes, `-non-voting-server`, sameness groups). | Phase 0 | Protocol team inventory |
| OQ-08 | CI platform and privileged runners for system tests (iptables, Envoy, kind). | Phase 0 | Same as ronin: GitHub Actions + self-hosted Linux runners under `kiyome-project` |
| OQ-09 | `/v1/internal/*` endpoints: implement all, only those used by ecosystem tools, or none? | Phase 1 | Only those used by ecosystem tools (API-010) |
| OQ-10 | Should the UI show Enterprise-only pages (namespaces, partitions, license) as disabled stubs, or hide them? | Phase 3 | Hide |
| OQ-11 | Documentation site (mdBook?), and shared with ronin? | Phase 5 | One mdBook site per project, linked from the kiyome site |
| OQ-12 | Registry and name of the dev image. | Phase 0 | **Resolved 2026-12-20** with OQ-05: one `ghcr.io/kiyome-project/kiyome-dev` image |
| OQ-13 | Envoy version support: exactly Consul 2.1.1's matrix, or also newer Envoy releases that appear during 2.1.x? | Phase 4 | Consul's matrix; newer versions only after `compat-xds` passes |
| OQ-14 | Priority of Windows client agents (Consul is common on Windows, Nomad less so). | Phase 2 | Phase 5 as planned; revisit after Phase 2 |
