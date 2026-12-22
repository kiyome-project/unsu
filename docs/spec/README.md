# unsu — Specification

**unsu** is a clean-room reimplementation of HashiCorp Consul in Rust: service discovery, health checking, key/value configuration and the service mesh. It is compatible with Consul **2.1.x** at the HTTP API, DNS interface, CLI, agent↔server wire level and the xDS interface that Envoy proxies consume. Its web UI is server-rendered and built with **Tabler** and **htmx 4**. unsu is the second kiyome project after [ronin](https://github.com/kiyome-project/ronin) (Nomad) and shares its process, tooling and protocol-neutral crates.

| | |
|---|---|
| Status | Draft v0.1 (2026-12-20) |
| Owner | René Moser |
| Compatibility baseline | Consul **2.1.1** (latest GA on 2026-12-20, released 2026-12-01), then tracking 2.1.x fix releases |
| License | Apache-2.0 |
| Toolchain | Rust **1.99.0** stable, edition **2024** (same pin as ronin, see [09](09-dependencies.md)) |

## Documents

| # | Document | Contents |
|---|---|---|
| 01 | [Goals & scope](01-goals-scope.md) | Goals, non-goals, feature inventory, platform matrix |
| 02 | [Clean-room process](02-clean-room.md) | Legal guardrails for reimplementing a BUSL-licensed product |
| 03 | [Architecture](03-architecture.md) | Workspace layout, crates shared with ronin, runtime model |
| 04 | [Compatibility](04-compatibility.md) | HTTP API, DNS, CLI, wire protocol, snapshots, xDS, how compatibility is proven |
| 05 | [Server](05-server.md) | Raft (openraft), FSM, state store, catalog, KV, sessions, ACL, Connect CA, config entries, multi-datacenter, peering |
| 06 | [Agent & service mesh](06-agent.md) | Agent lifecycle, anti-entropy, health checks, DNS server, agent cache, proxy configuration, xDS server |
| 07 | [Web UI](07-ui.md) | Tabler + htmx 4 UI, route map, interaction patterns |
| 08 | [Testing & quality](08-testing.md) | Test pyramid, coverage gates, mutation and fuzz testing, compat suites, CI |
| 09 | [Dependencies](09-dependencies.md) | Pinned versions and update policy |
| 10 | [Security & operations](10-security-ops.md) | Threat model, TLS, observability, packaging |
| 11 | [Roadmap](11-roadmap.md) | Phases, milestones, exit criteria |
| 12 | [Decisions & open questions](12-decisions.md) | Decision log (ADR index) and unresolved items |
| 13 | [Development environment](13-dev-environment.md) | Podman dev image, `./dev` wrapper, devcontainer, compose profiles |

## Decisions made so far

| ID | Decision |
|---|---|
| D-01 | **Scope:** Full open-source (non-Enterprise) Consul 2.1.x feature parity. |
| D-02 | **Compatibility:** HTTP API `/v1/*`, DNS interface, CLI commands/flags/output, agent config, the wire protocol (msgpack-RPC, Serf LAN/WAN, the gRPC services agents, dataplanes and peers use) and the xDS configuration Envoy receives. |
| D-03 | **Raft:** Use **openraft** rather than reimplementing hashicorp/raft (as ronin, ADR-0002 there). Go and Rust **servers** cannot share one Raft group. Go **client agents** can join unsu servers, unsu client agents can join Go servers, and Go/unsu **datacenters** can WAN-federate and peer. Servers migrate by snapshot restore. |
| D-04 | **On-disk:** Only `consul snapshot` files are interchangeable with Go Consul. Data dirs are not. |
| D-05 | **Legal:** Clean-room implementation built from public docs, MPL-licensed sources and black-box observation. No BUSL source is read or ported. |
| D-06 | **License:** Apache-2.0. |
| D-07 | **Naming:** The binary is `unsu` with no `consul` alias. `CONSUL_*` environment variables, flags and config keys are still honoured. |
| D-08 | **Platforms:** Linux is the reference for server and agent. CLI and server build for Linux, macOS, Windows. Windows and macOS client agents come in a later phase. |
| D-09 | **Quality gate:** ≥90 % line / ≥80 % branch coverage per crate, enforced in CI, plus mutation testing on critical crates (as ronin). |
| D-10 | **UI:** Tabler (latest release) + htmx (latest 4.x), server-rendered, keeping the Consul UI's `/ui/*` URL structure. Exact versions pinned in `devenv/tools.toml` (2026-12-22). |
| D-11 | **Dependencies:** Use the latest stable versions. Pre-release crates are allowed only with an ADR. Versions move in step with ronin where both use a crate. |
| D-12 | **Dev tooling:** All dev tools run in a pinned Podman image (used by `./dev`, devcontainer and CI). The host needs only Podman. |
| D-13 | **Shared code with ronin:** Protocol-neutral crates (injected clock/RNG/IDs and supervisor, go-msgpack codec, Serf/memberlist, yamux RPC framing, openraft + redb glue, MVCC state-store engine, bexpr filter, test kit, `xtask` gates, dev image) are shared with ronin, not forked. They live in the separate repository `kiyome-project/kiyome-crates` with neutral `kiyome-*` crate names; both products pin a version (OQ-05, ADR-0006). |

## Conventions in this spec

- **MUST / SHOULD / MAY** follow RFC 2119.
- Every requirement has an ID (`API-012`, `DNS-004`, …) so tests can reference it with `// req: DNS-004`. CI produces a requirement→test traceability report (see [08-testing](08-testing.md#4-traceability)).
- "Consul" means HashiCorp Consul 2.1.1. "Reference binary" means the official `consul` 2.1.1 release binary, used **only** as a black box.
- "Agent" means a Consul agent in client mode unless "server" is stated. "Dataplane" means `consul-dataplane` used instead of a client agent.
