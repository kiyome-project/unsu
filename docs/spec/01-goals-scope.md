# 01 — Goals & Scope

## 1. Goals

| ID | Goal |
|---|---|
| G-1 | Existing Consul users can point their tools (Go `api` SDK, `consul` CLI, Terraform `consul` provider, consul-template, envconsul, consul-k8s, consul-dataplane, consul-esm, Nomad and ronin, Vault's Consul integrations, Traefik/Fabio, Prometheus `consul_sd`) at unsu without changing them. |
| G-2 | DNS clients receive equivalent answers for the same catalog, and existing agent configuration files load unchanged. |
| G-3 | Existing Go Consul **client agents** can join unsu servers, and unsu agents can join Go servers. Go and unsu datacenters federate and peer. This enables a rolling migration of the fleet. |
| G-4 | Envoy proxies (sidecars and gateways) receive configuration from unsu that produces the same traffic behaviour as Consul's: routing, load balancing, mTLS identities and intention enforcement. |
| G-5 | Memory safety, predictable latency (no GC pauses), and a smaller resource footprint than Go Consul (targets in §5). |
| G-6 | Every line is tested. Coverage is measured and gated on every PR. |
| G-7 | A fast, accessible, server-rendered UI with no SPA build chain. |

## 2. Non-goals

| ID | Non-goal |
|---|---|
| NG-1 | Consul **Enterprise** features: namespaces, admin partitions, sameness groups, network segments, network areas, redundancy zones, read replicas (non-voting scale-out), automated upgrades, audit logging, snapshot agent, Sentinel policies, licensing, FIPS builds, and the OIDC auth method if it is still Enterprise-only in 2.1 (OQ-07). The API returns the same error Go OSS Consul returns for these. Enterprise-only query parameters (`ns`, `partition`, `sg`) behave as on OSS. |
| NG-2 | Mixed Go/Rust **server** Raft groups (consequence of D-03). |
| NG-3 | Reading or writing a Go Consul `data_dir` (raft BoltDB/WAL, agent local state, checks/services persistence files). |
| NG-4 | Byte-identical log output. Log *fields* are compatible where documented. Free-text messages are not. |
| NG-5 | Bundling HashiCorp trademarks, logos or UI assets. |
| NG-6 | Reimplementing separate products: consul-k8s, consul-dataplane, consul-template, consul-esm, Envoy. unsu works with their current releases (G-1). |
| NG-7 | HCP integrations (the `cloud {}` block, HCP Consul Central link, HCP-managed observability). The config block is accepted and ignored with a warning. |
| NG-8 | Experimental surfaces that Consul 2.1 does not ship as GA (e.g. the v2 resource API / catalog v2, if still experimental or removed). *Confirm during protocol capture (OQ-07).* |

## 3. Feature inventory (OSS parity)

The **protocol team** (see [02](02-clean-room.md)) MUST confirm this inventory against the public Consul 2.1.1 documentation before Phase 1. Each row becomes an epic.

### 3.1 Catalog & discovery
- Nodes, services, service instances: tags, meta, tagged addresses, weights, `enable_tag_override`, socket paths, `kind` (typical, connect-proxy, mesh/ingress/terminating/api gateway).
- `/v1/catalog/*`, `/v1/health/*` (incl. `passing`, `near`, `node-meta`, `tag`, `filter`), `/v1/agent/service*`.
- Network coordinates (Vivaldi): agent updates, `/v1/coordinate/*`, `?near=` sorting, `consul rtt`.
- Prepared queries: failover (nearest N, explicit datacenters, peers), templates (`name_prefix_match`, regexp), `/v1/query/*`, DNS `.query.consul`.
- Virtual IPs for transparent proxy, `/v1/catalog/gateway-services`, `/v1/catalog/connect/:service`.

### 3.2 Health checking
- Check types: HTTP(S), TCP, UDP, gRPC, H2PING, script (`args`), Docker, TTL, alias, OS service (Phase 5).
- Statuses and transitions: `success_before_passing`, `failures_before_warning`, `failures_before_critical`, `deregister_critical_service_after`, output truncation, `status` on registration.
- Node and service maintenance mode. Serf health (`serfHealth`) as the implicit node check.

### 3.3 Key/value & coordination
- KV: flags, `cas`, `acquire`/`release`, `recurse`, `keys` + `separator`, `raw`, size limits, tombstones and `tombstone_gc`.
- Sessions: TTL, `behavior` (release/delete), `lock-delay`, node and service checks, renew, `/v1/session/*`. `consul lock` (locks and semaphores).
- Transactions `/v1/txn` (KV, node, service, check, session operations).
- User events (`consul event`, `/v1/event/*`) over Serf, and watches (`consul watch`, agent `watches` config with script/HTTP handlers).
- Remote exec (`consul exec`), disabled by default as in Consul.

### 3.4 Server
- Raft cluster (openraft), autopilot: server health, dead-server cleanup, `/v1/operator/autopilot/{configuration,health,state}`.
- Leader routines: Serf-member→catalog reconciliation, session TTL timers, KV tombstone GC, ACL token expiry reaping, CA root rotation and leaf-signing rate limits, config-entry and intention replication, federation states, peering streams, coordinate batching, usage metrics (`/v1/operator/usage`).
- Request rate limiting (`limits.request_limits`, read/write modes) as far as it is OSS.
- Multi-datacenter: Serf WAN, request forwarding by `dc`, primary datacenter, ACL and config-entry replication, WAN federation via mesh gateways.
- Cluster peering: peering tokens, establishment and stream over gRPC, `exported-services`, imported services, mesh gateway peering mode, `/v1/peering*`.
- Operator APIs: raft (list-peers, remove-peer, transfer-leader), autopilot, keyring (Serf queries), snapshot save/restore, `/v1/agent/self`, `/v1/agent/members`, `/v1/status/{leader,peers}`, metrics.

### 3.5 ACL
- Tokens (local/global, expiry), policies (HCL/JSON rules: `acl`, `agent(_prefix)`, `event(_prefix)`, `identity(_prefix)`, `key(_prefix)`, `keyring`, `mesh`, `node(_prefix)`, `operator`, `peering`, `query(_prefix)`, `service(_prefix)`, `session(_prefix)`), roles, service identities, node identities, templated policies.
- Bootstrap (incl. reset index file), `default_policy`, `down_policy`, `enable_token_persistence`, agent token API, token replication.
- Auth methods: `kubernetes`, `jwt` (static keys / JWKS / OIDC discovery), `aws-iam`; binding rules with selector + bind type (service, node, role, policy, templated-policy); `consul login`/`logout`.

### 3.6 Service mesh (Connect)
- CA providers: built-in (`consul`), Vault, AWS Private CA. Root rotation with cross-signing, intermediate rotation, leaf certificates with SPIFFE IDs, `/v1/connect/ca/*`, `/v1/agent/connect/ca/*`.
- Intentions: L4 allow/deny, L7 permissions (path, header, method), JWT requirements, precedence, `/v1/connect/intentions*`, `/v1/agent/connect/authorize`.
- Config entries: `proxy-defaults`, `service-defaults`, `service-router`, `service-splitter`, `service-resolver`, `service-intentions`, `mesh`, `exported-services`, `ingress-gateway`, `terminating-gateway`, `api-gateway`, `http-route`, `tcp-route`, `inline-certificate`, `file-system-certificate`, `jwt-provider`, plus any further OSS kinds the inventory finds. `/v1/config/*`, `consul config`.
- Discovery chain compilation (`/v1/discovery-chain/:service`): routing, splitting, resolution, failover, redirects, subsets, load-balancer policies.
- xDS server (ADS, state-of-the-world and delta) for Envoy sidecars and mesh/ingress/terminating/API gateways. Envoy extensions (`builtin/lua`, `builtin/wasm`, `builtin/ext-authz`, `builtin/otel-access-logging`, `builtin/property-override`, AWS Lambda), escape-hatch overrides.
- `consul connect envoy` (bootstrap generation and exec), transparent proxy (`consul connect redirect-traffic`), exposed paths, `consul connect proxy` if still shipped (OQ-07), `consul troubleshoot`.
- consul-dataplane support: the public gRPC services it uses (dataplane, server discovery, ACL login, Connect CA, xDS).

### 3.7 Agent
- Client and server agents, HCL/JSON config with Consul's merge rules, `consul validate`, reload (SIGHUP, `/v1/agent/reload`).
- Local services and checks API, anti-entropy sync, service/check definitions from config files, `check_update_interval`.
- Agent cache and `?cached` queries, streaming backend for health queries (`use_streaming_backend`).
- `retry_join` with cloud auto-join providers, `auto_encrypt`, `auto_config`, gossip keyring, `leave_on_terminate`, `skip_leave_on_interrupt`, `rejoin_after_leave`.
- DNS server (see §3.1 and [04 §2](04-compatibility.md#2-dns-interface)), `recursors`, `alt_domain`.
- Tooling commands: `keygen`, `tls ca|cert create`, `debug`, `monitor`, `info`, `members`, `join`, `leave`, `force-leave`, `maint`, `snapshot save|restore|inspect|decode`.

### 3.8 Interfaces
- HTTP API `/v1/*`, DNS, public gRPC (xDS, dataplane, peering), CLI, web UI, Prometheus/statsd/dogstatsd metrics, OpenTelemetry tracing (an unsu addition).

## 4. Platform matrix

| Component | Linux x86_64 | Linux aarch64 | macOS aarch64 | Windows x86_64 |
|---|---|---|---|---|
| CLI | Phase 1 | Phase 1 | Phase 1 | Phase 1 |
| Server | Phase 1 | Phase 1 | Phase 1 (dev only) | Phase 5 |
| Client agent | Phase 2 (reference) | Phase 2 | Phase 5 | Phase 5 (no transparent proxy) |

Transparent proxy and `redirect-traffic` are Linux-only, as in Consul. Script and Docker checks need a Linux, macOS or Windows host with the respective runtime; OS service checks use systemd on Linux and the service manager on Windows, both from Phase 5 on.

## 5. Non-functional targets

| ID | Target | Measured by |
|---|---|---|
| NFR-1 | Server idle RSS ≤ 60 % of Go Consul 2.1.1 for the same state (5k nodes, 50k service instances, 100k KV keys, 2k config entries). | `bench/state-footprint` |
| NFR-2 | KV and catalog write throughput ≥ Go Consul on the same 3-server cluster and disks. | `bench/writes` |
| NFR-3 | p99 blocking-query wake latency ≤ 50 ms at 10k concurrent watchers (index- and hash-based). | `bench/blocking` |
| NFR-4 | DNS: ≥ Go Consul QPS for `.service.consul` lookups on one agent, p99 ≤ 2 ms without recursion. | `bench/dns` |
| NFR-5 | xDS: after an endpoint change, 1k connected Envoys receive the update with p99 ≤ Go Consul's. | `bench/xds-fanout` |
| NFR-6 | Client agent idle RSS ≤ 30 MiB with 10 services and 20 checks. | `bench/agent-idle` |
| NFR-7 | UI pages: server render ≤ 50 ms p95 at 10k services. First contentful paint ≤ 1 s on a 3G-fast profile. | Playwright perf suite |
| NFR-8 | Leader failover ≤ Go Consul's for an equivalent 3-server cluster (target < 3 s). | chaos suite |
