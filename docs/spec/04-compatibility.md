# 04 — Compatibility

Compatibility is **proven by tests, not claimed**. Every surface below has a differential or conformance suite (see [08](08-testing.md)).

## 1. HTTP API (`/v1/*`)

| ID | Requirement |
|---|---|
| API-001 | Every OSS route in Consul 2.1.1 exists with the same method(s), path params and query params. Enterprise-only routes return the same status/body Go OSS returns. |
| API-002 | JSON field names, casing (PascalCase, with Consul's exceptions such as config entries accepting snake_case on input), nesting, `null` vs omitted vs zero value, base64 KV values, duration encodings (strings like `"10s"` vs nanoseconds, per field) match the fixtures exactly after normalisation. |
| API-003 | Unknown request fields: same accept/reject behaviour as Consul per endpoint (some decoders are strict). Validation error texts SHOULD match. Status codes MUST match. Plain-text error bodies match. |
| API-004 | Headers: `X-Consul-Token`, `Authorization: Bearer`, `X-Consul-Index`, `X-Consul-KnownLeader`, `X-Consul-LastContact`, `X-Consul-Effective-Consistency`, `X-Consul-Default-ACL-Policy`, `X-Consul-Results-Filtered-By-ACLs`, `X-Consul-Query-Backend`, `X-Consul-ContentHash`, `X-Cache`, `Age`. Query params `dc`, `stale`, `consistent`, `cached`, `index`, `wait`, `hash`, `filter` (go-bexpr), `near`, `node-meta`, `tag`, `passing`, `peer`, `pretty`, and the Enterprise params accepted as OSS does. |
| API-005 | **Filter expressions**: the bexpr grammar and selector semantics come from the shared filter crate. Conformance comes from fixtures of filter→result pairs per endpoint (selectors differ per endpoint). |
| API-006 | Consistency modes: default (leader read with leadership check), `consistent` (extra round-trip), `stale` (any server, `max_stale` fallback, `discovery_max_stale`), `cached` (agent cache, `Cache-Control: max-age`/`must-revalidate`/`stale-if-error`). On purpose unlike Consul: `stale-if-error` has its effect, and `max-age=0` or `must-revalidate` without a server is an error, not the old answer (`docs/protocol/cache.md` §8). |
| API-007 | Streaming/long-lived endpoints: `/v1/agent/monitor` (log stream, `logjson`), `/v1/event/list` blocking, `/v1/agent/connect/ca/leaf/:service` blocking until rotation. |
| API-008 | gzip compression as in Consul. `http_config.response_headers`, `allow_write_http_from`, `disable_http_unprintable_char_filter` honoured. Default read/write timeouts follow 2.x (raised for blocking queries in 2.0). |
| API-009 | `/v1/agent/self`, `/v1/agent/members`, `/v1/agent/host`, `/v1/status/leader`, `/v1/status/peers`, `/v1/agent/metrics` (JSON + `format=prometheus`) return the same shape. Version-reporting fields are OQ-03. |
| API-010 | `/v1/internal/*` endpoints: implement those used by known ecosystem tools (inventory by the protocol team); the rest return 404. The unsu UI does not depend on them (OQ-09). |
| API-011 | OpenAPI 3.1 document generated (`utoipa`) at `/v1/openapi.json` (an unsu addition, disabled by default, OQ-06). |

### Blocking queries
- **BQ-1** `?index=N&wait=D`: return immediately if the result index > N, otherwise block until the watched data changes or `wait` (default 5 min, max 10 min, plus jitter of `wait/16`) elapses. Return the current index.
- **BQ-2** Index rules match the fixtures: per-table/per-key indexes (a change elsewhere does not wake a watcher), never-written tables, index `0` and indexes that go backwards after a snapshot restore.
- **BQ-3** **Hash-based blocking** (`?hash=`) on the one route that has it, `/v1/agent/service/:id`, returning `X-Consul-ContentHash` (`docs/protocol/cache.md` §7). The value is unsu's own; what changes it is as recorded.
- **BQ-4** Streaming backend: when an agent uses `Subscribe` for `/v1/health/service/:name`, results and `X-Consul-Query-Backend: streaming` match Consul.

## 2. DNS interface

| ID | Requirement |
|---|---|
| DNS-001 | Lookup forms: `<node>.node[.<dc>].<domain>`, `[<tag>.]<service>.service[.<dc>].<domain>`, RFC 2782 `_<service>._<tag|tcp>.service…`, `<query>.query[.<dc>]…`, `<service>.connect…`, `<service>.ingress…`, `<service>.virtual…`, `<hex>.addr…`, peer lookups (`…service.<peer>.peer…`), PTR (`in-addr.arpa`/`ip6.arpa`), and the `alt_domain`. |
| DNS-002 | Record types A, AAAA, SRV, PTR, TXT (node meta), CNAME for hostname addresses, SOA/NS for the domain, ANY. NXDOMAIN vs NOERROR+empty, `REFUSED` for disallowed recursion, as recorded. |
| DNS-003 | `dns_config`: `allow_stale`, `max_stale`, `node_ttl`, `service_ttl` (with wildcards), `udp_answer_limit`, `a_record_limit`, `enable_truncate`, `only_passing`, `recursor_strategy`, `recursor_timeout`, `disable_compression`, `enable_additional_node_meta_txt`, `soa {}`, `use_cache`, `cache_max_age`. `recursors` and `dns_config.recursor_strategy`. |
| DNS-004 | Answers match fixtures as sets after normalisation. Consul shuffles answers; unsu shuffles with the injected RNG, and ordering is compared statistically. Truncation and TCP fallback, EDNS0 buffer sizes match. |
| DNS-005 | ACL: DNS lookups use the `dns` agent token and filter results exactly as Consul does. |
| DNS-006 | UDP and TCP on the same port. Behaviour under `ports.dns = -1` (disabled) and the ACL-related `X` flags match. |

## 3. CLI

| ID | Requirement |
|---|---|
| CLI-001 | All OSS `consul` commands exist as `unsu <same args>`: acl, agent, catalog, config, connect, debug, event, exec, force-leave, info, intention, join, keygen, keyring, kv, leave, lock, login, logout, maint, members, monitor, operator, peering, reload, rtt, services, snapshot, tls, troubleshoot, validate, version, watch, … The protocol team enumerates the full list in `protocol/cli.md`. Enterprise commands (`license`, `namespace`, `partition`) return the OSS error. |
| CLI-002 | Flags, defaults, env vars (`CONSUL_HTTP_ADDR`, `CONSUL_HTTP_TOKEN`, `CONSUL_HTTP_TOKEN_FILE`, `CONSUL_HTTP_AUTH`, `CONSUL_HTTP_SSL`, `CONSUL_HTTP_SSL_VERIFY`, `CONSUL_CACERT`, `CONSUL_CAPATH`, `CONSUL_CLIENT_CERT`, `CONSUL_CLIENT_KEY`, `CONSUL_TLS_SERVER_NAME`, `CONSUL_GRPC_ADDR`, `CONSUL_GRPC_CACERT`, …) and exit codes match. |
| CLI-003 | Output: `-format=json` and machine-readable outputs (`kv get`, `kv export`, `acl … -format=json`, `snapshot inspect -format=json`, `connect envoy -bootstrap`) are **byte-identical** to Consul. Human table output matches column names/order and alignment rules. Golden files in `fixtures/cli/`. |
| CLI-004 | Built with `clap` 4 (derive). Help text is written fresh (CR-6). Flag *names* and *semantics* are identical, including single-dash long flags (`-http-addr`), handled by the custom pre-parser shared with ronin. |

## 4. Wire protocol (agent↔server, server↔server RPC, gossip, gRPC)

| ID | Requirement |
|---|---|
| WIRE-001 | unsu servers accept Go Consul 2.1.x client agents, which can then join the LAN pool, sync their catalog (anti-entropy), run sessions and KV, resolve ACL tokens, get Connect leaf certificates and proxy configuration, and use the streaming backend. |
| WIRE-002 | unsu agents join Go Consul 2.1.x servers with the same capabilities. |
| WIRE-003 | Go and unsu datacenters WAN-federate (Serf WAN, cross-DC forwarding, ACL/config-entry replication in both directions, WAN federation via mesh gateways) and peer (cluster peering over gRPC, both roles: dialer and acceptor). |
| WIRE-004 | RPC forwarding between unsu servers inside a datacenter uses the same protocol (one codec path). |
| WIRE-005 | Server↔server **Raft** traffic is unsu-internal (openraft over an unsu stream type that Go Consul does not use). A Go server that tries to join an unsu Raft group MUST be rejected with a clear error, and the reverse MUST fail just as safely (D-03). |
| WIRE-006 | Gossip encryption keys and the TLS configuration (`verify_incoming`, `verify_outgoing`, `verify_server_hostname` with `server.<dc>.<domain>` SANs, auto-encrypt certificates) are interoperable. |
| WIRE-007 | The msgpack codec is verified against `fixtures/wire/` golden captures for every RPC request/response type, in both directions. Decode-then-re-encode is byte-stable, except for Go map entry order (ronin ADR-0013 rules). |
| WIRE-008 | Protocol/version negotiation: unsu advertises Consul-compatible Serf tags (`vsn`, `build`, `role`, `dc`, `port`, `expect`, `raft_vsn`, feature flags, gRPC ports, …) so Go peers enable the right features. The exact `build` value is OQ-03. |
| WIRE-009 | Public gRPC services (`protocol/grpc.md`) accept Go consul-dataplane and Go peers unchanged. |

## 5. Snapshots

| ID | Requirement |
|---|---|
| SNAP-001 | `unsu snapshot restore` accepts snapshots saved by Go Consul 2.1.x. This is the **server migration path**. |
| SNAP-002 | `unsu snapshot save` produces snapshots Go Consul 2.1.x can restore (rollback path). |
| SNAP-003 | `snapshot inspect` and `snapshot decode` output matches. |
| SNAP-004 | Round-trip test: Go save → unsu restore → unsu save → Go restore → API state diff = ∅, including ACL tokens, CA roots and keys (so existing leaf certificates stay valid). |

## 6. Service mesh data plane (xDS)

| ID | Requirement |
|---|---|
| XDS-001 | Envoy versions supported: the same matrix as Consul 2.1.1 (`protocol/xds.md`). Bootstrap JSON from `unsu connect envoy -bootstrap` is byte-identical after normalisation. |
| XDS-002 | For each scenario in `fixtures/xds/` (proxy kind × config entries × intentions × peering/federation), the Envoy `config_dump` from unsu matches Consul's after normalisation: resource names, listener filter chains, cluster settings, route tables, endpoint sets, TLS contexts and SPIFFE validation. |
| XDS-003 | Behavioural check on top of XDS-002: a traffic suite (real Envoys, test services) asserts the same allow/deny, routing, splitting, failover and retry outcomes against both. |
| XDS-004 | State-of-the-world and delta (incremental) ADS, version/nonce handling, NACK handling and resource ordering as Consul. |
| XDS-005 | Escape hatches (`envoy_*_json`) and Envoy extensions are applied the same way, including the 2.0.4 `mesh:write` requirement. |

Envoy's API protos (`envoyproxy/data-plane-api`, Apache-2.0) are not a clean-room concern. Which Rust crate carries them is ADR-0007.

## 7. Ecosystem

| ID | Requirement |
|---|---|
| ECO-001 | The Go `api` package test suite, the Terraform `consul` provider acceptance tests, consul-template's integration tests and envconsul run green against unsu (nightly). |
| ECO-002 | consul-k8s (Helm chart, connect-inject, catalog sync, API gateway controller) runs against unsu servers in a kind cluster (nightly, Phase 4). |
| ECO-003 | consul-dataplane, consul-esm, Nomad 2.0.x and ronin (service registration, Connect, workload identity) work against unsu. |

## 8. Migration playbook (deliverable for Phase 4)

1. Upgrade the Go cluster to 2.1.x.
2. Take a snapshot.
3. Build a new unsu server group and restore the snapshot.
4. Point agents at the new servers (`retry_join`). Go agents keep working with their defaults (WIRE-001; `docs/operating.md` has the one setting that they need beside unsu servers from before Phase 2); Envoys keep their certificates (SNAP-004).
5. Roll agents to unsu one node at a time (`leave` → replace binary → start; local state and check status come from config and anti-entropy).
6. Multi-DC: migrate one datacenter at a time; federation and peering with the remaining Go datacenters keep working (WIRE-003).
7. Rollback at any point: `snapshot save` from unsu → restore into Go servers (SNAP-002).
