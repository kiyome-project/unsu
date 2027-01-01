# 06 — Agent & Service Mesh

## 1. Agent lifecycle

- **AGT-001** Start → load and validate config → restore local state → join LAN (and WAN on servers) via `retry_join` / cloud auto-join → auto-encrypt or auto-config if configured → register node, services and checks via anti-entropy → serve HTTP/DNS/gRPC → run checks.
- **AGT-002** Leave semantics: `leave`, `leave_on_terminate`, `skip_leave_on_interrupt`, `rejoin_after_leave`, graceful shutdown that deregisters as Consul does. Tested per signal.
- **AGT-003** Restart safety: killing the agent with SIGKILL at any point MUST NOT lose registered services, flip passing checks to critical before their first run, or duplicate registrations. Crash-injection tests at every persistence point enforce this.
- **AGT-004** `node_meta`, `node_id` (from host or generated, `disable_host_node_id`), `advertise_addr(_wan)`, `bind_addr`, `client_addr` with go-sockaddr templates, `translate_wan_addrs`.

## 2. Local state & anti-entropy

- **AE-001** The agent owns its services and checks. Anti-entropy compares local state with the catalog and fixes drift: periodic full sync (scaled by cluster size, as Consul) plus immediate partial syncs on change. Check output updates are rate-limited by `check_update_interval`.
- **AE-002** Service definitions from config files, the API and `unsu services register` behave the same, including `token` per service, `enable_tag_override` and sidecar registration (`connect { sidecar_service {} }` expansion with Consul's defaults: ports from `sidecar_min_port`…`sidecar_max_port`, default checks).
- **AE-003** Pure reconcile function `(local, remote) → ops`, table-tested; I/O injected.

## 3. Health checks (`unsu-checks`)

| Type | Implementation | Notes |
|---|---|---|
| HTTP(S) | `hyper`, `rustls` | `method`, `header`, `body`, `tls_server_name`, `tls_skip_verify`, `disable_redirects`, output limit, status mapping (2xx passing, 429 warning) |
| TCP / UDP | tokio sockets | `tcp_use_tls` |
| gRPC | the health protocol on `h2` | `grpc_use_tls`, service name in the address |
| H2PING | `h2` ping frame | `h2ping_use_tls` |
| Script | `tokio::process` | Only when `enable_script_checks` / `enable_local_script_checks` allows it; the timeout kills its process group, as Consul |
| Docker | its API on `hyper`, no crate for it | `docker_container_id`, `shell` |
| TTL | timer in agent | `/v1/agent/check/{pass,warn,fail,update}` |
| Alias | watches another service/node locally or via blocking RPC | |
| OS service | **Phase 5:** systemd on Linux, service manager on Windows | until then refused, as Consul does on Linux (decided by the owner on 2026-12-31; M11-Q8) |

- **CHK-001** Common semantics: `interval`, `timeout`, `success_before_passing`, `failures_before_warning`, `failures_before_critical`, initial `status`, `notes`, output truncation (`max_output_size`). The state machine is pure and table-tested with a fake clock.
- **CHK-002** Every runner reads the network through injected traits, so unit tests need no sockets; system tests run against real targets.

## 4. DNS server (`unsu-dns`)

- **DNSS-001** UDP and TCP listeners on `ports.dns`, built on `hickory-proto` for message parsing and encoding (ADR-0010). The answer builder is a pure function `(query, catalog view, config, rng) → message`.
- **DNSS-002** Catalog reads go through the agent cache (`dns_config.use_cache`) or RPC to servers with `allow_stale`/`max_stale`.
- **DNSS-003** Recursion to `recursors` with `recursor_strategy` (sequential/random) and `recursor_timeout`; never an open recursor unless configured.
- **DNSS-004** Fuzzed on every input (query parser, label parser for all lookup forms).

## 5. Agent cache & streaming

- **CACHE-001** Agent cache for `?cached` queries and internal consumers (DNS, proxycfg, leaf certificates): typed cache entries, background refresh via blocking queries, `max_age`, error back-off, `X-Cache`/`Age` headers. A refreshed entry follows its servers without exception, and `Age` is 0 only while it does; that a server is silent or without a leader is known after 40 s at most. The cache never denies a DNS name. A server keeps no copy of its own state.
- **CACHE-002** Streaming backend: materialised views over the server `Subscribe` stream for service health (`use_streaming_backend`), falling back to blocking RPC when servers do not support it. One view for each service and token: every reader applies its tags, `passing`, `node-meta` and filter to the same rows. An answer that no view can give comes from a server, never as an empty list. What proxies need (`connect`, `ingress`, the mesh topics) comes with Phase 4.

## 6. Proxy configuration & xDS (`unsu-agent::proxycfg`, `unsu-xds`)

- **PCFG-001** For each registered proxy (sidecar or gateway), the agent maintains a **proxy snapshot**: leaf certificate, CA roots, intentions, discovery chains of upstreams, upstream endpoints, gateway configuration, peered services, JWT providers. Inputs are agent-cache watches; the snapshot is rebuilt on change.
- **PCFG-002** Servers run the same proxy-snapshot logic for proxies that connect through consul-dataplane (`unsu-grpc` dataplane service).
- **XDSS-001** `unsu-xds` turns a proxy snapshot into Envoy resources with a **pure** generator (one module per proxy kind and listener/cluster type), and serves them over ADS (state-of-the-world and delta) on the gRPC port with ACL token auth. Conformance per XDS-001…005.
- **XDSS-002** Envoy extensions and escape hatches are applied as a final pure transform over the generated resources.
- **ENV-001** `unsu connect envoy`: generates the bootstrap JSON (admin, ADS cluster, TLS to the agent, stats sinks, tracing, `-envoy-version` handling) and `exec`s Envoy, or prints with `-bootstrap`. Gateway registration flags (`-gateway`, `-register`, `-address`, `-wan-address`) match.
- **TP-001** Transparent proxy: `unsu connect redirect-traffic` writes the same iptables rules as Consul (`protocol/connect.md`), through `unsu-sys` (ADR-0011). Virtual IPs and `.virtual` DNS answers support it.

## 7. Events, watches, exec, locks

- **EVT-001** `unsu event` fires Serf user events with Consul's payload format, filtered by node/service/tag; `/v1/event/list` keeps the last N events per agent.
- **WCH-001** `unsu watch` and agent `watches`: types `key`, `keyprefix`, `services`, `nodes`, `service`, `checks`, `event`; handlers `script` (stdin JSON) and `http`.
- **EXEC-001** `unsu exec` via KV + sessions + events, as Consul; disabled unless `disable_remote_exec = false`.
- **LOCK-001** `unsu lock` (lock and semaphore modes, `-n`, `-monitor-retry`, child process handling) matches Consul's KV layout so Go and unsu `lock` interoperate.

## 8. Auto-encrypt, auto-config, auto-join

- **AUTO-001** `auto_encrypt`: agents get TLS certificates from the Connect CA over the RPC port; `allow_tls` on servers.
- **AUTO-002** `auto_config`: JWT-authorised bootstrap of agent config (gossip key, TLS, ACL token) from servers, with `authorization` claim mappings.
- **JOIN-001** Cloud auto-join providers in `unsu-discover`: at least aws, azure, gce, k8s, digitalocean, plus the rest of go-discover's OSS provider list in later phases. Each provider talks to the cloud API through `reqwest` and is tested against recorded API responses.
