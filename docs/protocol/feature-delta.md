# Consul 2.0 and 2.1 feature delta (OQ-07)

Status: Phase 0 draft, 2026-12-20. Answers OQ-07 in `spec/12-decisions.md`: which Consul 2.0 and 2.1 changes against 1.x affect unsu's scope, which surfaces are removed or still experimental, and where the Community Edition (CE) / Enterprise boundary lies in 2.1. Facts only; the spec is not changed here (section 5 lists what it touches).

## 1. Sources (CR-1)

| Source | Licence | Used for |
|---|---|---|
| Public docs, version selector v2.1.x (read 2026-12-20): <https://developer.hashicorp.com/consul/docs/secure/acl/auth-method/oidc>, <https://developer.hashicorp.com/consul/docs/manage-traffic/rate-limit>, <https://developer.hashicorp.com/consul/docs/reference/agent/configuration-file/general>, <https://developer.hashicorp.com/consul/api-docs/connect/intentions>, <https://developer.hashicorp.com/consul/commands/connect/proxy>, <https://developer.hashicorp.com/consul/docs/concept/catalog>, <https://developer.hashicorp.com/consul/docs/reference/agent/configuration-file/tls>, <https://developer.hashicorp.com/consul/docs/reference/config-entry/api-gateway>, <https://developer.hashicorp.com/consul/docs/discover/service/static> | public docs (product documentation and reference pages) | Edition badges, deprecation notices, configuration keys |
| `fixtures/feature-delta/consul-2.1.1.txt`, written by `fixtures/feature-delta/probe.sh`: dev-mode agents of the pinned image `docker.io/hashicorp/consul:2.1.1@sha256:a88c5e1c766c8060c70310127b045ab9073b97e7bbeb81da63906c8e23738e04` (CE), no network | observed | CLI command lists, HTTP status and body of edition-gated endpoints, start-up warnings. Cited as "observed (`feature-delta`)" |
| `fixtures/wire/rpc/consul-2.1.1/` (M3) and `docs/protocol/rpc.md` | observed | `Operator.FeatureGateGet` on the wire |
| Docker Hub tag list of `docker.io/hashicorp/consul` (`skopeo list-tags`, 2026-12-20) | public registry | Which 2.x CE images exist |
| `/bin/consul` of the pinned image, build info only (`go version -m`, method as in `rpc.md` sources) | observed | Library versions in section 4 |

No Consul source was read for this document. Release notes and changelogs are not used (not public docs under spec 02, project decision 2026-12-20), so in which 2.x release a surface first appeared is mostly *open*; this inventory records what 2.1.1 has.

Release line: CE images exist for 2.0.0 to 2.0.4, 2.1.0 and 2.1.1 (and release candidates and `-ubi` variants) on Docker Hub. Edition statements below come from product docs or CE observation only.

## 2. Removed or experimental surfaces

| Surface | State in 2.1.1 | Source |
|---|---|---|
| v2 resource API (`/api/...`) and catalog v2 | v2 catalog introduced as experimental in 1.17.0, deprecated in 1.19.0. The release that removed it is *open*. In 2.1.1 CE without experiments every `/api/...` path answers `404 page not found`. With `experiments = ["resource-apis"]` the agent registers 13 resource endpoints (`demo` v1/v2 types, `internal/v1/tombstone`, four `multicluster/v2` exported-services types) and `/api/catalog/v2beta1/Service` still answers 404. The `consul resource` CLI command is still shipped. | docs `concept/catalog`; observed (`feature-delta`) |
| Resource controllers | A plain CE dev agent logs controllers for `demo.v2.Artist`, `internal.v1.Tombstone` and `multicluster.v2.ComputedExportedServices` (internal, no HTTP route) | observed (`feature-delta`) |
| `consul connect proxy` (built-in proxy) | Still shipped (`consul connect` lists `proxy`). Docs: "not supported for production deployments ... not under active development"; usable in development | observed (`feature-delta`); docs `commands/connect/proxy` |
| Legacy intentions API (by ID) | Still served by CE 2.1.1: `POST /v1/connect/intentions` creates an intention and answers 200 with an `ID`; `GET /v1/connect/intentions` and `PUT /v1/connect/intentions/exact` work. Docs mark create, read, update and delete by ID as deprecated since 1.9.0 | observed (`feature-delta`); docs `api-docs/connect/intentions` |
| `experiments` agent key | Still accepted (`resource-apis` above). Which other experiment names 2.1.1 accepts is *open*. The 2.1.x general config reference no longer documents `experiments` | observed (`feature-delta`); docs `configuration-file/general` |
| Feature gates | The general config reference documents a `feature_gates` server block that sets the initial state of feature gates when a datacenter is created. Observed: `consul operator --help` lists `feature` ("Inspect and update cluster feature gates"); `GET /v1/operator/features` answers 200 with two gates, both `experimental`, `DefaultEnabled=false`, `EffectiveEnabled=false`: `api-gateway-upstream-routing`, `localized-dns`. Other routes, ACLs and blocking behaviour are *open*. Client agents read the gates over RPC (`Operator.FeatureGateGet`, a blocking query, `rpc.md` section 5) | docs `configuration-file/general`; observed (`feature-delta`; `wire/rpc` `conns/000`) |

## 3. CE / Enterprise boundary in 2.1

| Feature | Edition | CE behaviour observed | Source |
|---|---|---|---|
| OIDC auth method | Enterprise ("This is only available in Consul Enterprise", 1.8.0+ Enterprise) | `PUT /v1/acl/auth-method` with `Type` `oidc`: 500 `Invalid Auth Method: Type should be one of: [aws-iam jwt kubernetes]`. `jwt` passes the type check (fails later on the key) | docs `auth-method/oidc`; observed (`feature-delta`) |
| Server request rate limits, `limits.request_limits.mode` = `disabled` (default) / `permissive` / `enforcing`, `read_rate`, `write_rate` | CE (no Enterprise note in the config reference) | `mode = "enforcing"` starts without any warning or error | docs `configuration-file/general`; observed (`feature-delta`) |
| Config entry kind `rate-limit` | Not in CE; that it is an Enterprise kind is *open* | `PUT /v1/config` with `Kind` `rate-limit`: 400 `Request decoding failed: invalid config entry kind: rate-limit` | observed (`feature-delta`) |
| Service (Envoy) rate limiting | Enterprise ("available in Consul Enterprise", v1.17.0+) | not probed | docs `manage-traffic/rate-limit` |
| `-non-voting-server` / `read_replica` | Enterprise; `-non-voting-server` is deprecated for `-read-replica` | Flag accepted; the agent warns `"read_replica (or the deprecated non_voting_server)" is a Consul Enterprise configuration and will have no effect` and runs as a normal server | observed (`feature-delta`, `consul agent -h` and log); docs `configuration-file/general` (`read_replica`) |
| Sameness groups | Enterprise | `PUT /v1/config` `Kind` `sameness-group`: 500 `sameness-groups are an enterprise-only feature`. `GET /v1/config/sameness-group`: 200 `[]`. `?sg=x` on `/v1/health/service/:name`: 500 `sameness groups are not supported in consul CE` | observed (`feature-delta`) |
| Namespaces, admin partitions, licence | Enterprise | `/v1/namespaces`, `/v1/partitions`, `/v1/operator/license`: 404 `Invalid URL path: not a recognized HTTP API endpoint` | observed (`feature-delta`) |
| Multi-port (named port) services | Registration is CE; in the mesh Enterprise: an agent refuses `Ports` beside `Connect.SidecarService`. Other ways to use named ports in the mesh are *open* | `PUT /v1/agent/service/register` with two `Ports` and none marked `Default`: 400 `One of the Ports must be marked as Default`; with `"Default": true` on one: 200, and the agent service answers with `Port` 8080 and the `Ports` list. CE wire structs carry `NodeService.Ports` (`schema/consul-2.1.1.toml`). `Ports` with `"Connect":{"SidecarService":{}}`: 400 `named service ports in the service mesh require Consul Enterprise` | observed (`feature-delta`); `rpc.md` section 5; `http-api.md` section 9.20 |
| Service `ai` block, `inference-gateway` config entry kind | Enterprise (CE error texts) | Registering a service with an `AI` block: 400 `Validation failed: ... ai is ent only feature`. `PUT /v1/config` `Kind` `inference-gateway`: 500 `inference-gateway is a consul enterprise feature`. CE wire structs carry `NodeService.AI`; CE `/v1/operator/usage` lists an `inference-gateway` count | observed (`feature-delta`); `rpc.md` section 5 |
| `consul operator utilization` ("utilization bundle for license reporting") | Listed in CE help | not run | observed (`feature-delta`) |

## 4. Other 2.1.1 surfaces inside unsu's scope

First release of each is *open* unless stated.

| Surface | Source |
|---|---|
| HTTP server timeouts in CE 2.1.1: `HTTPReadTimeout` and `HTTPWriteTimeout` 15m0s, `HTTPReadHeaderTimeout` 10s, `HTTPIdleTimeout` 2m0s (agent `DebugConfig`). The 2.1.x config reference documents `http_config.read_timeout`/`write_timeout` default `30s` ("Added in Consul v1.22.4"), which disagrees with the observed values | observed (`feature-delta`); docs `configuration-file/general` |
| `GET /v1/internal/rpc/methods`: CE 2.1.1 answers 200 with 124 RPC method names (full list in the fixture). ACL requirement *open* | observed (`feature-delta`) |
| `mesh:write` requirement for Envoy extensions and escape hatches (spec XDS-005): no allowed source found, *open* | — |
| `consul connect redirect-traffic` "Applies nftables rules for traffic redirection" (CLI help); the image has `/usr/sbin/nft` and no `iptables`/`ip6tables` | observed (`feature-delta`) |
| Agent TLS `tls_ecdh_curves` in `tls.defaults` with overrides in `tls.grpc`, `tls.https`, `tls.internal_rpc`: a comma-separated string of `X25519MLKEM768`, `X25519`, `P-256`, `P-384`, `P-521`; with no list and an effective minimum of `TLSv1_3`, `X25519MLKEM768,X25519` is selected. Mesh-side curve settings are *open* | docs `configuration-file/tls` |
| API gateway: listener `Protocol` is one of `tcp`, `http`, `http2`, `grpc`; with gateway-level `TLS.Enabled` and no listener certificate (and no SDS certificate) the gateway uses its service mesh leaf certificate. DNS lookups `<service>.api-gateway[.<datacenter>].<domain>` resolve the API gateway instances that expose the service (`service:read`, `node:read`) | docs `config-entry/api-gateway`, docs `discover/service/static` |
| Delivery of leaf certificates to sidecars (inline or SDS): *open*, needs an xDS capture | — |
| Localized DNS: a gate `localized-dns`, `experimental`, disabled by default. What it does in the sidecar is *open* | observed (`feature-delta`) |
| Request body limit: `PUT /v1/config` with a 600 KiB body answers 413 `Request body too large, max size: 524288 bytes`; with 400 KiB it reaches the JSON decoder (400). The config key is `limits.http_max_request_body_size` (`config.md` 5.7); whether `/api/...` shares it is *open*. ACL changes for `GET /v1/agent/connect/ca/leaf/:service` and check updates through `Catalog.Register`: *open* | observed (`feature-delta`) |
| Libraries on the wire path in the 2.1.1 binary: `hashicorp/raft` v1.8.0, `hashicorp/serf` v0.11.0, `hashicorp/memberlist` v0.7.0, `hashicorp/raft-wal` v0.5.0 | observed (build info) |

Changes between v1.16.1 (the schema base, `licenses.md`) and 2.0 that are not repeated here are out of this inventory, apart from the v2 catalog history in section 2.

## 5. Consequences for unsu's spec

Proposals for the spec owners; this document does not edit the spec.

- **NG-1** (`spec/01`): the OIDC auth method is Enterprise-only in 2.1; the "if still Enterprise-only" condition resolves to *excluded*. CE's answer to `Type: oidc` is the 500 above. `read_replica`/`-non-voting-server` in CE is accepted with a warning and has no effect, so unsu should accept and warn, not refuse. Sameness groups, namespaces, partitions, licence: the exact CE errors and 404 bodies are in section 3.
- **NG-8** (`spec/01`): confirmed. CE 2.1.1 serves no `/api/...` route by default (404 `page not found`); the v2 catalog is deprecated since 1.19.0 and `/api/catalog/v2beta1/...` answers 404 even with the experiment. Only an experiment flag exposes demo and multicluster resource types. The `consul resource` command still ships (CLI-001 decides whether `unsu resource` exists and what it answers).
- **§3.4 Server / API-001 / CLI-001** (`spec/01`, `spec/04`): `limits.request_limits` modes are CE and in scope. The `rate-limit` config entry kind is not available in CE (400 invalid kind); whether it is an Enterprise kind is *open*. New CE surfaces: feature gates (observed `GET /v1/operator/features`; `consul operator feature`; `feature_gates` config; other routes *open*), `/v1/internal/rpc/methods` (API-010 inventory input), `consul operator utilization`.
- **WIRE-001 / WIRE-002** (`spec/04`): Go 2.1.x client agents call `Operator.FeatureGateGet` (blocking) at start; an unsu server must answer it. Client agents also use internal gRPC `Subscribe` on the RPC port for streaming health queries (`rpc.md` section 8.2).
- **§3.6 Service mesh / XDS-002 / XDS-005** (`spec/01`, `spec/04`): `consul connect proxy` still ships (development-only per docs), so it stays in scope as the spec's "if still shipped" condition resolves to yes. Legacy intentions by ID still work in CE and stay in API-001. `redirect-traffic` must produce `nftables` rules. How 2.1.1 delivers leaf certificates to Envoy and what the `localized-dns` gate changes are *open* until the XDS-002 golden configs are captured. The `mesh:write` rule in XDS-005 has no allowed source yet (*open*, section 4).
- **DNS-001** (`spec/04`): `<service>.api-gateway[.<datacenter>].<domain>` is a lookup form to add (static DNS docs).
- **WIRE-006** (`spec/04`): `tls_ecdh_curves` joins the TLS settings to accept.
- **API-008** (`spec/04`): the observed 2.1.1 HTTP timeouts are 15 min read and write (`http-api.md` 9.7), 10 s header, 2 min idle (the docs say 30 s read/write; section 4). CE 2.1.1 refuses request bodies above 524288 bytes with 413 (section 4; key `limits.http_max_request_body_size`); the leaf/`Catalog.Register` ACL questions stay *open*.
