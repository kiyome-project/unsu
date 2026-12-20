# Agent configuration

Status: Phase 0 draft (2026-12-20). Public documentation plus black-box `consul validate` observations. Gaps are marked *open*. The go-sockaddr template evaluator spec (spec 03 section 6) is *open* and not covered here.

## 1. Sources (CR-1)

| Source | Licence | Used for |
|---|---|---|
| https://developer.hashicorp.com/consul/docs/agent/config (v2.1.x) | public documentation | formats, load order, reloadable list |
| https://developer.hashicorp.com/consul/docs/agent/config/config-files (v2.1.x) | public documentation | examples, page index |
| https://developer.hashicorp.com/consul/docs/reference/agent/configuration-file/{general,bootstrap,join,log,node,address,acl,tls,dns,telemetry,service-mesh,ui,auto-config,encryption} (v2.1.x) | public documentation | key types, defaults, notes |
| https://developer.hashicorp.com/consul/docs/reference/service (v2.1.x) | public documentation | service definition fields |
| https://developer.hashicorp.com/consul/docs/register/health-check/vm (v2.1.x) | public documentation | check fields, `check`/`checks` |
| https://developer.hashicorp.com/consul/docs/automate/watch (v2.1.x) | public documentation | `watches` |
| `consul agent -h`, `consul validate` from `docker.io/hashicorp/consul:2.1.1@sha256:a88c5e1c766c8060c70310127b045ab9073b97e7bbeb81da63906c8e23738e04` | black box (CR-2) | flag semantics, merge/validation behaviour, marked "observed" |
| `devenv/reference/*.hcl`, `fixtures/wire/capture/*.hcl`, `fixtures/wire/capture/service.json` | this repo | keys in use |

No Consul source was read. Types marked "(inferred)" are not stated by the docs. "Not stated" in the Reloadable column means the docs page does not say; this is *open* unless a row says otherwise. No docs page states a type or reloadability for most keys.

## 2. File formats

- HCL and JSON. The agent decides by extension: `.hcl` or `.json`.
- JSON is a single object with the same keys as HCL. HCL blocks such as `ports { }` are JSON objects.
- Durations are strings with a unit (`"10s"`). A bad duration fails at startup (docs).
- Keys are snake_case. Observed: `retry-join` is rejected as "invalid config key"; the unknown-key error names the key. Observed: a mixed-case key (`DataCenter`) was not rejected (one test; *open*: whether it is applied).
- Observed: a value of the wrong type fails with a decode error naming the path (`'ports.dns' expected type 'int', got unconvertible type 'string'`).
- Observed: an unknown key fails validation (tested with one unknown key per file; multi-key reporting *open*).
- Observed: `consul validate` reports "Configuration is valid!" on stdout and warnings on following lines (for example `bootstrap_expect = 2: A cluster with 2 servers will provide no failure tolerance`).

## 3. Sources and merge rules

CLI flags: `-config-file=<path>` (repeatable; JSON or HCL by extension), `-config-dir=<dir>` (repeatable; files read in alphabetical order), `-hcl=<fragment>` (repeatable), `-config-format=hcl|json` (forces the format regardless of extension), `-auto-reload-config`.

| Rule | Source | Detail |
|---|---|---|
| Order | docs | Files and directories load in lexical order. Later sources merge into earlier ones; usually the later value overrides. Event handlers append. Exact behaviour is per option (*open* for most options). |
| CLI vs files | docs | Command-line arguments take precedence over configuration files. |
| Directory | `agent -h` | Every `.json` file in the directory is read, in alphabetical order (the help text says `.json`; `.hcl` is also read, see below). |
| Directory, observed | observed | `consul validate <dir>` read both `.hcl` and `.json` files and printed `skipping file <path>, extension must be .hcl or .json, or config format must be set` for a `.txt` file; the run succeeded. |
| Extension-less file | observed | `consul validate noext` fails: `file <path> has unknown extension; must be .hcl or .json, or config format must be set`. With `-config-format=hcl` it is valid. |
| Duplicate scalar | observed | Within one HCL file `bootstrap_expect = 3` then `bootstrap_expect = 1` is accepted and the later value is used (warning text shows `BootstrapExpect is set to 1`). |
| Multiple files | observed | A directory with `a.hcl` (`retry_join`, `ports { grpc }`) and `b.json` (`retry_join`, `ports { dns }`, different `datacenter`) validates. The merged result is not shown by `validate` (*open*: list append vs replace, and the nested `ports` merge; needs `consul config`-style dump or a live agent). |
| Required | observed | `data_dir` empty fails: `data_dir cannot be empty` (also reported for an HCL file with a syntax error such as `datacenter = ` with no value, i.e. parse failures can surface as this error; *open*). |
| Exclusion | observed | `bootstrap = true` with `bootstrap_expect > 0` fails: `'bootstrap_expect > 0' and 'bootstrap = true' are mutually exclusive`. |
| Warnings | observed | `bootstrap_expect = 1` warns "same as Bootstrap mode"; `bootstrap_expect = 2` warns about no failure tolerance. |
| Both `service` and `services` | observed | Valid in one JSON file. |

Reload: `SIGHUP`, `consul reload` and `PUT /v1/agent/reload` (spec 03) reload a subset; with `auto_reload_config = true` or `-auto-reload-config` the agent watches the files. Docs say not all changes are respected. Reloadable (docs, "Reloadable configurations"): ACL tokens, bootstrapped config entries, global registry config, health check definitions, discard check output, HTTP client address, log level, metric prefix filter, node metadata, `raft_snapshot_threshold`, `raft_snapshot_interval`, `raft_trailing_logs`, RPC rate limits, reporting, HTTP max connections per client, service definitions, TLS configuration (only when TLS is already enabled; `verify_incoming`, `verify_outgoing`, `verify_server_hostname`, `ca_file`, `ca_path` are not applied by auto-reload), license, watches.

## 4. Keys used by the reference and capture configs

Used in: `devenv/reference/server.hcl`, `client.hcl`, `fixtures/wire/capture/server.hcl`, `client.hcl`.

| Key | Type | Default | Reloadable | Notes |
|---|---|---|---|---|
| `datacenter` | string | `dc1` | not stated | DNS label (RFC 1035). Used: `unsu-ref`. |
| `data_dir` | string (path) | none; required (observed) | not stated | Must persist and support file locking. |
| `server` | bool | `false` (client mode) | not stated | Used: `true` on servers. |
| `bootstrap_expect` | int | none | not stated | Requires server mode. Used: 3 (reference), 1 (capture). Mutually exclusive with `bootstrap` (observed). |
| `bind_addr` | address or go-sockaddr template | `0.0.0.0` | not stated | Internal cluster traffic, TCP and UDP. Template must resolve to a single address. |
| `client_addr` | address or template | `127.0.0.1` | not stated | HTTP and DNS (and gRPC) interfaces. Used: `0.0.0.0`. |
| `retry_join` | list of string | none | not stated | IPv4, IPv6 or DNS names, or go-discover strings. Tried in order until one succeeds. |
| `log_level` | string | `info` | yes (docs: "can be changed during a config reload") | `trace`, `debug`, `info`, `warn`, `error`. Used: `"INFO"` upper case. Observed: `consul validate` accepts `"INFO"` and also `"bogus"`, so validate does not check the value; case handling at agent start is *open* (the configs are used by the reference cluster, not verified here). |
| `enable_script_checks` | bool | `false` | not stated | Remote-execution risk. Used: `false`. |
| `enable_local_script_checks` | bool | not stated | not stated | Allows script checks only from config files. Used: `false`. |
| `ports.grpc` | int | `-1` (disabled); 8502 in `-dev` | not stated | Used: 8502 in `reference/client.hcl`. |
| service JSON (`service.json`) | object | | service definitions: yes | See section 6. Keys `ID`, `Name`, `Tags`, `Port`, `Meta`, `Check` are PascalCase here because the file is an HTTP API body, not a config file. |

## 5. Blocks named by spec 03 section 6

### 5.1 General, node, join, bootstrap, log

| Key | Type | Default | Reloadable | Notes |
|---|---|---|---|---|
| `node_name` | string | hostname | not stated | No whitespace or quotes. |
| `node_id` | string (36 chars) | generated, persisted | not stated | |
| `node_meta` | map | none | yes (docs list "node metadata") | |
| `disable_host_node_id` | bool | `false` | not stated | |
| `primary_datacenter` | string | not stated | not stated | Required to enable ACLs. |
| `domain` | string | `consul.` | not stated | |
| `alt_domain` | string | unset | not stated | |
| `advertise_addr` (`_ipv4`, `_ipv6`, `_wan`, `_wan_ipv4`, `_wan_ipv6`) | address or template | bind address | not stated | |
| `advertise_reconnect_timeout` | duration | not stated | not stated | Clients only. |
| `retry_interval` | duration | `30s` | not stated | |
| `retry_max` | int | `0` (infinite) | not stated | Exit code 1 after exhausting. |
| `retry_join_wan`, `retry_interval_wan` | list, duration | none, `30s` | not stated | |
| `rejoin_after_leave` | bool | `false` | not stated | |
| `bootstrap` | bool | not stated | not stated | |
| `autopilot.cleanup_dead_servers` | bool | `true` | not stated | Applied at bootstrap only. |
| `autopilot.last_contact_threshold` | duration | `200ms` | not stated | |
| `autopilot.max_trailing_logs` | int | `250` | not stated | |
| `autopilot.min_quorum` | int | none | not stated | |
| `autopilot.server_stabilization_time` | duration | `10s` | not stated | |
| `encrypt` | string (base64, 32 bytes) | none | not stated | Persisted after first start; later values ignored. |
| `encrypt_verify_incoming`, `encrypt_verify_outgoing` | bool | `true` | not stated | |
| `log_file`, `log_rotate_duration` (`24h`), `log_rotate_bytes`, `log_rotate_max_files` (`0`), `log_json` (`false`), `enable_syslog`, `syslog_facility` (`LOCAL0`) | mixed | as noted | not stated | |
| `disable_update_check` | bool | not stated | not stated | |
| `enable_debug` | bool | `false` | no (docs: restart required) | |
| `watches` | list of objects | none | yes (docs) | See section 6. |

### 5.2 `ports` and `addresses`

| Key | Type | Default | Reloadable |
|---|---|---|---|
| `ports.dns` | int | 8600 (TCP and UDP) | not stated |
| `ports.http` | int | 8500 | not stated |
| `ports.https` | int | -1 (disabled) | not stated |
| `ports.grpc` | int | -1; 8502 in `-dev` | not stated |
| `ports.grpc_tls` | int | 8503 on servers; clients not stated | not stated |
| `ports.serf_lan` | int | 8301 | not stated |
| `ports.serf_wan` | int | 8302 | not stated |
| `ports.server` | int | 8300 | not stated |
| `ports.sidecar_min_port` / `sidecar_max_port` | int | 21000 / 21255 | not stated |
| `ports.expose_min_port` / `expose_max_port` | int | 21500 / 21755 | not stated |
| `addresses.dns`, `.http`, `.https`, `.grpc`, `.grpc_tls` | address list or template | `client_addr` | not stated |

### 5.3 `acl`

| Key | Type | Default | Reloadable |
|---|---|---|---|
| `acl.enabled` | bool | not stated | not stated |
| `acl.default_policy` | string `allow`/`deny` | `allow` | not stated |
| `acl.down_policy` | string | `extend-cache` | not stated |
| `acl.policy_ttl`, `role_ttl`, `token_ttl` | duration | 30s | not stated |
| `acl.enable_key_list_policy` | bool | `false` | not stated |
| `acl.enable_token_replication` | bool | not stated | not stated |
| `acl.enable_token_persistence` | bool | not stated | not stated |
| `acl.tokens.initial_management` | string | none | not stated (docs: "ACL tokens" reloadable) |
| `acl.tokens.default`, `.agent`, `.agent_recovery`, `.config_file_service_registration`, `.dns`, `.replication` | string | `agent` and `dns` fall back to `default`; others none | token set: yes (docs) |
| `acl.tokens.master`, `.agent_master` | string | none | deprecated aliases (since 1.11) |

### 5.4 `tls`

`tls.defaults`, `tls.internal_rpc`, `tls.https`, `tls.grpc` each take: `ca_file`, `ca_path`, `cert_file`, `key_file` (paths), `tls_min_version` (default `TLSv1_2`), `tls_cipher_suites`, `tls_ecdh_curves`, `verify_incoming` (default `false`). `verify_outgoing` is valid in `defaults`, `https`, `internal_rpc`; `verify_server_hostname` in `defaults` and `internal_rpc`. `tls.grpc.use_auto_cert` (bool, `false`). Sub-blocks inherit `defaults`. Top-level `server_name`. Deprecated top-level `ca_file`, `cert_file`, `key_file`, `verify_incoming`, `verify_outgoing`, `verify_server_hostname`, `verify_incoming_rpc`, `verify_incoming_https`, `tls_min_version`, `tls_cipher_suites`, `tls_prefer_server_cipher_suites` map to the blocks. Reloadable: only the TLS material when TLS is already enabled (section 3); per-key *open*.

### 5.5 `dns_config`

| Key | Type | Default |
|---|---|---|
| `allow_stale` | bool | `true` |
| `max_stale` | duration | `87600h` |
| `node_ttl` | duration | `0s` |
| `service_ttl` | map name to duration (`*` wildcard) | 0 for all |
| `enable_truncate` | bool | not stated |
| `only_passing` | bool | `false` |
| `recursor_strategy` | string `sequential`/`random` | `sequential` |
| `recursor_timeout` | duration | `2s` |
| `disable_compression` | bool | not stated |
| `udp_answer_limit` | int | not stated; deprecated since 1.0.7 in favour of `a_record_limit`; caps answer-section records of UDP responses to queries under 512 bytes only |
| `a_record_limit` | int | no limit; caps A, AAAA and ANY answers on both UDP and TCP, shuffled first; does not apply to SRV |
| `enable_additional_node_meta_txt` | bool | `true` |
| `soa.expire` / `refresh` / `retry` / `min_ttl` | int seconds | 86400 / 3600 / 600 / 0 |
| `use_cache`, `cache_max_age` | bool, duration | not stated |
| `prefer_namespace` | bool | `false` (Enterprise, deprecated) |
| top-level `recursors` | list | none |

Reloadable: not stated for any (*open*).

### 5.6 `connect`, `ui_config`, `auto_encrypt`, `auto_config`, `telemetry`

| Key | Type | Default | Notes |
|---|---|---|---|
| `connect.enabled` | bool | `true` | Forced true by `auto_config.enabled` or `auto_encrypt.allow_tls`. |
| `connect.enable_mesh_gateway_wan_federation` | bool | `false` | |
| `connect.ca_provider` | string `consul`/`vault`/`aws-pca` | not stated | Bootstrap only. |
| `connect.ca_config.leaf_cert_ttl` | duration | `72h` | 1h to 1 year. |
| `connect.ca_config.intermediate_cert_ttl` | duration | `8760h` | At least 3x leaf. |
| `connect.ca_config.root_cert_ttl` | duration | `87600h` | |
| `connect.ca_config.private_key_type` / `private_key_bits` | string / int | `ec` / not stated | |
| `connect.ca_config.csr_max_per_second` / `csr_max_concurrent` | int | 50 / 0 | |
| `connect.ca_config.*` (provider-specific: Vault `address`, `token`, `root_pki_path`, `intermediate_pki_path`, `auth_method.*`, TLS keys; Consul `private_key`, `root_cert`; AWS `existing_arn`) | | | *open* in detail |
| `ui_config.enabled` | bool | `false` (`true` with `-dev`) | `-ui` |
| `ui_config.dir`, `.content_path` (`/ui/`) | string | built-in | |
| `ui_config.metrics_provider`, `.metrics_provider_files`, `.metrics_provider_options_json`, `.metrics_proxy.{base_url,path_allowlist,add_headers}`, `.dashboard_url_templates.service` | mixed | proxy allowlist `/api/v1/query_range`, `/api/v1/query` | |
| `auto_encrypt.allow_tls` / `.tls` | bool | `false` / `false` | `tls` conflicts with `auto_config`. |
| `auto_encrypt.dns_san`, `.ip_san` | list | `[]` | |
| `auto_config.enabled` | bool | `false` | |
| `auto_config.intro_token`, `.intro_token_file` | string | `""` | Env `CONSUL_INTRO_TOKEN` overrides. |
| `auto_config.server_addresses`, `.dns_sans`, `.ip_sans` | list | `[]` | |
| `auto_config.authorization.enabled` | bool | `false` | |
| `auto_config.authorization.static.*` | JWT-validation keys: `jwt_validation_pub_keys`, `oidc_discovery_url`, `oidc_discovery_ca_cert`, `jwks_url`, `jwks_ca_cert`, `claim_mappings`, `list_claim_mappings`, `jwt_supported_algs` (`["RS256"]`), `bound_audiences`, `bound_issuer`, `expiration_leeway`, `not_before_leeway`, `clock_skew_leeway`, `claim_assertions` | exactly one key source required |
| `telemetry.*` | `metrics_prefix` (`consul`), `prometheus_retention_time` (`0s`; >0 enables), `disable_hostname` (`false`), `enable_host_metrics` (`false`), `filter_default` (`true`), `prefix_filter` (list of `+`/`-`), `statsd_address`, `statsite_address`, `dogstatsd_addr`, `dogstatsd_tags`, `disable_per_tenancy_usage_metrics`, `circonus_*` (many), `certificate.{enabled,cache_duration,critical_threshold_days,warning_threshold_days,info_threshold_days,exclude_auto_renewable}` | prefix filter reloadable (docs) |

### 5.7 `limits` and `performance`

| Key | Type | Default |
|---|---|---|
| `limits.http_max_conns_per_client` | int | 200 (reloadable, docs) |
| `limits.https_handshake_timeout` | duration | 5s |
| `limits.rpc_handshake_timeout` | duration | 5s |
| `limits.rpc_client_timeout` | duration | 60s |
| `limits.rpc_max_conns_per_client` | int | 100 |
| `limits.rpc_rate` | number | infinite |
| `limits.rpc_max_burst` | int | 1000 |
| `limits.request_limits.mode` / `read_rate` / `write_rate` | string / int / int | `disabled` / -1 / -1 |
| `limits.kv_max_value_size`, `limits.txn_max_req_len` | int bytes | 512 KB |
| `performance.leave_drain_time` | duration | 5s |
| `performance.raft_multiplier` | int 0 to 10 | behaves as 5 |
| `performance.rpc_hold_timeout` | duration | 7s |
| `performance.grpc_keepalive_interval` / `_timeout` | duration | 30s / 20s |
| `performance.enable_xds_load_balancing` | bool | `false` |

RPC rate limits are reloadable (docs); the rest *open*.

## 6. `service`/`services`, `check`/`checks`, `watches`

- `service { }` registers one service; `services [ ]` several (config files only, not the HTTP API). `check { }` is one check inside a service; `checks [ ]` several. Service and check definitions are reloadable (docs). Config-file registration needs `acl.tokens.config_file_service_registration` or the definition's `token` when ACLs are on.
- Service fields (docs): `name` (required), `id` (default name), `address` (default node IP), `port`, `ports` (list of `name`/`port`/`default`), `tags`, `meta` (max 64 pairs, key 128, value 512 chars), `tagged_addresses`, `socket_path`, `enable_tag_override` (`false`), `checks`, `kind`, `proxy`, `connect` (`native` `false`, `sidecar_service`), `weights` (`passing 1`, `warning 1`), `token`, Enterprise `namespace`, `locality`. `ai` is documented as Enterprise and feature-gated.
- Check fields (docs): `id`, `name`, `ttl`, `http`, `tcp`, `grpc`, `args` (needs script checks), `interval`, `timeout` (30s script; 10s HTTP/TCP/UDP/gRPC/H2ping), `status` (default `critical`), `notes`, `service_id`. `deregister_critical_service_after`, `success_before_passing`, `failures_before_critical`, `method`, `header`, `tls_skip_verify` and the remaining fields: *open* (formal page https://developer.hashicorp.com/consul/docs/reference/service/health-check not fetched).
- `watches` (docs): list; each has `type` (`key`, `keyprefix`, `services`, `nodes`, `service`, `checks`, `event`), `args`, `handler_type` (`script`/`http`), `handler` (deprecated), `datacenter`, `token`, type fields (`key`; `prefix`; `service` plus `tag`, `passingonly`; `service` or `state`; `name`), `http_handler_config.{path,method(POST),header,timeout,tls_skip_verify}`. Reloadable (docs).

## 7. How to reproduce the observed rows

Each file is written into a directory `<dir>` and run as `podman run --rm -v <dir>:/cfg:ro,Z docker.io/hashicorp/consul:2.1.1@sha256:a88c5e1c766c8060c70310127b045ab9073b97e7bbeb81da63906c8e23738e04 validate /cfg/<file>` (a directory path or `-config-format=hcl` is added where noted).

| File (contents) | Command tail | Result |
|---|---|---|
| `a.hcl`: `datacenter="a"`, `data_dir="/tmp/x"`, `retry_join=["x"]`, `ports { grpc = 1 }`, and a line `tags=["p"]` | `validate /cfg/a.hcl` | `invalid config key tags` |
| `b.json`: `{"datacenter":"b","retry_join":["y"],"ports":{"dns":2},"bogus_key":1}` | `validate /cfg/b.json` | `invalid config key bogus_key` |
| `bad.hcl`: `ports { dns = "x" }` | `validate /cfg/bad.hcl` | decode error for `ports.dns` |
| `e.json`: `{"server":true,"bootstrap_expect":2}` | `validate /cfg/e.json` | `data_dir cannot be empty` |
| `g/a.hcl` (a.hcl without the `tags` line), `g/b.json`: `{"datacenter":"b","ports":{"dns":2},"retry_join":["y"]}`, `g/note.txt`: `x` | `validate /cfg/g` | valid; `.txt` skipped message |
| `noext` (copy of a.hcl without `tags`) | `validate /cfg/noext`; then `validate -config-format=hcl /cfg/noext` | unknown-extension error; then valid |
| `bad2.hcl`: `datacenter = ` | `validate /cfg/bad2.hcl` | `data_dir cannot be empty` |
| `dup.hcl`: `server=true`, `bootstrap_expect=3`, `data_dir="/x"`, `bootstrap_expect=1` (one per line) | `validate /cfg/dup.hcl` | valid; warning `BootstrapExpect is set to 1` |
| `s.json`: `{"data_dir":"/x","services":[{"name":"a","check":{"ttl":"10s"}}],"service":{"name":"b"}}` | `validate /cfg/s.json` | valid |
| `be.json`: `{"data_dir":"/x","server":true,"bootstrap_expect":2,"retry_join":["a"]}` | `validate /cfg/be.json` | valid; no-failure-tolerance warning |
| `bb.json`: `{"data_dir":"/x","server":true,"bootstrap":true,"bootstrap_expect":3}` | `validate /cfg/bb.json` | mutual-exclusion error |
| `cc.json`: `{"data_dir":"/x","DataCenter":"q","retry-join":["a"]}` | `validate /cfg/cc.json` | `invalid config key retry-join` only |
| `ll.json`: `{"data_dir":"/x","log_level":"INFO"}` and `llb.json` with `"bogus"` | `validate /cfg/ll.json` | both valid |

## 8. Open items

- Per-key reloadability beyond the docs list in section 3.
- The merged-result semantics for lists and maps across several files (needs a live agent or a dump command).
- Unknown-key behaviour in `-hcl` fragments and in nested blocks; whether warnings versus errors differ by key (observed only: top-level unknown key is an error).
- Enterprise-only keys, including `acl.tokens.managed_service_provider`, `autopilot.redundancy_zone_tag`, `autopilot.disable_upgrade_migration`, `autopilot.upgrade_version_tag`, `audit.*`, `locality.*`, `prefer_namespace`.
- xDS, gossip, raft, serf, global-registry parameter pages (not read), `config_entries`, `enable_central_service_config`, and all Enterprise-only keys.
- go-sockaddr template functions and the in-house evaluator specification.
