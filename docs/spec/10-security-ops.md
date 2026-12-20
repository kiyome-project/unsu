# 10 — Security & Operations

## 1. Threat model (summary)

Assets: catalog and KV data, ACL tokens, CA private keys and leaf certificates (the identity of every mesh workload), gossip keys, snapshots, the hosts that run script and Docker checks. Adversaries: unauthenticated network peers (gossip, RPC, HTTP, DNS, gRPC), rogue agents, workloads in the mesh, low-privilege token holders, malicious config entries, DNS amplification sources, malicious UI content (XSS via service names, tags, meta, KV values).

| ID | Control |
|---|---|
| SEC-001 | TLS on RPC, HTTPS and gRPC (`tls { defaults, internal_rpc, https, grpc }`), `verify_incoming`/`verify_outgoing`, `verify_server_hostname` with `server.<dc>.<domain>` SAN, auto-encrypt. Certificate reload on SIGHUP. |
| SEC-002 | Gossip encryption (AES-GCM keys, `encrypt_verify_incoming/outgoing`, rotation via `keyring`). |
| SEC-003 | ACLs default-deny when enabled. Every endpoint, DNS lookup form and gRPC method has an ACL test matrix (anonymous / insufficient / sufficient / management). |
| SEC-004 | Secrets (token SecretIDs, CA keys, gossip keys, Vault tokens, snapshot contents) use `secrecy`-style wrappers: zeroize on drop, never `Debug`/logged. A CI lint greps for secret types in `tracing` fields. |
| SEC-005 | Agent: script checks off by default (`enable_script_checks = false`), remote exec off by default, `allow_write_http_from`, Docker checks only with explicit config. Checks never follow redirects to non-HTTP schemes. |
| SEC-006 | Connect: leaf-signing rate limits, SPIFFE ID validation on every CSR (a token can only get identities it may `service:write`), intentions default-deny with ACLs default-deny, mesh `allow_enabling_permissive_mutual_tls` respected. |
| SEC-007 | DNS: no recursion unless `recursors` is set; response-size limits; `udp_answer_limit`; refuses `ANY` amplification as Consul does. |
| SEC-008 | UI: auto-escaping templates, strict CSP, CSRF tokens, `SameSite=Strict` cookies (as ronin). |
| SEC-009 | Fuzzing of every parser that takes untrusted input (see 08). |
| SEC-010 | Secure-by-default deviations from Consul 2.1 behaviour only with a `compat_mode` switch (OQ-09). |
| SEC-011 | Release artifacts: SBOM, Sigstore signatures, SLSA level-3 provenance. Security disclosure policy (`SECURITY.md`), advisories via GHSA. |

## 2. Observability

- Metrics: Consul-compatible metric names (`consul.*` prefix retained for dashboard compatibility; `telemetry.metrics_prefix` honoured) for Prometheus, statsd, dogstatsd and circonus where OSS; `/v1/agent/metrics`.
- Logs: `tracing` with text/JSON output (`log_json`), `log_level`, `log_file` rotation as in Consul config. `unsu monitor` / `/v1/agent/monitor`.
- Tracing: OpenTelemetry OTLP export (an unsu addition, off by default, OQ-06), with spans for RPC, raft apply, anti-entropy, xDS pushes, DNS queries.
- `unsu debug` produces a bundle with the same layout as Consul's (agent info, members, metrics, logs, profiles via `pprof`/tokio-console on Linux).

## 3. Packaging

- Linux binaries: fully static musl builds for all roles (unsu needs no libseccomp, unlike ronin's client). macOS universal and Windows builds. Built with `cargo-dist`.
- Container image (distroless), systemd unit with `sd_notify`, Debian/RPM packages.
- Envoy is not bundled; `unsu connect envoy` finds it on `PATH` or via `-envoy-binary`, as Consul.
- `unsu version` prints the unsu version plus the compatible Consul version and protocol versions.
