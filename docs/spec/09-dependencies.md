# 09 — Dependencies

unsu uses the same versions as ronin for every crate and tool both projects use, so shared crates (D-13) build against one dependency set. The pins below are ronin's (spec 09 there, as of 2026-10-15) and move with ronin's Renovate updates. Crates that only unsu needs are marked **new**; their exact versions are pinned in Phase 0 from crates.io (latest stable at that date).

Policy (D-11):

- **DEP-1** Use the latest stable version. Pre-releases need an ADR.
- **DEP-2** Renovate opens weekly grouped PRs. Patch/minor updates auto-merge when all gates pass. Majors are reviewed manually. A bump of a crate used by shared code lands in ronin and unsu together.
- **DEP-3** `Cargo.lock` is committed. MSRV = pinned toolchain.
- **DEP-4** Every new dependency needs: maintenance check (release in the last 12 months or justified), license allow-list (08 §7), `cargo-deny` advisories clean, a stated reason in the PR.
- **DEP-5** TLS uses **rustls** with the **aws-lc-rs** provider everywhere. No OpenSSL.

## Toolchain

| Item | Version |
|---|---|
| Rust | 1.99.0 stable, edition 2024 (same as ronin; bumped together) |
| Coverage job | pinned nightly (same as ronin) |

## Runtime crates

| Area | Crate | Version |
|---|---|---|
| Async | tokio / tokio-util / tokio-stream / futures | 1.53.3 / 0.7.20 / 0.1.19 / 0.3.34 |
| HTTP server | axum / tower / tower-http / hyper / hyper-util / http | 0.8.9 / 0.5.3 / 0.7.1 / 1.12.0 / 0.1.21 / 1.6.0 |
| HTTP client | reqwest | 0.13.5 |
| gRPC (xDS, dataplane, peering; health checks use `h2`) | tonic / prost | 0.14.6 / 0.14.6 (`prost` alone, its derive, for `Subscribe` on `0x08` in `unsu-rpc`: M10-Q1) |
| Envoy API types | `envoy-types` (Apache-2.0, **new**, ADR-0007); generation with tonic-prost-build kept as fallback | 0.8.0 |
| Internal gRPC on `0x08` (`TransferLeader`); HTTP/2 ping checks (H2PING, spec 06) | h2 | 0.4.21 (**new**, already transitive via hyper) |
| DNS | hickory-proto (**new**, same release line as hickory-resolver) / hickory-resolver | 0.26.4 / 0.26.3; a final binary needs `critical-section` with the `std` feature (ADR-0010, spike README) |
| TLS / crypto | rustls / tokio-rustls / aws-lc-rs / rcgen / x509-parser / sha2 / blake3 | 0.23.46 / 0.26.6 / 1.18.2 / 0.14.10 / 0.18.1 / 0.11.1 / 1.8.7 |
| JWT (auth methods, auto-config, intentions JWT) | jsonwebtoken | 11.1.0 |
| Raft | openraft (via shared raft crate) | 0.9.25 |
| Storage | redb | 4.4.0 |
| State store | imbl / arc-swap | 7.0.2 / 1.9.2 |
| Mux | yamux | 0.14.1 |
| Serialization | serde / serde_json / serde_with / serde_path_to_error | 1.0.230 / 1.0.154 / 3.24.0 / 0.1.20 |
| msgpack | shared in-house codec (ronin ADR-0013) | — |
| HCL (agent config, ACL rules, config entries) | in-house HCL1 reader, `crates/unsu-config/src/hcl1.rs` (M4d-Q121): hcl-rs reads HCL2, which takes some HCL1 files for something else | — |
| Templates (UI) | askama | 0.16.1 |
| Asset embed | rust-embed | 8.13.0 |
| CLI | clap / comfy-table / owo-colors / rpassword | 4.6.7 / 8.0.1 / 4.4.0 / 7.5.4 |
| Errors | thiserror / anyhow | 2.0.21 / 1.0.104 |
| Observability | tracing / tracing-subscriber / opentelemetry / metrics / metrics-exporter-prometheus | 0.1.44 / 0.3.24 (`fmt` only, no defaults: the agent's plain log lines, M4d-Q108) / 0.33.1 / 0.24.6 / 0.18.3 |
| Time / IDs | jiff / uuid | 0.2.38 / 1.28.0 |
| OS service checks (Linux), Phase 5 | zbus (systemd D-Bus) | **new** |
| Linux | nix / procfs / sysinfo | 0.32.0 (`net` only, in `unsu-sys`: `getifaddrs` for the advertise address, config.md §9.10; `if-addrs` reports whether an interface has a link, not whether it is up; and `SO_RCVBUF` of the gossip sockets, gossip.md §8.7) / 0.18.0 / 0.39.6 |
| Misc | regex / globset / semver / ipnet / url / bytes / rand / moka / backon / governor / tempfile | 1.13.1 / 0.4.20 / 1.0.28 / 2.12.2 / 2.5.8 / 1.12.1 / 0.10.3 / 0.12.16 / 1.6.0 / 0.10.4 / 3.27.0 (the data directory of `-dev`, M4d-Q105; also in tests) |
| OpenAPI | utoipa | 6.0.0 |
| systemd | sd-notify | 0.5.0 |

**Not used / built in-house:** bollard (Docker checks are three requests on `hyper`), go-bexpr (shared filter crate), Serf/memberlist (shared gossip crate, ronin ADR-0004), go-msgpack codec (shared, ronin ADR-0013), go-sockaddr templates, go-discover providers, Consul/Vault/AWS PCA API clients (thin clients on `reqwest`, as ronin ADR-0007). No `kube` crate: the Kubernetes auth method and k8s auto-join need two endpoints, done on `reqwest`.

## Dev / test crates & tools

Identical to ronin spec 09 (cargo-nextest, cargo-llvm-cov, cargo-mutants, cargo-deny/audit/machete/semver-checks/hack, cargo-fuzz, proptest, insta, rstest, mockall, similar, turmoil, shuttle, testcontainers, wiremock, axum-test, assert_cmd, tempfile, criterion, divan, typos-cli, cargo-dist). Additional test-only:

| Tool | Version |
|---|---|
| Envoy (system tests, xDS conformance) | every version in Consul 2.1.1's supported matrix, pinned by image digest |
| kind + Helm (consul-k8s suite) | pinned in `devenv/tools.toml` in Phase 4 |
| Go (black-box Go suites: `api` tests, consul-template) | same as ronin's `go_version` |

## Dev image (see [13](13-dev-environment.md))

Same base and tool versions as ronin's dev image: Debian 13 slim by digest, Node 24 LTS, protoc, bats/shellcheck/hadolint, diff-cover. It is one shared kiyome dev image for all projects (OQ-05, OQ-12).

## Front-end (vendored)

| Package | Version |
|---|---|
| @tabler/core | latest release; currently 1.8.5 (Bootstrap 5.3 base) |
| @tabler/icons | latest release; currently 3.61.0 |
| htmx.org | latest 4.x release; currently 4.0.2 (exact pin in `devenv/tools.toml`, Renovate holds 4.x) |
| @playwright/test / @axe-core/playwright (test only) | 1.64.1 / 4.13.0 |
