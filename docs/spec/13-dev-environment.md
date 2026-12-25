# 13 — Development Environment (Podman)

unsu uses ronin's development environment (ronin spec 13) unchanged in principle: all tooling runs inside a **pinned Podman image**, the host needs only Podman (D-12), and CI runs the same image. Since OQ-05/OQ-12, the image, the `./dev` wrapper and their tests live in the shared repository `kiyome-project/kiyome-crates` (image `ghcr.io/kiyome-project/kiyome-dev`), and every kiyome project pins the same digest. This document lists the requirements again with the Consul-specific parts.

## 1. Requirements

| ID | Requirement |
|---|---|
| DEV-001 | **Host prerequisite:** Podman ≥ 6.1 (rootless by default). On macOS/Windows this means `podman machine`. No Rust, Node or other toolchain is required on the host. |
| DEV-002 | **One dev image**, referenced by digest, with the toolchain and tools from [09](09-dependencies.md): Rust 1.99.0 + the pinned coverage nightly, cargo tools, musl and aarch64 cross targets, `protoc`, Node 24 LTS + Playwright, Go (for black-box Go suites), `diff-cover`, `bats`, `hadolint`, `shellcheck`, git. Every version is pinned in `devenv/tools.toml`. |
| DEV-003 | **Pinning by digest:** `devenv/image.lock`, read by every entry point. Renovate bumps tool versions and the digest together. Weekly rebuild for base-OS fixes, signed with Sigstore. `./dev image pull` only pulls the pinned digest; `./dev image verify` checks its signature. |
| DEV-004 | **`./dev` wrapper** (POSIX sh): `podman run --rm` with the pinned image, repo at `/work` (`:Z`), `--userns=keep-id`. Named volumes `kiyome-cargo-registry` and `kiyome-cargo-git` (shared by all kiyome projects), `unsu-target`, `unsu-playwright`. Env passthrough: `CARGO_TERM_COLOR`, `RUST_LOG`, `RUST_BACKTRACE`, `NEXTEST_PROFILE`, `PUBLISH` (`host:container`, publishes a port) and `NETWORK` (joins a podman network). Subcommands: `./dev <cmd…>`, `shell`, `test`, `cov`, `e2e`, `fuzz <target>`, `compose <args>`, `image pull\|build\|verify`. |
| DEV-005 | **Dev Containers:** `.devcontainer/devcontainer.json` with the same image digest, `--userns=keep-id` and the same named volumes. |
| DEV-006 | **Multi-service environments:** `devenv/compose.yaml` profiles: `reference` (Consul 2.1.1, datacenter `unsu-ref`: three servers + one client agent, ports on 127.0.0.1 only, black box; wait with `devenv/reference/ready.sh`), `envoy` (Envoy versions from the supported matrix), `vault` (Vault CA provider), `gossip` (Consul 2.1.1 pools for the gossip interop tests), `mixed` (WIRE-005: three Consul 2.1.1 servers and three `unsu agent -server`, one LAN pool and one Raft group per kind until a test joins them; internal network with static IPs and no published port; the unsu binary is mounted read-only from `target/mixed/bin/`), `federation` (Go DC ↔ unsu DC, WAN and peering), `k8s` (kind + consul-k8s, Phase 4). Started via `./dev compose --profile <profile> up -d`. `testcontainers` uses the Podman socket. |
| DEV-007 | **Privileged tests:** transparent proxy (iptables in network namespaces), OS service checks (systemd) and Docker checks run via `./dev --privileged …` on Linux hosts, the rootful `podman machine` VM on macOS, or CI VM runners. Unprivileged unit and integration tests MUST NOT need privileges. |
| DEV-008 | **No host-native builds** for development. Exception: macOS and Windows release binaries (Phase 5) on CI runners with the same pins. |
| DEV-009 | **CI parity:** every CI job that compiles or tests runs in the dev image by digest. CI fails if a job's image digest differs from `devenv/image.lock`. |
| DEV-010 | **The dev environment is code and is tested:** `hadolint`, `shellcheck` + `bats` suite for `./dev`, image smoke test (tool versions match `tools.toml`). The wrapper and image tests live in `kiyome-project/kiyome-crates`; each project's CI runs the image smoke test against its pinned digest. |
| DEV-011 | **Onboarding:** a fresh machine with only Podman runs `git clone … && ./dev test` successfully without further setup. This is the Phase 0 exit criterion. |

## 2. Layout

```
unsu/
├─ dev                        # byte-identical copy of the shared kiyome wrapper (DEV-004)
├─ devenv/
│  ├─ image.lock              # image digest (DEV-003)
│  ├─ compose.yaml            # podman-compose profiles (DEV-006)
│  ├─ tools.toml              # pinned versions, a copy of the shared kiyome tools.toml
│  └─ scripts/                # coverage.sh, mutants.sh (copies from kiyome-crates)
└─ .devcontainer/
   └─ devcontainer.json       # DEV-005
```

`dev`, `devenv/tools.toml`, `devenv/image.lock`, `devenv/scripts/coverage.sh` and `devenv/scripts/mutants.sh` are copied verbatim from `kiyome-crates` at the tag pinned for `kiyome-xtask`; the `dev-sync` CI job compares them. unsu has no `devenv/tests/`: the bats and smoke tests live in `kiyome-crates`, and CI runs the tag's `devenv/tests/smoke.sh` against unsu's `tools.toml`.

## 3. Typical usage

```sh
./dev image pull              # pull the pinned digest
./dev image verify            # verify its Sigstore signature
./dev test                    # cargo nextest run --workspace
./dev cov                     # coverage with gates (as in CI)
./dev e2e                     # Playwright UI suite against instrumented unsu
./dev compose --profile reference up -d   # Consul 2.1.1 reference cluster for compat suites
./dev compose --profile envoy up -d       # Envoy versions for compat-xds
./dev --privileged test -p unsu-sys --features system-tests
./dev shell                   # interactive shell in the container
```
