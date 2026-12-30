# 08 — Testing & Quality

> **Rule zero:** no code merges without tests that exercise it. Coverage is measured on every PR and the gates are hard. The gates and their tooling are ronin's (shared `xtask`, D-13); this document lists what is the same and what is Consul-specific.

## 1. Definition of done (per PR)

1. Unit tests for every new/changed function, including the error paths.
2. Requirement IDs touched are referenced by at least one test (`// req: XXX-nnn`).
3. Coverage gates pass (§3). Coverage of changed lines ≥ 90 %.
4. `cargo fmt`, `clippy -D warnings` (pedantic set per workspace lints), `cargo deny`, `cargo machete`, `typos`, `cargo semver-checks` (for `unsu-api`) all pass.
5. Compat fixtures are updated or added if a wire/API/DNS/xDS surface changed.
6. Docs are updated (spec/ADR if a decision changed).

## 2. Test pyramid

| Layer | Tooling | Scope |
|---|---|---|
| Unit | `cargo nextest`, `rstest` (tables), `proptest`, `insta` | Pure logic: FSM, ACL, intentions, discovery chain, xDS generator, DNS answers, check state machines, config merge. Most of the coverage. |
| Model/simulation | `turmoil` (deterministic network + time), fake `Clock`/`Rng` | Raft, RPC, anti-entropy, session TTLs, replication, peering streams, agent cache refresh |
| Crate integration | `tests/` per crate, `unsu-testkit` in-process cluster (N servers + M agents, in-memory transport) | Register → health → DNS/HTTP answer; config entry → proxy snapshot → xDS |
| Conformance / differential | Reference Consul 2.1.1 in containers (`testcontainers`) vs unsu | API, DNS, CLI, wire, xDS, snapshots |
| System / E2E | Real Linux VMs (privileged), real Envoy, Docker, iptables, Vault, kind (consul-k8s) | checks, transparent proxy, mesh traffic, CA providers |
| UI E2E | Playwright + axe | See [07 §5](07-ui.md#5-testing-the-ui) |
| Chaos / linearizability | turmoil fault injection + Elle/Porcupine-style checker | Raft, KV CAS, sessions/locks, txn |
| Fuzz | `cargo-fuzz` (libFuzzer) | msgpack codec, DNS queries, HCL config, ACL rules parser, bexpr filter, HTTP params, snapshot restore, config entries JSON, gRPC messages |
| Performance | `criterion`/`divan` micro, `bench/` macro | NFR-1…8, regressions > 5 % fail nightly |

## 3. Coverage

Same gates as ronin (COV-1…COV-8), with these crate lists:

| ID | Gate |
|---|---|
| COV-1 | **cargo-llvm-cov** with `--branch` on the pinned nightly coverage job. |
| COV-2 | **Per crate: ≥ 90 % line, ≥ 80 % branch.** Workspace total is reported but is not a gate. |
| COV-3 | Stricter crates: `unsu-fsm`, `unsu-state`, `unsu-acl`, `unsu-connect`, `unsu-discochain`, `unsu-xds` (generator), `unsu-dns` (answer builder) require **≥ 95 % line / ≥ 90 % branch**. Shared crates keep the thresholds ronin sets for them. |
| COV-4 | **Patch coverage ≥ 90 %** for changed lines. |
| COV-5 | **No ratchet-down:** a PR may not lower any crate's coverage by more than 0.1 pp. |
| COV-6 | Exclusions only via `#[cfg_attr(coverage_nightly, coverage(off))]` with a `// coverage-exempt: <reason>` comment, listed in `docs/coverage-exemptions.md`. |
| COV-7 | Coverage from integration, E2E and system-VM runs is **merged** into the gating report. |
| COV-8 | **Mutation testing** with `cargo-mutants`: nightly on COV-3 crates with a mutation score ≥ 85 %; on PRs incrementally (`--in-diff`). |

## 4. Traceability

`cargo xtask trace` scans for `req:` tags and produces `target/trace.html`: requirement → tests → last result. Every MUST requirement in `docs/spec` must have ≥ 1 test before its phase exit.

Some requirements have a gate instead of a test: `ARC-4` the lint `unsafe_code`, `ARC-2` and `ARC-8` `cargo xtask layers` and the review, `ARC-5` the review, `COV-*` the coverage gate and the mutation tests, `DEP-*` `cargo deny`, `Cargo.lock` and the review.

## 5. Compatibility suites (differential testing)

| Suite | Method |
|---|---|
| `compat-api` | Scenario corpus (`fixtures/api/scenarios/*.toml`) replayed against Consul 2.1.1 and unsu with `cargo xtask fixtures record`, normalised (UUIDs, timestamps, indexes, addresses, node IDs mapped symbolically) and compared with `cargo xtask fixtures compat` against a list of known failures, each with its reason. Same recorder as ronin. |
| `compat-dns` | Query corpus (all lookup forms × record types × config variants) recorded from Consul 2.1.1 and asked of a cluster of unsu servers (`fixtures/dns/compat.sh`); compared as sets, and by the orders seen in 60 repeats, with `cargo xtask fixtures compat-dns` against a list of known failures, each with its reason. χ² over answer ordering is a unit test of `unsu-dns`. |
| `compat-sdk` | Go `api` package tests, Terraform provider acceptance tests, consul-template and envconsul integration tests against unsu (CR-5). |
| `compat-cli` | Golden output for every command/flag combination in `fixtures/cli/`, recorded from Consul 2.1.1 and run with `unsu` against a cluster of unsu servers (`fixtures/cli/compat.sh`); compared byte for byte, help by its flags and commands, with `cargo xtask fixtures compat-cli` against a list of known failures, each with its reason. |
| `compat-config` | Corpus of agent config files (docs examples, Helm chart output, generated) → `unsu validate` and `/v1/agent/self` config view compared. |
| `compat-wire` | Codec golden tests, plus **mixed clusters**: unsu servers + Go agents, Go servers + unsu agents, Go DC ↔ unsu DC WAN federation and peering in both roles. |
| `compat-xds` | Per scenario, Envoy `config_dump` from Go Consul vs unsu (normalised), plus the traffic suite (XDS-003) with real Envoys. |
| `compat-snapshot` | SNAP-004: the archives recorded from Consul 2.1.1, one with ACLs, each restored into unsu, written to, saved, and restored into a real Consul 2.1.1 (`fixtures/snapshot/compat.sh`); what both answer, with ACLs as three tokens see it, and every record of the archives by its hash are compared with `cargo xtask fixtures compat-snapshot` against a list of known failures, each with its reason. |
| `compat-k8s` | consul-k8s Helm install against unsu servers in kind: connect-inject, catalog sync, API gateway (nightly, Phase 4). |

## 6. Linearizability & chaos

Scenarios: leader kill, partition (majority/minority), clock skew, disk-full, slow fsync, message reorder/dup, agent flapping. Histories of KV CAS, session locks (`consul lock` semantics), txn and catalog registrations are checked for linearizability (default and `consistent` modes) and for documented staleness bounds (`stale`). Raft invariants are asserted inside the turmoil sim on every step.

## 7. CI

- **GitHub Actions** under `kiyome-project`, as ronin (OQ-08). Every compile/test job runs in the pinned dev image digest (DEV-009).
  - PR: fmt, clippy, deny, unit+integration, coverage gates, patch coverage, fuzz smoke (60 s/target), UI E2E, compat-api/dns/cli subsets, similarity scanner (CR-4).
  - Nightly: full compat suites, mixed clusters, system VMs (privileged: iptables, Envoy, Docker, Vault, kind), mutation testing, fuzz (1 h/target, corpus persisted), chaos, benchmarks.
- Required checks block merge. Flaky tests are quarantined only with an issue and a 14-day expiry. `nextest` retries are not allowed for gating.
- Supply chain: `cargo-deny` (licenses: Apache-2.0/MIT/BSD/ISC/Unicode/Zlib/MPL-2.0 for deps; ban BUSL), `cargo-audit`, SBOM (CycloneDX), reproducible release builds, Sigstore signing.
- A change to a shared crate runs both ronin's and unsu's PR suites before it is released in `kiyome-project/kiyome-crates` (ADR-0006).
