# M3 (Consul Reference Environment) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Give unsu a black-box Consul 2.1.1 reference cluster and the tools to record from it: HTTP API scenarios through `cargo xtask fixtures record`, and raw server-RPC traffic plus a snapshot through a recording TCP proxy. M4 (protocol documents) and M5 (spikes) record their corpus with these tools.

**Architecture:** A compose profile `reference` runs three Consul 2.1.1 servers and one client agent with fixed names. `fixtures/api/record.sh` restarts the profile for every scenario and drives the shared recorder from kiyome-xtask. The recording proxy moves out of ronin's spike into kiyome-xtask as `cargo xtask wire-capture`, so ronin and unsu share it (ADR-0006). A host script `fixtures/wire/capture.sh` runs its own capture network: one server, the proxy, one client agent whose server RPC goes through the proxy, and a fixed workload.

**Tech Stack:** Podman + podman-compose (host), `docker.io/hashicorp/consul:2.1.1` by digest (black box, CR-2), Rust std networking for the proxy (no new dependency), POSIX sh/bash for host scripts.

**Spec:** `docs/spec/11-roadmap.md` Phase 0, `docs/spec/13-dev-environment.md` (DEV-006, DEV-007), `docs/spec/02-clean-room.md` (CR-1, CR-2, CR-3), `docs/spec/08-testing.md` §5 (`compat-api`, `compat-wire`), Phase 0 plan `docs/superpowers/plans/2026-12-20-phase-0.md` (M3 row). Reference for the moved code: ronin `spikes/codec-msgpack/src/bin/proxy.rs` and `capture/capture.sh`, ronin `fixtures/api/record.sh` and `fixtures/README.md`.

## Global Constraints

- Repositories: `unsu` (/home/resmo/Projects/kiyome/unsu, main) and `kiyome-crates` (/home/resmo/Projects/kiyome/kiyome-crates, main). Both `main` branches have a ruleset (required checks, code-owner review, admin bypass). ronin is not touched; tell the ronin session when `wire-capture` is released so it can retire its spike proxy.
- Clean room: Consul runs only as a black box. Nobody reads Consul source. Config keys, CLI commands and API paths come from the public Consul documentation. Recordings are facts (CR-2), and their sources are named (CR-1). This plan builds tooling. It records only one smoke scenario and one capture run to prove the tools work; the M4 corpus is protocol-team work (CR-3).
- The Consul image is pinned by its multi-arch index digest (`docker.io/hashicorp/consul:2.1.1@sha256:…`), resolved in Task 1. The observed single-arch digest is `sha256:7b9b361afbb5f6017e2a35238f4245cc8e47bfc55b724b6feb3aa64f1112c129` (amd64, `consul version` prints `Consul v2.1.1`, revision 294ca169).
- Toolchain and gates as in the Phase 0 plan: run everything through `./dev`. Rust gates: fmt, clippy, nextest, `xtask layers`/`trace`/`exemptions --check`, machete, typos, deny, audit, `./dev cov`. Shell: shellcheck. kiyome-crates changes ship only in a tag whose `ci` and `downstream` runs are green; unsu then bumps `kiyome-xtask` and its verbatim files (dev-sync).
- No new Rust dependency for the proxy (std `TcpListener` and threads). Conventional commits, no attribution lines.

## Tasks

| # | Task | Repository | Delivers |
|---|---|---|---|
| 1 | Reference cluster | unsu | compose profile `reference`, server and client configs, readiness smoke script, nightly job |
| 2 | API recording | unsu | `fixtures/api/record.sh`, smoke scenario `status.toml` and its recording, determinism check |
| 3 | `xtask wire-capture` | kiyome-crates | recording TCP proxy as a shared xtask subcommand, tests; tag v0.1.3 (controller) |
| 4 | RPC capture harness | unsu | `fixtures/wire/capture.sh`: client RPC through the proxy, fixed workload, snapshot; one capture run |
| 5 | Documentation | unsu | `fixtures/README.md`, spec 13 DEV-006 profile table, CONTRIBUTING recording note |

## Open Questions

- **Q1 (Task 4, step 1):** How does a Consul client agent reach a server's RPC port through a proxy? Clients learn server RPC addresses from LAN gossip, not from config. The candidates come from the public agent config docs: (a) `advertise_addrs`, if it can advertise the RPC address separately; (b) the server's `advertise_addr` set to the proxy, with the proxy forwarding the gossip ports unrecorded. Gossip uses UDP too, so (b) needs a UDP relay. Task 4 step 1 settles it with a two-container experiment and records the answer in `fixtures/README.md`. If neither works, the fallback is (c): capture inside the server's network namespace with `tcpdump -w` and split the TCP streams afterwards. That is a larger change, and the ruling goes in the ledger.
- **Q2 (Task 1):** Does Consul 2.1.1 accept the documented `bootstrap_expect = 3` + `retry_join` setup with fixed `node_name`s on the compose network, and how long does leader election take? The readiness script waits up to 60 s.
- **Q3:** ACL-enabled and TLS-enabled profiles (`reference-acl`, `reference-tls`) are left out here. They come with the M4 epics that need them.

## Review Focus

- State from one scenario must not leak into the next: `record.sh` removes the containers and their data volumes on every restart (Task 2, step "record twice, diff clean").
- Port clashes: ronin's compose project also publishes 8500 in its `consul` profile. unsu's project name is `unsu`. The readiness script fails with a clear message if 8500 is taken instead of recording against the wrong agent (Task 1, test `refuses_a_foreign_agent`: it checks the agent's datacenter `unsu-ref`).
- The proxy must copy bytes exactly, in both directions, with half-close (Consul multiplexes long-lived connections) and many concurrent connections (Task 3 tests).
- Normalisation must make two recordings of the same scenario identical: node IDs, indexes, addresses and timing headers (Task 2).
- `capture.sh` must leave nothing running and no network behind, also when it fails (Task 4, `trap` cleanup, checked by a second run).

---

### Task 1: Reference cluster (repository: unsu)

**Files:**
- Create: `devenv/compose.yaml`, `devenv/reference/server.hcl`, `devenv/reference/client.hcl`, `devenv/reference/ready.sh`
- Modify: `.github/workflows/nightly.yml` (job `reference-smoke`)

**Interfaces:**
- Produces: compose project `unsu`, profile `reference`, services `consul-server-1..3` (hostnames and `node_name` `server-1..3`) and `consul-client` (`client-1`). Datacenter `unsu-ref`. The client publishes `8500/tcp` (HTTP), `8600/tcp+udp` (DNS) and `8502/tcp` (gRPC) on the host. Servers publish nothing. Configs are mounted read-only (`:ro,Z`). No ACLs, no TLS, no gossip encryption.
- Produces: `devenv/reference/ready.sh [--timeout SECONDS]` (host). It exits 0 once `GET http://localhost:8500/v1/status/leader` is non-empty, `GET /v1/agent/members` lists 4 alive members, and `GET /v1/agent/self` reports `Config.Datacenter == "unsu-ref"`. Otherwise it exits 1 with `ready: <reason>`.

- [ ] **Step 1:** Resolve the index digest: `podman manifest inspect docker.io/hashicorp/consul:2.1.1`, or `skopeo inspect --raw` in the dev image. Write it into compose.yaml with the tag in a comment, plus the header comment block: black box, CR-2, profile list.
- [ ] **Step 2:** Write `ready.sh` first. Run it with nothing running and check the expected failure, `ready: no agent on localhost:8500` (RED). Start a foreign agent (`podman run -d -p 8500:8500 …consul:2.1.1 agent -dev -client=0.0.0.0`) and check `refuses_a_foreign_agent`: `ready: datacenter dc1, expected unsu-ref`. Remove it.
- [ ] **Step 3:** Write the server and client configs (`server = true`, `bootstrap_expect = 3`, `retry_join` with the three server hostnames, `client_addr = "0.0.0.0"`, `data_dir` on a named volume per service) and the profile.
- [ ] **Step 4:** Run `./dev compose --profile reference up -d && devenv/reference/ready.sh`. It must exit 0. Then `./dev compose --profile reference down -v`. Run shellcheck on `ready.sh`.
- [ ] **Step 5:** Add the nightly job `reference-smoke` on `ubuntu-24.04` with host podman and podman-compose. It brings the profile up, runs `ready.sh --timeout 120`, and always runs `down -v`. Validate the YAML.
- [ ] **Step 6:** Commit `build(devenv): Consul 2.1.1 reference cluster`.

### Task 2: API recording (repository: unsu)

**Files:**
- Create: `fixtures/api/record.sh`, `fixtures/api/scenarios/status.toml`, `fixtures/api/recorded/status.json`

**Interfaces:**
- Consumes: Task 1's profile and `ready.sh`. kiyome-xtask `fixtures record|diff` with unsu's `xtask.toml` `[fixtures] index_header = "x-consul-index"`.
- Produces: `fixtures/api/record.sh [OUTDIR] [SCENARIO.toml ...]`, with the same contract as ronin's. For each scenario it runs `down -v`, then `up -d`, then `ready.sh`, then `./dev cargo xtask fixtures record --target http://host.containers.internal:8500 --out OUTDIR <scenario>`, then `down -v`. Defaults: `fixtures/api/recorded`, all scenarios.
- Produces: smoke scenario `status` with steps `GET /v1/status/leader`, `GET /v1/status/peers`, `GET /v1/catalog/nodes` and `GET /v1/agent/members`. Normalisation: `index_keys = ["CreateIndex", "ModifyIndex", "x-consul-index"]`, `headers = ["content-type", "x-consul-index", "x-consul-knownleader"]`, `addresses = true`, `volatile_keys` for measured fields seen in the recording, UUIDs mapped (default).

- [ ] **Step 1:** Write `record.sh`, adapted from ronin's script (shellcheck clean), and `status.toml`.
- [ ] **Step 2:** Run `fixtures/api/record.sh` twice, into `fixtures/api/recorded` and into `/cache/target/rec2` (via `./dev`). Then run `./dev cargo xtask fixtures diff fixtures/api/recorded/status.json /cache/target/rec2/status.json`. It must report no differences. If it reports any, add the normalisation rule the difference calls for and repeat.
- [ ] **Step 3:** Commit `feat(fixtures): Consul API recording against the reference cluster` (scenario, recording and script).

### Task 3: `xtask wire-capture` (repository: kiyome-crates)

**Files:**
- Create: `crates/kiyome-xtask/src/wire_capture.rs`, `crates/kiyome-xtask/tests/wire_capture.rs`
- Modify: `crates/kiyome-xtask/src/lib.rs` (subcommand), `CONTRIBUTING.md` (one line in the command list)

**Interfaces:**
- Produces: `cargo xtask wire-capture LISTEN UPSTREAM OUTDIR [--max-connections N]`. It accepts TCP connections on LISTEN and connects each one to UPSTREAM. Connection *k* (zero-based, in accept order) is written byte-exactly to `OUTDIR/{k:03}.c2s` and `OUTDIR/{k:03}.s2c`. Half-close is forwarded: EOF on one side shuts down the write half of the other. It runs until killed, or until `--max-connections` connections have finished (for tests). The library function is `pub fn serve(listener: TcpListener, upstream: &str, out: &Path, max: Option<usize>) -> anyhow::Result<()>`, with one thread per direction.
- No new dependency (std only). OUTDIR is created and must be empty; a non-empty OUTDIR is an error naming it.

- [ ] **Step 1:** Write the tests (`// req: DEV-006`), each against a loopback upstream:
  - `records_both_directions_byte_exact`: an echo upstream, 1 MiB of random bytes sent, then compare received data, `000.c2s` and `000.s2c`.
  - `half_close_reaches_the_upstream`: the client shuts down its write half; the upstream sees EOF and still sends a reply, which the client receives.
  - `connections_are_numbered_in_accept_order`: 3 sequential connections give `000..002`.
  - `concurrent_connections_do_not_mix`: 8 parallel clients with distinct payloads; each file holds exactly one client's bytes.
  - `non_empty_outdir_is_an_error`.
  Show RED.
- [ ] **Step 2:** Implement `wire_capture.rs` and the subcommand.
- [ ] **Step 3:** Run all kiyome-crates gates, including `./dev cov`. kiyome-xtask's line coverage must stay at or above its baseline.
- [ ] **Step 4:** Commit `feat(xtask): wire-capture recording proxy` (no push or tag; the controller releases v0.1.3 after green `ci` + `downstream` and tells the ronin session).

### Task 4: RPC capture harness (repository: unsu)

**Files:**
- Create: `fixtures/wire/capture.sh`, `fixtures/wire/capture/` (server and client config, workload script)
- Create (output of one run): `fixtures/wire/rpc/consul-2.1.1/{conns/NNN.c2s,NNN.s2c,snapshot.snap,workload.log}`
- Modify: `Cargo.toml` (`kiyome-xtask` tag v0.1.3), verbatim files from v0.1.3 (dev-sync)

**Interfaces:**
- Consumes: `cargo xtask wire-capture` (Task 3, v0.1.3); the Consul image digest from `devenv/compose.yaml`; the dev image from `devenv/image.lock`.
- Produces: `fixtures/wire/capture.sh` (host, bash, `set -euo pipefail`). It uses its own podman network `unsu-capture` with fixed IPs: server `.10`, proxy `.20`, client agent `.30`. The proxy runs `/cache/target/…/xtask wire-capture 0.0.0.0:8300 <server>:8300 /out/conns` in the dev image. The client's server RPC goes through the proxy (Q1). The workload uses `consul` CLI calls and agent API calls only: `members`, `kv put/get/delete`, service register/deregister via `/v1/agent/service/register`, `catalog services`, `health service`, `session create` + `kv put -acquire`, a `/v1/txn`, and `snapshot save` to `/out/snapshot.snap`. All commands and outputs go to `workload.log`. A `trap` removes containers and the network on exit.

- [ ] **Step 1 (Q1):** Settle how the client's RPC goes through the proxy. Use the public agent configuration docs and a two-container experiment, and prove it by a non-empty `000.c2s` after `consul members` on the client. Write the mechanism and its doc URL into `fixtures/README.md` (Task 5 references it). If (a) and (b) both fail, apply fallback (c) and record the ruling.
- [ ] **Step 2:** Bump `kiyome-xtask` to v0.1.3, copy the verbatim files from the tag, and check that dev-sync is clean.
- [ ] **Step 3:** Write `capture.sh`, the configs and the workload. Run shellcheck.
- [ ] **Step 4:** Run `fixtures/wire/capture.sh`. Expect at least one connection with non-empty `c2s` and `s2c`, a non-empty `snapshot.snap` starting with the gzip magic `1f 8b`, and a `workload.log` with every command. Run it a second time to prove cleanup: no leftover container or network, and the run succeeds again.
- [ ] **Step 5:** Commit `feat(fixtures): Consul 2.1.1 RPC capture harness and first capture` (the capture output is committed; it is the M5 codec spike's input).

### Task 5: Documentation (repository: unsu)

**Files:**
- Create: `fixtures/README.md`
- Modify: `docs/spec/13-dev-environment.md` (DEV-006 profile list: `reference` = 3 servers + 1 client, datacenter `unsu-ref`; `consul` profile wording), `CONTRIBUTING.md` (recording is protocol-team work, CR-2/CR-3; how to run `record.sh` and `capture.sh`)

**Interfaces:**
- `fixtures/README.md` has the same structure as ronin's: a path table (`api/scenarios`, `api/recorded`, `wire/rpc/consul-2.1.1/`), recording commands, the scenario format (link to kiyome-xtask's format rather than a copy, plus unsu's normalisation defaults), the Q1 mechanism with its source (CR-1), and the provenance of each committed recording (image digest, date).

- [ ] **Step 1:** Write and modify the files. Run `./dev typos`.
- [ ] **Step 2:** Commit `docs: fixtures and the reference environment`.
