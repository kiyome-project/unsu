# Phase 1 M2 (Protocol Documents for Phase 1) Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Give the Phase 1 implementation (M3–M7 of `2026-12-21-phase-1.md`) every protocol fact it needs, as documents and recorded fixtures:
- the HTTP routes still missing, and the list of Phase 1 routes that defines "covered routes" for the exit criterion;
- the blocking-query index rules;
- DNS for `.query` and PTR;
- the CLI output of the Phase 1 commands;
- a populated Go snapshot for SNAP-001, with the FSM message-type table;
- the RPC methods behind every Phase 1 route;
- JSON facts for the wire schema;
- the `/v1/internal/*` inventory.

**Architecture:** This is **protocol-team work** (spec 02, CR-3). Every task runs as an agent in the protocol-team role, under the same rules as Phase 0 M4 (`2026-12-20-m4-protocol-documents.md`).
- **Sources the agent may use:**
  - public docs: product documentation and reference pages. Release notes and changelogs are **not** public docs.
  - the pinned Consul 2.1.1 reference image as a black box;
  - MPL-2.0 sources only: Consul v1.16.1 root and `agent/structs`; at v2.1.1 only `api/`, `sdk/` and `proto-public/` (`docs/protocol/licenses.md`);
  - MPL/MIT/BSD/Apache dependencies and ecosystem tools whose licence the Sources table names.
- **Output:** prose, tables and fixtures. Facts, not expression; no copied code or comments.
- **Readers:** implementation agents in M3 and later read only `docs/` and `fixtures/`.

**Tech Stack:** Markdown in `docs/protocol/`, fixtures in `fixtures/`. Tools:
- `fixtures/api/record.sh` with `cargo xtask fixtures record` and `fixtures diff`;
- `fixtures/dns/record.sh`;
- `fixtures/wire/capture.sh`;
- the `reference` compose profile (isolated: the internal network `unsu_ref`, client agent `10.89.240.31`, ports through `reference-ports`);
- `gh api` for MPL files at a tag.

**Spec:**
- `docs/spec/02-clean-room.md`;
- `docs/spec/04-compatibility.md` (API-001–010, BQ-1–4, DNS-001–006, CLI-001–004, WIRE-004/005/007, SNAP-001–003);
- `docs/spec/05-server.md` §1–§4;
- `docs/spec/11-roadmap.md` Phase 1;
- `docs/superpowers/plans/2026-12-21-phase-1.md` (M2 row, P1-Q3, P1-Q4);
- the "Carried follow-ups" in `docs/superpowers/plans/2026-12-20-m6-phase-0-exit.md`.

## Global Constraints

- **Clean room.**
  - Read only the sources the Architecture paragraph allows.
  - Each document, or each new section, extends the document's **Sources (CR-1)** table: source, licence, what it was used for. MPL files are cited with path and tag.
  - Never read BUSL files (Consul at 2.x outside `api/`, `sdk/`, `proto-public/`; Consul releases after v1.16.x).
  - Never read release notes or `CHANGELOG.md`.
- **Facts, not expression.** Go identifiers appear only as wire-visible names: JSON keys, msgpack keys, RPC method names, config keys, CLI flags.
- **Recordings.** Every recording comes from the pinned reference image through the tools above. It is recorded twice, and `./dev cargo xtask fixtures diff` (or the tool's own diff) shows it deterministic. A new image is pinned by digest.
- **Test-cluster isolation** (user rule, 2026-12-21). Any new cluster or agent container joins by static IP on an `internal` podman network. No Consul agent sits on a network with egress. Ports are published only through a non-agent forwarder, on 127.0.0.1.
- **Status and gaps.** Every touched document gets a status line ("Status: Phase 1 M2, 2026-12-21 …"). Gaps are marked *open*.
- **Process.** Work on a branch in a worktree and land it by PR with green CI. `./dev typos` passes. Conventional commits (`docs(protocol): …`, `feat(fixtures): …`), no attribution lines.
- **README.** `fixtures/README.md`'s path table and recording commands stay current. They still name `unsu_default` and `consul-client`; Task 1 fixes that.

## Tasks

| # | Task | Delivers | Depends on |
|---|---|---|---|
| 1 | HTTP routes for Phase 1 | Scenarios, recordings and `http-api.md` sections for:<br>• coordinate (`datacenters`, `nodes`, `node/:node`, `update`)<br>• prepared queries (CRUD, `execute`, `explain`, templates, single DC)<br>• operator raft (`configuration`, `peer` DELETE, `transfer-leader`)<br>• operator autopilot (`configuration` GET/PUT with CAS, `health`, `state`)<br>• snapshot (GET status and headers, PUT restore status; body bytes not recorded)<br>• `agent/self` `Config`/`Member`/`Stats` shape, `agent/members`, `agent/host`<br>• the open catalog/health parameters `near` and `node-meta`<br>Also §6 **Phase 1 route list**: method × path × scenario, which defines "covered routes" for P1-Q3. `fixtures/README.md` brought up to date. | — |
| 2 | Blocking queries and consistency | `http-api.md` §3.4/§3.2 extended:<br>• the per-table index of every Phase 1 table: catalog nodes, services, checks, sessions, coordinates, prepared queries, KV, tombstones after delete;<br>• what wakes what;<br>• the index after `snapshot restore` (BQ-2, from a curl session);<br>• `stale`, `consistent` and default headers (`X-Consul-LastContact`, `KnownLeader`, `Effective-Consistency`);<br>• measured default wait, maximum wait and jitter;<br>• the HTTP timeout discrepancy (observed 15 min read/write, 10 s header, 2 min idle vs the documented 30 s), with the observation method. | — |
| 3 | DNS core gaps | `dns.md` + `fixtures/dns/`, recorded:<br>• `.query` forms, including a template query and an unknown query;<br>• PTR for IPv4 and IPv6 node and service addresses;<br>• the `<node>.node.<dc>.dc` and `<dc>` forms;<br>• `only_passing` versus critical instances;<br>• `udp_answer_limit`/`a_record_limit` variants (DNS-003), as a second client config variant on the reference cluster.<br>The old `web-pq` hard-coding (M5 minor) is replaced by a recorded query. | — |
| 4 | CLI core | `docs/protocol/cli.md` and `fixtures/cli/` golden output (stdout, stderr, exit code) for:<br>• `members` (plain, `-detailed`);<br>• `catalog datacenters`, `catalog nodes`, `catalog services`;<br>• `services register` and `deregister`;<br>• `kv get`/`put`/`delete`/`export`/`import` (incl. `-recurse`, `-detailed`, `-cas`);<br>• `lock` (child exit code, `-n`, `-timeout`);<br>• `operator raft list-peers`, `remove-peer`, `transfer-leader`;<br>• `operator autopilot get-config`, `set-config`, `state`;<br>• `snapshot save`, `restore`, `inspect` (plain and `-format=json`);<br>• `info`, `version`, `validate` (valid and invalid config).<br>Also: the global HTTP flags and env vars of CLI-002, the full OSS command list (CLI-001), and the normalisation rules the golden files use. | — |
| 5 | Snapshot and FSM message types | `snapshot.md` extended:<br>• the FSM message-type table, ID → name → request struct (v1.16.1 MPL), plus IDs seen in 2.1.1 that v1.16.1 lacks;<br>• the "ignore unknown" flag bit (FSM-2);<br>• which IDs are Phase 1;<br>• `fixtures/snapshot/consul-2.1.1/`, a snapshot of a cluster populated with every Phase 1 table (nodes, services, checks, KV including tombstones, sessions with locks, prepared queries including a template, coordinates, autopilot config), plus the HTTP state of that cluster recorded right before the save as the SNAP-001 oracle;<br>• `snapshot inspect` output for it (also used by Task 4). | — |
| 6 | Wire schema for Phase 1 | `docs/protocol/schema/`:<br>• roots and overlay for every request/reply struct of Task 7 and every record type of Task 5;<br>• the missing overlay types `api.KVOp`, `types.CheckID`, `types.NodeID`;<br>• JSON facts (`json` names, `omitempty`, fields present in one format only) for the API types the Task 1 recordings return, so that `cargo xtask schema-check` checks JSON;<br>• a protocol-team review of `samples.toml` and of the schema README edit the implementation team made in M5. | 5, 7 |
| 7 | RPC methods for Phase 1 and the Raft byte | `rpc.md` extended:<br>• §5 table of the RPC method behind every route of Task 1's list (method name, request and reply struct, v1.16.1 name or *2.x*), from a new capture with `fixtures/wire/capture.sh` and a workload that exercises every Phase 1 route through the client agent (`fixtures/wire/rpc/consul-2.1.1-phase1/`, PROVENANCE and workload log);<br>• an error reply captured (§3 *open*);<br>• the reverse side of WIRE-005: what a Go 2.1.1 server does with the byte `0x55`, plain, inside `0x03` TLS, and on a mutual-TLS-capable server (logs, close timing, bytes back), added to §8. | — |
| 8 | `/v1/internal/*` inventory (OQ-09) | `http-api.md` §7: every `/v1/internal/*` route that consul-template, the Terraform `consul` provider, envconsul, consul-k8s and the Go `api` package at v2.1.1 call, each with the licence and file of the source it was found in; the remaining internal routes and their 404 expectation (API-010). Spec 12 OQ-09 updated as resolved, with this list as the answer. | — |

Tasks 1–5, 7 and 8 touch different files except `http-api.md`. Tasks 1, 2 and 8 each own different sections of it and run one after another. Task 6 runs last.

## Task steps

Each task follows the same steps:

- [ ] **Step 1:** List the sources the task will use (CR-1) before reading any of them, and check their licences against `docs/protocol/licenses.md`.
- [ ] **Step 2:** Observe or record against a fresh reference cluster. New scenarios go to `fixtures/api/scenarios/`, recorded with `fixtures/api/record.sh`, twice.
- [ ] **Step 3:** Write the document sections from those facts. Each section has a status line, Sources rows, numbered sections and *open* markers.
- [ ] **Step 4:** Check:
  - `./dev typos` passes;
  - `fixtures diff` on both recordings is empty;
  - every claim points to a source row;
  - no code or comment text is copied.
- [ ] **Step 5:** Commit.

## Task-specific requirements

- **Task 1:**
  - One scenario per route group.
  - Prepared-query `execute` runs against services with passing and critical instances. `near=_agent` is recorded.
  - Snapshot GET: record status, headers and body length only; the body itself is Task 5's.
  - The route list covers every route the Phase 1 roadmap line names. Each entry says *recorded* (with its scenario) or *open*.
- **Task 2:**
  - Concurrent observations, such as a woken blocking query, are curl sessions with wall-clock times, written up like `http-api.md` §3.4. The recorder is sequential.
  - Every claim names the run it came from.
- **Task 3:** Extend `queries.txt`, `setup.sh` and `record.sh`, keeping the twice-recorded rule. A `dns_config` variant runs as a separate client agent on the internal network with its own config file. Do not change the main reference client.
- **Task 4:**
  - Run the CLI with `podman exec` in the reference client container.
  - Normalise volatile values (indexes, IDs, addresses, timestamps, durations) with a documented sed/python step committed under `fixtures/cli/`.
  - `version` and `info` are recorded but marked as differing by design (OQ-03).
- **Task 5:** Name IDs from v1.16.1 `agent/structs` (MPL). Count the records per ID in the new snapshot. Mark IDs that v1.16.1 lacks *open (2.x)*.
- **Task 6:** Use `extract.sh` for the new roots. If the extractor cannot express a JSON fact, record it in the schema README as *open* for kiyome-crates. That is an implementation-side change, which the controller plans.
- **Task 7:**
  - Keep the capture workload in the PROVENANCE file.
  - The `0x55` probe follows the method of `fixtures/wire/capture-rpc-port.sh` (internal network, throwaway TLS keys) and records results in `workload.log`. No capture of key material.
- **Task 8:** Read only MPL, MIT or Apache sources of those tools. Name each licence in the Sources table.

## Review

Each task gets one reviewer in the Reviewer role. The reviewer checks three things:
- every claim traces to a listed source;
- no code or comment text is reproduced;
- the fixtures are deterministic.

The final M2 review checks consistency between the documents and with spec 04 and 05:
- route list ↔ RPC methods ↔ schema roots;
- snapshot IDs ↔ schema;
- CLI ↔ HTTP.

It also checks that every Phase 1 roadmap item has its facts or an explicit *open*.
