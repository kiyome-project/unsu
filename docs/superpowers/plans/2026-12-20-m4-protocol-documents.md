# M4 (Protocol Documents) Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Write the first unsu protocol documents and their fixtures (spec 02 §3, Phase 0 list in spec 11): the licence inventory, the RPC and snapshot formats, the gossip delta to ronin, DNS, the HTTP API core, the agent configuration surface, and the wire-schema base and overlay. The M5 spikes and the Phase 1 implementation are built from these documents alone.

**Architecture:** This is **protocol-team work** (CR-3). Every task is carried out by an agent acting as protocol team. It may read public docs, the Consul 2.1.1 reference binary and its traffic (black box), and **MPL-2.0 sources only**: Consul tags and directories whose nearest `LICENSE` is MPL-2.0 (Task 1 decides which), and MPL/MIT/BSD/Apache dependencies (hashicorp/raft, memberlist, serf, yamux, go-msgpack, net-rpc-msgpackrpc, go-bexpr). Output is prose, tables and recorded fixtures: facts, not expression. No code is copied, and nothing from a BUSL file is read. The reviewer of each task acts in the spec's **Reviewer** role and checks "facts not expression" plus sources (CR-1). Implementation agents in M5 and later read only `docs/` and `fixtures/`.

**Tech Stack:** Markdown in `docs/protocol/`, fixtures in `fixtures/`, the M3 tools (`fixtures/api/record.sh`, `fixtures/wire/capture.sh`, the `reference` compose profile), `gh api` for reading LICENSE files and MPL sources at a tag, kiyome-crates' `devenv/schema-extract/extract.sh`.

**Spec:** `docs/spec/02-clean-room.md` (roles, CR-1 to CR-7, §3 deliverables), `docs/spec/04-compatibility.md` (API, DNS, WIRE, SNAP requirements), `docs/spec/11-roadmap.md` Phase 0, `docs/adr/0014-domain-model-generation.md`, ronin's protocol docs as the structural model (`git -C ../ronin show origin/main:docs/protocol/<file>`).

## Global Constraints

- Clean room: read only what the Architecture paragraph allows. Before Task 1 lands, read no Consul source at all. Each document opens with a **Sources (CR-1)** table: source, licence, used for. MPL files are cited with path and tag or commit.
- Write facts, not expression: tables, field lists, byte layouts, observed values. Never paste source code or comments. Go identifiers appear only where they are wire-visible names (JSON keys, msgpack field names, RPC method names, config keys).
- Every recording is made from the pinned reference image with the M3 tools, recorded twice, and its normalisation keeps it deterministic (`cargo xtask fixtures diff`). New tools or images are pinned by digest and named in the document.
- Each document carries a status line ("Status: Phase 0 draft …") and marks gaps as *open*.
- Documents go in `docs/protocol/`. Fixtures go in `fixtures/` following `fixtures/README.md`. Update the path table there.
- Work on a branch in a worktree, and land the branch by PR with green CI. `./dev typos` must pass. Conventional commits (`docs(protocol): …`, `feat(fixtures): …`), no attribution lines.

## Tasks

| # | Task | Delivers | Depends on |
|---|---|---|---|
| 1 | Licence inventory (OQ-02) | `docs/protocol/licenses.md`: licence of the repository root and of `api/`, `sdk/`, `proto-public/`, `envoyextensions/`, `troubleshoot/`, `agent/structs` at tags v1.16.0, v1.16.1, v1.16.2, v1.17.0, v2.1.1; the last MPL tag; spec 12 OQ-02 updated | — |
| 2 | RPC wire protocol | `docs/protocol/rpc.md`: connection types by first byte (observed 0x04, 0x05; the others from MPL sources of the last MPL tag), yamux, the msgpack-RPC request/response framing, codec settings compared with ronin's rpc.md, method names and the request/response struct of each method in the capture, the snapshot stream connection | 1 |
| 3 | Snapshot format | `docs/protocol/snapshot.md`: archive layout of `fixtures/wire/rpc/consul-2.1.1/snapshot.snap`, metadata, checksums, record framing, the message type IDs present and their record structs | 1 |
| 4 | Wire schema base and overlay | `docs/protocol/schema/{README.md,roots.txt,consul-<last-mpl>.toml,consul-2.1.1.toml}`: base extracted with `extract.sh` from `agent/structs` at the last MPL tag for the types of Tasks 2 and 3; overlay of 2.1.1 changes with evidence (captures, MPL `api` package at 2.1.1 if Task 1 says MPL, public docs) | 1, 2, 3 |
| 5 | Gossip delta | `docs/protocol/gossip.md`: Consul's use of Serf/memberlist relative to ronin's gossip.md: library versions in the 2.1.1 binary (`go version -m`), LAN and WAN ports, the tag set of servers and clients (observed through `consul members -detailed` and `/v1/agent/members`), user-event and query names, keyring, coordinates | 1 |
| 6 | DNS interface | `docs/protocol/dns.md` + `fixtures/dns/`: lookups of DNS-001/002 against the reference cluster, with raw response bytes and a decoded form per query, normalised (IDs, TTL-independent fields), ordering and shuffling observed, NXDOMAIN/NOERROR/REFUSED cases, SOA/NS | — |
| 7 | HTTP API core | `docs/protocol/http-api.md` + scenarios and recordings for status, agent (self, members, services, checks, service register/deregister, maintenance), catalog (register, deregister, nodes, services, service, node), health (node, checks, service, state), kv (put, get, recurse, keys, cas, delete, acquire/release), session (create, info, list, renew, destroy), txn; conventions (headers, consistency modes, blocking queries, error bodies) | — |
| 8 | Agent configuration | `docs/protocol/config.md`: config file formats, merge rules, and the keys that the reference and capture configs use plus the keys spec 03 §6 names, each with type, default and reloadability from the public docs; the rest marked *open* | — |

Tasks 5–8 do not depend on each other or on Task 1, so they can run in parallel with Tasks 1–4 (different files). Task 4 runs last.

## Task details

Each task follows the same steps:

- [ ] **Step 1:** List the sources the task will use (CR-1) before reading any of them. For Consul sources, confirm the licence from `docs/protocol/licenses.md` (Task 1).
- [ ] **Step 2:** Observe or record. Use `record.sh`, `capture.sh`, `consul` CLI calls in the reference containers, or `gh api repos/<owner>/<repo>/contents/<path>?ref=<tag>` for MPL files. New fixtures go under `fixtures/` and are recorded twice.
- [ ] **Step 3:** Write the document from those facts in ronin's structure: status line, Sources table, numbered sections, *open* markers.
- [ ] **Step 4:** Check it: `./dev typos`. Run `fixtures diff` for new recordings. Confirm that every claim points to a source row, and that no code or comment text was copied.
- [ ] **Step 5:** Commit.

Task-specific requirements:

- **Task 1:** Read only `LICENSE` files and `go.mod`/`LICENSE` at directory level (no source) via `gh api`. The table lists tag × directory → licence (SPDX) with the blob SHA. Conclude with the last tag whose root and `agent/structs` are MPL-2.0, and which directories are MPL-2.0 at v2.1.1. Update spec 12 OQ-02 with the answer (status resolved, date).
- **Task 2:** The capture (`fixtures/wire/rpc/consul-2.1.1/`) is the primary source. Decode it with a throwaway script in the scratch directory, never committed, and record only facts. For each method in the capture, give the request and response field names as observed, and name the Go struct from the MPL sources of the last MPL tag. Compare codec settings with ronin's `docs/protocol/rpc.md` §3 and list every difference; "same as ronin" is an explicit result.
- **Task 3:** Name every record type ID present in `state.bin` and count its records. Record type names come from the MPL sources of the last MPL tag, by ID. IDs not present there are marked *open (2.x addition)*.
- **Task 4:** Run `extract.sh --repo hashicorp/consul --tag <last-mpl> --dir agent/structs --roots docs/protocol/schema/roots.txt --out docs/protocol/schema/consul-<last-mpl>.toml`. If the extractor cannot handle Consul's struct tags, stop and report. That is a kiyome-crates change for the implementation side, and the controller plans it. The overlay has evidence per entry, in the same format as ronin's `nomad-2.0.7.toml`.
- **Task 6:** Pick a DNS client that is already in a pinned image, or pin a small image by digest. Record the raw response bytes in hex together with a decoded form. Cover A, AAAA, SRV, PTR, TXT, SOA, NS and ANY; node, service, tagged service, RFC 2782, prepared-query and `addr` forms; unknown names; UDP and TCP.
- **Task 7:** One scenario per route group, recorded with `record.sh`. Normalisation follows `fixtures/README.md`. Blocking queries use `index`/`wait` with captured indexes. Error bodies are recorded verbatim.
- **Task 8:** Public docs only (developer.hashicorp.com, v2.1.x pages). No source.

## Review

Each task gets one reviewer in the Reviewer role, which checks three things:
- Every claim traces to a listed source.
- No code or comment text is reproduced.
- The fixtures are deterministic.

The final M4 review checks that the documents are consistent with each other (rpc ↔ snapshot ↔ schema) and against spec 04.
