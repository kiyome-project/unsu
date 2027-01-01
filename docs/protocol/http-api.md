# HTTP API core

Status: M8 task 1, 2026-12-30 (section 7.3: the Raft configuration without a quorum, G4, and `transfer-leader?id=`, G5). M5 task 1, 2026-12-25 (section 9 is new: what a server agent answers, with corrections to 3.1, 3.2, 3.4, 3.7, 4.7, 5, 7.6 and 8; second round, item `reads`: 9.5, 9.14 and 9.17; third round, items `w1` to `w20`: 9.18 to 9.25 are new, with corrections to 4.6, 4.7, 9.10, 9.12, 9.14 and 9.15; item `w23`, 2026-12-26: 9.26 is new, snapshot, operator, agent and internal routes, with corrections to 3.3, 7.3 to 7.6, 9.10, 9.13 and 9.18). M6 task 1, 2026-12-28 (section 7.2 gains the case of query names). M4d-2 task 18b, 2026-12-23 (section 4.3.1 is new, observed on 2.1.1: limits on node and service metadata in the catalog; section 4.7 gains the observed operation limit; section 7.4 gains the figures and `StableSince` of a dead server). M4d-2 task 16, 2026-12-23 (section 7.4 gains a dead server's status in the autopilot answers, observed on 2.1.1). Phase 1 M2, 2026-12-21 (sections 3.2 and 3.4 are extended in M2 task 2: consistency headers, per-table indexes and wakes, timing, restore, streaming and HTTP timeouts; sections 6 and 7 and the Phase 1 rows of section 1 are new; sections 1 to 5 keep their Phase 0 text of 2026-12-20 apart from the marked updates). Covers the status, agent, catalog, health, KV, session and transaction routes plus the conventions every route shares (Phase 0), and the coordinate, prepared query, operator Raft and Autopilot, snapshot, agent self/members/host routes and the `near` and `node-meta` parameters (Phase 1 M2). Section 8 (M2 task 8, 2026-12-21) is the `/v1/internal/*` inventory (OQ-09). Other route groups (ACL, config entries, connect, event, peering, discovery chain, ...) follow in the same form: scenario, recording, then this document. Gaps are marked *open*.

## 1. Sources (CR-1)

| Source | Licence | Used for |
|---|---|---|
| Consul HTTP API documentation, v2.1.x: <https://developer.hashicorp.com/consul/api-docs/status>, `/agent`, `/agent/service`, `/agent/check`, `/catalog`, `/health`, `/kv`, `/session`, `/txn` | public docs | Route paths, methods and parameters. Each scenario cites its pages in its header comment. The scenarios were written before the pages were read; on 2026-12-20 the Reviewer checked the session, kv, txn, agent/service, health and api-structure pages against them. The other pages (status, agent, agent/check, catalog) were not re-checked. |
| Consul HTTP API overview, <https://developer.hashicorp.com/consul/api-docs/api-structure> | public docs | Only `?pretty` and the ACL headers. Consistency modes, blocking queries, gzip and the `X-Consul-*` response headers are **not** taken from it: they rest on the recordings (and curl sessions) alone. |
| Recordings of the Consul 2.1.1 reference cluster: `fixtures/api/recorded/*.json`, made by `fixtures/api/record.sh` from `fixtures/api/scenarios/*.toml` (image pinned by digest in `devenv/compose.yaml`) | observed | Everything under "Observed" below |
| curl sessions against the same cluster on 2026-12-20 (blocking wake-ups, content hash, `X-Consul-LastContact`) | observed | Section 3.4 and the *open* items; these are not fixtures |
| Consul HTTP API documentation, v2.1.x, fetched on 2026-12-21: <https://developer.hashicorp.com/consul/api-docs/coordinate>, `/query`, `/operator/raft`, `/operator/autopilot`, `/snapshot` | public docs | Route paths, methods, parameters and documented field names of sections 7.1 to 7.5; the scenarios `coordinate`, `coordinate-cluster`, `query`, `operator-raft`, `operator-autopilot`, `operator-autopilot-health`, `snapshot` were written after the pages were read, and cite them in their header comments. The pages were read through a page-to-text converter, not the raw pages. Where the pages and the recordings differ, the recordings win and the difference is named (the restore's `Content-Type`, 7.5). |
| Consul HTTP API documentation, v2.1.x: `/agent` (self, members, host), `/catalog`, `/health` (the `near` and `node-meta` parameters) | public docs | Parameter names for `agent-self` and `near-node-meta`. The `/agent` page was cited by the M4 scenario of the same route group; for Phase 1 it was not re-read beyond the `members` and `host` entries. |
| Recordings of the same cluster made on 2026-12-21: `fixtures/api/recorded/{agent-self,coordinate,coordinate-cluster,near-node-meta,operator-autopilot,operator-autopilot-health,operator-raft,query,snapshot}.json` | observed | Everything in sections 7.1 to 7.7 marked "recorded" |
| curl sessions against the same cluster on 2026-12-21 (`curl` on 127.0.0.1:8500 through `reference-ports`) | observed | Everything in sections 7 marked "curl": shapes that a recording masks (Raft configuration entries, autopilot health entries, WAN coordinates, host keys), leader transfers, peer removal of a follower, the crash in 7.1, ordering behaviour. Not fixtures. |
| curl sessions against the same cluster on 2026-12-21 (M2 task 2; runs I, I2, W to W5, DR, J1 to J3, L, C, C2, R, R2, T of sections 3.2 and 3.4) | observed | Section 3.2 and 3.4 facts marked with a run name. Wall-clock times from `date` and curl `time_total`; a Python 3 socket client for run T. Not fixtures. |
| Recording of 2026-12-21: `fixtures/api/recorded/index-tables.json`, from `fixtures/api/scenarios/index-tables.toml` (recorded twice, equal under `fixtures diff`) | observed | The rank table of 3.4.2 |
| Consul HTTP API overview page, <https://developer.hashicorp.com/consul/api-docs/api-structure>, and the agent configuration reference (the documented 30 s read/write figure of `feature-delta.md` API-008) | public docs | Only the figure "30 s" that the observed timeouts of 3.4.5 are compared with. The figure was taken from `feature-delta.md` (Phase 0), not re-read on the page in M2 task 2; which page states it is *open* until checked. |
| `fixtures/wire/rpc/consul-2.1.1/snapshot.snap` | observed (project fixture, reference binary) | Input of the restore step in `snapshot` |
| `hashicorp/consul-template` tag v0.43.1, `hashicorp/envconsul` tag v0.14.1, `hashicorp/terraform-provider-consul` tag v2.24.0, `hashicorp/consul-k8s` tag v2.1.1 (source tarballs via `gh api repos/<repo>/tarball/<tag>`), whole trees searched with grep for `v1/internal`, `.Internal()` and `internal/` route names | MPL-2.0 (each tag's `LICENSE` file opened first: consul-template "Copyright (c) 2014 HashiCorp", envconsul "Copyright IBM Corp. 2014, 2026", terraform-provider-consul "Copyright (c) 2023 HashiCorp", consul-k8s "Copyright (c) 2018 HashiCorp"; all "Mozilla Public License" 2.0) | Section 8.1: which of these tools call `/v1/internal/*`. Facts only, no code copied. GitHub code search (`gh api search/code`, default branch) found no hit in these four repositories and was confirmed by the tag greps. |
| `hashicorp/consul` `api/internal.go` and `api/content_type.go`, and a grep over all 100 files of `api/` at tag v2.1.1 (`gh api repos/hashicorp/consul/contents/api?ref=v2.1.1`) | MPL-2.0 (`api/LICENSE` blob `7c5baa4`, `licenses.md`) | Section 8.1: the only internal route the Go `api` package calls, its method and body keys |
| curl observations of 2026-12-21 against the reference cluster: `PUT` and `GET` on `/v1/internal/service-virtual-ip` and an unknown `/v1/internal/<name>` (task 8; dated curl runs like the others in this table, no recording) | observed | Section 8.2. Not fixtures. |
| Public documentation, v2.1.x, read 2026-12-23 through a page-to-text converter: <https://developer.hashicorp.com/consul/commands/agent> (`-node-meta`, `-node`), <https://developer.hashicorp.com/consul/docs/reference/agent/configuration-file/node>, <https://developer.hashicorp.com/consul/docs/reference/agent/configuration-file/general> (`limits`), <https://developer.hashicorp.com/consul/docs/reference/service> (`meta`), <https://developer.hashicorp.com/consul/api-docs/catalog>, <https://developer.hashicorp.com/consul/api-docs/txn>, <https://developer.hashicorp.com/consul/api-docs/agent/service> | public docs | Section 4.3.1: the documented limits, and which pages state none; section 4.7: the documented 64 operations |
| Black-box runs of one 2.1.1 server, 2026-12-23, two of each item: `fixtures/server/m4d2-meta/` (`run.sh`, `m4d2_meta_probe.py`, `logs/`, `PROVENANCE`) | observed | Section 4.3.1 and the operation limit of 4.7 |
| Black-box runs of 2.1.1 server agents, 2026-12-25, two of each item: `fixtures/api/server-agent/` (`run.sh`, `probe.py`, `conf/`, `logs/`, `PROVENANCE`), and `fixtures/api/recorded-server/*.json` | observed | Section 9 |

No Consul source was read for this document, in Phase 0 or in Phase 1 M2, apart from the MPL `api/` package at v2.1.1 (`internal.go`, `content_type.go`, and a grep over the directory) for section 8: not v1.16.1 `agent/structs`, and nothing else. `docs/protocol/licenses.md` lists what is allowed. Field sets, names and values are in the recordings; they are the reference for `compat-api` (spec 04 section 1, API-001 to API-004, API-006, BQ-1, BQ-2). This document records the conventions they share and the behaviour that is easy to get wrong.

## 2. Recording procedure

- `fixtures/api/record.sh [OUTDIR] [SCENARIO.toml ...]` takes the `reference` profile down (`-v`) and up before **each** scenario, waits with `devenv/reference/ready.sh` and records through the cluster's internal network (the client agent's static address; no name is looked up). Since 2027-01-01 the script has a compose project and a subnet of its own (`unsu-record`, 10.92.240.0/24) and writes the profile's addresses, `10.89.240.x`, into the recordings. The datacenter is `unsu-ref`: three servers (`server-1` to `server-3`) and the client agent `client-1`, which every request goes through. No ACLs, TLS or gossip encryption.
- `ready.sh` now also waits for four passing `serfHealth` checks. Without that, a session created in the first seconds failed with `Missing check 'serfHealth' registration` (500); seen during recording runs, not held by any recording.
- Every scenario was recorded twice (second run into `/cache/target/rec2`) and compared with `./dev cargo xtask fixtures diff`: all ten are equal. The Phase 1 M2 scenarios were recorded twice on 2026-12-21 (into `target/rec-a` and `target/rec-b` of the worktree) and are equal as well; the committed recordings are the first run's.
- Normalisation, per scenario (reasons in the scenario comments):

| Rule | Where | Why |
|---|---|---|
| `index_keys` (`CreateIndex`, `ModifyIndex`, `LockIndex`, `x-consul-index`) become `<index:N>` by rank | `catalog`, `health`, `kv`, `session`, `txn`, `conventions` | Raft indexes depend on startup. A scenario stays rank-stable only if no startup-dependent index is in it, so node lists are filtered to the scenario's own nodes (`?filter=Node matches "ext-.*"`) and all data is in the scenario's own namespace (`ext-*` nodes, `app/`, `t/`, `conv/` keys). |
| UUIDs become `<uuid:N>` by first appearance | all | Session IDs, node IDs |
| `volatile_patterns = ['(rpc error making call: )+']` | `catalog`, `kv`, `session` | A forwarded RPC error is prefixed once or twice, depending on the server the client agent picked (`rpc error making call: Must provide node` or the same with the prefix doubled). A server that is a follower adds one prefix itself to the `Error` of a forwarded call (observed on msgpack-RPC, `rpc.md` 9.4); the second one comes from the agent's own call. |
| `volatile_keys = ["Index"]` | `txn` | The request carries a captured index in `check-index`, `cas` and `delete-cas`, and the answer's own `Index` differs. |
| `volatile_keys = ["x-consul-lastcontact"]` | `conventions` | Milliseconds since the serving server last heard from the leader; 0 on leader reads and 17 to 50 on stale and cached ones (seen with curl, not in the fixture, which masks it). |
| `volatile_keys` `DebugConfig`, `Coord`, `Stats` and the member identity keys | `agent-node` | The resolved configuration is machine specific (config is `docs/protocol/config.md`'s subject), coordinates and statistics are measured values. |
| `addresses`, `volatile_patterns` for bare IPs | `status`, `agent-node`, `conventions` | Compose network addresses |

- Steps that depend on replication wait for it: a `?stale` read can reach a server that has not applied the write yet and answer 404, so those steps repeat until the value is present and record the last answer.
- Blocking reads use captured indexes (`path_template` keeps the template in the recording). A blocking read that is *woken* by a concurrent write cannot be recorded: the recorder is sequential. Recorded blocking reads are the ones that return at once (index in the past) or that time out unchanged (index current, `wait=1s`). The wake-up behaviour in 3.4 comes from curl sessions.

## 3. Observed conventions (Consul 2.1.1, scenario `conventions`)

### 3.1 Responses

- **Content types.** JSON bodies are `application/json`. Writes whose body is empty (`PUT /v1/agent/service/register`, `/v1/agent/check/*`, `/v1/agent/maintenance`, `OPTIONS`) answer `application/json; charset=utf-8` with `Content-Length: 0`. `?raw` on KV answers `text/plain; charset=utf-8`; `?format=text` on agent health answers `text/plain`. Every error is `text/plain; charset=utf-8`, except the 409 of `PUT /v1/txn` (JSON, `application/json; charset=utf-8`).
- **Always present** (except on unknown paths, see 3.6): `Vary: Accept-Encoding` and `X-Consul-Default-ACL-Policy: allow` (the ACL default policy of this cluster, present although ACLs are off; the names as sent are in 9.5: the recordings keep lowercase header names).
- **Read endpoints that go through the server** (catalog, health, KV, session) carry `X-Consul-Index`, `X-Consul-KnownLeader: true`, `X-Consul-LastContact` and `X-Consul-Query-Backend: blocking-query`. Catalog and health reads add `X-Consul-Effective-Consistency` (`leader` by default, `consistent` or `stale` as requested). KV and session reads do not send it. Writes carry none of these headers. Agent-local reads (`/v1/agent/*`) carry none either.
- **A 404 on a KV read** has no `Content-Type`, an empty body, and still carries `X-Consul-Index`, `X-Consul-KnownLeader` and `X-Consul-Query-Backend` (the index is the table's current index, so a client can block on a missing key).
- **Gzip:** the `gzip` and `gzip-error` steps send `Accept-Encoding: gzip` and the bodies decode as plain JSON and text; the recorder's HTTP client decodes transparently and drops `Content-Encoding`, so whether and when the reference compresses is in 9.2 (from 1400 bytes on; never deflate).
- **`?pretty`** indents with 4 spaces and ends the body with a newline (`["unsu-ref"]` becomes `[\n    "unsu-ref"\n]\n`). Field order in the formatted body is the server's struct order (`LockIndex, Key, Flags, Value, CreateIndex, ModifyIndex` for a KV entry), not alphabetical; recordings sort keys, so the order is visible only in the `pretty` step's raw text.
- **JSON bodies** use PascalCase keys with the casing of the reference (`ServiceAI`, `ServiceSocketPath`, `TaggedAddresses`). Empty maps and lists are not omitted: `Meta: null` and `ServiceTags: []` appear on catalog data registered without them (which field gives which: 9.4), `{}` on agent-local data, `[]` for an empty result list. A KV entry with an empty value has `"Value": null`. Durations in session bodies are nanoseconds (`LockDelay: 15000000000`) but strings in the TTL (`"60s"`); in `/v1/agent/health/service/*` check definitions they are strings (`"0s"`).

### 3.2 Consistency modes

Recorded (scenario `conventions`) and, where marked, seen in curl sessions (2026-12-21, run **C**: each read below sent once to the client agent, 7 routes x 6 modes, headers only; run **C2**: repeats of the `?cached` health read).

| Request | Observed |
|---|---|
| default | `X-Consul-Effective-Consistency: leader` on catalog, health and prepared query reads (KV, session and coordinate reads do not send it). `X-Consul-KnownLeader: true`, `X-Consul-LastContact: 0`. |
| `?stale` | `X-Consul-Effective-Consistency: stale`, `X-Consul-LastContact` is the contact age in milliseconds. Run C saw 1 to 73 ms on the 7 routes (one sample each, the value varies with the server the agent picked; 0 when the read was served by the leader). A stale read right after a write can miss it (404) because it may be answered by a server that has not applied the entry. |
| `?stale&max_stale=10s` | Accepted; as `?stale`. |
| `?stale&max_stale=1ns` | A bound the contact age cannot meet makes the read fall back to the leader: on `/v1/catalog/nodes`, `/v1/catalog/services` and `/v1/query` run C answered `X-Consul-Effective-Consistency: leader` and `LastContact: 0`. `/v1/health/service/consul` answered `stale` with `LastContact: 0` in the same run: the leader answers there too, only the header differs. KV, session and coordinate reads ignore the bound. The whole rule: 9.10. |
| `?consistent` | `X-Consul-Effective-Consistency: consistent` (catalog, health, query) and `X-Consul-LastContact: 0` on every route of run C. |
| `?cached` | Only on some routes, listed in 9.5; the others ignore it and send no `X-Cache`. First request `X-Cache: MISS`, then `X-Cache: HIT` with an `Age` header (`0`). `Cache-Control: max-age=60` beside `?cached` also gives a HIT; without `?cached` it does nothing (9.5). `X-Consul-Effective-Consistency` stays `leader` (`stale` with `?cached&stale`). Run C: `/v1/catalog/nodes?cached` sent no `X-Cache` at all (the first request of the series, a plain 200 with `blocking-query`), `/v1/catalog/services?cached` a MISS. |
| `?cached` on `/v1/health/service/:service` | **Streaming backend, BQ-4** (run C2): `X-Consul-Query-Backend: streaming`, `X-Consul-KnownLeader: false` (even though a leader exists), `X-Cache: MISS` on the first and `HIT` after, `Age: 0`, `LastContact: 0`. The same read without `?cached` answers `X-Consul-KnownLeader: true` and `blocking-query`. See 3.4 for the same backend on a blocking read. |
| `?stale&consistent` | 400 `Cannot specify ?stale with ?consistent, conflicting semantics.` |
| `?cached&consistent` | 400 `Cannot specify ?cached with ?consistent, conflicting semantics.` |

Header summary for a server-routed read (catalog, health): `X-Consul-Index`, `X-Consul-KnownLeader`, `X-Consul-LastContact` (integer milliseconds, `0` when the leader answered), `X-Consul-Query-Backend`, and `X-Consul-Effective-Consistency` as in the table. Which routes send which of them is in 3.1.

### 3.3 Query parameters on every read

- `?dc=unsu-ref` is accepted; an unknown datacenter is 500 `rpc error making call: No path to datacenter` (also on `/v1/status/leader`). On `/v1/catalog/nodes` the failure still carries `X-Consul-Index: 1`, `X-Consul-KnownLeader: false`.
- `?peer=` is accepted and ignored (200). `?ns=` and `?partition=` are 400 with `Invalid query parameter: "ns" - Namespaces are a Consul Enterprise feature` and `Invalid query parameter: "partition" - Partitions are a Consul Enterprise feature`. **Many routes ignore one or both**: 9.10, 9.26.
- Tokens: `X-Consul-Token`, `Authorization: Bearer` and `?token=` are all accepted with ACLs off (any value).
- `?filter=` (go-bexpr): an unknown selector is **500** `Failed to create boolean expression evaluator: Selector "Nope" is not valid`; a syntax error is 500 with the parser's position text (`1:1 (0): no match found, expected: "(", ...`). Both were recorded on `/v1/agent/services` (agent-local, no RPC prefix) and, for the selector, `/v1/catalog/nodes` (with the doubled or single `rpc error making call: ` prefix). Which fields and operators a check knows: 9.17; regular expressions: 9.25.

### 3.4 Blocking queries (BQ-1, BQ-2, BQ-3, BQ-4)

Recorded (scenario `conventions`, `kv`, `index-tables`):

- `?index=0` returns at once with the current index, whatever `wait` says (9.10; `wait=0` is a different case, 3.4.1). An index in the past returns at once. An index **ahead** of the current one blocks for the wait and returns the current index (curl 2026-12-20; again after a snapshot restore, run R2, 3.4.3). A current index with `wait=1s` (or `300ms`) returns after the wait with the same body and index. Units of `wait` are Go duration strings.
- `?index=abc` is 400 `Invalid index`; `?wait=abc` is 400 `Invalid wait time` (plain text, with the `Vary` and ACL headers).
- Indexes are per table, per prefix: a read of `app/a` answers `X-Consul-Index` equal to that key's `ModifyIndex`, a recursive or `keys` read answers the highest index of the prefix, and a missing key or prefix answers the table's index (also for a deleted key, so a delete is observable).

Run list (all curl on 2026-12-21 unless said; letters are used in the rows below): **I**, **I2** per-table index after writes; **W**, **W2**, **W3**, **W5** blocked read plus a write 1 s later (W4 was a streaming wake test run against `client-1`, discarded because anti-entropy removed its data; W5 repeats it on a catalog-only node); **DR** deregister indexes (called D in the first draft); **J1** to **J3** timing; **L** long waits; **C**, **C2** consistency headers; **R**, **R2** snapshot restore; **T** HTTP timeouts.

Runs below are curl sessions of 2026-12-21 against one reference cluster brought up that morning (runs I, I2, W, W2, W3, W5, DR, J1 to J3, L, C, C2, R, R2; scripts and raw output were scratch, not fixtures), wall-clock seconds from `date` or curl's `time_total`. Run T (3.4.5) used a second cluster brought up after the first was torn down. Raft indexes are shared by all tables, so a table's index jumps by more than one: other writes (agent anti-entropy, coordinate batches) take indexes in between. Only the order and the equalities are facts; the absolute values are not.

#### 3.4.1 Timing: default wait, maximum wait and jitter

| Run | What was sent | Measured |
|---|---|---|
| **J1** (40 runs, about 09:30 UTC, while the four long runs of L were waiting) | `GET /v1/kv/<missing>?index=<current>&wait=1s`, one after the other | min 1.004 s, median 1.044, p90 1.062, max 1.065, mean 1.038. All between `wait` and `wait` + 1/16 `wait` (1.0625) plus about 3 ms of transport. |
| **J2** (12 runs, same cluster) | same with `wait=5s` | min 5.031 s, median 5.194, p90 5.287, max 5.313, mean 5.172. Upper bound `wait` + `wait`/16 = 5.3125. |
| **L-default** (one run, started 09:29:50 UTC) | `?index=<current>` without `wait` | returned after **316.10 s** = 300 s + 16.10 s; 16.10 is below 300/16 = 18.75. So the default wait is **5 minutes**. |
| **L-10m** | `wait=10m` | 612.19 s = 600 + 12.19 (bound 37.5) |
| **L-11m** | `wait=11m` | 627.15 s = 600 + 27.15 (bound 37.5): the wait **is clamped to 10 minutes**; an unclamped 11 min would be 660 s or more. |
| **L-20m** | `wait=20m` | 636.09 s = 600 + 36.09 (bound 37.5): clamped to 10 minutes |

The jitter is therefore a random addition between 0 and `wait`/16 to the (clamped) wait. Each long run is one sample: they show that the default and the maximum are as stated and that the extra time is within the bound. J1 and J2 are distribution evidence for waits of 1 s and 5 s only; for 5 min and 10 min there is one sample each.

Other `wait` values (run **J3**, 2026-12-21, `GET /v1/kv/<missing>?index=<current>&wait=...`, curl timeout 3 s unless noted): `wait=60` (no unit) is 400 `Invalid wait time` in 2 ms; `500ms` returns after 0.52 s and `1.5s` after 1.57 s (404, KV missing key); `wait=0`, `wait=0s` and `wait=1h` were still blocked at the 3 s timeout, and `wait=0` was still blocked at 20 s, so `0` is **not** "return at once" (it takes the default wait; run to its end in 9.10: 300 to 319 s).

**Wait rule (recipe).** (1) Absent `wait`: the default of 5 m (L-default). (2) `wait` above 10 m is clamped to 10 m (L-11m, L-20m). (3) The timer is the wait plus a random 0 to wait/16 (J1, J2, L). (4) `wait` of 0, negative or empty takes the default (9.10). (5) A bare `60` is 400 `Invalid wait time` (J3). (6) `wait` with `index=0` or with an index behind the current one returns at once, as without `wait` (9.10). *Open:* whether the jitter base is the clamped or the requested wait: L-11m (+27.15 s) and L-20m (+36.09 s) are both under 37.5 (600/16) and would be under 41.25 or 75 as well, so two samples do not decide; many `wait=20m` runs with an extra above 37.5 would show a requested-wait base.

#### 3.4.2 What wakes what (per-table index)

Run **I** (curl, after each write the index of every table was read; table below shows the movement seen). Run **W** (and W2, W3, W5: the same helper with other writes; curl): a read blocked with `wait=6s` and one write sent 1 s later; "woke" means the read returned after about 1.0 s with a higher index, "no" means it ran the full 6 s (6.0 to 6.4 s) and returned its starting index. The recorded scenario `index-tables` shows the same movements as ranks (170 steps, reads after each write): the two are consistent.

| Table (read) | Wakes a blocked read | Does **not** wake it |
|---|---|---|
| nodes (`/v1/catalog/nodes`) [W3, W2] | new node (1.03 s), node deregister (1.04 s) | service register on an existing node and service deregister (6.2 to 6.4 s), KV, session |
| services [W, W2, W5] (`/v1/catalog/services`, `/v1/catalog/service/:name`, `/v1/health/service/:name`) | new service, tag change, port change, service deregister (all about 1.04 s, `/v1/catalog/services`); for `/v1/health/service/:name` also check register, status change, output change and a node check (1.09 to 1.16 s) and a second instance (1.11 s) | an identical re-register, a new node without service (`/v1/catalog/services`), a service of another name (`/v1/catalog/service/w`, `/v1/health/service/w`), a status write that changes nothing, KV |
| checks [W2, W] (`/v1/health/state/:s`, `/v1/health/node/:n`, `/v1/health/checks/:s`) | check register and status change (`health/state/any` 1.04 s, `health/state/passing` 1.04 s, `health/node` 1.03 s) | an identical re-register, KV |
| sessions [W, I2] (`/v1/session/list`, `info`, `node`: one index) | session create (1.05 s); destroy and TTL expiry move the index (3.4.2 bullets) | KV writes, a renew |
| coordinates [W, I] (`/v1/coordinate/nodes`) | a coordinate update once the batch is applied (2.65 s after the PUT, once); deregister of a node that had a coordinate moves the index | catalog and KV writes |
| prepared queries [W2] (`/v1/query`) | create (POST), update, delete | no other write was tried against it except KV and session writes in the run-I index reads (they did not move it) |
| KV [W, W2, I] | a put of a changed value, a delete (1.04 s), a put of a missing key (1.03 s), a session destroy that releases a lock (1.03 s) | a put of the same value (6.36 s); for a key or a prefix with entries, a write to another key or prefix |

Per read route (reported index = the tables whose maximum a fresh read reports; wake = the tables whose change wakes a blocked read). **A blocked read wakes only on its own wake tables, and a fresh read reports the maximum index over its index tables, so the reported index can jump without a wake.** Derived from the rank table below (recording `index-tables`, "rec") and the runs named.

| Route | Reported index follows | Wakes on | Evidence |
|---|---|---|---|
| `/v1/catalog/nodes` | nodes and services (not checks) | nodes | rec rows 2 to 4, 16, 17 (reported); W3, W2 (wakes: service add and remove did not wake) |
| `/v1/catalog/services` | services (a node-only add left 17 unchanged) | services | I, W |
| `/v1/catalog/service/:name`, `/v1/health/service/:name` | nodes, services and checks | `health/service`: services, checks and node checks; `catalog/service`: a service change of its own name (a service of another name did not wake it, W). Whether `catalog/service/:name` wakes on a check change is *open*: register a check on a service and time a blocked `catalog/service/:name`. | rec rows 2 to 5 (`catalog/service` moved on the bare node add and on both check writes), W, W5 |
| `/v1/health/state/:state`, `/v1/health/node/:node`, `/v1/health/checks/:service` | checks (a service deregister also moved them, DR, rec row 16) | checks | rec, I, W (`state/any`, `state/passing`, `node`); `checks/:service` wake not run, *open* |
| `/v1/catalog/node/:node`, `/v1/catalog/node-services/:node` | *open* (not read in a table run) | `node-services`: a service register woke it (W2, 1.04 s); `node/:node` not run | W2 |
| `/v1/session/list`, `info/:id`, `node/:node` | sessions (one index) | sessions | I2, rec |
| `/v1/coordinate/nodes`, `node/:node`, `datacenters` | coordinates (`nodes` only measured) | coordinates, on the batch timer | I, W |
| `/v1/query`, `/v1/query/:id` | prepared queries | prepared queries | rec, W2 |
| `/v1/kv/:key`, `?recurse`, `?keys` | KV, including tombstones; a missing key or empty prefix reports the table index | the key or prefix when it has entries; any KV write when it has none | rec, I, I2, W |
| `/v1/operator/*`, `/v1/status/*`, `/v1/snapshot`, `/v1/agent/*` | not index-based tables; *open* for `operator/autopilot/configuration` | *open* | not run |

Facts behind the table:

- **Catalog, run I and W.** Registering a node alone moved `catalog/nodes` (31 after 30) and `catalog/service/web`; adding a service moved the services index (17 to 32) and the node index; adding a node check moved the checks index (19 to 33) and `health/service/web` (it carries node checks) but not `catalog/services`; a status change moved checks and `health/service`; the same register sent again moved nothing (no new index on any table, and no wake). A service deregister raised the **reported** index of every catalog read at once (34 to 45 on nodes, services, checks, health-by-name, run I; run DR: `deregister ds` on a node with no check moved `health/state/any` from 135 to 140), but whether a blocked checks read wakes on it was not tested. Run W (6 s waits): a new service woke `catalog/services` in 1.04 s; tag change 1.03 s; port change 1.03 s; identical re-register no; a new node without service no (6.34 s, `catalog/services`); a check added to a service woke `health/service/w` (1.11 s), `critical` 1.12 s, `critical` again no (6.01 s), an output-only change woke it (1.09 s), a node check woke it (1.16 s), another service name (`other`) did not wake `health/service/w` or `catalog/service/w` (6.02, 6.30 s), a KV write did not (6.02 s).
- **A catalog read's index can be higher than the index that wakes it** (run W3, run DR). The non-blocking reads of `/v1/catalog/nodes` rose from 157 to 158 when a service was added to a node (the node's `ModifyIndex` stayed 157); a read of `/v1/catalog/nodes?index=157&wait=6s` that was already blocked did **not** wake at that write (6.1 to 6.3 s, runs W3 on three nodes), and returned the old index at the end of the wait, while a read started afterwards with `index=157` returned at once with 158. So a blocked read wakes on the nodes-table change only, but the index a fresh read reports is the maximum over the tables the route reads. An implementation that wants byte-compatible indexes should keep this, or accept that clients see an index move without a wake.
- **KV, run I.** The first put of a never-written table moved the index from 1 to 36; a second put of the **same value** changed neither the table nor the key index and woke nothing (6.36 s on `pp/a`; in run I the next put took 38, index 37 was not seen on any KV read and may be that put or another write); a put of another key moved the prefix index and the new key's index but not the other key's. A read of a **missing** key answers the table's index and a prefix with no key answers the table's index too, so a prefix read **with no entries** is woken by any KV write (run W: `/v1/kv/p1/?recurse` with nothing under `p1/` woke on a write to `p2/x`, 1.03 s) while a prefix with entries is not (run W2: `/v1/kv/pp/?recurse`, a put to `qq/b`, 6.28 s). Writing the key a blocked read follows wakes it (1.04 s), the delete wakes it (1.04 s) and a put of a missing key wakes the read of that missing key (1.03 s).
- **Tombstones.** Delete of the highest key `kc` of a prefix (run I2) moved the recursive prefix index from 52 to 53 (the delete's index), `kc`'s own read to 53 (a missing key answers the table index), and `ka`, `kb` stayed 50 and 51. Only deleting the highest key of a prefix was tried (deleting a lower key and the reported prefix index are *open*: delete `ka` while `kc` exists and read `?recurse`). The index of a prefix did **not** go down after that delete: a tombstone keeps the delete's index, which is why a recursive read still moves. After the key is put again the index is 54. In scenario `index-tables` the delete of `ix/b` moves the prefix and `ix/b` reads to the delete's rank and leaves `ix/a` alone. *Open:* when the tombstone is reaped (not measured; no public-page figure was found, `/kv` does not mention it) and whether the prefix index then goes down. *Closed by `server.md` section 7 (tombstone GC: 15 min TTL rounded to :00/:30, prefix index falls at the reap).*
- **Sessions, run I2 and I.** Create 55 (list, `info/<id>` and `node/<node>` share that one index), a KV acquire moved only KV (57), a renew moved nothing, a destroy of the holder moved the session index and the KV index to the same value (58): destroy and the release of its locks are one write. A session with `TTL: 10s` was created at 59 and the index read 25 s later was 63: the expiry is a write that moves the session index (the delay to the expiry was not measured; held keys were not tried). A session on a node that has no `serfHealth` check is refused, unless the body names other checks (9.14; `n1` in run I, a catalog-only node); sessions in the recordings use `client-1`. *Closed by `server.md` section 6.2 (TTL expiry is 2 x TTL, written within about 65 ms) and 6.3 (lock delay).*
- **Coordinates, run I and W.** The update is applied in the agent's batch: the index moved from 1 to 41 at the first read made 6 s after the PUT (run I); a read blocked on `/v1/coordinate/nodes` woke after 2.65 s (run W, update sent at 1 s, so 1.65 s after the PUT) and, in run W2, a node-deregister of a node with no coordinate woke it after 4.01 s (probably another node's batch: the table moves on the batch timer, not on a write). Deregistering a node that had a coordinate moved the coordinate index (41 to 46 in run I). The batch delay is *open* (at most 6 s; no distribution measured). *Closed by `server.md` section 8.1 (batch period 5 s; update readable 0 to 5 s after the PUT).*
- **Prepared queries, run W (second pass).** POST create woke `/v1/query` in 1.03 s (105 to 107), PUT update 1.02 s (to 108), DELETE 1.04 s (to 109). The first W pass sent `PUT /v1/query` by mistake: a 405, so no write and no wake; it is not evidence.
- **No cross-group wake was seen for the pairs tried** (run W: session create did not wake `/v1/kv/?recurse`, 6.07 s; KV put did not wake `health/service/w`). No wake was seen for the pairs W tried: KV put against `health/service/w`, session create against `/v1/kv/?recurse`, service register of another name against `catalog/service/w` and `health/service/w`, KV put against `catalog/services` (2026-12-20), and, in W2, a KV put to `qq/b` against a prefix with entries. Other pairs were not run.
- **Anti-entropy.** Services and checks registered through the catalog on `client-1` (a real agent's node) were gone a little later: `/v1/health/service/w` was `[]` after the W runs. The cause is probably the agent's anti-entropy removing what is not in its local state (not isolated). Runs W and I used `client-1` for some rows; a wake could come from that sync, a missing wake could not, so the "no wake" rows hold. Scenario `index-tables` uses its own nodes for catalog writes and `client-1` only for the session.

Recorded as ranks in `index-tables` (index of the read after each write; rows are writes, equal numbers are equal indexes, rank order follows value; "kv" is the `ix/` prefix read):

| after | nodes | service | health service | checks | sessions | queries | kv prefix | kv `ix/a` | kv `ix/b` |
|---|---|---|---|---|---|---|---|---|---|
| (warm-up write of node ix0 with service and check; tables at one index) | 2 | 2 | 2 | 2 | 1 | 1 | 1 | 1 | 1 |
| node `ix1`, no service | 3 | 3 | 3 | 2 | 1 | 1 | 1 | 1 | 1 |
| service `ixs` on `ix1` | 4 | 4 | 4 | 2 | 1 | 1 | 1 | 1 | 1 |
| check passing on that service | 4 | 5 | 5 | 5 | 1 | 1 | 1 | 1 | 1 |
| check critical | 4 | 6 | 6 | 6 | 1 | 1 | 1 | 1 | 1 |
| the same check again | 4 | 6 | 6 | 6 | 1 | 1 | 1 | 1 | 1 |
| KV put `ix/a` | 4 | 6 | 6 | 6 | 1 | 1 | 7 | 7 | 7 |
| KV put `ix/a` again, same value | 4 | 6 | 6 | 6 | 1 | 1 | 7 | 7 | 7 |
| KV put `ix/b` | 4 | 6 | 6 | 6 | 1 | 1 | 8 | 7 | 8 |
| KV delete `ix/b` | 4 | 6 | 6 | 6 | 1 | 1 | 9 | 7 | 9 |
| session create (`client-1`) | 4 | 6 | 6 | 6 | 10 | 1 | 9 | 7 | 9 |
| KV acquire `ix/a` | 4 | 6 | 6 | 6 | 10 | 1 | 11 | 11 | 11 |
| session destroy | 4 | 6 | 6 | 6 | 12 | 1 | 12 | 12 | 12 |
| query create | 4 | 6 | 6 | 6 | 12 | 13 | 12 | 12 | 12 |
| query delete | 4 | 6 | 6 | 6 | 12 | 14 | 12 | 12 | 12 |
| deregister service | 15 | 15 | 15 | 15 | 12 | 14 | 12 | 12 | 12 |
| deregister node | 16 | 15 | 15 | 15 | 12 | 14 | 12 | 12 | 12 |

Reading the table: the service-by-name and health-by-name indexes follow nodes, services and checks together (rows 2 to 4); a service register moved the nodes read too (the effect named above); KV index 7 is shared by prefix and key, and a missing key (`ix/b` before its put) answers the table index (7); a session destroy and the lock release it causes are one index (12). A fresh cluster shows `1` for tables never written (sessions, queries, KV before the first put).

#### 3.4.3 Index after a snapshot restore (BQ-2)

Run **R** (2026-12-21, curl; the snapshot taken from the same cluster with `GET /v1/snapshot` (5 212 bytes) and restored with `PUT /v1/snapshot`, status 200). Before the snapshot the KV prefix index was 291, the catalog nodes index 223. Six more writes raised KV to 296 and nodes to 297. After the restore every table showed its snapshot value again (KV 291, nodes 223, services 223, sessions 128, queries 109, checks 225, coordinates 290): **indexes go backwards**, and the six later keys and node were gone. The next write after the restore (a KV put) took index **302**, which is above every earlier one: the Raft log index keeps rising, only the tables' view goes back.

- Two blocked reads (`/v1/kv/r/?recurse&index=296` and `/v1/catalog/nodes?index=297`, both `wait=30s`) returned **when the restore started** (2.05 s after they began, restore sent at 2 s) with their **old** body and **old** index (296 and 297; 6 keys): the restore wakes every blocked query, and the answer is computed before the state swap.
- A second restore (run **R2**): the KV index before it was 307; just after it, 291. A read with `?index=307` (above the new value) blocked for the full `wait` (1.07 s for `1s`, 5.25 s for `5s`) and answered `X-Consul-Index: 291`, **lower than the index asked for**; `?index=304&wait=3s` did the same (3.07 s, 291). So a client must reset its index to 0 when the index it receives is lower than the one it sent. The server does not.
- Restore into **another, fresh** server (M4c task 1, `rpc.md` 9.10, runs `M4c-a-1`, `M4c-a-2`, over `0x05` and HTTP on the server): an archive with `Index` 319 (from a one-server cluster after 300 KV writes) restored into a one-server cluster whose last Raft index was 19. After the restore every table showed the archive's index (`/v1/kv/?recurse` 319, nodes 17, services and checks 15, sessions, queries and coordinates 1), the server's own values gone (its nodes index 19 became 17). The Raft log jumped to the archive's `Index` + 1 (`restored user snapshot: index=320`) and stood at 322 two seconds later; the next KV `PUT` took **323** (`X-Consul-Index` 323) and the one after 324. So a client sees the indexes jump up with the archive's values, and the first write after the restore is above all of them.
- *Open:* whether any route clamps the index; every route read (KV, catalog, session, query, checks, coordinates) showed the snapshot's value, but only KV was read with a higher index after the restore.

#### 3.4.4 Hash-based blocking (BQ-3) and the streaming backend (BQ-4)

- `GET /v1/agent/service/:id` answers `X-Consul-ContentHash` and the same value as `ContentHash` in the body (16 hex digits). `?hash=<value>&wait=2s` blocks for the wait while the service is unchanged (2.07 s) and returns after a re-registration with a changed definition in 0.54 s, with the new hash (`2cf7b5d20cb2d8a6` for the service `{ID: h1, Name: h}`; `d41dc4cd11932a65` after setting `Port: 9`). (2026-12-20 curl session.)
- **Streaming backend (run C2, W5).** A blocking read (`index` above 0, run W5 used `index=1`, and also the index of the plain read) of `/v1/health/service/:service` on the client agent answers `X-Consul-Query-Backend: streaming`; the same read without `index` answers `blocking-query`. Other routes (`/v1/catalog/service/:name`, `/v1/health/checks/:name`, `/v1/health/state/any`, `/v1/health/node/:n`) answered `blocking-query` with `index=1`. Wakes through the streaming read work like the others: `?stale` and plain blocked reads of `/v1/health/service/sw` woke on a check status change (1.10 s, 1.11 s), on a service port change (1.08 s) and not on a write of another service (6.02 s); a `?cached` read woke on a check change (1.08 s).
- **The streaming index is not the plain read's index.** A plain `GET /v1/health/service/sw` answered `X-Consul-Index: 216`; `?index=1` answered 214 (streaming) for the same data. For a service with no instance the plain read answered 164 and the streaming read 130. A client that takes the index of a plain read and sends it back is therefore answered with a **lower** index and the first blocked read returns at once or after the wait with that lower value (run W5, one case: `index=164` on an empty result returned 130 after the wait). Implementations keep the two backends' index rules; the rule behind 214 and 130 is *open* (the index of the last event of the service topic, not shown by a recording).
- `?cached` reads on that route use the streaming backend even without `index` (3.2).

#### 3.4.5 HTTP timeouts (run T)
Run **T** (2026-12-21, about 09:46 to 10:02 UTC, second cluster): a Python 3 socket client on the host connected to `127.0.0.1:8500` (the `reference-ports` socat forwarder, which has no timeout of its own and closes both sides when one closes) to the client agent, started four connections at once and logged when the server closed each (limit 960 s, 1 s polling).

| Case | What was sent | Server closed the connection after |
|---|---|---|
| A, silent | nothing | **10.0 s**, no bytes |
| B, partial header | `GET /v1/status/leader HTTP/1.1` and `Host: x`, no blank line | **10.0 s**, no bytes (so no 408 or other answer) |
| C, idle after a response | a complete `GET /v1/status/leader` (keep-alive), the 186-byte answer read, then silence | **120.0 s** after the request (the answer came at once) |
| D, short body | `PUT /v1/kv/slowbody` with `Content-Length: 10` and 3 body bytes, then silence | **900.0 s** (15 minutes), no bytes: the connection was dropped without an answer |

So: a **10 s header timeout** and a **2 minute idle timeout** hold on this agent, and a request body that stops arriving is abandoned after **15 minutes** (the read timeout). The documented figure of 30 seconds is not what the reference does for any of these. Each case was run once (the client polled once a second, the close was timed to 0.1 s): these are single samples that agree with the three figures, not a distribution.
The 15 minute write timeout, a server agent and HTTPS are in 9.7. The earlier attempt with `nc` inside the container was discarded: `nc` here did not return when the server closed the connection (checked: it waited for its own stdin), so it could not time a close.

#### 3.4.6 What is still not measured

See section 5: the distribution of the long waits (one sample each), the tombstone reaping time, the coordinate batch delay, the streaming index rule and whether a restore clamps any route.

### 3.5 Methods

- A wrong method is 405, `text/plain`, body `method PUT not allowed`, with an `Allow` header listing the route's methods (`OPTIONS,GET` for `/v1/status/leader`, `OPTIONS,GET,PUT,DELETE` for KV). The same holds for `HEAD` (405, no body).
- `OPTIONS` is 200 with an empty body, `Content-Type: application/json; charset=utf-8` and the `Allow` header. The routes below `/v1/query/` differ in both points: 9.24.

### 3.6 Unknown paths

- `/v1/nope`, `/v1/`, `/v1/status/leader/` (trailing slash): 404 `text/plain; charset=utf-8`, body `Invalid URL path: not a recognized HTTP API endpoint\n`. These carry **no** `Vary` or ACL header. A path with `//`, `/./` or `/../` is a 307 and an unprintable one an empty 400, before any route is looked up (9.3).
- `/v2/status/leader`: 404, `Invalid URL path: if attempting to use the HTTP API, ensure the path starts with '/v1/'\n`.
- `/`: 200 text `Consul Agent: UI disabled. To enable, set ui_config.enabled=true in the agent configuration and restart.` (no UI configured on the reference).

### 3.7 Error statuses and bodies

Messages are verbatim from the recordings. Many validation failures are **500**, not 400: the status depends on where the check runs (the HTTP layer answers 400, the server's RPC handler 500).

| Case | Status | Body |
|---|---|---|
| Malformed JSON body (service register, check, catalog register, session create) | 400 | `Request decode failed: invalid character 'b' looking for beginning of object key string` |
| Malformed or ill-typed txn body | 400 | `Failed to parse body: ` + the decoder's message (`... cannot unmarshal object into Go value of type api.TxnOps`, `illegal base64 data at input byte 0`) |
| `PUT /v1/kv/` (no key) | 400 | `Missing key name` |
| `flags=abc` or `cas=abc` on a KV put | 500 | `strconv.ParseUint: parsing "abc": invalid syntax` |
| `PUT /v1/agent/service/register` with `{}` | 400 | `Missing service name` |
| `PUT /v1/agent/service/maintenance/:id` without `enable` | 400 | `Missing value for enable` |
| Unknown service ID (deregister, maintenance) | 404 | `Unknown service ID "nope". Ensure that the service ID is passed, not the service name.` |
| Unknown check ID (deregister, pass) | 404 | `Unknown check ID "nope". Ensure that the check ID is passed, not the check name.` |
| `GET /v1/agent/service/nope` | 404 | `unknown service ID: nope` |
| `GET /v1/agent/health/service/id/nope` | 404 | JSON `{"AggregatedStatus":"critical","Checks":null,"Service":null}`; the reason is in `X-Consul-Reason: ServiceId nope not found` |
| `GET /v1/agent/health/service/name/nope` | 404 | `[]`, `X-Consul-Reason: ServiceName nope Not Found` |
| `PUT /v1/catalog/register` without `Node` | 500 | `rpc error making call: Must provide node` (prefix once or twice) |
| catalog register without `Address` | 500 | `Must provide address if SkipNodeUpdate is not set` |
| `PUT /v1/catalog/deregister` with `{}` | 500 | `Must provide node` |
| Session TTL below 10 s | 500 | `Invalid Session TTL '1000000000', must be between [10s=24h0m0s]` (the number is nanoseconds) |
| Session `Behavior` other than release/delete | 500 | `Invalid Behavior setting 'explode'` |
| Session for an unregistered node | 500 | `apply failed: Missing node registration` |
| `PUT /v1/session/renew/<unknown>` | 404 | `Session id '<id>' not found` |
| KV acquire with an unknown session | 500 | `raft apply failed: invalid session "<id>"` |
| Malformed query string (`%zz`, `;`) | 500 | empty (9.10) |
| `PUT /v1/txn` with a failing operation | 409 | `{"Results":null,"Errors":[{"OpIndex":1,"What":"failed to set key \"t/a\", index is stale"}]}` |

`PUT /v1/txn` answers 409 with the same shape for an unknown verb (`unknown KV operation: frobnicate`), a `get` of a missing key (`key "t/none" doesn't exist`) and a check that names a service registered earlier in the same transaction, if it has no `ServiceName` (`unknown service ID "svc1" for check ID "chk1"`; the rule is in 9.21). Some of these 409 bodies also carry the query metadata (`Index`, `LastContact`, `KnownLeader`, `ConsistencyLevel`, `NotModified`, `Backend`, `ResultsFilteredByACLs`) and the `X-Consul-KnownLeader` header; others do not (compare `rollback` with `get-missing-key-in-txn` in `txn.json`). A successful empty transaction (`[]`) carries the metadata too. The rule is in 9.15: a transaction of KV reads and other reads alone carries it, one with a write never does.

## 4. Per-group notes

Field sets are in the recordings; only behaviour is listed.

### 4.1 Status (`status`)

`GET /v1/status/leader` is a JSON string `"ip:8300"` (leader's server RPC address); `GET /v1/status/peers` a list of the three servers' addresses. No index headers. `?dc=unsu-ref` works, an unknown `dc` is the 500 above, `PUT` is 405. `members` and `catalog-nodes` steps from M3 are kept.

### 4.2 Agent (`agent-node`, `agent`)

- `GET /v1/agent/self` has the top-level keys `Config`, `DebugConfig`, `Coord`, `Member`, `Stats`, `Meta`, `xDS`. `Config` holds `Datacenter`, `PrimaryDatacenter`, `NodeName`, `NodeID`, `Revision`, `Server`, `Version`, `BuildDate`, `BindAddr`. `Meta` has `consul-network-segment` and `consul-version`; `xDS` lists `SupportedProxies` (`envoy` versions) and ports. `DebugConfig` and `Stats` are not recorded (*open*, config is `config.md`'s area).
- `GET /v1/agent/members` lists the LAN members (4), each with `Name, Addr, Port, Tags, Status, ProtocolMin/Max/Cur, DelegateMin/Max/Cur`; `Status` 1 is alive. Order varies between runs. `?wan=true` on a client agent answers `null`; `?wan` without a value is the LAN list (9.26). `POST` is 405.
- `PUT /v1/agent/service/register` answers 200 with an empty body. `GET /v1/agent/services` is a map keyed by service ID: `ID, Service, Tags, Meta, Port, Address, Weights {Passing, Warning}, EnableTagOverride, Datacenter`; `TaggedAddresses` (`lan_ipv4`, `wan_ipv4`) appears only when `Address` is set. Defaults: `Weights` 1/1, `Tags` and `Meta` `[]`/`{}` for a service registered without them. `?filter=Service == "db"` works.
- `GET /v1/agent/service/:id` adds `ContentHash` (body and header). A registration with an inline `Check` creates a check named by `CheckID`, status `critical` until updated.
- Check routes: `pass`, `warn`, `fail` (`?note=` becomes `Output`), `update` (JSON `Status`, `Output`), `register` (TTL checks recorded), `deregister`. A check's `Type` is `ttl` in `/v1/agent/checks` and `""` in the aggregated health answer; `Interval` is `""` in the checks list but `"0s"` inside `Definition` of the health answer. Agent-local `CreateIndex` and `ModifyIndex` are 0.
- Aggregated health (`/v1/agent/health/service/id/:id` and `name/:name`): `{AggregatedStatus, Service, Checks}`; the by-name form is a list of those. Status code follows the aggregate: 200 passing, 429 warning (*open*: not recorded), 503 critical or maintenance, 404 unknown. `X-Consul-Reason` carries the aggregate (or the not-found reason). `?format=text` answers the bare status word (`critical`, `maintenance`) in `text/plain`. The order of the checks inside a service's health answer varies between runs (map order), so the recording keeps one check.
- Maintenance: `PUT /v1/agent/service/maintenance/:id?enable=true&reason=...` registers a check `_service_maintenance:<id>` (`Name: Service Maintenance Mode`, `Status: critical`, `Type: maintenance`, `Notes` = reason); `PUT /v1/agent/maintenance?enable=true` registers `_node_maintenance` with the default note `Maintenance mode is enabled for this node, but no reason was provided. This is a default message.`. Both disappear with `enable=false`.

### 4.3 Catalog (`catalog`)

- `PUT /v1/catalog/register` answers `true`. One request carries the node, one `Service`, and `Check` or `Checks`. **Registering a node again replaces its node fields:** the second registration of `ext-1` (a new service, no `ID`, `NodeMeta`, `TaggedAddresses`) left `ID: ""`, `Meta: null`, `TaggedAddresses: null`. A later `?node-meta=rack:r1` therefore matches nothing.
- Node entry: `ID, Node, Address, Datacenter, TaggedAddresses, Meta, CreateIndex, ModifyIndex`. Service entry (`/catalog/service/:name`): the node fields plus `ServiceID, ServiceName, ServiceTags, ServiceAddress, ServiceWeights, ServiceMeta, ServicePort, ServicePorts, ServiceSocketPath, ServiceEnableTagOverride, ServiceProxy, ServiceConnect, ServiceKind, ServiceAI, ServiceLocality, NodeMeta`. `/catalog/node/:node` is `{Node, Services}` with `Services` a map keyed by ID; `/catalog/node-services/:node` has `Services` as a list. An unknown node is 200 `null`; an unknown service is 200 `[]`.
- `GET /v1/catalog/services` is `{name: [tags]}` and includes `consul`. `?node-meta=` and `?tag=` filter; `?filter=ServicePort == 8080` works on the service route.
- `PUT /v1/catalog/deregister`: `{Node, CheckID}` removes one check, `{Node, ServiceID}` one service (and its checks), `{Node}` the node; each answers `true`. `GET /v1/catalog/datacenters` is `["unsu-ref"]`, no index headers.
- The X-Consul-Index of a list answers the table's highest index; `catalog/node/:node` answers an index of the node's entries, and 1 for an unknown node.

#### 4.3.1 Limits on what a client writes (M4d-2 task 18b)

Observed on one 2.1.1 server with default `limits` and no ACLs (`fixtures/server/m4d2-meta/logs/`, two equal runs), unless marked "docs". In the `limits` runs every accepted write was read back and was stored as sent. The `pernode` runs read back the 524 288-byte bodies the same way, but check the services, checks and transactions of many operations by count only.

**No limit on the length, count or characters of a node's fields was found on any catalog write path, apart from the HTTP body cap; service `Meta` has the same limits on all paths.** Only an empty name and, on two of the three paths, an empty address are refused. The agent's own `node_meta` does have the limits of a service's `Meta`, and an agent over them does not start (`config.md` 5.1, item `w22` of `fixtures/api/server-agent/`); a catalog write is not held to them, so a client can write node metadata that an agent may not be configured with (there again: 65 pairs, one value of 513 bytes, 200 and stored).

| Field | `PUT /v1/catalog/register` | `PUT /v1/txn` | `Catalog.Register` (`0x04`) |
|---|---|---|---|
| `NodeMeta` (txn: `Node.Meta`): pairs | 32 768 accepted (largest tried) | the same | the same |
| `NodeMeta` key length, value length | only the body cap | only the body cap | 1 MiB accepted (largest tried) |
| `NodeMeta` key characters, empty key, prefix `consul-` | all accepted | all accepted | all accepted |
| Node `TaggedAddresses`: pairs; key and value length; key characters, empty key, prefix `consul-` | as `NodeMeta` | as `NodeMeta` | as `NodeMeta` |
| `TaggedAddresses` values: characters, empty value | all accepted | all accepted | all accepted |
| `Node` (the name), `Address`: length | only the body cap | only the body cap | 1 MiB accepted (largest tried) |
| `Node`, `Address`: characters | all accepted | all accepted | all accepted |
| `Node` empty | 500 `Must provide node` | 409, `What` `Must provide node` | `Error` `Must provide node` |
| **`Address` empty** | 500 `Must provide address if SkipNodeUpdate is not set` | **accepted** for a new node, stored as `""` | `Error` `Must provide address if SkipNodeUpdate is not set` |
| Service `Meta` | limited, below | limited, below | limited, below |
| Whole HTTP body | 524 288 bytes accepted, 524 289 refused | the same | does not apply |

- **Body cap.** Over it both HTTP routes answer **413**, with different texts: catalog register `Request body too large, max size: 524288 bytes`, txn `Request body(524289 bytes) too large, max size: 524288 bytes. See https://developer.hashicorp.com/docs/agent/config/config-files#txn_max_req_len.` (the first number is the size of the body). The docs name `limits.txn_max_req_len` for the txn cap (default 512 KB) and no key for the catalog one.
- Characters tried, one at a time between `a` and `b`, in the keys of both maps, the `TaggedAddresses` values, `Node` and `Address`: every printable ASCII character (so space, `/` and quotation marks too), tab, newline, NUL, DEL, `é` and `日`. `Node` and `Address` also took a single space and `"a"` as the whole value. An address is therefore not checked for being one. A 1 MiB string over `0x04` is accepted, and the server logs `[WARN] agent.server.rpc: Attempting to apply large raft entry: size_in_bytes=1048755`.

**Service `Meta`.** The limits are equal on the three paths and on `PUT /v1/agent/service/register` (a control). REASON is the common part of the refusal:

| Rule | Largest accepted | Smallest refused | REASON (exact) |
|---|---|---|---|
| Pairs | 64 | 65 | `Node metadata cannot contain more than 64 key/value pairs` (it says "Node" for a service too) |
| Key empty | | `""` | `Couldn't load metadata pair ('', 'v'): Key cannot be blank` |
| Key characters | `A-Z a-z 0-9 - _` | every other one tried (the list above) | `Couldn't load metadata pair ('a.b', 'v'): Key contains invalid characters` |
| Key length | 128 | 129 | `Couldn't load metadata pair ('<key>', 'v'): Key is too long (limit: 128 characters)` |
| Key prefix `consul-` (case-sensitive; `consul`, `consul_x`, `Consul-x` and `rfc1035-x` are accepted) | | `consul-` | `Couldn't load metadata pair ('consul-x', 'v'): Key prefix 'consul-' is reserved for internal use` |
| Value length, in UTF-8 **bytes** (256 `é` accepted, 257 refused) | 512 | 513 | `Couldn't load metadata pair ('k', '<value>'): Value is too long (limit: 512 characters)` |

- The key and the value are echoed in full. An empty value and a value with a newline and a NUL are accepted.
- Order, from values with two faults: the pair count first, then for a pair the characters, the key length, the prefix, the value length. Which pair is named when several are bad was not tried.
- What the client gets, for node `n1` and service ID `s1`:

| Path | Status | Answer |
|---|---|---|
| `PUT /v1/catalog/register` | 500 | `failed inserting service: Invalid Service Meta for node n1 and serviceID s1: REASON` |
| `Catalog.Register` | RPC `Error` | the same text |
| `PUT /v1/txn` | 409 | `{"Results":null,"Errors":[{"OpIndex":0,"What":"Invalid Service Meta for node n1 and serviceID s1: REASON"}]}` (no `failed inserting service: `) |
| `PUT /v1/agent/service/register` | 400 | `Invalid Service Meta: REASON` |

- The requests went to the leader. *Reading:* through a client agent or a follower the 500 text gains the prefix `rpc error making call: `, as in 3.7.
- **A refused write stores nothing:** the new node of a refused catalog register is absent afterwards, and so is the node that the first operation of a refused txn set. For a register the leader logs `[WARN]  agent.fsm: EnsureRegistration failed: error="<the same text>"`. *Reading:* the check runs when the Raft entry is applied, not before it is proposed.

**Services and checks per node:** accepted up to 1000 services (one register each) and 1000 checks (one register with 1000 `Checks`). More was not tried.

**What the docs say** (read 2026-12-23, section 1):

- `-node-meta` (agent command page): at most 64 pairs per node; keys of 1 to 128 characters, alphanumeric, `-` and `_` only, not starting with `consul-`; values of 0 to 512 characters. These are the numbers observed for service `Meta`. The `node_meta` configuration page states no limit and points to the flag. An agent refuses its own configuration by them (`config.md` 5.1).
- `meta` of a service definition: 64 pairs, keys of 128 characters from the same set, values of 512 characters. The page does not mention the reserved prefix.
- The node name: no whitespace and no quotation marks (`-node`); no length. The catalog does accept both (above). The catalog, txn and agent service API pages state no limit for `NodeMeta`, `TaggedAddresses`, `Node` or `Meta`.

### 4.4 Health (`health`)

- `/v1/health/node/:node` and `/v1/health/checks/:service` are lists of check objects (`Node, CheckID, Name, Status, Notes, Output, ServiceID, ServiceName, ServiceTags, Type, Interval, Timeout, ExposedPort, Definition, CreateIndex, ModifyIndex`). Unknown node or service: 200 `[]`.
- `/v1/health/service/:service` is a list of `{Node, Service, Checks}`; `Checks` holds the service's checks **and** the node's checks (`ServiceID: ""`). `?passing` keeps only instances whose checks all pass: with a warning node check on `ext-1` and a critical check on `ext-2` the answer was `[]`. `?tag=` and `?filter=Service.Port == 8080` work.
- `/v1/health/state/:state` for `any`, `passing`, `warning`, `critical`; the filter above keeps the cluster's own `serfHealth` checks out of the recording. An unknown state (`bogus`) is 200 `[]`, not 400.

### 4.5 KV (`kv`)

- `GET /v1/kv/:key` is a one-element list `{LockIndex, Key, Flags, Value (base64), CreateIndex, ModifyIndex}` (plus `Session` while locked). `?raw` is the value bytes as `text/plain`. A missing key is 404, empty body. `?recurse` lists the prefix (404 when empty), `?keys` lists key names (with `?separator=/` the child "directories" are folded: `app/sub/`).
- `PUT` answers `true` or `false` (JSON); the RPC `KVS.Apply` reply for set and delete is `false` (`rpc.md` section 5), so the HTTP layer does not pass the RPC bool through. `?flags=` sets `Flags`. `?cas=N` writes only if `ModifyIndex == N`, `?cas=0` only if the key is absent; a failed CAS is 200 `false`. `DELETE` answers `true` also for a missing key; `DELETE ?cas=` with a wrong index answers `false`, **but `true` for a missing key**, with `cas=5` and `cas=0`, never written or deleted before [`w20`]. A delete of nothing (plain, `?cas=`, `?recurse`, in a transaction) and a refused one add an entry to the Raft log but move no `X-Consul-Index` of the KV reads; `?recurse` deletes the prefix.
- Sessions: `?acquire=<sid>` answers `true` and sets `Session`, increments `LockIndex`; `LockIndex` becomes 1 on the first acquire; the same session acquiring again is `true` and leaves it at 1; another session gets `false`; `?release=<sid>` by a different session is `false`, by the holder `true` (the value is updated, `Session` removed, `LockIndex` kept); acquiring again after a release makes `LockIndex` 2. Destroying a session with behaviour `release` keeps the key and removes `Session`. An unknown session ID is the 500 above. (`LockIndex` is an index key in these recordings, so its rank equals its value only because 1 and 2 are the lowest numbers present.)
- *Open:* `?acquire` on a key that is already locked by another session with a non-zero `LockDelay` was not recorded (all sessions here use `LockDelay: 0s`); *Closed by 9.24:* `Behavior: delete` on destroy, with a held key. *Lock delay: see `server.md` section 6.3.*

### 4.6 Session (`session`)

- `PUT /v1/session/create` answers `{"ID": "<uuid>"}`. Defaults (empty body): `Behavior: release`, `LockDelay: 15000000000`, `Name: ""`, `TTL: ""`, `Node` = the agent's node, `NodeChecks: ["serfHealth"]`, `ServiceChecks: null`. A full body sets `Name`, `Node`, `Behavior`, `TTL` (min 10 s), `LockDelay` (a string such as `"5s"` in, nanoseconds out), `Checks`, `NodeChecks`, `ServiceChecks`; what of these three is stored: 9.14.
- `info/:id`, `list` and `node/:node` answer lists of session objects (`ID, Name, Node, LockDelay, Behavior, TTL, NodeChecks, ServiceChecks, CreateIndex, ModifyIndex`, and `Checks` when it is stored and not empty, 9.14), all with index headers. Unknown ID or node: 200 `[]`. Several sessions are listed in the order of their random IDs, so a list is recorded with one session alive.
- `renew/:id` answers the session as a one-element list (also for a session without TTL); unknown is 404.
- `destroy/:id` answers `true`, also for an unknown or already destroyed ID.
- *Open:* TTL expiry (session invalidation after 2x TTL) and the effect of a failing health check were not recorded. *Closed by `server.md` sections 6.2 and 6.4 (TTL expiry, invalidation by checks and nodes).*

### 4.7 Transaction (`txn`)

- `PUT /v1/txn` takes a list of `{"KV": {...}}`, `{"Node": {...}}`, `{"Service": {...}}` and `{"Check": {...}}` operations (the public txn page documents a limit of 64 operations per request, but 2.1.1 accepted 64, 65 and 128 operations and refused 129 with **413** `Transaction contains too many operations (129 > 128)`, storing none of them; the same for every kind of operation, reads too, and kinds mixed count together; `fixtures/server/m4d2-meta/logs/pernode-*.txt`, 9.14). KV verbs recorded: `set`, `get`, `get-tree`, `cas`, `check-index`, `check-not-exists`, `delete`, `delete-tree`, `delete-cas`, `lock`, `unlock`. Node, service and check: `set`, `get`, `delete`; all verbs, `cas` and `delete-cas` of the three included, are in 9.21.
- Success: 200 `{"Results": [...], "Errors": null}`. A `set` result returns the entry with `Value: null`; `get` returns it with the value. `Results` of a delete-only transaction is `[]`.
- Failure: 409 `{"Results": null, "Errors": [{"OpIndex": n, "What": "..."}]}`; **nothing is applied** (a `set` earlier in the failing list left no key). Messages include `failed to set key "t/a", index is stale`, `failed to delete key "t/a", index is stale`, `failed index check for key "t/b", current modify index N != M`.
- Service delete needs the service name as well (`Must provide service name (Service.Service) when service ID is provided`, 409 `OpIndex 1`).
- Value must be valid base64 (400 otherwise); `GET /v1/txn` is 405.

## 5. Open items

- *open:* `agent/self` `DebugConfig` (masked in `agent-node` and `agent-self`; config is `config.md`'s area); `agent/token/*` and the `agent/connect/*` routes. *Closed: `agent/metrics`, `agent/monitor`, `agent/reload`, `agent/join`/`leave`/`force-leave`: `agent-operations.md` 3 to 7.*
- *open:* Blocking queries (3.4): the distribution of the long waits (one sample each of the default, 10 m, 11 m and 20 m), the tombstone reaping time and the prefix index after it, the coordinate batch delay, why the streaming read's index (214, 130) is lower than the plain read's (216, 164), hash blocking on health-by-service (BQ-3 beyond `agent/service`), whether a restore clamps any route. *Closed: `wait=0` and `max_stale` (9.10), the write timeout (9.7).* *Several of these are closed by `server.md` (sections 7, 8.1); see there.*
- *open:* A woken blocking query as a fixture. The recorder is sequential; a concurrent writer step in `kiyome-xtask` would be needed. The woken-query facts of 3.4 are from curl sessions; `index-tables` records the per-table indexes without waking anything.
- *open:* `X-Consul-Results-Filtered-By-ACLs`, `X-Consul-Default-ACL-Policy` with `acl.default_policy = deny`, and every ACL-gated response: the reference has no ACLs. *Closed for a KV read without a token, and for the header with `deny`: `rpc.md` 9.23.*
- *open:* Warning (429) status of agent health. *Closed by 9.2: gzip q-values, deflate, `Content-Length` versus chunked encoding.*
- *open:* `?dc=` against a second datacenter, `connect` and `ingress` health routes, `/v1/catalog/gateway-services` and the `catalog` Connect variants. (`?near=` and `?node-meta=` on catalog and health: section 7.7.)
- *Open:* the status and body of `PUT /v1/coordinate/update` without `Coord` are unknown, because the reference process crashes instead of answering. Implementers answer an error and stay up; the exact status and text are not specified here. (section 7.1)
- *open:* Config entries, ACLs, peering, the remaining operator routes (events, `keyring`, `usage`, `utilization`, `feature`: `agent-operations.md` 3 and 8; `autopilot/state` on a cluster with non-voters), `/v1/snapshot` under ACLs, and the UI routes beyond the internal inventory are separate documents; the `/v1/internal/*` inventory is section 8. Prepared queries, coordinates, operator Raft and Autopilot and the snapshot are section 7.
- *closed:* 409 metadata fields in txn errors (9.15).
- *closed:* the configuration key of the 524 288-byte body cap is `limits.http_max_request_body_size` (`config.md` 5.7).
- *open:* a size cap on `Catalog.Register` above 1 MiB (`rpc.md` 9.9 has the body cap in general), whether `Txn.Apply` over RPC has the 128-operation limit, more than 1000 services or checks on a node, and the text with which an agent refuses its own `node_meta` (4.3.1, 4.7).

## 6. Phase 1 route list

This table defines the **covered routes** for P1-Q3: a route is covered when a scenario below sends it with the method shown and the recording holds the answer. Paths use `:name` for a path segment. Every route also answers `OPTIONS` with the `Allow` header (3.5); the table lists only the methods a scenario sends with success in mind. Wrong-method probes are named in the last column's note. A row whose success case was seen only by curl counts as covered through its method row (the error and method probes are recorded): `POST /v1/operator/raft/transfer-leader` with `?id`, and `DELETE /v1/operator/raft/peer` removing a follower. Routes that are not listed here are not covered; routes the Phase 0 scenarios send beyond these patterns are in the scenario files (`fixtures/api/scenarios/*.toml`).

| Method | Path | Scenario | Notes |
|---|---|---|---|
| GET | `/v1/status/leader`, `/v1/status/peers` | `status` | `conventions` adds `HEAD`, `OPTIONS`, `PUT` (405) |
| GET | `/v1/agent/self` | `agent-node`, `agent-self` | `PUT` 405 in `agent-self` |
| GET | `/v1/agent/members` | `agent-node`, `agent-self`, `status` | `?wan`, `?segment`, `?filter`; `POST` 405 |
| GET | `/v1/agent/host` | `agent-self` | key set only; `PUT` 405 |
| GET | `/v1/agent/services`, `/v1/agent/service/:id`, `/v1/agent/checks` | `agent` | |
| GET | `/v1/agent/health/service/id/:id`, `/v1/agent/health/service/name/:name` | `agent` | |
| PUT | `/v1/agent/service/register`, `/v1/agent/service/deregister/:id`, `/v1/agent/service/maintenance/:id`, `/v1/agent/maintenance` | `agent` | |
| PUT | `/v1/agent/check/register`, `/v1/agent/check/deregister/:id`, `/v1/agent/check/pass/:id`, `/v1/agent/check/warn/:id`, `/v1/agent/check/fail/:id`, `/v1/agent/check/update/:id` | `agent` | |
| PUT | `/v1/catalog/register`, `/v1/catalog/deregister` | `catalog`, `health`, `conventions`, `coordinate`, `near-node-meta`, `query`, `snapshot` | |
| GET | `/v1/catalog/datacenters`, `/v1/catalog/nodes`, `/v1/catalog/services`, `/v1/catalog/service/:service`, `/v1/catalog/node/:node`, `/v1/catalog/node-services/:node` | `catalog` | `near` and `node-meta`: `near-node-meta` |
| GET | `/v1/health/node/:node`, `/v1/health/checks/:service`, `/v1/health/service/:service`, `/v1/health/state/:state` | `health` | `near` and `node-meta`: `near-node-meta` |
| GET, PUT, DELETE | `/v1/kv/:key` | `kv`, `kv-smoke`, `conventions` | `POST` 405 |
| PUT | `/v1/session/create`, `/v1/session/destroy/:id`, `/v1/session/renew/:id` | `session` | |
| GET | `/v1/session/info/:id`, `/v1/session/list`, `/v1/session/node/:node` | `session` | |
| PUT | `/v1/txn` | `txn` | `GET` 405 |
| GET | `/v1/coordinate/datacenters` | `coordinate-cluster` | numbers and the entries masked; `PUT` 405 in `coordinate` |
| GET | `/v1/coordinate/nodes` | `coordinate-cluster` | `?filter` ignored, `?segment`, `?stale`; `PUT` 405 in `coordinate` |
| GET | `/v1/coordinate/node/:node` | `coordinate`, `coordinate-cluster` | `PUT` 405 |
| PUT | `/v1/coordinate/update` | `coordinate` | `POST` 405; the crash of 7.1 is not exercised |
| GET | `/v1/query` | `query` | one query at a time (order is by random ID) |
| POST | `/v1/query` | `query` | |
| GET, PUT, DELETE | `/v1/query/:uuid` | `query` | name instead of ID: error (7.2) |
| GET | `/v1/query/:uuid-or-name/execute` | `query` | `near`, `limit`, `connect`, `dc`, `stale`, `cached`; `PUT` 405 |
| GET | `/v1/query/:uuid-or-name/explain` | `query` | |
| GET | `/v1/operator/raft/configuration` | `operator-raft` | server entries masked; shape in 7.3 |
| DELETE | `/v1/operator/raft/peer` | `operator-raft` | `?id` or `?address`; `GET` 405 |
| POST | `/v1/operator/raft/transfer-leader` | `operator-raft` | `?id` success case only by curl (7.3); `GET` and `PUT` 405 |
| GET, PUT | `/v1/operator/autopilot/configuration` | `operator-autopilot` | `?cas`, `?stale`; `POST` 405 |
| GET | `/v1/operator/autopilot/health` | `operator-autopilot-health` | server entries masked; `POST` 405 |
| GET | `/v1/operator/autopilot/state` | `operator-autopilot` | `PUT` 405 |
| GET | `/v1/snapshot` | `snapshot` | shape only |
| PUT | `/v1/snapshot` | `snapshot` | restore; `POST` and `DELETE` 405 |
| PUT | `/v1/internal/service-virtual-ip` | none (*open*: curl only, section 8.2) | Phase 1: M5 stub answering `Found: false`; full behaviour with the mesh phase (OQ-09, section 8.3) |

## 7. Phase 1 route groups (Consul 2.1.1)

"Recorded" means held by the scenario named; "curl" means seen in a session on 2026-12-21 against the same cluster (not a fixture). The cluster is datacenter `unsu-ref`, three servers, no ACLs. Status codes, bodies and headers not named here follow section 3.

### 7.1 Coordinate (`coordinate`, `coordinate-cluster`)

- A coordinate is `{"Vec": [8 numbers], "Error": n, "Adjustment": n, "Height": n}`. `GET /v1/coordinate/nodes` and `/v1/coordinate/node/:node` answer a list of `{Node, Segment, Coord}` (`Segment` is `""`), sorted by node name, with the index headers of a server read (`X-Consul-Index`, `X-Consul-KnownLeader`, `X-Consul-Query-Backend: blocking-query`, but no `X-Consul-Effective-Consistency`). All four LAN agents (three servers and the client) publish a coordinate; right after start-up only some of them are listed (curl: two of the three servers, the client agent later), so a reader waits for the node it needs.
- `GET /v1/coordinate/node/:node` for a node without a coordinate is **404** with an empty body and no `Content-Type` (recorded), not `[]`. `?filter=` is accepted and ignored on `/v1/coordinate/nodes`: all nodes come back (recorded). `?segment=seg1` answers 200 `[]` (recorded). `?dc=` unknown: 500 `No path to datacenter` (with the usual RPC prefix).
- `GET /v1/coordinate/datacenters` is `[{"Datacenter": "unsu-ref", "AreaID": "wan", "Coordinates": [{Node, Segment, Coord}, ...]}]` with the three **servers** only, in map order, and no index headers (recorded as `Datacenter` and `AreaID`; the list is masked; curl for its shape).
- `PUT /v1/coordinate/update` takes `{Node, Segment, Coord}` and answers 200 with an empty body (`Content-Type: application/json; charset=utf-8`). `Segment` may be left out (recorded) or given (`seg1`, accepted, curl). The write is **batched**: the coordinate is readable some seconds later, one coordinate per node and segment, the later update replaces the earlier (recorded with waits). An update for a node that is not in the catalog is accepted (200) and never shows up (404 afterwards, recorded).
- Errors: a `Vec` that is not 8 long is 500 `incompatible coordinate` (RPC prefix once or twice); malformed JSON 400 `Request decode failed: ...` (same text as 3.7, including a type error naming `Coordinate.Coord.Error`); an empty body 400 `Request decode failed: EOF`; unknown `dc` 500; `POST` on `update` 405 with `Allow: OPTIONS,PUT` (all recorded).
- **A request `{"Node": "x"}` without `Coord` makes the server that handles it exit** (curl, once, 2026-12-21: the leader's process ended with a nil-pointer panic; the cluster then answered 500s (`connection refused`, `Raft leader not found`) until another leader was elected). A reimplementation must answer an error and stay up; the reference's behaviour is not a spec. Not recorded, not exercised by any scenario.
- *Open:* the status and body of `PUT /v1/coordinate/update` without `Coord` are unknown, because the reference process crashes instead of answering. Implementers answer an error and stay up; the exact status and text are not specified here.

### 7.2 Prepared queries (`query`)

- Object (create body and read answer): `ID`, `Name`, `Session`, `Token`, `Template {Type, Regexp, RemoveEmptyTags}`, `Service {Service, SamenessGroup, Failover {NearestN, Datacenters, Targets}, OnlyPassing, IgnoreCheckIDs, Near, Tags, NodeMeta, ServiceMeta, Connect, Peer}`, `DNS {TTL}`, `CreateIndex`, `ModifyIndex`. Reads send every key (zero values included: `"Datacenters": null`, `"Tags": null`). `Token` is read back as stored (this cluster has no ACLs).
- `POST /v1/query` answers `{"ID": "<uuid>"}`; `PUT /v1/query/:uuid` and `DELETE /v1/query/:uuid` answer 200 with an empty body (`application/json; charset=utf-8`). An `ID` in an update body is ignored: the path decides. `GET /v1/query` and `GET /v1/query/:uuid` answer lists (the latter with one element) with index headers and `X-Consul-Effective-Consistency`; the list is in the order of the random IDs. `GET /v1/query` on an empty store is `[]` with `X-Consul-Index: 1`.
- **Read, update and delete take an ID, not a name** (RPC prefix once or twice, 3.7)**:** `GET /v1/query/q1` is 500 `failed prepared query lookup: index error: UUID must be 36 characters` (it carries `X-Consul-KnownLeader: false`); an unknown full-length ID is 404 `Query not found`. Update of an unknown ID is 500 `Cannot modify non-existent prepared query: '<id>'` (also delete a second time); of a name 500 `Prepared Query lookup failed: failed prepared query lookup: index error: UUID must be 36 characters`.
- Validation (all 500 unless noted; the `rpc error` prefix of 3.7 appears once or twice in these texts): no `Name`, `Template` or `Session` `Invalid prepared query: Must be bound to a session`; empty `Service.Service` `Invalid prepared query: Must provide a Service name to query`; `NearestN` below 0 `Invalid prepared query: Bad NearestN '-1', must be >= 0`; unknown `Session` `invalid session "<id>"` (as `raft apply failed: ...`); with the same `raft apply failed: ` in front of these four (steps `create-duplicate-name`, `create-bad-template-type`, `create-bad-regexp`, `create-template-catch-all-again`): a name already used `name 'all' aliases an existing query name`; `Template.Type` other than `name_prefix_match` `failed compiling template: Bad Template.Type 'x'`; a bad `Regexp` `failed compiling template: Bad Regexp: error parsing regexp: ...`; a second template with an empty name `a query template with an empty name already exists`; malformed JSON 400 `Request decode failed: ...`; `PUT` or `DELETE` on `/v1/query` 405. A query bound to a session is deleted when the session is destroyed (the read is 404 `Query not found`).
- **A name is matched without regard to ASCII case, and keeps the case it was written with** (`fixtures/dns/m6/recorded/f18.jsonl`, 2026-12-28). `execute` and `explain` of `My-Q`, `my-q` and `MY-Q` all find the query `My-Q`, those of `web-pq`, `WEB-PQ` and `Web-Pq` the query `web-pq`; `explain` and the list show the `Name` as stored. While `My-Q` exists, a create of `My-Q`, `my-q` or `MY-Q` is refused with `raft apply failed: name 'my-q' aliases an existing query name`, with the name as sent; so is an update that gives another query the name `MY-q`. An update that changes only the case of a query's own name (`web-pq` to `Web-PQ`) is taken. DNS: `dns.md` section 28.
- `GET /v1/query/:id-or-name/execute` answers `{Service, Nodes, DNS {TTL}, Datacenter, PeerName, Failovers, Index, LastContact, KnownLeader, ConsistencyLevel, NotModified, Backend, ResultsFilteredByACLs}`. `Index` is 1 in every answer seen and the header `X-Consul-Index` is 1 (not the catalog's index). `LastContact` is a duration in nanoseconds (masked). Each node is `{Node {ID, Node, Address, Datacenter, TaggedAddresses, Meta, CreateIndex, ModifyIndex}, Service {ID, Service, Tags, Address, Meta, Port, Weights, EnableTagOverride, Proxy, Connect, PeerName, CreateIndex, ModifyIndex}, Checks}`; `Checks` is `null` for a service without checks and holds the node's checks and the service's checks otherwise (all of them, also the ones named in `IgnoreCheckIDs`).
- Filtering (recorded): a critical check always removes an instance; `OnlyPassing` also removes warning ones; `IgnoreCheckIDs` takes the named checks out of that decision (the instance stays, with the check in `Checks`); `Tags` entries must all be present, a `!`-prefixed tag must be absent; `NodeMeta` and `ServiceMeta` must all match; `Connect` on the query or `?connect=true` keeps only Connect-capable instances (none here). `Failover.Datacenters` and `NearestN` naming datacenters that do not exist are skipped: the answer stays local, `Failovers` 0, no error (a second datacenter was not available, *open*). `DNS.TTL` is echoed in the answer.
- Order: without `near` the order of the nodes is not specified (see the open item below); every multi-node execution in the scenario therefore uses a `near`. With `near=<node>` (the `?near=` parameter of execute, or `Service.Near` in the stored query; both recorded, never both together) nodes are sorted by estimated distance from that node's coordinate: with the coordinates of `query` the order from `ext-3` is `ext-3, ext-1, ext-2` and from `ext-2` `ext-1, ext-3` (the third instance is critical and excluded). `?limit=n` cuts after sorting. `near=_agent` and `near=_ip` were not recorded: they depend on the client agent's own coordinate or the caller's address.
- Consistency: `?stale` gives `X-Consul-Effective-Consistency: stale` and `ConsistencyLevel: "stale"`; `?cached` gives `X-Cache: MISS` on the first request (3.2); `?dc=unknown` 500 `No path to datacenter`; `?limit=abc` 500 `Bad limit: strconv.Atoi: parsing "abc": invalid syntax` (no RPC prefix); unknown name 404 `Query not found` with `X-Consul-KnownLeader: false`; `PUT` on `execute` 405 `Allow: GET`.
- Templates (recorded): `Name` is a prefix, matched by longest prefix on execute and explain, after exact static names. `${name.full}` is the queried name, `${name.prefix}` the template's `Name`, `${name.suffix}` the rest, `${match(N)}` capture group N of `Regexp` against the **full** name (`match(0)` is the whole match; a group that did not match is empty). Expansion applies to string fields of `Service`, including each entry of `Tags`. `RemoveEmptyTags` drops tags that expand to the empty string: for `var-abc` the five tags expand to `abc, var-abc, var-, abc, var-abc`, for `var-` to `var-, var-, var-` (recorded). A name that matches the prefix but not the `Regexp` (`geo-web`, `geo-`) expands with empty captures: `Service` and the tags become `""` (recorded). A query whose `Name` is empty and which has a template matches every name (one allowed). A static query named like an expansion wins (`geo-web-v1` in `explain-static-over-template`). `GET /v1/query/<ID of a template>/execute` is a 500 `prepared query templates can only be resolved up by name, not by ID` (seen by hand on 2.1.1, M8 trial, 2026-12-30; `explain` by the ID was not tried).
- `GET /v1/query/:id-or-name/explain` answers `{Query, Index, LastContact, KnownLeader, ConsistencyLevel, NotModified, Backend, ResultsFilteredByACLs}`; `Query` is the stored query with the template expanded for the requested name (its `ID` and `Name` are the template's). A static query explains to itself.
- *Open:* whether the order without `near` is shuffled on every request (the first curl executions returned `ext-3, ext-1` against name order `ext-1, ext-3`, the same on each repeat; the public page says unknown `near` shuffles); which of `?near=` and `Service.Near` wins when both are given; failover to a real second datacenter (`Failovers` above 0), `Targets` and peers, `SamenessGroup`, ACL behaviour (`Token` hiding, `query:write`), `?near=_agent` and `_ip`, `Session` expiry by TTL, `?connect` on a mesh service, DNS use of a query (`dns.md` section 10 covers `*.query.consul`).

### 7.3 Operator Raft (`operator-raft`)

- `GET /v1/operator/raft/configuration` answers `{"Servers": [...], "Index": 0}` without index or consistency headers. Each entry is `{ID, Node, Address, Leader, ProtocolVersion, Voter, LastIndex}` (curl): `ID` the pinned node ID, `Address` `10.89.240.1x:8300`, `ProtocolVersion` the string `"3"`, `LastIndex` a number. The order is map order (differs between runs); `?stale` and `?dc=` behave as in 3.2 and 3.3. Recorded: `Index` and the masked list.
- `DELETE /v1/operator/raft/peer`: neither `?id` nor `?address` is 400 `Must specify either ?id with the server's ID or ?address with IP:port of peer to remove`; both is 400 `Must specify only one of ?id or ?address` (an empty one counts as given: 9.26); an unknown one is 500 `id "nope" was not found in the Raft configuration` (or `address "1.2.3.4:8300" ...`, RPC prefix once or twice). Success is 200 with an empty body (`application/json; charset=utf-8`). Removing a follower by `?address` dropped it from the configuration and left two voters, `FailureTolerance` 0, in the autopilot health, and `/v1/status/peers` with two entries (curl); the removal of a follower did not touch its serf membership in a check done after removing the leader (all four members stayed `alive`, curl). Removing the **leader** by `?id` answered 200, leadership moved to another server, and the removed server was still listed with `"Voter": false` (curl). Removing the same server again is 500 not-found in the follower case. Recorded: the errors, and one removal of `10.89.240.13:8300` as the last step (200; which server it was varies).
- `POST /v1/operator/raft/transfer-leader` without `id` answers 200 `{"Success": true}` (recorded) and a **different** server leads afterwards (curl); with `?id=<server ID>` of a follower the same, and that server leads (curl); `?id=` of the current leader is 500 `cannot transfer leadership to itself` (curl); an unknown `id` is 500 `Could not find address for server id nope` (recorded; no RPC prefix). `GET` and `PUT` are 405 with `Allow: OPTIONS,POST`.
- **`transfer-leader?id=X` 80 times** (M8 G5, `g5-{1,2}.txt`: 20 idle and 20 while six clients write, twice; asked at the leader, at X and at the third server in turn): **X led each time**, and still did a second later; every answer was 200. Idle, the answer came after 10 to 44 ms and all three named X after 14 to 64 ms; under writes mostly after 15 to 200 ms, four times after 0.6 to 3.2 s. When the answer comes, X names itself already in 76 of 80, and nobody yet in 4. Writes during a transfer fail with 500 `raft apply failed: leadership transfer in progress`, through a follower with `rpc error making call: ` in front.
- **X is a voter that does not answer** (`g5-lost-{1,2}.txt`, 14 transfers; Autopilot's cleanup off):

| X | Answer | Afterwards |
|---|---|---|
| killed or frozen, and Serf has marked it `failed` (8 s later) | at once 500 `Could not find address for server id <X>`, as for an unknown one | the leader stays |
| killed just before | **500 `leadership transfer timeout` after 5.0 s**; until then writes fail with `leadership transfer in progress` | the leader stays while X is away. X back 10 s after the answer: nothing (2 of 2). **X back at once: X leads 2 s later** (2 of 2), though the answer was a failure |
| frozen just before | the same 500 after 5.0 s (1 of 6), or **503 `keepalive ping failed to receive ACK within timeout`** after 24 s (4) or 10 s (1); also when asked at the leader | after the 503 the leader stays, also when X wakes. **After the 500 X leads as soon as it wakes, here 10 s later** |

  *Reading:* the 503 is the agent's own gRPC call, which went to the frozen server first; which server it takes is not in the caller's hand. A transfer that failed is not taken back: X acts on it when it reads it. **No answer was 200 without X leading**, so what the API says if another server wins was not seen.
- `?stale` and the other parameters: 9.26. *Open:* a removal of a non-voter, the ACL requirement (`operator:write`), the effect of a removal on a restarted server.
- **At a server without a quorum** (M8 G4, `fixtures/server/m8/logs/g4-{1,2}.txt`, `g4-follower-{1,2}.txt`: three servers, two killed; asked ten times a second for 40 s):

| The server left | `raft/configuration?stale` | the same without `stale` |
|---|---|---|
| had led | 200 with all three. It marks **itself `Leader` for 2.5 s more**, until it steps down (`failed to contact quorum of nodes`); from the same tenth of a second on `/v1/status/leader` is `""` and **nobody is `Leader`**, also while it is a candidate, to the end of the 40 s | waits 10 to 12 s: 500 `No cluster leader` |
| had followed | 200 with all three. The lost leader stays `Leader` for 6 to 8 s, until the follower's own heartbeat timeout; then nobody, and `/v1/status/leader` is `""` | 500 `... connect: connection refused` or `i/o timeout` while it knows a leader, then as above |
| was **restarted** alone | **500 `No cluster leader` after 10 s: `stale` does not help**, for the 65 and 77 s until the next server came | the same |

  `consul operator raft list-peers -stale` shows the same three phases: `leader` and `follower`; then three times `follower`, exit 0; at the restarted server `Error getting peers: ... 500 (No cluster leader)`, exit 1. Once a second server is back, a leader is marked again after 0.2 s in three runs and after 5.3 s in one.

### 7.4 Operator Autopilot (`operator-autopilot`, `operator-autopilot-health`)

- `GET /v1/operator/autopilot/configuration` (no index or consistency headers): `{CleanupDeadServers: true, LastContactThreshold: "200ms", MaxTrailingLogs: 250, MinQuorum: 0, ServerStabilizationTime: "10s", RedundancyZoneTag: "", DisableUpgradeMigration: false, UpgradeVersionTag: "", CreateIndex, ModifyIndex}` on a fresh cluster (`CreateIndex` and `ModifyIndex` are 4 in curl: the configuration is written at bootstrap). Durations are strings.
- `PUT` answers `true`. A body that leaves a field out sets it to **its default** (recorded: `{"CleanupDeadServers": true}` after a custom configuration gave `200ms`, `250`, `0`, `10s`, `""`, `false`, `""`; `{}` gives `CleanupDeadServers: true`). `ModifyIndex` moves, `CreateIndex` stays.
- `?cas=<n>` writes only if `ModifyIndex == n`; otherwise the answer is 200 `false` and nothing changes (recorded: an old index, and `cas=0`). Without `cas` the write is unconditional. A non-number `cas` is 400 `Error parsing cas value: strconv.ParseUint: parsing "abc": invalid syntax`; a bad duration 400 `Error parsing autopilot config: time: invalid duration "xx"`; malformed JSON 400 `Error parsing autopilot config: invalid character 'x' looking for beginning of value`; unknown `dc` 500; `POST` 405 `Allow: OPTIONS,GET,PUT`. Which of several faults is named, and the body `null`: 9.26.
- `GET /v1/operator/autopilot/health`: `{Healthy, FailureTolerance, Servers: [{ID, Name, Address, SerfStatus, Version, Leader, LastContact, LastTerm, LastIndex, Healthy, Voter, StableSince}]}` (curl); `LastContact` a duration string (`"73.649875ms"`, `"0s"`), `StableSince` an RFC 3339 time with whole seconds, `SerfStatus` `alive`, `Version` `2.1.1`. Healthy cluster: 200, `FailureTolerance` 1. **Unhealthy: 429** with the same body: right after start-up, before the servers have a log index, every entry has `Healthy: false`, `LastIndex: 1`, `Leader: false` for all, `FailureTolerance` 0 (seen by the recorder, which waits for 200; also seen once on a `?stale` read, which a follower had answered before it had caught up). Recorded: `Healthy`, `FailureTolerance`, errors; the list is masked.
- `GET /v1/operator/autopilot/state`: `{Healthy, FailureTolerance, OptimisticFailureTolerance, Servers: {"<node ID>": {ID, Name, Address, NodeStatus, Version, LastContact, LastTerm, LastIndex, Healthy, StableSince, ReadReplica, Status, Meta, NodeType}}, Leader, Voters: [IDs]}` (recorded with measured values masked). The enterprise-only keys (`RedundancyZones`, `Upgrade`, entry keys `RedundancyZone`, `UpgradeVersion`) are absent. `Status` is `leader` or `voter`, `NodeType` `voter`, `Meta` holds `consul-version` and, for some servers only, `consul-network-segment` (masked in the recording because it differed between servers). `StableSince` has nanoseconds here (RFC 3339 with fraction), unlike the health answer.
- *A dead server's status* (obs, M4d-2 task 16 item c; runs `bc-1` and `bc-2` in `fixtures/server/m4d2/logs/`, method in `server.md` 9.3: `CleanupDeadServers` false, three voters and two non-voters, `s5` (a non-voter) and then `s3` (a voter) killed with SIGKILL, so neither leaves; every read on `s1`). Once Serf marked the killed server failed, the three answers agreed at every change printed in both runs:
  - `/v1/operator/autopilot/state`: its entry has `NodeStatus` `failed`, `Healthy` false, and `Status` unchanged: `voter` for `s3`, `non-voter` for `s5`. In the last full answer before the force-leave, `Voters` still lists the dead voter (the per-change lines do not print `Voters`); the top-level `Healthy` is false.
  - `/v1/operator/autopilot/health`: `SerfStatus` `failed`, `Healthy` false; the answer is `429`.
  - `Operator.ServerHealth` over `0x04` (`m4d2_probe.py watch`; the reply with its msgpack formats is in the run files): `SerfStatus` is the integer 4 (positive fixint), `Healthy` false. The live servers have 1 (`rpc.md` 9.17 w).
  - In all three answers the dead server's `LastContact`, `LastIndex` and `LastTerm` are **kept, not cleared**, and its `StableSince` **does not move** when `Healthy` turns false. `s5` in bc-1: `37.333672ms`, 91 and 2 in each of the three last full answers after its kill, while the leader's `LastIndex` went from 97 to 108; `StableSince` `2026-12-23T07:39:27.235885903Z` before and after. `s5` in bc-2 behaves the same; for `s3` each run has one such answer, with figures and the old `StableSince` (values in `server.md` 9.2).
  - Then `consul force-leave -prune s3` on `s1`, still with `CleanupDeadServers` false. The leader logged `EventMemberLeave (forced)`, `EventMemberReap (forced)`, a Raft `RemoveServer`, `autopilot: removed server` and `deregistering member ... reason=left` within 24 ms (bc-1) and 10 ms (bc-2). The first read after it (0.27 s and 0.24 s after the leader's leave event) no longer had `s3` in the Raft configuration, while all three autopilot answers still showed its entry as before: `NodeStatus` `failed`, `Status` `voter`, `SerfStatus` `failed` and 4 (`Voters` was not printed after the force-leave). At the next change, about 2.1 s after the leave event, `s3` was gone from all three, and `-prune` had dropped it from the members list. No read showed `left`, because the server was out of the Raft configuration before the answers changed. Reading, not observed: the answers are rebuilt about every 2 s.
- *Open:* what changes the answers with dead-server cleanup on, `MinQuorum` and upgrade migration; the 429 case of `health` beyond start-up is settled for failed servers (above; `server.md` 9.2). A dead server's `NodeStatus` `left` was not seen (above).

### 7.5 Snapshot (`snapshot`)

- `GET /v1/snapshot`: 200, `Content-Type: application/x-gzip`, chunked body, headers `X-Consul-Index` (the Raft index of the snapshot; not recorded, it moves with background writes), `X-Consul-KnownLeader: true`, `X-Consul-LastContact` (0 on the leader, the contact age on `?stale`) and `X-Consul-Query-Backend: blocking-query`, and no `X-Consul-Effective-Consistency`. The body is a gzip tar of `meta.json`, `state.bin` and `SHA256SUMS`, in that order (`snapshot.md` has the format); `meta.json` holds `Configuration`, `ConfigurationIndex`, `ID`, `Index`, `Peers`, `Size`, `Term`, `Version` (1). The recorder checks the sums and records that shape only; no body bytes are committed. No `Digest` header was sent (`digest_ok` is false in the recording).
- `?dc=` unknown: 500 `No path to datacenter` (no RPC prefix); `POST` and `DELETE` are 405 with `Allow: OPTIONS,GET,PUT`.
- `PUT /v1/snapshot` restores. Success is 200 with an empty body and **`Content-Type: application/octet-stream`** (the public page says `text/plain`; the recording wins). The catalog afterwards is the snapshot's: a node registered before is gone (recorded with the archive of the RPC capture, which comes from another cluster; the node lists of `snapshot` before and after show it). An empty body is 500 `failed to decompress snapshot: EOF`; a body that is not an archive 500 `failed to decompress snapshot: unexpected EOF` (up to 9 bytes; from 10 bytes on `failed to decompress snapshot: gzip: invalid header`, 9.26); a restore with an unknown `dc` is 500 as well, but its text varied between the two recorded runs (`No path to datacenter` or `failed to half close snapshot connection: ...` with the connection addresses), so it is not held by the recording. After a restore the `X-Consul-Index` of reads goes by the restored state; whether it can move backwards (BQ-2) is not shown by `snapshot` alone; run R settles it: indexes go backwards (3.4.3).
- Parameters, archives that are none, bodies that end early, a server without a leader: 9.26. *Open:* a very large archive, the ACL requirement (`management`), a restore into a cluster with different servers.

### 7.6 Agent self, members and host (`agent-self`)

- `GET /v1/agent/self` on the client agent: `Config {Datacenter, PrimaryDatacenter, NodeName, NodeID, Revision, Server, Version, BuildDate, BindAddr}`, `DebugConfig` (masked), `Coord` (the agent's own coordinate, numbers masked), `Member`, `Stats`, `Meta {consul-network-segment, consul-version}`, `xDS` (as 4.2). `Member` is the agent's serf member in the shape of `/v1/agent/members`: `Name, Addr, Port (8301), Tags, Status (1), ProtocolMin/Max/Cur (1, 5, 2), DelegateMin/Max/Cur (2, 5, 4)`; `Tags` of a client: `build` (`2.1.1:<revision>`), `dc`, `id`, `role: node`, `segment`, `vsn`, `vsn_min`, `vsn_max`. Values of `Config` and `Member` are stable on the pinned cluster and are recorded in full.
- `Stats` is a map of maps of **strings**: `agent {check_monitors, check_ttls, checks, services}`, `build {prerelease, revision, version, version_metadata}`, `consul {acl: "disabled", known_servers, server}`, `runtime {arch, cpu_count, goroutines, max_procs, os, version}` (the Go version string), `serf_lan {coordinate_resets, encrypted, event_queue, event_time, failed, health_score, intent_queue, left, member_time, members, query_queue, query_time}`. A **client** has no `raft` key and no `serf_wan`; a server's `Stats` is in 9.13. The measured leaves (`goroutines`, `cpu_count`, `max_procs`, the serf clocks and queue lengths, `health_score`) are masked.
- `GET /v1/agent/members` is a list of members (4 here, in map order). `?filter=` works on it (`Name == "server-1"`), unlike on `/v1/coordinate/nodes`: an unknown selector is 500 `Failed to create boolean expression evaluator: Selector "Nope" is not valid` and no match `[]`. `?segment=_all` is accepted, **another segment is 500** (9.26). A server's `Tags` hold `acls`, `build`, `dc`, `expect`, `ft_fs`, `ft_si`, `grpc_tls_port`, `id`, `port` (`8300`), `raft_vsn`, `role: consul`, `segment`, `vsn`, `vsn_max`, `vsn_min`, `wan_join_port` (recorded for `server-1`; gossip detail is `gossip.md`).
- `GET /v1/agent/host` answers `{Memory, CPU, Host, Disk, CollectionTime, Errors}` (recorded as a key set; the values describe the machine and are masked, `Errors` is `null`). `Memory` is an object of numbers; `CPU` a list with one object per logical CPU (`cpu, vendorId, family, model, stepping, physicalId, coreId, cores, modelName, mhz, cacheSize, flags, microcode`); `Host` `{hostname, uptime, bootTime, procs, os, platform, platformFamily, platformVersion, kernelVersion, kernelArch, virtualizationSystem, virtualizationRole, hostId}`; `Disk` `{path, fstype, total, free, used, usedPercent, inodesTotal, inodesUsed, inodesFree, inodesUsedPercent}` (curl, key names only). The names in `Memory` and all types: 9.26. `Content-Type: application/json`, chunked. `PUT` is 405 `Allow: OPTIONS,GET`. A reimplementation need not return host values byte for byte: only the key set and types.
- `Stats`, `Config` and `Member` of a server and `?wan` on it: 9.13.
- *Open:* `DebugConfig` (`config.md`), the ACL requirements (ACLs are off on the reference).

### 7.7 `near` and `node-meta` (`near-node-meta`)

- `?near=<node>` sorts a list by estimated round-trip time from that node's coordinate: the answer order for `near=ext-3` is `ext-3, ext-1, ext-2` and for `near=ext-2` `ext-2, ext-1, ext-3` with the coordinates of the scenario (ext-2 at 0, ext-1 at 1, ext-3 at 10 on the first axis); the name order is `ext-1, ext-2, ext-3`. Recorded on `/v1/catalog/nodes`, `/v1/catalog/service/:service`, `/v1/health/service/:service`, `/v1/health/checks/:service`, `/v1/health/state/:state` and with `?passing` and `?stale`; `/v1/health/node/:node` accepts it (one node). Sorting also applies when the list is filtered by `node-meta`.
- A node that is not known to the coordinate table, or `near=_agent` whose coordinate is the client agent's own, gives an order that **differs between runs** (curl, and one dropped recording, not kept, whose second run differed): the instances come back in an unspecified order, so tests must not depend on it. `near=_ip` was not tried here.
- `?node-meta=key:value` filters on node metadata: on `/v1/health/service/:service`, `/v1/health/checks/:service` and `/v1/health/state/:state` as on the catalog routes of `catalog`; repeating the parameter requires all pairs (`rack:r1` and `zone:z` gave only the node that has both). No match is 200 `[]`. A malformed value (`bad`, no colon) is **not an error**: 200 `[]` on both `/v1/health/service/:service` and `/v1/catalog/nodes`. `/v1/health/node/:node` ignores the parameter (the node's checks come back whatever it says).
- `/v1/health/service/:service` entries keep the order the sort gave; each entry's `Checks` list holds the service's checks and the node's checks as in 4.4.
- *Open:* `?near` on `/v1/health/connect/:service`, `/v1/health/ingress/:service`, `/v1/catalog/connect/:service`; `near=_ip`; a tie between nodes of equal distance; nodes with no coordinate mixed with nodes that have one.

## 8. `/v1/internal/*` inventory (OQ-09)

Status: Phase 1 M2 task 8, 2026-12-21. Sources: the four ecosystem repositories and `api/` listed in section 1 (all MPL-2.0), and curl probes of the reference cluster. Facts only.

### 8.1 Routes the ecosystem calls

| Tool (tag, licence) | Hit | Route | File (path in the repo at that tag) |
|---|---|---|---|
| Go `api` package, `hashicorp/consul` v2.1.1 (MPL-2.0) | defines the client call | `PUT /v1/internal/service-virtual-ip`; request body keys `Service` (string), `ManualVIPs` (list of strings); response `{"Found": bool, "UnassignedFrom": [{"ServiceName": {...}, "Peer": string}]}`; `requireOK` so any non-200 is an error | `api/internal.go` |
| Go `api` package v2.1.1 | content-type rule | For GET, DELETE and any path starting `/v1/internal` the client uses the request's own `Content-Type`, defaulting to JSON. For other methods: `PUT` to `/v1/snapshot`, `/v1/kv` and `/v1/event/fire` sends `application/octet-stream`; everything else sends JSON. | `api/content_type.go` |
| consul-k8s v2.1.1 (MPL-2.0) | calls the `api` method above, with the service's cluster IP as the single manual VIP, namespace and partition in the write options | `PUT /v1/internal/service-virtual-ip` | `control-plane/connect-inject/controllers/endpoints/endpoints_controller.go`; `control-plane/controllers/configentries/configentry_controller.go` (for service router and splitter entries) |
| consul-template v0.43.1 (MPL-2.0) | no Consul internal route; the only `internal/` hit is a Vault path (`sys/internal/ui/mounts/`) | none | `dependency/vault_common.go` |
| envconsul v0.14.1 (MPL-2.0) | none | none | n/a |
| terraform-provider-consul v2.24.0 (MPL-2.0) | none | none | n/a |

So the ecosystem inventory is **one route**: `PUT /v1/internal/service-virtual-ip` (consul-k8s transparent proxy, through the Go `api` package). The Consul UI is not an ecosystem tool for this purpose (API-010: unsu's UI does not depend on these routes).

### 8.2 What the reference answers (curl, Consul 2.1.1, no ACLs; not fixtures)

| Route | Method | Answer |
|---|---|---|
| `/v1/internal/service-virtual-ip` | PUT `{}` | 200 `{"Found":false,"UnassignedFrom":null}`; GET is 405 `Allow: OPTIONS,PUT` |
| `/v1/internal/rpc/methods` | GET | 200, a JSON list of 124 RPC method names (`feature-delta.md` section 4; again in M5 task 1) |
| other names, tried: `/v1/internal/nope` | GET, PUT | 404 `Invalid URL path: not a recognized HTTP API endpoint` (3.6) |

### 8.3 Decision for unsu (OQ-09, API-010)

- Implement `PUT /v1/internal/service-virtual-ip` (consul-k8s needs it for transparent proxy; Phase 1 may answer the shape above with `Found: false` until the virtual IP table exists, *open* for the table's semantics).
- Every other `/v1/internal/*` route answers 404 with the unknown-path text of 3.6. No listed tool calls any other; unsu's UI (Phase 3) uses its own API.

### 8.4 Open

- *closed:* `PUT /v1/internal/service-virtual-ip` with a populated, a malformed and an empty body: 9.16.
- *open:* Other internal route names that the reference serves are not inventoried. One is known besides the route of 8.1: `rpc/methods` (8.2). No permitted source names others, and per 8.3 they answer 404 in unsu.
- *open:* ecosystem tools not in the task list (consul-esm, consul-replicate, consul-api-gateway, consul-dataplane, `consul` CLI itself, Nomad) were not searched. Consul's own agents (BUSL) were not read.
- *open:* whether the licences hold at other tags of the four repositories (only the tags above were opened).

## 9. A server agent (M5 task 1)

Status: 2026-12-25. Sections 2 to 7 were recorded through a **client agent**. This section is what a **server agent** answers, plus facts the HTTP milestone lacked. Where it differs from an earlier section, it says so and the earlier text is corrected.

### 9.1 Method

`fixtures/api/server-agent/` (`run.sh`, `probe.py`, `conf/`, `logs/`, `PROVENANCE`): one or three 2.1.1 servers with default `limits` and no ACLs on a podman `--internal` network, asked by a Python probe over raw sockets, so paths, headers and bodies are what went over the wire. Each item was run twice, each time on fresh servers; `logs/ITEM-RUN.txt` holds the runs. Item names are given in brackets below. Unless a section says otherwise, the two runs agree.

### 9.2 Compression [`f4`]

| Condition | Answer |
|---|---|
| `Accept-Encoding` accepts `gzip` and the body has **1400 bytes or more** | `Content-Encoding: gzip`. Bodies of 0 to 1399 bytes go out as they are (bisected on `?raw`: 1399 no, 1400 yes; the same for JSON of exactly 1399 and 1400 bytes). |
| Any other request | the plain body, no `Content-Encoding` |

- The size alone decides. `application/json`, `text/plain`, `?raw`, `?pretty`, the 404 of an agent check (text) and the 409 of `PUT /v1/txn` are all compressed from 1400 bytes on, also when that makes them longer (1500 bytes of noise became 1528). `GET /v1/snapshot` is compressed a second time: `Content-Encoding: gzip` around the `application/x-gzip` body.
- `Vary: Accept-Encoding` is in every answer, compressed or not, with the exceptions of 3.6 (unknown path, `/`) and 9.3 (redirects, the empty 400). An unknown path is 404 with 53 bytes, so it is never compressed.
- `Content-Type` does not change. `Content-Length` is the length of the compressed body. **A body of up to 2048 bytes, counted as sent, has a `Content-Length`; a longer one is `Transfer-Encoding: chunked`** (2048 and 2049 tried for JSON, for an error text and for a compressed body). Exception: `?raw` sets `Content-Length` itself, so an uncompressed `?raw` body of any size has one.

`Accept-Encoding` values, on a 10 000 byte body:

| Compressed | Not compressed |
|---|---|
| `gzip`, `GZIP`, `gzip;q=1`, `gzip; q=0.5`, `gzip;q=0.001`, `gzip;q=1.5`, `gzip;level=1`, `deflate, gzip`, `gzip, deflate, br`, `gzip;q=0.1, identity;q=1`, `gzip,`, surrounding spaces | no header, empty, `identity`, `deflate`, `br`, `zstd`, `x-gzip`, **`*`**, `*;q=0`, `gzip;q=0`, `gzip;q=0.0`, `gzip;q=0.000`, `gzip;q=-1`, `gzip;q=abc`, `gzip;q=`, `gzip;q=0, *`, `identity;q=0`, `gzip;q=0, identity;q=0` |

So `gzip` must be named, with a `q` above 0; an unreadable `q` counts as 0; no answer is ever 406. Of two `Accept-Encoding` lines only the first counts (`deflate`, then `gzip`: not compressed). `deflate` is never sent.

A `?raw` answer also carries `Content-Security-Policy: sandbox` and `X-Content-Type-Options: nosniff`. With an **empty** value its `Content-Type` is `application/json; charset=utf-8`, not `text/plain`.

### 9.3 Paths and KV keys [`f13`, `f13-nofilter`]

Four steps, in this order. All four are the same for `GET`, `PUT` and `DELETE`.

| Step | Request | Answer |
|---|---|---|
| 1. The request line must parse | `%zz`, `%2` at the end, a raw space | 400, `Content-Type: text/plain; charset=utf-8`, `Connection: close`, body `400 Bad Request` |
| 2. The decoded path must be printable | `%0A`, `%00`, `%09`, `%1F`, `%7F`, `%C2%85`, `%E2%80%8B` (zero width space), `%E2%80%A8` and `%E2%80%A9` (U+2028, U+2029), `%C2%A0` (no-break space), on any route | **400 with an empty body**: `Content-Length: 0` and `Date` are the only headers |
| 3. The path as sent must be clean | `//`, `/./`, `/../` written literally, on any route | **307**, `Location:` the cleaned path with the query string. `GET` has the body `<a href="/v1/kv/a">Temporary Redirect</a>.` and two newlines (`text/html; charset=utf-8`, `&` written `&amp;`); `PUT` and `DELETE` have no body and no `Content-Type`. No `Vary`, no `X-Consul-*`. Nothing is written. |
| 4. The key: everything after `/v1/kv/`, decoded once, is checked and cleaned | see the next table | |

- Step 2: an ordinary space, any letter, sign or emoji passes, and so do bytes that are not UTF-8. The query string is not checked (`?filter=%0A...` works), nor is a key in a txn body. **`disable_http_unprintable_char_filter = true`** (top level) removes step 2 and nothing else: all these keys are then written, read and deleted, `%00` included.
- Step 3 examples: `/v1/kv//a` and `//v1/kv/a` to `/v1/kv/a`; `/v1/kv/a/../b` to `/v1/kv/b`; `/v1/kv/..` to `/v1`. A client that follows a 307 sends the method and body again, so `PUT /v1/kv//a` ends up at the key `a`. `Location` is built from the **decoded** path and encoded again, with a fault: `/v1/kv//a%2Fb` goes to `/v1/kv/a%252Fb`, which is the key `a%2Fb`.

| Path after `/v1/kv/` | Key |
|---|---|
| `a%2Fb`, `a%2fb` | `a/b` |
| `a%20b`; `a+b`; `a%2Bb` | `a b`; `a+b`; `a+b` (a plus is a plus) |
| `a%252Fb` | `a%2Fb` (decoded once) |
| `a/`, `a/b/` | kept, with the slash at the end |
| `%ff`, or the raw byte | the one byte `ff`, stored as sent. JSON shows it as `\ufffd`, but `/v1/kv/%fe` and `/v1/kv/%EF%BF%BD` do not find it, and `KVS.List` returns the byte (`a1 ff`). |
| `a#b`, `a;b`, `a"b`, `a<b`, `a\b`, `a\|b`, `a:b@c`, unescaped | taken literally, `#` too |
| `a%2F%2E%2E%2Fb`; `a%2F%2Fb`; `a%2F%2E%2Fb`; `%2E/a` | cleaned **after** decoding: `b`; `a/b`; `a/b`; `a`. A slash at the end stays (`a%2F%2F` is `a/`). |
| `a/%2E%2E`, `%2E` | `.` (what cleaning leaves of an empty path) |
| `..a`, `a/..b`, `...` | kept |
| `%2F`, `%2Fa`, `%2F%2E%2E%2Fb` | 500 `invalid key name, must not begin with '/'` |
| `%2E%2E`, `%2E%2E/b`, `a%2F%2E%2E%2F%2E%2E%2Fb` (the cleaned key begins with `..`) | 500 `invalid key name, path traversal is not allowed` |

- **`PUT /v1/txn` does not clean a key; it refuses some**, all 400: `Invalid key in transaction: ` and `invalid key name, must not begin with '/'` (`/a`), `invalid key name, path traversal is not allowed` (`../b`, and `a/../b`, which the KV route would clean), `invalid key name, leading/trailing spaces are not allowed` (` lead`, `trail `, a blank alone) or `empty key name is not allowed`. `a//b`, `x//`, a tab in front and a key with a newline are stored as sent [`fixtures/cli/more/f17-txn.txt`], and the KV route cannot reach them (for the tab and the newline: with the filter on).
- Other routes: a parameter is the rest of the path, decoded once and **not** cleaned: `/v1/catalog/node/%2E%2E`, `/v1/catalog/node/a%2Fb` and `/v1/catalog/node/a/b` all look for a node of that name (200 `null`), `/v1/health/service/a/b` for a service (200 `[]`). An empty parameter is 400: `Missing node name`, `Missing service name`, `Missing session`. Route names match exactly: `/v1/KV/a`, `/v1/catalog/nodes/` and `/v1/status%2Fleader` are unknown paths (3.6); `/v1/%6Bv/a` is the KV route. An absolute target (`GET http://other.example/v1/status/leader`) works.

### 9.4 Checks with a `Definition`, and absent fields [`f19`]

A check registered over `PUT /v1/catalog/register` with `Definition` `{"Interval":"10s","Timeout":"1s","HTTP":"http://x"}` is the same object on `/v1/health/node/:n`, `/v1/health/service/:s`, `/v1/health/checks/:s` and `/v1/health/state/:s`:

`{"Node":"d1","CheckID":"c","Name":"c","Status":"passing","Notes":"","Output":"","ServiceID":"","ServiceName":"","ServiceTags":[],"Type":"http","Interval":"","Timeout":"","ExposedPort":0,"Definition":{"Interval":"10s","Timeout":"1s","HTTP":"http://x"},"CreateIndex":N,"ModifyIndex":N}`

- **Durations in `Definition` are strings** in Go's form: `Interval`, `Timeout` and `DeregisterCriticalServiceAfter` (`1m30s`, `500ms` for `0.5s`, `72h0m0s`). **`TTL` alone is a number** of nanoseconds (`10000000000`). In a request each may be a string or a number of nanoseconds. A string that is not a duration, `""` included, is 400 `Request decode failed: time: invalid duration "abc"`.
- **Every field with a zero value is left out**, `"0s"` and an empty `Header` included. Without a definition it is `"Definition":{}`. All keys, in the order sent: `Interval`, `Timeout`, `DeregisterCriticalServiceAfter`, `HTTP`, `TLSServerName`, `TLSSkipVerify`, `Header`, `Method`, `Body`, `DisableRedirects`, `TCP`, `TCPUseTLS`, `UDP`, `H2PING`, `OSService`, `H2PingUseTLS`, `ScriptArgs`, `DockerContainerID`, `Shell`, `GRPC`, `GRPCUseTLS`, `AliasNode`, `AliasService`, `TTL`. Unknown keys, `IntervalDuration`, `TimeoutDuration` and `DeregisterCriticalServiceAfterDuration` are ignored.
- The top-level `Interval` and `Timeout` are fields of their own: strings, stored as sent, `""` when absent, not filled from `Definition`.
- **`Status` absent is stored as `critical`.**
- **`Type` absent is filled in** by the catalog route: `ttl` with `TTL`, `alias` with `AliasNode` or `AliasService`, `script` with `ScriptArgs`; and only if `Interval` is there too, `http`, `tcp`, `udp`, `grpc`, `h2ping`, `os_service` for the field of that name. Otherwise it is `""` (also for `DockerContainerID` alone). With several fields: `grpc` before `http`, `http` before `tcp` and `ttl` (each with `Interval`), `tcp` before `udp`. Other pairs were not tried. A `Type` that is sent is kept. `PUT /v1/txn` does not fill it in (`""`).
- **`"Definition": null` breaks the request**: the server closes the connection without an answer, writes no log line, stores nothing and runs on. An implementation should take it as an absent definition; the reference is no model here.

Absent, `null` and empty values of a catalog registration, as the reads show them:

| Field | Sent absent or `null` | Sent empty |
|---|---|---|
| `Tags` (`ServiceTags` on `/v1/catalog/service/:s` and in checks) | `[]` | `[]` |
| Service `Meta` on `/v1/catalog/service/:s` (`ServiceMeta`) | **`{}`** | `{}` |
| Service `Meta` on `/v1/catalog/node/:n`, `/v1/catalog/node-services/:n`, `/v1/health/service/:s` | **`null`** | `{}` |
| Node `Meta` and `TaggedAddresses`, all routes (`NodeMeta` on `/v1/catalog/service/:s`) | `null` | `{}` |
| Service `TaggedAddresses` | key left out | key left out |
| `Weights` | `{"Passing":1,"Warning":1}` | the same |
| Service `Port` 0 | key left out; `"ServicePort":0` on `/v1/catalog/service/:s` | |
| `ID` of the service | the service's name | |

- In a txn result, `Tags` and `ServiceTags` stay `null` (`fixtures/api/recorded/txn.json` and this run).
- A node without services: `/v1/catalog/node/:n` has `"Services":{}`, `/v1/catalog/node-services/:n` has `"Services":null`. `/v1/health/node/:n` without checks is `[]`.

### 9.5 Header names, `?cached` and streaming on a server [`f2`]

**Header names as sent.** Every name has a capital only at its start and after each hyphen: `X-Consul-Index`, `X-Consul-Knownleader`, `X-Consul-Lastcontact`, `X-Consul-Effective-Consistency`, `X-Consul-Query-Backend`, `X-Consul-Default-Acl-Policy`, `X-Cache`, `Age`, `Vary`. The mixed-case names of the earlier sections are the documented spelling, not the wire form.

**`?cached`.** Leader and follower answer alike.

| Route | `X-Cache` |
|---|---|
| `catalog/datacenters`, `catalog/services`, `catalog/service/:s`, `health/service/:s`, `query/:id/execute`; `health/connect/:s` (seen on a blocking read) | the first read `MISS` without `Age`, later ones `HIT` with `Age` |
| `catalog/nodes`, `catalog/node/:n`, `catalog/node-services/:n`, `health/node/:n`, `health/checks/:s`, `health/state/:s`, `query`, `query/:id`, `query/:id/explain`, KV, session, coordinate, operator, status, agent | never; the parameter has no effect |

- `Age` stays `0` on the catalog and health routes, which the agent keeps fresh by itself; on `query/:id/execute` and `catalog/datacenters` [`reads`] it counts the seconds since the answer was fetched.
- `?cached&stale` is a `HIT` too, with `X-Consul-Effective-Consistency: stale`.
- `catalog/datacenters` sends none of the index headers, with or without `?cached`. It **ignores its parameters**: `?dc=nope`, `?dc=` with the own name, `?ns=x`, `?index=abc` and a bad `?filter=` are all 200 with the usual list. `?stale&consistent` alone is refused, with the usual 400 text but with the list appended to the body (a fault, no model) [`reads`].
- **An error has no `X-Cache` and no `Age`** [`reads`]: `?cached` with a bad filter or with `?dc=nope`, the first time, again, and after a `HIT`, on `catalog/services`, `catalog/service/:s` and `health/service/:s`. The two catalog routes answer the same 500 and the same headers (9.6) as without `?cached`. A good filter is cached apart from the unfiltered read (`MISS`, then `HIT`).
- **`Cache-Control` of a request** works only together with `?cached` (`max-age=0` is then a `MISS`). `max-age=` or `stale-if-error=` with something that is not a whole number (`abc`, empty, `1s`; the name in any case) is 400 `Invalid Cache-Control header.`, **also without `?cached`**. `max-age` alone, `max-age=-1` and unknown directives pass.

**Streaming.** On a server, as on a client agent, `health/service/:s` and `health/connect/:s` with `?cached` or `index` above 0 answer `X-Consul-Query-Backend: streaming` and `X-Consul-Knownleader: false`. Without either, and on every other route, it is `blocking-query` and `true`. A streaming read has errors of its own [`reads`], without any index header:

| `health/service/:s` with `?cached` or `index` above 0, and | Answer |
|---|---|
| a bad filter | 500 with the bare text: `Selector "Nope" is not valid`, `1:2 (1): no match found, ...`; **no `Failed to create boolean expression evaluator: ` in front**, which the plain read has |
| `?dc=nope` | With `?cached` **503 after 67 to 75 s**: `max retries exhausted: failed after 5 attempts: rpc error: code = Unavailable desc = max retries exhausted: failed after 5 attempts: rpc error: code = Unavailable desc = resolver error: resolver produced no addresses`. With `?index=1&wait=1s` **200 `[]`** after the wait. The plain read is 500 `No path to datacenter` at once. No model for an implementation. |

`?ns=default` on `/v1/status/leader`: see 9.10.

### 9.6 Error texts and headers on a follower [`f3`, `f3-headers`]

| Where the error arises | On the leader | On a follower |
|---|---|---|
| In the leader's RPC handler (validation, filter, unknown session of a KV `acquire`, prepared query, coordinate, Raft peer) | the plain text | **one** `rpc error making call: ` in front, whatever the route or status (404 `rpc error making call: Query not found`) |
| `?stale` reads, answered by the follower itself | the plain text | the plain text |
| Unknown datacenter (`?dc=nope`), every route but `catalog/datacenters`, which ignores the parameter, and the streaming reads of `health/service/:s` (both 9.5) | 500 `No path to datacenter` | the same, no prefix |
| `PUT /v1/session/renew/<unknown>` (404), 409 of a txn, transfer to an unknown server, a snapshot that cannot be restored | the plain text | the same, no prefix |

So a server never prefixes its own error; the prefix comes with the forwarding. The doubled prefix of 3.7 needs a client agent in front of a follower. `PUT /v1/catalog/register?dc=nope` and `PUT /v1/catalog/deregister?dc=nope` ignore the parameter (9.14).

**Index headers of a failed read** (500, and the 404 of a query), leader and follower alike:

| Route | Headers |
|---|---|
| catalog, `health/node`, `health/checks`, `health/state`, session, coordinate, `query` (list, get, execute, explain) | `X-Consul-Index: 1`, `X-Consul-Knownleader: false`, `X-Consul-Lastcontact: 0`, `X-Consul-Query-Backend: blocking-query`; no `X-Consul-Effective-Consistency` |
| `health/service/:s`, `health/connect/:s`, KV, operator, status | none of them |

### 9.7 Timeouts [`f5`]

One table for 8500 and 8501; seconds from the last byte the client sent, unless it says otherwise.

| Case | Closed after |
|---|---|
| nothing sent | 10 s |
| a header without its end; the same with one byte every 2 s | 10 s from its first byte (from the accept, for the first request) |
| idle after an answer | 120 s |
| idle for 50 s, then a header without its end | 10 s from that header's first byte |
| a body that stops, or arrives one byte a minute | **8500: 900 s from the start of the request**. No answer, or 400 `Request decode failed: ...i/o timeout` in one of two runs of `catalog/register`. Nothing is stored. **8501: still open after 1300 s**, in both runs. |
| an answer of 27 MB that the client does not read | the first read after 895 s still gets all of it, after 905 s next to nothing |
| the same answer read slowly but steadily | cut 903 to 905 s after the request, however much is still to come |
| a TLS handshake that sends nothing, or 3 bytes | 10 s |

- So all four are absolute: a client that keeps sending or reading a little does not extend them. They agree with `DebugConfig` (`HTTPReadHeaderTimeout` 10 s, `HTTPIdleTimeout` 2 m, `HTTPReadTimeout` and `HTTPWriteTimeout` 15 m), not with the documented 30 s.
- `limits.https_handshake_timeout = "2s"` changes nothing: 10 s [`f7`]. The documented default is 5 s.
- Why a stalled body over HTTPS is not cut was not found out; an implementation should cut it at 900 s, as on 8500.
- Shorter values of the four `http_config` keys work as set (9.12).

### 9.8 The connection limit [`f6`, `f6-limit`]

`limits.http_max_conns_per_client` (200) counts the open connections of one client address over **HTTP and HTTPS together**.

| The 201st connection | Answer |
|---|---|
| HTTP | accepted, and at once, before any request: `HTTP/1.1 429 Too Many Requests`, `Content-Type: text/plain`, `Content-Length: 81`, `Connection: close`, body `Your IP is issuing too many concurrent connections, please rate limit your calls` and a newline; then closed |
| HTTPS, the client waits | closed after about 10 ms without a byte |
| HTTPS, the client sends its handshake at once | mostly closed during the handshake; now and then the handshake succeeds and the 429 comes over TLS |

The 200 open ones are not disturbed. Once one of them closes, a new one is served.

**0 or a negative number means no limit** (300 connections held); 3 refuses the fourth.

### 9.9 HTTPS and protocol versions [`f7`, `f7-verify`]

**Start.** Every case with `ports.https = 8501` unless it says otherwise; a refusal is exit code 1.

| Configuration | Result |
|---|---|
| no certificate, or only `cert_file`, or only `key_file` | **starts and serves HTTPS** with a certificate of its own from the Connect CA: issuer `pri-<8 chars>.consul.ca.<8 chars>.consul`, DNS name `server.unsu-ref.peering.<cluster id>.consul`, URI `spiffe://<cluster id>.consul/agent/server/dc/unsu-ref`, 72 h. Until that certificate exists (a moment after the leader election) a handshake gets the alert `unrecognized_name`. |
| files that do not exist, or do not belong together | `Failed to load cert/key pair: ...` |
| `verify_incoming` without a CA (in `tls.https` or `tls.defaults`) | `VerifyIncoming set but no CA certificates were provided` |
| `ports.https` equal to `ports.http` | `HTTPS address 0.0.0.0:8500 already configured for HTTP` |
| certificate and key, but no `ports.https` | starts, HTTPS stays off |

**Protocol.** TLS 1.2 and 1.3 (1.0 and 1.1 get `protocol_version`); `tls.https.tls_min_version = "TLSv1_3"` leaves 1.3 alone. **ALPN offers `h2` and `http/1.1`, prefers `h2`**, and HTTP/2 works. A client that offers neither gets the alert `no_application_protocol`; one that offers nothing speaks HTTP/1.1.

**Client certificates** (`tls.https.verify_incoming`, `tls.defaults.verify_incoming` with a CA, or `verify_incoming_https`; the three behave alike). Without them, any or no client certificate is accepted.

| Client | TLS 1.3 | TLS 1.2 |
|---|---|---|
| no certificate | the handshake ends well for the client, its first read gives the alert `certificate_required` | the handshake fails, alert `handshake_failure` |
| a certificate of another CA | the first read gives `unknown_ca` | the handshake fails, `unknown_ca` |
| a certificate of the CA | works | works |

Plain HTTP on 8500 stays open to everyone.

**The deprecated keys beside the `tls` blocks.** Setting both is no error; the agent starts and warns about the old key. **The key in the block wins**, whichever value it has:

| Set together | HTTPS asks for a client certificate |
|---|---|
| `verify_incoming_https = true`, `tls.https.verify_incoming = false` | no |
| `verify_incoming_https = false`, `tls.https.verify_incoming = true` | yes |
| `verify_incoming = true`, `tls.defaults.verify_incoming = false` | no (internal RPC neither) |
| `verify_incoming = false`, `tls.defaults.verify_incoming = true` | yes (internal RPC too; the agent reports gRPC as `false`) |
| `verify_incoming = true`, `tls.https.verify_incoming = false` | no (internal RPC yes) |
| `tls.defaults.verify_incoming = true`, `tls.https.verify_incoming = false` | no (internal RPC and gRPC yes) |

The warnings, each logged by `agent` and once more by `agent.auto_config`: `The 'verify_incoming_https' field is deprecated. Use the 'tls.https.verify_incoming' field instead.` and `The 'verify_incoming' field is deprecated. Use the 'tls.defaults.verify_incoming' field instead.` What RPC and gRPC do is taken from the agent's debug log, not tried.

**The wrong protocol on a port.**

| Sent | Answer |
|---|---|
| plain HTTP to 8501 | `HTTP/1.0 400 Bad Request`, no headers, body `Client sent an HTTP request to an HTTPS server.` and a newline |
| the HTTP/2 preface to 8500, or over TLS without ALPN | `HTTP/1.1 400 Bad Request`, `Connection: close`, no body: no `h2c` |
| `Upgrade: h2c` to 8500 | ignored: 200 over HTTP/1.1 |
| HTTP/1.0 | works; closed after the answer unless `Connection: keep-alive` was sent |
| HTTP/1.1 without `Host` | 400 `400 Bad Request: missing required Host header`, closed |
| two `Host` lines, a request line without a version, anything that is not HTTP | 400 `400 Bad Request`, closed |
| `HTTP/3.0` in the request line | 505 `505 HTTP Version Not Supported: unsupported protocol version`, closed |

### 9.10 Parameters [`f11`, `f11-stale`, `f11-discovery`, `w18`, `w20`]

**`index` and `wait`**

| Sent | Result |
|---|---|
| `index=0&wait=2s`, `index=&wait=2s` | at once |
| `wait=0`, `0s`, `-1s`, empty, or absent, with a current `index` | the default wait: answered after 300 to 319 s (5 min plus up to 1/16) |
| `index=-1`, `1.5`, `0x10`, `%2B1`, above 2^64 | 400 `Invalid index` |
| an unreadable `wait` | 400 `Invalid wait time`, without `index` too |

**Flags.** `stale`, `consistent`, `cached`, `recurse`, `keys`, `raw`, `pretty` are on when present, whatever the value: `?stale=false` is a stale read, and `DELETE /v1/kv/?recurse=no` deletes everything. **`passing` is the exception**: `false` or `0` is off, empty is on, `x` is 400 `Invalid value for ?passing`.

**Names and values**

- `catalog/datacenters` reads no parameter but `cached`, and `stale` with `consistent` (9.5).
- Names are case-sensitive (`?Stale` does nothing). Of a repeated single parameter the first counts. Several `tag` must all match; `tag=` (empty) matches no service.
- `+` in a query is a space, `%2B` a plus.
- A query string that does not parse (`%zz`, or a `;`) is **500 with an empty body** (`text/plain`), and nothing is written.
- `keys` wins over `recurse` and `raw`.
- `ns=` and `partition=` are accepted when empty; any value, `default` included, is 400 (text in 3.3). **`PUT /v1/txn`, all of `/v1/query` (also `/:id`, `/:id/execute` and `/:id/explain`), `/v1/operator/autopilot/` `configuration`, `health` and `state`, `/v1/operator/raft/configuration`**, reads and writes alike (9.18), **`/v1/status/leader` and `/v1/status/peers` ignore both** (200). So do `/v1/snapshot`, `/v1/operator/raft/peer`, `/v1/agent/self` and `/v1/agent/host`; `/v1/agent/members` and `/v1/operator/raft/transfer-leader` ignore `ns` alone (9.26). The two status routes still check `dc`, `index`, `wait` and `stale` with `consistent` like the other routes.

**`max_stale`**

- `max_stale` alone **implies `stale`**; with `consistent` it is 400 `Cannot specify ?stale with ?consistent, conflicting semantics.` Not a duration (`abc`, `10`) is 400 `Invalid max_stale value "abc"`. Zero, negative and empty mean no bound.
- When the contact age of a stale answer is above the bound, the read is done again on the leader. The comparison uses the exact age, not the milliseconds of the header: with a bound of N ms, the ages shown went up to N−1.

| Read | Bound not met |
|---|---|
| all `blocking-query` reads of catalog and health, prepared query list, execute and explain | the leader's answer: `X-Consul-Effective-Consistency: leader`, contact 0 |
| `health/service/:s`, `health/connect/:s` | the leader's answer with contact 0, **but the header stays `stale`** |
| KV, session, coordinate; `?cached`; streaming (`index` above 0) | the bound is ignored |

**`discovery_max_stale`** is a top-level key of the config file, a duration string, default `"0s"` (off). With `"10s"`:

- A read of catalog or health without a consistency parameter becomes `?stale&max_stale=10s`: the server asked answers it itself, `X-Consul-Effective-Consistency: stale` (also on the leader), blocking and streaming reads too. When the bound is not met (`"1ns"`), the leader answers as in the table above. A read that says `?stale` itself gets no bound from it.
- An own `max_stale` above 0 replaces the bound; `max_stale=0s` does not switch it off. `?consistent` and `?cached` win over it (`consistent`, `leader`). *Seen, not explained:* on a follower the cached reads of `catalog/services`, `catalog/service/:s` and `query/:id/execute` say `leader` with a contact above 0.
- **No effect** on prepared queries, KV, session, coordinate, operator, status and `catalog/datacenters`.
- A number is refused (`expected type 'string'`); `"-1s"` is accepted.

**KV writes**

| Sent | Answer |
|---|---|
| `flags=` or `cas=` empty, `abc`, `-1` | 500 `strconv.ParseUint: parsing "": invalid syntax` |
| above 2^64 | the same with `value out of range` |
| `acquire=` or `release=` empty | 500 `raft apply failed: missing session` |
| two of `cas`, `acquire`, `release`; `recurse` with `cas` on `DELETE` | 400 `Conflicting flags: ` and **the whole query, `token` included**, and a newline: `Conflicting flags: acquire=x&cas=1&token=secret` (below) |
| `DELETE /v1/kv/` without `recurse` | 400 `Missing key name` |

**The text of `Conflicting flags`** [`w18`] is every parameter of the request with its value, unknown ones (`foo=bar`), `dc` and `flags` too, encoded again: sorted by name with capitals first (`Token=secret&acquire=x&cas=1`), several values of one name in the order sent, a name without a value with `=` (`?recurse&cas=1` is `cas=1&recurse=`), a space as `+` (`token=a%20b%26c%2Fd` comes back as `token=a+b%26c%2Fd`). So **a `token` in the query is sent back in the answer**, both values if there are two; the same on `DELETE`.

No other text repeats it. Tried with `token=secret`: on `PUT /v1/kv/:key` `flags=abc`, `cas=abc`, `acquire=x`, `acquire=`, `ns=x`, `index=abc`, `dc=nope`; on reads `index`, `wait`, `max_stale`, `stale` with `consistent`, `passing=x`, `filter=x`, `partition=x`; `DELETE /v1/kv/`, `/v1/nope`, a query with `%zz`. The server's log writes `token=<hidden>` in the URL, but the value `a%20b%26c%2Fd` stood there in full. A token in a header was not tried.

What the write routes check of the parameters of a read, and in which order: 9.18.

The order of the tags in `/v1/catalog/services` varies from call to call.

### 9.11 Stopping a server [`f16`]

SIGTERM to the leader of three, with requests open. Times count from the signal; the port is 8500.

| | `leave_on_terminate = false` (default) | `leave_on_terminate = true` |
|---|---|---|
| New connections | refused at once | served during the whole leave, refused from +13.6 and +13.9 s on |
| Blocked read (`blocking-query`) | 200 at once, the unchanged value and index | the same, but only when the port closes |
| Blocked read (streaming) | 500 `grpc: the client connection is closing` | the same, when the port closes |
| Write during the stop | 0.05 s after the signal 200 in one run, 500 `No cluster leader` in the other; later its connection is closed | 200, but 500 `raft apply failed: leadership transfer in progress` 0.05 s after the signal and `No cluster leader` from +8.5 to 8.9 s on |
| An answer still being sent | cut after 1 s | cut 1 s after the port closes |
| Idle connection | closed at once (one that never sent a request: after 1 s) | closed with the port |
| Exit code | 1, after 1.0 s (log: `Failed to stop server`, as an answer was still being sent) | 0, 14.6 to 14.8 s after the signal |

So the reference stops the server first and the API last, and gives open requests one second.

### 9.12 Browsers, `http_config`, listen addresses [`f10`, `f20`, `f20-more`]

**2.1.1 has no defence against browsers.** A foreign `Host`, a foreign `Origin`, `Origin: null` and a cross-site form `POST` are served like any other request, reads and writes. There is no `Access-Control-*` header anywhere; a preflight `OPTIONS` is the usual 200 with `Allow`. Only a missing or malformed `Host` is refused (400, 9.9); an empty one passes.

**Keys of `http_config`** (types and defaults: `config.md` 5.8).

| Key | Effect |
|---|---|
| `allow_write_http_from` | `PUT`, `POST` and `DELETE` on every existing route from an address outside the list are **403 `Access is restricted`** (`text/plain; charset=utf-8`, with `Vary` and the ACL header), read-only transactions and agent routes included. 127.0.0.1 is not exempt, `X-Forwarded-For` is not read. `GET` and `OPTIONS` pass. An unknown path (404) and a wrong method (405) are decided before. |
| `block_endpoints` | 403 `Endpoint is blocked by agent configuration`, for every method. **Each entry is a prefix of the decoded path** (table below). |
| `response_headers` | added to 200, 400, 403, 404 (`/v1/nope` and `/v2` too), 405, 500, `OPTIONS` and `/`; **not** to the 307 and the empty 400 of 9.3 and the 400 of a malformed request. Names are sent in the form of 9.5. A header the route sets itself wins (`Content-Type`, `X-Consul-Index` of a read), except `Vary`, which is replaced. A name that is no header name is dropped without a message; a newline in a value becomes a space. |
| `max_header_bytes` | request line and headers together may have this many bytes plus 4096 (1000: 5096 pass; default: 1 052 672 pass). One more is 431 `431 Request Header Fields Too Large`, closed. The number of lines has no limit of its own (20 000 passed). |
| `use_cache = false` | `?cached` is ignored: no `X-Cache`, no streaming because of it. A blocking `health/service/:s` still streams. |
| `read_timeout`, `read_header_timeout`, `write_timeout`, `idle_timeout` | the four timeouts of 9.7. A write timeout shorter than a blocked read does not end the wait: the answer comes whole when the wait ends (`wait=5s` with 3 s). |

**`block_endpoints`** [`w11`] (an earlier form of this section said that the whole path must match; the path it rested on, `/v1/agent/selfx`, is an unknown one). With `["/v1/kv/a", "/v1/nope", "/v1/kv/b/", "/v1/status/leader/", "v1/status/peers", "/v1/kv/C", "/v1/kv/s%2Fx", "/v1/agent"]`:

| Request | Answer |
|---|---|
| `/v1/kv/a`, `/v1/kv/%61`, `/v1/%6Bv/a`, `/v1/kv/a/`, `/v1/kv/ab`, `/v1/agent/self`; `GET`, `HEAD` (no body), `OPTIONS`, `PUT`, `DELETE`, and the wrong methods `POST` and `PATCH` | 403 |
| `/v1/kv/b/`, `/v1/kv/b/c` | 403; `/v1/kv/b` is served: a `/` at the end of an entry counts |
| `/v1/kv/c`; `/v1/status/leader`; `/v1/status/peers`; `/v1/kv/s%2Fx` and `/v1/kv/s/x` | served: the case counts, an entry without the first `/` and an entry in percent encoding match nothing |
| `/v1/nope` (also as `PUT`), `/v1/agent` | 404, unknown path (3.6) |
| with an empty entry, or `null` in the list of a `.json` file [`w21`]: `/v1/kv/a`, `/v1/status/leader`, `/v1/agent/self` | 403: it is a prefix of every path (`config.md` 5.8) |
| `/v1/kv/x%2F..%2Fa`, whose key is cleaned to `a` (9.3); a `set` of the key `a` in `PUT /v1/txn` | **served**: the path is compared, not the key |

Order of the checks: an unclean or unprintable path (307 and 400 of 9.3) and an unknown path (404, also with `?%zz`), then a query string that does not parse (500, empty), then `block_endpoints` (403), the method (405), `allow_write_http_from` (403), and only then `ns` and the other parameters and the size of the body.

**Framing headers in `response_headers`** are not refused at the start:

| Header | What is sent |
|---|---|
| `Content-Length = "0"` | every answer has `Content-Length: 0` and **no body**, 200s and errors alike; the connection is closed if there was a body |
| `Content-Length = "5"` | sent as configured; a longer body is dropped whole, a shorter one is sent; closed either way |
| `Content-Length = "x"`, `Transfer-Encoding = "chunked"` | the first is dropped; every answer is chunked and right |
| `Connection = "close"` | sent, and the connection is closed |
| `Content-Encoding`, `Date` | sent as configured, the body unchanged |

**Listen addresses** (`client_addr`, `addresses.http`, `ports.http`): `config.md` 5.2.

### 9.13 The scenarios against a leading server [`fixtures/api/recorded-server/`]

`TARGET=server fixtures/api/record.sh` sends the 20 scenarios of `fixtures/api/scenarios/` to `server-1` of a fresh `reference` cluster each, after moving the leadership there (`POST /v1/operator/raft/transfer-leader?id=...`). Recorded twice, compared with `xtask fixtures diff`: no difference between the runs in any of the 20.

Against the client agent's recordings (`fixtures/api/recorded/`), step by step:

| Scenario | What differs on the server |
|---|---|
| `health`, `index-tables`, `kv-smoke`, `near-node-meta`, `operator-autopilot-health` but for `?dc=`, `snapshot`, `txn` | nothing |
| all others: error texts | no `rpc error making call: `, also for `?dc=` (9.6) |
| `agent`, `session` | the agent's own node is `server-1`. `session` `node` asks for `client-1` and so gets `[]`. |
| `agent-node`, `agent-self` | below |

**`GET /v1/agent/self` of a server** (compare 7.6):

- `Config`: `Server` true, `NodeName` `server-1`, `BindAddr` as configured (`0.0.0.0`).
- `Member`: a server's `Tags`: `acls` `"0"`, `build`, `dc`, `expect` `"3"`, `ft_fs` `"1"`, `ft_si` `"1"`, `grpc_tls_port` `"8503"`, `id`, `port` `"8300"`, `raft_vsn` `"3"`, `role` `consul`, `segment` `""`, `vsn`, `vsn_max`, `vsn_min`, `wan_join_port` `"8302"`.
- `Stats.consul`: `acl` `"disabled"`, `bootstrap`, `known_datacenters`, `leader`, `leader_addr`, `server`; no `known_servers`.
- `Stats.raft` (only on a server): `applied_index`, `commit_index`, `fsm_pending`, `last_contact` (`"0"` on the leader), `last_log_index`, `last_log_term`, `last_snapshot_index`, `last_snapshot_term`, `latest_configuration` (one string: `[{Suffrage:Voter ID:<id> Address:10.89.240.11:8300} ...]`), `latest_configuration_index` (`"0"`), `num_peers`, `protocol_version` `"3"`, `protocol_version_max` `"3"`, `protocol_version_min` `"0"`, `snapshot_version_max` `"1"`, `snapshot_version_min` `"0"`, `state` (`Leader`), `term`.
- `applied_index`, `commit_index`, `last_log_index`, `last_log_term` and `term` follow writes and elections (index 24, 26 and 49, term 2 and 3 in five runs) and are masked, in the client agent's scenario too, where they do not occur.
- `Stats.serf_wan`: the keys of `serf_lan`.
- `xDS`: `Port` 8503, `Ports` `{"Plaintext": -1, "TLS": 8503}`; on the client agent 8502 plain, as configured there.
- `Meta`, `Coord` and `DebugConfig` have the same form.

**`GET /v1/agent/members?wan=true`** on a server (any value, but not `?wan` alone: 9.26) is the WAN pool: one entry per server, `Name` `server-1.unsu-ref`, `Port` 8302; the servers of the own datacenter are there without any WAN join (`gossip.md` 2.1). On a client agent, and on a server with `ports.serf_wan = -1`, it is `null`.

### 9.14 Request bodies [`f8`, `f9`, `f12`, `w14`, `w17`, `w19`]

**Size.** Three limits (`config.md` 5.7), each 524 288 bytes by default. A body of exactly the limit passes and is stored whole; one byte more is **413 `Request Entity Too Large`** with `Connection: close`.

| Limit | Routes | Text |
|---|---|---|
| `limits.http_max_request_body_size` | `PUT` and `POST` of all routes tried but the three below: catalog register and deregister, session create, renew and destroy, coordinate update, query create and update, autopilot configuration, `service-virtual-ip`, agent service register | `Request body too large, max size: 524288 bytes`; no `X-Consul-Default-Acl-Policy` header |
| `limits.kv_max_value_size` | `PUT /v1/kv/:key` | `Request body(524289 bytes) too large, max size: 524288 bytes. See https://developer.hashicorp.com/docs/agent/config/config-files#kv_max_value_size.` |
| `limits.txn_max_req_len`; without it, the value of `kv_max_value_size` | `PUT /v1/txn` | the same, ending in `#txn_max_req_len.` |
| none | `PUT /v1/snapshot`; `DELETE` | |

- The three do not add up: with 1000, 2000 and 3000 the KV route takes 2000 and `txn` 3000.
- **The answer comes from the `Content-Length` alone**, before the body arrives. A chunked body is counted while it is read, with other texts: KV `Request body too large. Max allowed is 524288 bytes.`, txn `Request body too large, max size: 524288 bytes. See ...#txn_max_req_len.`
- Checked before the size: the path (404); on KV also the method (405), the key and the parameters. Checked after it: the datacenter and the JSON. The order in full: 9.18.
- `Expect: 100-continue` gets `100 Continue`.
- `limits.http_max_request_body_size = 0` refuses the start: `limits.http_max_request_body_size must be strictly positive, was: 0`.

**Operations of a transaction.** 128 pass and 129 are 413 (text in 4.7), for `Node`, `Service`, `Check` and KV alike, reads included.

**JSON decoding** [`f9`]. Tried on `catalog/register`, `catalog/deregister`, `session/create`, `coordinate/update`, `query` (create and update), `operator/autopilot/configuration`, `internal/service-virtual-ip`, `agent/service/register` and `txn`. The same everywhere unless the next table says otherwise:

| Sent | Result |
|---|---|
| a key in another case (`node`, `NODE`) | accepted, on every level |
| the same key twice, or in two cases | each is read in turn, whatever its case: a text or a number is that of the **last** one, **objects are merged**, and a fault in an earlier one is refused (table below) |
| an unknown key | 400 `json: unknown field "Nope"`; ignored directly below a check's `Definition` and a service's `Connect` (9.20) |
| bytes after the value (`{...} x`, `{...}{}`) | ignored |
| `null` for a field | as if absent; in a map of strings `""`; in a list of strings `""`. After an earlier value of the same key: below. `Definition` (9.4) and `Service.Proxy`: no answer, the connection is closed. |
| `null` as the whole body | an empty object |
| a wrong type | 400 `json: cannot unmarshal string into Go struct field NodeService.Service.Port of type int`; no conversion: `"80"`, `80.0`, `80.5`, `8e1` and a number above 64 bits are no integers, `"true"` and `1` are no bools. The names in the text: 9.19 |
| an integer out of any sensible range (`Port` -1, 70000) | stored |
| an empty body, or only white space | 400 `EOF` |
| `{`; a trailing comma; a byte order mark | 400 with the decoder's text (`unexpected EOF`; `invalid character '}' looking for beginning of object key string`; `invalid character 'ï' looking for beginning of value`) |

In front of these texts stands `Request decode failed: `, on `txn` `Failed to parse body: `, on autopilot `Error parsing autopilot config: `.

**The text is not shortened** [`w14`]: an unknown key of 2 000 and of 100 000 characters comes back whole, on `catalog/register` and on `txn` (100 045 and 100 044 bytes, without `Content-Length`; 2 045 and 2 044, with it), and so does an unknown `ServiceID` of a check of either length in its 500.

**The same key twice** [`w14`], on `catalog/register`:

| Key | First value, then a second one | Then `null` |
|---|---|---|
| `Service`, `Check`, `Locality` of the request, `Weights` | merged: the fields of both, the second wins. `{"Service":"s","Port":1}` and `{"Address":"a"}` are `s`, 1, `a`; `Weights` `{"Passing":3}` and `{"Warning":2}` are 3 and 2 | as if never sent (`Weights` 1 and 1) |
| `NodeMeta`, `TaggedAddresses`, service `Meta` and `TaggedAddresses`, `Definition.Header`, `Proxy.Config` | the names of both; **the value of a name is replaced whole**: `{"lan":{"Address":"192.0.2.7"}}` and `{"lan":{"Port":7}}` leave `lan` with the port alone, and an object inside `Config` is not merged either | empty |
| `Definition`, `Proxy` | merged | **no answer, the connection is closed** |
| `Connect`, `Proxy.MeshGateway`, `Proxy.Expose` | merged | **nothing changes** |
| `Tags` | the second list alone | empty |
| `Checks`, `Ports`, `Proxy.Upstreams` | as many entries as the second list has, but **each is merged with the entry in the same place of the first**: `[{"Name":"c","Notes":"n"},{"Name":"d"}]` and `[{"Name":"e"}]` are one check `e` with the notes `n` | empty |
| `Port`, `Definition.HTTP` | the second | **nothing changes** |

- A second `{}` changes nothing; a second `[]` empties the list. `"Service": {...}, "Service": null, "Service": {"Address":"a"}` starts again at the `null` and has no name (500). `Service` twice in an entry of `txn` is merged as well (`Port`, `Address`, `Meta` tried).
- **A fault in a value that is replaced later is still refused**, with its usual text, and nothing is stored: `{"Address":5,"Address":"192.0.2.1"}`, `"Service":{"Nope":1}` or `"Service":{"Port":"x"}` before a good `Service` or `service`; the same tried in `Weights`, `Proxy`, `Definition`, `NodeMeta`. Of two faults the first is named. The exception is a duration inside one `Definition`: `{"Interval":"x","Interval":"1s"}` is 200 with `1s`; in two `Definition` objects it is 400.

| Route | What differs |
|---|---|
| `session/create` | an **unknown key is ignored** (so is `Datacenter`); an empty body (length 0) creates a default session, white space alone is 400 |
| `query/:id` (update) | an empty body is an empty object: 500 `Invalid prepared query: Must be bound to a session` |
| `catalog/register`, `catalog/deregister` | `Namespace` is 400 `json: unknown field "Namespace" - Namespaces are a Consul Enterprise feature`, but in that spelling alone (9.20); `Partition`, `WriteRequest` are plain unknown keys |
| `coordinate/update` with `null`, `query` (create) with `null`, `catalog/register` with `"Checks": [null]`, `txn` with `[null]` | **no answer: the connection is closed**, the server runs on. As in 9.4, no model for an implementation. |
| `txn` | `{"KV": null}` and `{}` are operations that do nothing (`{"KV": {}}` has an empty key, 400); an entry with `KV` and `Node` runs the `KV` alone, one with `Node` and `Service` the `Node`. Verbs match exactly (`SET` is 409 `unknown KV operation: SET`). `Value` must be standard base64 with padding (`dg`, `-_8=` are 400 `illegal base64 data at input byte 0`; more in 9.21), `null` or `""` is an empty value. Keys, verbs and order: 9.21. |

**`Datacenter` in the body against `?dc=`**

| Route | Which counts |
|---|---|
| `catalog/register`, `catalog/deregister`, `internal/service-virtual-ip` | the body; `?dc=` is **ignored** |
| `coordinate/update` | `?dc=`, and the body without it |
| `session/create` | `?dc=`; the body's is ignored |
| `txn` | `?dc=` |
| `query`, `operator/autopilot/configuration`, `agent/service/register` | `Datacenter` is an unknown key: 400 |

An unknown one is 500 `No path to datacenter`.

**Durations**

| Field | String | Number |
|---|---|---|
| `LockDelay` (session) | a Go duration; `"5"` and `""` are 400 `time: missing unit in duration "5"`, `time: invalid duration ""` | **below 1000: seconds, from 1000 on: nanoseconds** (`5` is 5 s, `999` 999 s, `1000` 1 µs); a fraction is cut (`1.5` is 1 s) |
| `TTL` (session), `DNS.TTL` (query) | a Go duration, stored as sent (`"15000ms"`) | 400 |
| `LastContactThreshold`, `ServerStabilizationTime` (autopilot) | a Go duration | nanoseconds (`5` is `5ns`) |
| in a check's `Definition` | 9.4 | 9.4 |

- `LockDelay` `null` or absent is 15 s. A bool or a list is 0. There is **no upper limit** (`"61s"`, 999 s are stored), and a negative one is accepted (`-1` is stored as -1 s; `"-1s"` as -1 000 000 000 s, a fault).
- Session `TTL` `"15"` is 500 `Session TTL '15' invalid: time: missing unit in duration "15"`; `"0s"` is accepted; `"24h1s"` is refused with the text of 3.7. `Behavior` must match exactly (`Release` is 500), `""` is `release`. `Checks`, `NodeChecks` and `ServiceChecks`: below.
- A query's `ID` in a create is 500 `ID must be empty when creating a new prepared query`; `DNS.TTL` errors are 500 `Invalid prepared query: Bad DNS TTL 'abc': time: invalid duration "abc"` and `Invalid prepared query: DNS TTL '-1000000000', must be >=0`.
- **`PUT /v1/operator/autopilot/configuration` replaces the whole configuration**: a field that is left out goes back to its default. `null` for one of the two durations is `0s`, for the other fields the default.

**`PUT /v1/catalog/deregister`** [`w17`], against a node with a service and two checks; and the same as `Catalog.Deregister` on `0x04`:

| Sent | HTTP | `0x04` |
|---|---|---|
| `Address` `5`, `{}`, `[]`, `true` | 400 `json: cannot unmarshal number into Go struct field .Address of type string` (`object`, `array`, `bool`); nothing is deleted | the key is ignored: the node is gone |
| `Address` `null` or a text, one that is not the node's too | 200, **the node is gone**: the address is not compared | the same |
| `Node`, `ServiceID`, `CheckID`, `PeerName`, `Datacenter` of a wrong type | 400, `.Alias.Node of type string`, `.Alias.CheckID of type types.CheckID`; nothing is deleted | the decoder's text (`rpc.md` 9.2); nothing is deleted |
| `"Node": null` | 500 `Must provide node` | the same text |
| **`ServiceID` or `CheckID` `null`** | 200, as absent: **the whole node is gone** | the same |
| a `ServiceID` or `CheckID` that does not exist | 200, nothing is deleted | no error, nothing is deleted |
| `ServiceID` and `CheckID` | 200, the service and its checks are gone (the check was one of them) | the same |
| **`PeerName` with a value**, `local` too, alone and with `ServiceID`, `CheckID` or both | **500 `deregistering peer-imported catalog objects is not supported`; the local objects stay** | the same text, the same |
| `"PeerName": ""` or `null` | as absent | the same |

- `PeerName` is checked before a missing `Node` and before an unknown `Datacenter`.
- Over HTTP the keys are read in any case (`address`, `ADDRESS`, `node`, `checkid`, `peername` tried), with the same texts. On `0x04` the spelling counts: `node` is `Must provide node`.

**The checks of a session** (`PUT /v1/session/create`) [`w19`], on a catalog-only node with `serfHealth`, `chk1`, `chk2` and a service with the check `svc1`, all passing. 72 bodies, each sent to the leader and to a follower: both store the same.

**The agent that takes the HTTP request makes the lists; `Session.Apply` carries them ready made and the leader stores what it gets** (71 requests read from the packets a follower sent; each equals the stored session). `Checks` and `NodeChecks` that are absent start as `["serfHealth"]` each. Then the first rule that fits, the order of the keys does not matter:

1. `Checks` is empty (`[]` or `null`): it stays as sent and **`NodeChecks` becomes `[]`, whatever was sent**.
2. `NodeChecks` is empty: it stays as sent and **`Checks` is dropped** (`null`).
3. `Checks` is exactly `["serfHealth"]`, sent or by default: it is dropped.
4. Else both stay as sent.

| Body | `Checks` | `NodeChecks` |
|---|---|---|
| neither | `null` | `["serfHealth"]` |
| `Checks` `["chk1"]`; `["chk1","chk2"]`; `["svc1"]` | as sent | **`["serfHealth"]`** |
| `Checks` `["serfHealth"]` | `null` | `["serfHealth"]` |
| `Checks` `["serfHealth","chk1"]`, `["chk1","serfHealth"]`, `["serfHealth","serfHealth"]` | as sent, same order | `["serfHealth"]` |
| `Checks` `[]`; `null` | `[]`; `null` | **`[]`** |
| `NodeChecks` with any names, `serfHealth` or not | `null` | as sent, nothing is added |
| `NodeChecks` `[]`; `null` | `null` | `[]`; `null` |
| `Checks` `["chk1"]`, `NodeChecks` `["chk2"]`, `["serfHealth"]` or `["chk1"]` | as sent | as sent |
| `Checks` `["chk1"]`, `NodeChecks` `[]`; `null` | **`null`** | `[]`; `null` |
| `Checks` `["serfHealth"]`, `NodeChecks` `["chk1"]` | `null` | `["chk1"]` |
| `Checks` `[]` or `null`, `NodeChecks` `["chk1"]`, `[]` or `null` | as sent | **`[]`** |

- `/v1/session/info/:id` has **no key `Checks` when it is `null` or `[]`**; `NodeChecks` and `ServiceChecks` are always there, `[]` and `null` told apart. `Session.Get` on `0x04` has all three keys.
- **Names are stored as sent**: twice if sent twice, `CHK1` for `chk1` too. The check is found in any case, and `chk1` going critical ends the session of `CHK1`. `SERFHEALTH` is not `serfHealth` for rule 3.
- `Checks` and `NodeChecks` do not ask what a check belongs to: `svc1` of a service is accepted in both, `chk1` of the node in `ServiceChecks`.
- **`ServiceChecks`** is a list of `{"ID", "Namespace"}`, stored as sent (`[]` as `[]`, else `null`), and changes neither of the other two: alone it leaves `NodeChecks` `["serfHealth"]`. `Namespace` is accepted with any value (`default`, `""`, `x`), stored and shown, `""` when absent, and the check is found all the same. An unknown key in an entry is ignored. `["svc1"]` is 400 `Request decode failed: json: cannot unmarshal string into Go struct field .Alias.ServiceChecks of type structs.ServiceCheck`.
- Refused with 500, in any of the three lists: an unknown name `apply failed: Missing check 'none' registration`; `""`, `[{}]` or `[null]` `apply failed: failed check lookup: index error: object is missing a value for this index`; a check in critical state `apply failed: Check 'chk1' is in critical state`. This looks at the lists after the rules above: a node without `serfHealth`, or with it critical, refuses `{}`, `Checks` `["chk1"]` and `ServiceChecks` alone, and accepts `NodeChecks` `[]` and `Checks` `["chk1"]` with `NodeChecks` `["chk2"]`.
- **On `0x04` the leader adds nothing and drops nothing**: `Session.Apply` with `Checks` `["chk1"]` alone is stored with `NodeChecks` `null`, without any list with none, and neither needs a `serfHealth`. `Checks` `["chk1"]` with `NodeChecks` `[]` stays so. The refusals are the same texts.

**Which check ends the session** [`w19`]: each check that stands in one of the three stored lists, and no other. One check was registered as critical through the catalog; 1 s later the session was gone and its lock released, or both were as before:

| Body | Ended by |
|---|---|
| `{}`; `Checks` `["serfHealth"]` | `serfHealth` |
| `Checks` `["chk1"]`, also with `NodeChecks` `["serfHealth"]` | `serfHealth`, `chk1` |
| `Checks` `["chk1","chk2"]`; `["svc1"]` | `serfHealth` and those named |
| `NodeChecks` `["chk1"]`; `["svc1"]` | `chk1`; `svc1`; **not `serfHealth`** |
| `Checks` `["chk1"]`, `NodeChecks` `["chk2"]` | `chk1`, `chk2`; not `serfHealth` |
| `Checks` `[]`; `NodeChecks` `[]`; `Checks` `["chk1"]` with `NodeChecks` `[]`; `Checks` `[]` with `NodeChecks` `["chk1"]` | **none of the four** |
| `ServiceChecks` `[{"ID":"svc1"}]`; with `NodeChecks` `[]` | `serfHealth`, `svc1`; `svc1` |
| on `0x04`: no list; `Checks` `["chk1"]`; `NodeChecks` `["chk1"]`; both `["chk1"]`, `["chk2"]`; `ServiceChecks` alone | none; `chk1`; `chk1`; `chk1`, `chk2`; `svc1` |

*Not recorded:* a create on a client agent (the follower stands for it), and a check in warning state or deleted for lists other than `Checks` `["chk1"]` (`server.md` 6.1, 6.4).

**What a registration stores** [`f12`], read over `0x04` after a registration with only `Node`, `Address`, `Service.Service` and `Check.Name`. HTTP, `PUT /v1/txn` and `Catalog.Register` on `0x04` store the same (with more fields than these a transaction loses some, 9.21):

| Field | Stored | Shown on HTTP |
|---|---|---|
| `Datacenter` of the node | the server's datacenter | the same |
| node `Meta`, `TaggedAddresses` | `null`; `{}` if sent as `{}` | the same |
| service `Tags` | `null`; `[]` if sent as `[]` (`Catalog.NodeServices`, `Health.ServiceNodes`) | `[]` |
| service `Meta` | `null`; `{}` if sent as `{}` | as 9.4 |
| service `Weights` | `{"Passing": 1, "Warning": 1}` | the same |
| service `ID` | the service's name | the same |
| check `ServiceTags` | `null` | `[]` |
| check `Status`, `CheckID` | `critical`, the name | the same |

**A check without `CheckID`** [`reads`], in `Check` or in `Checks`, sent as `PUT /v1/catalog/register` and as `Catalog.Register` on `0x04`: both store the same and refuse with the same text, so the texts are the server's, not the HTTP layer's (500 on HTTP).

| `CheckID`, `Name` | Result |
|---|---|
| only `Name` | the name is the `CheckID`, taken as it is (`c x`, and a single space) |
| only `CheckID` | stored with `Name` `""` |
| neither, or both `""`; also as one of several `Checks` | `failed inserting check on node "h2": failed health check lookup: index error: object is missing a value for this index`; **nothing is stored**, not the node either |
| the same `Name` twice in `Checks` | one check, the last one |
| a `Node` other than the request's | `Node 'other' for check 'c' doesn't match register request node 'h12'`; nothing stored |
| an unknown `ServiceID` | `Unknown service ID 'none' for check ID 'c'`; nothing stored |

A check that names no `ServiceID` is a node check, also beside a `Service` in the same request. In `PUT /v1/txn` a check with only `Name` gets its `CheckID` in the same way; with neither it is 409 `check lookup failed: failed check lookup: index error: object is missing a value for this index`.

`Catalog.ServiceNodes` alone turns `ServiceTags` and `ServiceMeta` into `[]` and `{}` in its RPC answer. So `ServiceMeta` `{}` on `/v1/catalog/service/:s` comes from the RPC method, not from the store. An agent's own service is stored with `TaggedAddresses` `{}`.

### 9.15 Metadata of a transaction's answer [`f14`]

The metadata are the body keys `Index`, `LastContact`, `KnownLeader`, `ConsistencyLevel` (always `""`), `NotModified`, `Backend` (0), `ResultsFilteredByACLs`, after `Results` and `Errors`; with them go the headers `X-Consul-Knownleader` and `X-Consul-Lastcontact` (never `X-Consul-Index`).

| Transaction | Metadata |
|---|---|
| **every operation reads**: KV `get`, `get-tree`, `get-or-empty`, `check-index`, `check-session`, `check-not-exists`; `get` of a node, service or check; an empty entry; no operation at all | **yes**, with 200 and with 409 alike |
| only KV operations, one or more with an unknown verb, no write | yes, but `Index` 0 and `KnownLeader` false |
| one operation or more writes, or a node, service or check operation has an unknown verb | **no**, with 200 and with 409 alike, whichever operation failed |

- An unknown KV verb does not make a transaction a write; an unknown verb of the other kinds does.
- **`Index` is always 1** [`w6`], for `[]`, `get`, `get-tree` and a node `get`, found or not, while the applied Raft index went from 21 to 28 by writes of KV, catalog and session. It is neither the last applied index nor the `X-Consul-Index` of the read of the same key.
- `?stale`, `?consistent`, `?cached`, `index` and `wait` with good values change nothing on a server that leads. A transaction that only reads refuses unreadable ones and `stale` with `consistent`; one that writes does not look at them (9.18).
- A 409 names every failing operation, not only the first (`OpIndex` 0 and 1 for two missing keys). An empty `Verb` is `unknown KV operation: `.

### 9.16 `PUT /v1/internal/service-virtual-ip` [`f15`]

The body names a service and its manual virtual IPs. `UnassignedFrom` is `null` unless an address was taken from another service.

| Body | Answer |
|---|---|
| `{}`, `null`, `Service` empty or unknown, a service without a proxy, with or without `ManualVIPs` | 200, `Found` false |
| a service that a `connect-proxy` names as its destination; the same again, with `ManualVIPs` absent, `[]`, one IPv4 or IPv6 address | 200, `Found` **true** |
| a service registered as Connect-native, with an address that `web` held | 200, `{"Found":true,"UnassignedFrom":[{"ServiceName":{"Name":"web"},"Peer":""}]}` |
| an address that is none, for a service that is found | 500 `"<nil>" is not a valid ip address` (the text really says `<nil>`) |
| `ManualVIPs` not a list, an unknown key, malformed or empty | 400 `Request decode failed: ...` as in 9.14 |

`GET` and `POST` are 405, `Allow: OPTIONS,PUT`. The rest of the body rules is in 9.14.

*open:* a `Token` in the body.

### 9.17 `?filter=` on checks [`reads`]

A node with one check whose `Definition` has `Interval` `10s`, `Timeout` `500ms` and `DeregisterCriticalServiceAfter` `1m`, one with a `TTL`, and one without a definition. `/v1/health/node/:n`, `/v1/health/checks/:s`, `/v1/health/state/any` and `Health.NodeChecks` on `0x04` agree.

**`Definition` cannot be filtered on at all.** Every selector below it, `Interval`, `Timeout`, `DeregisterCriticalServiceAfter`, `TTL`, the four with `Duration` at the end, `HTTP`, an unknown one, and `Definition` itself, is refused with every operator and literal tried (`==`, `!=`, `is empty`, `is not empty`, `contains`, `matches`; `"10s"`, `10000000000`, `"10000000000"`): 500 `Failed to create boolean expression evaluator: Selector "Definition" is not valid`. The message names `Definition` alone, not the whole selector.

| Filter | Answer |
|---|---|
| `Definition.Interval == 10s` (not quoted) | 500 `...evaluator: 1:26 (25): rule "number": Invalid number literal`: the syntax is checked before the selector |
| `Nope == 1`; `Output == "" and Nope == 1` | 500 `...evaluator: Selector "Nope" is not valid` |
| the check's own `Interval` and `Timeout` (9.4) | strings: `==`, `!=`, `contains`, `matches` work. A number is compared as text (`Interval == 7` does not match `7s`, and is no error). |
| `Interval is empty`, `ExposedPort is empty` | 500 `...evaluator: Invalid match operator "Is Empty" for selector "Interval"`. It works on lists (`ServiceTags is empty`). |
| `ExposedPort == 0`, `ExposedPort == "0"` | both match |
| `ExposedPort == "abc"` | 500 `...evaluator: Failed to coerce value "abc" for selector "ExposedPort": strconv.ParseInt: parsing "abc": invalid syntax` |
| `CreateIndex > 0` | 500 `...evaluator: 1:13 (12): no match found, expected: "!=", "==", "contains", "in", "is", "matches", "not" or [ \t\r\n]`: there is no `>` |

**`/v1/health/service/:s`**: the fields of the checks are `Checks.Name`, `Checks.Status` and so on, true when **any** check of the instance matches; `Checks is empty` works.

| Filter | Answer |
|---|---|
| `Checks.Definition.<anything>` | 500 `...evaluator: Selector "Checks.Definition" is not valid` |
| `Checks.Nope == 1`, `Service.Nope == 1` | 500 `...evaluator: Selector "Checks.Nope" is not valid`, `Selector "Service.Nope" is not valid` |
| `any Checks as c { ... }`, `all Checks as c { ... }` | 500 `...evaluator: 1:5 (4): no match found, expected: "!=", ...`: 2.1.1 does not know the form |

With `?cached` the texts lose the part up to `evaluator: ` (9.5).

### 9.18 Parameters of a write, and the order of the checks [`w1`, `w20`]

Each route was asked with a good body and one parameter. "Checked" is 400 and nothing written; "ignored" is the usual answer and the write carried out. Texts as for reads (3.3, 9.10): `Invalid index`, `Invalid wait time`, `Cannot specify ?stale with ?consistent, conflicting semantics.` (also for `max_stale=1s&consistent`), `Invalid max_stale value "abc"`, `Invalid Cache-Control header.`

| Route | `index=abc`, `wait=abc`, `stale&consistent`, `max_stale=abc`, `Cache-Control: max-age=abc` | `ns=x`, `ns=default`, `partition=x` |
|---|---|---|
| `PUT` and `DELETE /v1/kv/:key`, `PUT /v1/session/renew/:id` | checked | checked |
| `PUT /v1/txn`, all operations read | checked | **ignored** |
| `PUT /v1/txn` with a write | ignored | **ignored** |
| `PUT /v1/catalog/register`, `catalog/deregister`, `session/create`, `session/destroy/:id`, `coordinate/update` | ignored | checked |
| `POST /v1/query`, `PUT` and `DELETE /v1/query/:id`, `PUT /v1/operator/autopilot/configuration` | ignored | **ignored** |

`ns=` (empty) and `near=x&cached` pass everywhere. **`GET` of the query, autopilot and Raft configuration routes** (list in 9.10) ignores `ns` and `partition` too, `x` and `default`, alone and both, and answers as usual; `index=abc` is checked there (400) [`w20`].

**Order.** The path (404) and the method (405) come first (tried on KV and `catalog/nodes`).

| Route | Then, in this order |
|---|---|
| `PUT /v1/kv/:key` | a key that is refused (500, `%2Fa`); `ns` (400); `Conflicting flags` (400); `flags=` and `cas=` that are no number (500); the size (413); `dc=nope` (500) or an empty `acquire=` (500 `missing session`). `index=abc` is refused before the size; against the others it was not tried. |
| `PUT` and `DELETE /v1/kv/` | `ns` before `Missing key name` |
| `catalog/register` | the size, `ns`, the JSON |
| `session/create` | `ns`, the JSON, the datacenter |
| `session/renew/` | `ns` before the missing ID |
| `txn` | 9.21 |
| `PUT /v1/operator/autopilot/configuration` | the size (413), the JSON (400), `cas` (400), the datacenter (500) [`w23`] |

Of `ns` and `partition` together `ns` is named.

### 9.19 Names in a type error [`w2`, `w14`, `w15`, `w17`]

The text is `json: cannot unmarshal <JSON type> into Go struct field <path> of type <type>`, and `json: cannot unmarshal <JSON type> into Go value of type <type>` for the whole body or a whole list entry. The JSON type is `number`, `string`, `bool`, `object` or `array`; a number that does not fit is printed with its value: `number -1` for an unsigned field, `number 80.5` for an `int`. **Types with a name are printed with the name**, not as the basic type.

**The path** is the name of the innermost named struct, then the keys from the body down to the field, without list positions and without the keys of maps: `Checks[0].Name` is `HealthCheck.Checks.Name`, `Service.TaggedAddresses.lan.Port` is `ServiceAddress.Service.TaggedAddresses.Port`. The keys are in the spelling of the field, not of the request (`H2PingUseTLS`). Some objects have no name of their own and put the word `Alias` before their keys instead, and the first word stays that of the object around them:

| Object | Path of a key in it |
|---|---|
| `Check.Definition` | `HealthCheck.Check.Definition.Alias.HTTP` |
| `Service.Proxy` | `NodeService.Service.Proxy.Alias.Mode` |
| `Service.Proxy.Upstreams` | `NodeService.Service.Proxy.Alias.Upstreams.Alias.LocalBindPort` |
| `Service.Proxy.Expose.Paths` | `NodeService.Service.Proxy.Alias.Expose.Paths.Alias.ListenerPort` |
| other objects in `Proxy` | `NodeService.Service.Proxy.Alias.MeshGateway.Mode`, the same for `Expose`, `TransparentProxy`, `AccessLogs` |
| `Service.Proxy.LocalServicePorts` | `NodeService.Service.Proxy.Alias.LocalServicePorts.Port`; but `Service.Ports` is `ServicePort.Service.Ports.Port` |
| `Service.Connect` | `NodeService.Service.Connect.Alias.Native` |
| `Service.Connect.SidecarService`, its `Check` and `Checks` | `NodeService.Service.Connect.Alias.SidecarService.Alias.Check.Alias.HTTP`, `...SidecarService.Alias.Checks.Alias.HTTP` |
| a key with `_`, in any of these | the key as the struct has it, **without the last `Alias`**: `...SidecarService.Alias.Check.tls_server_name`, `...Proxy.Alias.Upstreams.destination_port`; `ServiceID` of a `Check` too (`...Check.ServiceID`), and `Args` is `...Check.args`. Below such a key too: `...Proxy.mesh_gateway.Mode` |
| the body of `session/create` and `catalog/deregister` | `.Alias.Name` (nothing before the first dot); but `ServiceCheck.Alias.ServiceChecks.ID`, and **`Address` of `catalog/deregister` is `.Address`** |

**The first word** for the body itself: `RegisterRequest`, `CoordinateUpdateRequest`, `PreparedQuery`, `AutopilotConfiguration`, in a transaction `TxnOp`; inside: `NodeService`, `HealthCheck`, `Weights`, `ServiceAddress`, `Locality`, `Coordinate`, `ServiceQuery`, `QueryFailoverOptions`, `QueryTemplateOptions`, `QueryDNSOptions`, in a transaction `KVTxnOp`, `NodeTxnOp`, `ServiceTxnOp`, `CheckTxnOp`, `Node`, `AgentService`, `AgentWeights`, `HealthCheck`. In a transaction the path repeats the key: `Node.Node.Node.Address`, `AgentService.Service.Service.Port`, `AgentWeights.Service.Service.Weights.Passing`, `HealthCheck.Check.Check.Name`.

| Field | Type in the text |
|---|---|
| register `ID` | `types.NodeID` |
| `CheckID`, an entry of `IgnoreCheckIDs`; `IgnoreCheckIDs`, session `Checks` | `types.CheckID`; `[]types.CheckID` |
| register `Service`, `Check`, `Checks` | `structs.NodeService`, `structs.HealthCheck`, `structs.HealthChecks` |
| `TaggedAddresses`, `NodeMeta` of register, `Meta` | `map[string]string`; one value of them `string` |
| service `Kind`, `Weights`, `Locality` | `structs.ServiceKind`, `structs.Weights`, `structs.Locality` |
| `Ports`, `Proxy.LocalServicePorts`; an entry | `structs.ServicePorts`; `structs.ServicePort` |
| `Checks` of `SidecarService`; `SuccessBeforePassing` | `structs.CheckTypes`; `int` |
| service `TaggedAddresses`; one of them | `map[string]structs.ServiceAddress`; `structs.ServiceAddress` |
| `Proxy.Mode`, `MeshGateway`, its `Mode`, `Expose`, its `Paths` | `structs.ProxyMode`, `structs.MeshGatewayConfig`, `structs.MeshGatewayMode`, `structs.ExposeConfig`, `[]structs.ExposePath` |
| `Proxy.TransparentProxy`, `AccessLogs`, `EnvoyExtensions`, `Upstreams`, `Config` | `structs.TransparentProxyConfig`, `structs.AccessLogsConfig`, `[]structs.EnvoyExtension`, `structs.Upstreams`, `map[string]interface {}` |
| `Definition.Header`; one value; an entry of it | `map[string][]string`; `[]string`; `string` |
| `Definition.OutputMaxSize`, autopilot `MinQuorum` | `uint` |
| autopilot `MaxTrailingLogs`; KV `Flags`, `Index` | `uint64` |
| `Port`, `ExposedPort`, `Weights.Passing`, `LocalBindPort`, `ListenerPort`, `NearestN` | `int` |
| `Coord`; `Vec`; `Error`, `Height`, an entry of `Vec` | `coordinate.Coordinate`; `[]float64`; `float64` |
| session `Behavior`, `ServiceChecks`, an entry of it | `structs.SessionBehavior`, `[]structs.ServiceCheck`, `structs.ServiceCheck` |
| query `Service`, its `Failover`, `Template`, `DNS` | `structs.ServiceQuery`, `structs.QueryFailoverOptions`, `structs.QueryTemplateOptions`, `structs.QueryDNSOptions` |
| transaction: the body, an entry, `KV`, `Node`, `Service`, `Check` | `api.TxnOps`, `api.TxnOp`, `api.KVTxnOp`, `api.NodeTxnOp`, `api.ServiceTxnOp`, `api.CheckTxnOp` |
| in a transaction's service `AI`, `Ports`, `Connect`, its `SidecarService` | `api.AgentServiceAI`, `api.ServicePorts`, `api.AgentServiceConnect`, `api.AgentServiceRegistration` (this one after `AgentServiceConnect.Service.Service.Connect.`, the others after `AgentService.Service.Service.`) |
| the objects in them; `Verb` of `KV` and of `Node` | `api.Node`, `api.AgentService`, `api.HealthCheck`; `api.KVOp`, `api.NodeOp` |
| KV `Value`; `ID` of a node and `CheckID` in a transaction | `[]uint8`; `string` |
| `Tags`, `ServiceTags`, `ScriptArgs`, `NodeChecks`, `Datacenters`; an entry | `[]string`; `string` |
| switches (`EnableTagOverride`, `TLSSkipVerify`, `Native`, `Checks` of `Expose`, `OnlyPassing`) | `bool` |
| the other fields tried, which hold a text | `string` |

A wrong type for an object without a name prints the whole struct: `Check.Definition` is `struct { Interval interface {}; Timeout interface {}; DeregisterCriticalServiceAfter interface {}; TTL interface {}; *structs.Alias }`; in a transaction `struct { IntervalDuration interface {}; TimeoutDuration interface {}; DeregisterCriticalServiceAfterDuration interface {}; *api.Alias }`. `Service.Connect`, its `SidecarService`, a `Check` in that, and `Service.Proxy` likewise (long, in `logs/w2-1.txt` and `logs/w14-1.txt`). As the whole body: `session/create` `struct { LockDelay interface {}; *structs.Alias }`, `catalog/deregister` `struct { Address string; *structs.Alias }`, query `structs.PreparedQuery`, autopilot `api.AutopilotConfiguration`.

**Durations are no type errors.**

| Field | Sent | Result |
|---|---|---|
| `Definition.Interval`, `Timeout`, `DeregisterCriticalServiceAfter`, `TTL` on `catalog/register` | `true`, `[]`, `{}` | 200; for `Interval` `true`, `[]`, `{}` and `TTL` `true` the stored value was read back: 0 |
| the same | `1.5` | 200; stored as 1 ns for `Interval` and `Timeout` (a fraction is cut) |
| the same | `"x"` | 400 `Request decode failed: time: invalid duration "x"` |
| `Definition.Interval` in a transaction; autopilot durations | `true`; `[]` (autopilot) | 400 `strconv.ParseFloat: parsing "true": invalid syntax`, `... parsing "[]": ...` |

### 9.20 Keys of a registration [`w3`, `w14`, `w15`, `w16`, `w17`, `w20`]

`PUT /v1/catalog/register` with a good node and service or check and one more key:

| Key | Result |
|---|---|
| `Token` | 200, no effect seen |
| `CreateIndex`, `ModifyIndex` in the request, the service or the check | 200, ignored: the indexes are those of the write |
| `SkipNodeUpdate` | 200; the node was new, and it was stored |
| `Locality` of the request and of the service | 200, stored with the node and with the service |
| **`PeerName`** with a value, in the request, the service or the check | **500 `cannot register requests with PeerName in them`**, nothing stored |
| in the request: `RaftIndex`, `EntMeta`, `EnterpriseMeta`, `AllowStale`, `NodeName` | 400 unknown field |
| in the service: **`LocallyRegisteredAsSidecar`**, `Datacenter`, `ContentHash`, `Partition`, `Name`, `tagged_addresses` | 400 unknown field |
| in the check: `Datacenter`, `Partition`, `id` | 400 unknown field |
| `Namespace` in the request, the service or the check, `""` and `null` too | 400 `json: unknown field "Namespace" - Namespaces are a Consul Enterprise feature` |
| **`namespace`, `NAMESPACE`, `nameSpace`** there [`w17`]; the same in `catalog/deregister` | 400 with the short text and the key as sent: `json: unknown field "namespace"` |

**The `ID` of the node** [`w20`] is checked as a UUID; a refused one stores nothing. The text is the same on all three ways: `PUT /v1/catalog/register` 500 with the text alone, `Catalog.Register` on `0x04` `Error`, `PUT /v1/txn` 409 with it as `What`.

| `ID` | Result |
|---|---|
| `x`, 35 or 37 characters, a UUID without dashes or in `{}` | `Bad node ID: uuid string is wrong length` |
| 36 characters, but the dashes are not at 8, 13, 18 and 23 (36 times `g` too) | `Bad node ID: uuid is improperly formatted` |
| 36 characters, dashes right, the last character `g` | `Bad node ID: encoding/hex: invalid byte: U+0067 'g'` |
| `""` | stored, shown as `""` |
| **a UUID in capitals or mixed** | **stored and shown as sent**, over HTTP and on `0x04` |

IDs are compared without regard to case: node `other2` with the ID of node `other` in capitals was a rename (`other` was gone, the ID now in capitals). The same node sent again with its ID in small letters shows the small ones.

**Second spellings with `_`.** `Proxy` takes them: `destination_service_name`, `local_service_port`, `mesh_gateway` and `transparent_proxy` were stored; in an upstream `destination_name`, `local_bind_port` and `destination_port`; in `Expose.Paths` `listener_port`. With both spellings in one object the one without `_` wins, in either order, unless it is empty (below). They are unknown keys in `TransparentProxy` (`outbound_listener_port`) and in the service itself (`tagged_addresses`). `Connect.sidecar_service` is known. All other names with `_` that the server knows are in the struct text of `Service.Proxy = 5` in `logs/w2-1.txt`.

**Both spellings in one object, the rule** [`w17`]. Tried in a check of `SidecarService` (`ScriptArgs`, `args`, `script_args`; `TLSServerName`; `TLSSkipVerify`; `DeregisterCriticalServiceAfter`), in `Proxy` (`LocalServicePort`, `DestinationServiceName`, `MeshGateway`, `LocalServicePorts`), in an upstream (`LocalBindPort`, `DestinationName`) and in a path of `Expose` (`ListenerPort`), each in both orders:

- **A wrong type is 400 in the one that loses as well**, before and after the good one, with the path of 9.19: `{"ScriptArgs":["a"],"args":[5]}` is `cannot unmarshal number into Go struct field NodeService.Service.Connect.Alias.SidecarService.Alias.Check.args of type string`, `{"LocalServicePort":1,"local_service_port":"x"}` is `string into Go struct field NodeService.Service.Proxy.local_service_port of type int`, with `80.5` `number 80.5 into ...`. An unknown key inside the object that loses is 400 too. Nothing is stored.
- **Each spelling is read by itself, in the order of the body, as one key sent several times (9.14); only then the two are compared.** The one without `_` counts, unless it is empty at the end: `""`, `0`, `false`, an empty list, an object without a value. So the place of the other spelling does not matter:

| Sent | Stored |
|---|---|
| `{"ScriptArgs":["b"],"args":["a"],"ScriptArgs":null}`, or `[]` at the end | `["a"]` |
| `{"TLSServerName":"x","tls_server_name":"s","TLSServerName":""}` | `s` |
| the same with **`null`** at the end | **`x`**: `null` changes nothing for a text or a number |
| `{"LocalServicePort":1,"local_service_port":2,"LocalServicePort":0}`; `null` | 2; 1 |
| `{"MeshGateway":{"Mode":"local"},"mesh_gateway":{"Mode":"remote"},"MeshGateway":{}}`, or `null` | `local`; with `{}` or `null` alone `remote` |
| `LocalServicePorts` with `[]` or `null` at the end | the list of `local_service_ports` |

- **`DeregisterCriticalServiceAfter` differs.** It counts whenever it is there and not `null`: `"0s"` and `[]` beside `"deregister_critical_service_after":"2s"` are stored as 0. And then the other one is not read: `"x"` in it is 200. With `null` or without it `"x"` is 400 `time: invalid duration "x"`.

**Unknown keys further down** are 400 in `Weights`, `Locality`, a tagged address, `Proxy` (`MutualTLSMode` too), `MeshGateway`, `Expose` and its `Paths`, `Upstreams`, `TransparentProxy`, `AccessLogs` and `Connect.SidecarService`. They are **ignored directly in `Connect` and in `Definition`** (`IntervalDuration`, `tls_skip_verify` too), and `Proxy.Config` keeps any key.

| Sent | Result |
|---|---|
| `"Weights": {}` or `null` | 1 and 1 |
| `"Weights": {"Passing": 3}` | `Passing` 3, `Warning` **0** |
| `"Connect": {"Native": true}` without `Port` | 500 `1 error occurred:`, newline, tab, `* Port or SocketPath must be set for a Connect native service.`, two newlines; nothing stored |
| the same with `Port` | stored; the service gets the tagged address `consul-virtual` `240.0.0.1` |
| `"Connect": {"SidecarService": {}}`, `"Ports": []` | 200 |

**`Service.Ports`** [`w14`], a list of `{"Name", "Port", "Default"}`; the keys in any case, an unknown key is 400. **The port of the default entry is also stored as the service's `Port`.** `[{"Name":"a","Port":80,"Default":true}]` is stored on `0x04` with `Port` 80 and reads back as sent, `Default` `false` written out, on `/v1/catalog/node/:n` and `/v1/health/service/:s` as `"Port":80,"Ports":[...]` and on `/v1/catalog/service/:s` as `"ServicePort":80,"ServicePorts":[...]`.

| Sent | Result |
|---|---|
| `[]` | stored as an empty list; no key `Ports`, but `"ServicePorts":[]`; a `Port` beside it is kept |
| `null` | as absent: `"ServicePorts":null` |
| two entries, one of them the default; names that differ in case only; port 70000 | 200 |

Refused with 500 `1 error occurred:`, newline, tab, `* `, the text and two newlines; nothing is stored:

| Sent | Text |
|---|---|
| `[null]`, an entry without `Name` | `Ports.Name cannot be empty` |
| an entry without `Port` | `Ports.Port must be greater than zero` |
| the same name twice | `Ports.Name "a" has to be unique` |
| two defaults | `Only one port can be marked as default` |
| no default, with one entry too | `One of the Ports must be marked as Default` |
| `Port` beside it, the same number too | `Cannot set both Port and Ports` |
| in a `connect-proxy` | `2 errors occurred:` with `Ports cannot be set for a connect-proxy` and `Port or SocketPath must be set for a connect-proxy`, a line each |

**The leader applies the same rules on `0x04`** [`w16`]. 21 services, each sent as `Catalog.Register` and to `/v1/catalog/register`: the same ones are refused, `Error` of the reply header is the text of the 500, newlines included, and what is stored is the same. `Port` beside `Ports` is refused whether it is the default entry's number, another entry's or neither. Several faults are one text, a line each, `Cannot set both Port and Ports` first: `2 errors occurred:` with it and `One of the Ports must be marked as Default`, `Only one port can be marked as default`, `Ports.Name "a" has to be unique` (this one also for two defaults of one name), `Ports.Name cannot be empty` or `Ports.Port must be greater than zero`.

**A `connect-proxy` needs `Port` or `SocketPath`** [`w16`], on `0x04` and over HTTP:

| `Service` with `"Kind":"connect-proxy"` and | Result |
|---|---|
| neither `Port` nor `Ports`; `"Ports":[]` | refused: `1 error occurred:` with `Port or SocketPath must be set for a connect-proxy` |
| `SocketPath` only; `Port` only | stored |
| `Ports` and `Port` | refused: `1 error occurred:` with `Ports cannot be set for a connect-proxy`; no line about both |
| no `Port`, no `Proxy.DestinationServiceName` | refused: `2 errors occurred:` with the line about `Port or SocketPath`, then `Proxy.DestinationServiceName must be non-empty for Connect proxy services` |

**An agent sends `Ports` with `Port` 0** [`w16`; the requests read from the packets that reach the leader's port 8300]. `PUT /v1/agent/service/register` on a client agent, and for the first row and for `Port` alone also on a server that follows; the leader answers with an empty `Error`:

| Sent to the agent | `Port`, `Ports` in its `Catalog.Register` | `ServicePort`, `ServicePorts` on `/v1/catalog/service/:s` |
|---|---|---|
| `Ports` with a default of port 80, alone or as the second of two | **0**, the list as sent, `Default` `false` written out | **80**, the list |
| `Port` 70 and `Ports` `[]`; `null`; absent | 70, `[]`; `null`; `null` | 70, `[]`; `null`; `null` |
| a `connect-proxy` with `SocketPath` only | 0, `null` | 0, `null` |

- `/v1/agent/service/:id` shows `"Port":80` beside `Ports` all the same, so what the agent shows is not what it sends. For `[]` and `null` it has no key `Ports`.
- No default, `Port` beside `Ports`, and a `connect-proxy` with `Ports` or with neither are refused by the agent (tried on the client): 400, `Validation failed: ` and the text of the leader. Nothing is kept or sent. `Ports` beside `"Connect":{"SidecarService":{}}` is 400 `Validation failed: named service ports in the service mesh require Consul Enterprise`.
- **The agent sends a service with `Ports` again about once a minute**: 4 requests for each in a little over four minutes, the same each time, and 1 for each of the other services. `ModifyIndex` of the service does not rise.
- In the second run the client had the follower as its server for a while; the follower passes the request on with the same `Port` 0 and `Ports`.
- On the leader's own agent the agent's answers and the catalog are the same. Its request was *not recorded*: it does not cross the network interface.
- *Not recorded:* `Ports` in a service definition of the agent's configuration, and a leader that refuses what an agent sends. `Ports` in a transaction: 9.21.

**`AI`, the `ID` of a sidecar, `Ports` with `Connect`** [`w17`]. 26 services, each sent as `Catalog.Register` on `0x04` and to `/v1/catalog/register`: `Error` is the text of the 500 for the 22 that are refused, and nothing of them is stored; the other 4 are stored alike.

- `AI` with any object is refused with `ai is ent only feature`, `null` is as absent. An `ID` in `Connect.SidecarService` is refused with the text of the table below.
- **Several faults are one text in this order**, whatever the order of the keys. `AI`, a sidecar `ID` and `Port` beside `Ports` are `3 errors occurred:`, newline, then the first, the fourth and the sixth line, each as tab, `* `, text, newline, and one more newline at the end:

  1. `ai is ent only feature`
  2. `Ports cannot be set for a connect-proxy`, then `Port or SocketPath must be set for a connect-proxy`: **both only without `AI`**
  3. `Proxy.DestinationServiceName must be non-empty for Connect proxy services`
  4. `A SidecarService cannot specify an ID as this is managed by the agent`
  5. `Port or SocketPath must be set for a Connect native service.`
  6. `Cannot set both Port and Ports`, not in a `connect-proxy`
  7. the other lines about `Ports` (`One of the Ports must be marked as Default`)

  4 before 5 was seen with `AI`, 5 before 7 without a sidecar.
- `Ports` beside `"Connect":{"SidecarService":{}}` **is stored by the leader**; it is the agent that refuses it. `Ports` with a default beside `"Connect":{"Native":true}` is refused for the missing port: the port of the default entry does not count there.


**`Service.Proxy.LocalServicePorts`** (also `local_service_ports`) [`w14`] has the same entries and the same 400s, but **none of these rules**: all the lists above are 200 and stored as sent, `[null]` as `[{"Name":"","Port":0,"Default":false}]`, also beside a `LocalServicePort`, which it does not change. `[]` and `null` are stored as `null` and not shown.

**The checks of `Connect.SidecarService`** [`w14`], `Check` and `Checks` alike. The sidecar definition is stored with the service and shown on `/v1/catalog/node/:n` under `Connect.SidecarService`.

| Check | Result |
|---|---|
| an unknown key, alone or beside `"Interval":"1s"` | 400 `json: unknown field "Nope"` (unlike in `Definition`) |
| `"Interval": "1s"`; `5`; `"TTL": 5` | 200; stored as nanoseconds, and **shown as a number**: `1000000000`, `5` |
| `"Interval": true` | 200, stored as 0 |
| `"Interval": "x"` | 400 `time: invalid duration "x"` |
| `"SuccessBeforePassing": "1s"`, `"HTTP": 5` | 400, type error (9.19) |
| `null`; `"Checks": [null]` | 200; `"Checks":[null]` is stored and shown |

**All keys of such a check** [`w15`]. Each was sent once with a wrong and once with a good value, in `Check` and in `Checks`, with the same result. "Stored as" is the msgpack key on `0x04`; HTTP shows the same key, and every key of the check, empty ones too (`"ScriptArgs":null`, `"Interval":0`).

| Key in the request | Type in the error text | Stored as |
|---|---|---|
| `CheckID` | `types.CheckID` | `CheckID` |
| `Name`, `Status`, `Notes`, `HTTP`, `H2PING`, `Method`, `Body`, `TCP`, `UDP`, `AliasNode`, `AliasService`, `DockerContainerID`, `Shell`, `GRPC`, `OSService`, `TLSServerName`, `ProxyHTTP`, `ProxyGRPC` | `string` | the same |
| `H2PingUseTLS`, `DisableRedirects`, `TCPUseTLS`, `GRPCUseTLS`, `TLSSkipVerify` | `bool` | the same |
| `SuccessBeforePassing`, `FailuresBeforeWarning`, `FailuresBeforeCritical`, `OutputMaxSize` | `int` (`OutputMaxSize` in a `Definition` is `uint`) | the same |
| `Interval`, `Timeout`, `TTL`, `DeregisterCriticalServiceAfter` | none: `time: invalid duration "x"` | the same, nanoseconds |
| `ScriptArgs` | `[]string` | `ScriptArgs` |
| `Header` | `map[string][]string` | `Header` |
| `args`, `Args`, `script_args` | `[]string` | `ScriptArgs` |
| `deregister_critical_service_after` | none, as above | `DeregisterCriticalServiceAfter` |
| `docker_container_id`, `tls_server_name` | `string` | `DockerContainerID`, `TLSServerName` |
| `tls_skip_verify`, `tcp_use_tls`, `grpc_use_tls`, `h2ping_use_tls` | `bool` | `TLSSkipVerify`, `TCPUseTLS`, `GRPCUseTLS`, `H2PingUseTLS` |
| **`ServiceID`, `service_id`** | `string` | **accepted and dropped**: neither stored nor shown |

- 400 unknown field: `SessionName` (a `Definition` has it), `ID`, `Token`, `Type`, `Output`, `Node`, `ServiceName`, `ServiceTags`, `ExposedPort`, `Script`, `Datacenter`, `Partition`, `EnterpriseMeta`, `PeerName`, `CreateIndex`, `Definition`, `Namespace` (with the text of the table above), and `check_id`, `session_name`, `service_name`, `os_service`, `alias_node`, `alias_service`, `disable_redirects`, `output_max_size`, `success_before_passing`, `failures_before_warning`, `failures_before_critical`, `proxy_http`, `proxy_grpc`, `h2_ping_use_tls`.
- Both spellings in one check, in either order: the one without `_` wins, unless it is empty (`"TLSServerName":""` with `"tls_server_name":"snake"` is `snake`); the whole rule, and the exception `DeregisterCriticalServiceAfter`, is above. So for a bool `true` wins: `"TLSSkipVerify":false,"tls_skip_verify":true` is `true`. For the arguments `ScriptArgs` comes before `args`, and `args` before `script_args`.
- **`H2PING` alone sets `H2PingUseTLS` to `true`**; `"H2PingUseTLS":false` or `"h2ping_use_tls":false` beside it keeps it `false`.

**All keys of `Connect.SidecarService`** [`w15`], in the same way:

| Key | Type in the error text |
|---|---|
| `Name`, `Address`, `SocketPath`, `Token` | `string`; `Token` is stored and shown |
| `Kind` | `structs.ServiceKind`; any text is stored |
| `ID` | `string`; a value is 500 `1 error occurred:`, newline, tab, `* A SidecarService cannot specify an ID as this is managed by the agent`, two newlines |
| `EnableTagOverride`, `enable_tag_override` | `bool` |
| `Port`; `Ports`; `Tags`; `Meta` | `int`; `structs.ServicePorts`; `[]string`; `map[string]string` |
| `TaggedAddresses`, `tagged_addresses` | `map[string]structs.ServiceAddress` |
| `Weights`; `Locality` | `structs.Weights`; `structs.Locality` |
| `Check`; `Checks` | the struct text; `structs.CheckTypes` |
| `Proxy`, `Connect`, `AI` | the struct text |

- 400 unknown field: `Service`, `Datacenter`, `Namespace`, `Partition`, `EnterpriseMeta`, `PeerName`, `ContentHash`, `LocallyRegisteredAsSidecar`, `CreateIndex`, `ModifyIndex`, `socket_path`, `sidecar_service`.
- HTTP shows every key, `"Ports":null` too, but `Kind` and `AI` only when set.
- **`Service` itself has neither `Check` nor `Checks`** (400 unknown field).
- `Service.AI`: `{}` is 500 with `* ai is ent only feature` in the same form; an unknown key in it is 400; `null` is as absent. In a sidecar definition `AI` is not refused: `{"InferenceModel":{},"MCPServer":{}}` (also `inference_model`, `mcp_server`) is stored on `0x04` with the keys `Agent`, `InferenceModel` {`Defaults`, `Path`, `Protocol`}, `MCPServer` {`Path`, `ProtocolVersion`, `Transport`} and `Role`. The types of these inner keys were not recorded.

**An upstream has `DestinationPort`** [`w15`], a `string`, also `destination_port`; stored, shown when not empty, accepted in a `connect-proxy` too.

### 9.21 Transactions: keys, verbs, order [`w4`, `w5`, `w7`, `w8`, `w17`, `w20`]

**Keys** of the object in a `set`. A transaction reads other types than `catalog/register`, so the lists differ. An unknown key is 400 `Failed to parse body: json: unknown field "Nope"`, and then nothing of the transaction is stored; "ignored" is 200.

| Object | Accepted and ignored | 400 unknown field |
|---|---|---|
| `Service` | `Datacenter` (any), `ContentHash`, **`Namespace`, `Partition`** (any value), `CreateIndex`, `ModifyIndex`, `Locality` | `LocallyRegisteredAsSidecar`; in `Proxy` `destination_service_name` and unknown keys; unknown keys in `Weights` |
| `Node` | `Partition`, `Locality`, `CreateIndex`, `ModifyIndex` | `Namespace`, `NodeMeta` |
| `Check` | `Namespace`, `Partition`, `CreateIndex`, `ModifyIndex`; an unknown key in `Definition` | `Datacenter`, **`Interval`** (beside `Definition`) |
| `KV` | `Namespace`, `Partition` | `CreateIndex`, `ModifyIndex`, `LockIndex`, `RaftIndex`, `EnterpriseMeta` |
| an entry | | **`Session`, `Intention`**, whatever their value (`null` too) |
| beside `Verb` and the object | | `Namespace` and an unknown key |

- `PeerName` with a value, in a node, service or check: 409 `modifying peer-imported catalog objects is not supported`.
- **A node's `Datacenter` is stored as sent**, `nope` too. A bad `ID` is 409 with the texts of 9.20.
- A check's `Type`, `ExposedPort`, `ServiceName` and `ServiceTags` are stored as sent; with a `ServiceID` the name and the tags of the service replace them.
- **A check with a `ServiceID` and its service in one transaction** (`fixtures/server/m16/h1txn.py`, H1; `set` and `cas` alike). It depends on whether the check has a `ServiceName`:

  | The check has | The service is | Answer |
  |---|---|---|
  | `ServiceID` alone | there before the transaction | 200 |
  | `ServiceID` alone | set by an operation **before** it in the same transaction, or nowhere | 409 `unknown service ID "s1" for check ID "c"` |
  | `ServiceID` and any `ServiceName`, also a wrong one | there, or set by an operation before it | **200**; the stored name is the one of the service |
  | the same | set by a later operation, or nowhere | 409 **`Missing service registration`** |
  | the same, and no such node | | 409 `Missing node registration` |
  | `ServiceName` without `ServiceID` | not looked at | 200, stored as sent, as a check of the node |

  So without a name it is looked up in the state before the transaction, with one only when the operation is applied. The Go `api` module's own test sends the name. `catalog/register` has no such difference: 500 `Unknown service ID 'nope' for check ID 'c'` with and without a name. A service and its check can be deleted in one transaction in either order: 200, `Results` `[]`.
- `"Definition": null` closes the connection without an answer, as in 9.4. `Definition.IntervalDuration` is read here: 5 is `5ns`.
- **`Interval` and `IntervalDuration` together** [`w20`]: **the one with `Duration` wins**, in both orders of the keys, against `"10s"`, `"0s"` and `0`; and **also when it is itself `"0s"` or `0`**: then nothing is stored (`Definition` `{}`, 0 on `0x04`). Only `null` in it leaves the plain one. The plain one alone works as well. Both are read, so a fault in either is 400, even if the other wins: `""` in either is `Failed to parse body: time: invalid duration ""`, `"x"` likewise, and **`"Interval":null` is `Failed to parse body: strconv.ParseFloat: parsing "null": invalid syntax`**. The answer of the transaction and `/v1/health/node/:node` show the result under the plain name (`"Interval":"20s"`). `Timeout` and `DeregisterCriticalServiceAfter` with their `Duration` names do the same in all these cases.

**`Ports`, `AI` and `Connect` in a `set`** [`w17`]. **`PUT /v1/txn` drops all three without a word; `Txn.Apply` on `0x04` keeps them and checks them as a registration.** The 26 services of 9.20:

| Service | `PUT /v1/txn` | `Txn.Apply` |
|---|---|---|
| `Ports` alone, with a default | 200; **stored with `Port` 0**, `Ports` `null`: `"ServicePort":0,"ServicePorts":null` | stored with `Port` 80 and `Ports` |
| `Ports` without a default | 200, the same | refused |
| `Port` 70 beside `Ports` | 200, `Port` 70, `Ports` `null` | refused |
| `AI`; a sidecar `ID`; `Connect.Native` without `Port`; several of them | 200, without `AI`, `Connect` empty | refused |
| `Connect.SidecarService` `{}`, also with `Ports` | 200, without them | stored, with them |
| a `connect-proxy` without `Port` | 409: this rule holds here too, `Errors` `[{"OpIndex":0,"What":"1 error occurred:\n\t* Port or SocketPath must be set for a connect-proxy\n\n"}]`; `Ports` and `AI` in it change nothing | refused |

"Refused" is `Error` `""` in the reply header and `Errors` with one entry, whose `What` is the text of the registration, all its lines in the same order. The three keys are still read: a wrong type and an unknown key inside are 400 (directly in `Connect` too, where a registration ignores it).

**A service loses fields in a transaction.** This is `PUT /v1/txn`. Read over `0x04` after a `set` with all of them (200, no message): **not stored** are `SocketPath`, `Locality`, `Ports`, `AI`, `Connect.Native`, `Connect.SidecarService`, and in `Proxy` `Config`, `Upstreams`, `Mode`, `Expose`, `EnvoyExtensions`, `AccessLogs`. Stored are `ID`, `Service`, `Kind`, `Port`, `Address`, `Tags`, `Meta`, `TaggedAddresses`, `Weights`, `EnableTagOverride`, and in `Proxy` `DestinationServiceName`, `DestinationServiceID`, `LocalServiceAddress`, `LocalServicePort`, `LocalServiceSocketPath`, `TransparentProxy`, `MeshGateway`. So `Connect.Native` without a port is accepted here. `Locality` of a node is not stored either. Of a check's `Definition` `UDP` was lost; `HTTP`, `TLSServerName`, `TLSSkipVerify`, `Header`, `Method`, `Body`, `TCP`, `OSService`, `GRPC`, `GRPCUseTLS` and the three durations were stored. Other fields were not tried.

**Verbs.** For a node, a service and a check alike (`X` is `node "n"`, `service "s" on node "n"` or `check "c" on node "n"`); the index is the `ModifyIndex` in the object:

| Verb | Object exists | Object is missing |
|---|---|---|
| `get` | the object | 409 `X doesn't exist` |
| `cas` | right index: set, the entry is the new object; wrong or 0: 409 `failed to set X, index is stale` | 0: **created**; other: 409 `failed to set X, index is stale` |
| `delete` | 200, `Results` `[]` | the same |
| `delete-cas` | right index: 200, `[]`; wrong or 0: 409 `failed to delete X, index is stale` | **409 `failed to delete X, index is stale`**, with 0 too |

| KV verb | Result |
|---|---|
| `get-or-empty` | a missing key: an entry with the key, `Flags` and `Session` **as sent**, `Value` `null`, all three indexes 0. An existing key: as `get`. |
| `cas` | index 0 creates a missing key; 0 on an existing key and 5 on a missing one: 409 `failed to set key "k", index is stale` |
| `delete-cas` | a missing key: **200**, `Results` `[]`, with any index, 0 or none (4.5); an existing one with 0 or a wrong one: 409 `failed to delete key "k", index is stale` |
| `check-session`, `check-index` that hold | the entry with `Value` `null` |
| `check-session` that fails | `failed session check for key "l", current session "S1" != "S2"`; without `Session` it asks for a free key |
| `check-index` that fails | `failed index check for key "k", current modify index 63 != 1` |
| both, missing key | `failed to check session, key "none" doesn't exist`, `failed to check index, key "none" doesn't exist` |
| `check-not-exists` | 200, `Results` `[]`; else 409 `key "k" exists` |
| `lock` | sets value and flags, also again for the holder (`LockIndex` stays; 9.24); held by another: 409 `failed to lock key "l", lock is already held` |
| `unlock` | by the holder: sets value and flags, removes the session; else, and for a missing key, 409 `failed to unlock key "l", lock isn't held, or is held by another session` |
| `lock`, `unlock` without `Session` | 409 `missing session` |
| `set` of a key that is held | written, the lock stays |
| `delete`, `delete-tree`, `get-tree` of nothing | 200, `[]` |

Objects that lack something (all 409; `Verb` `set` unless named):

| Sent | Text |
|---|---|
| `{"Node":{}}`, `{"Service":{}}`, `{"Check":{}}` | `unknown node operation: ` (`service`, `check`) |
| a node without a name | `Must provide node` |
| a service without `Service` and `ID` | `service name (Service.Service) is required; both Service ID (Service.ID) and Service Name cannot be empty` |
| a service with `ID` alone; also for `delete` | `Must provide service name (Service.Service) when service ID is provided` |
| a service without a node | `Missing node registration` |
| a check without `Node`, or without `CheckID` and `Name` | `check lookup failed: failed check lookup: index error: object is missing a value for this index`; for `get` without the first `check lookup failed: ` |

A service with `Service` alone gets it as `ID` in a `set`; `get` needs the `ID` (`service "" on node "n" doesn't exist`).

**A bad parameter comes late** [`w20`]: in a transaction that only reads, `index=abc`, `wait=abc` and `stale&consistent` are checked **after** the size, the JSON, the number of operations and the keys, and before the datacenter and the operations. With `index=abc`, a `get` of `/a` is 400 `Invalid key in transaction: ...`, 129 reads are 413, a broken body or an unknown key is 400 `Failed to parse body: ...`; `dc=nope` or an unknown verb beside it is `Invalid index`. The body `[]` and an entry with an unknown verb count as reads.

**Order**: the size (413), the JSON of the whole body with types, unknown keys and base64 (400, the first fault in the order of the body), the number of operations (413), the keys (400, the first bad one; for reads and unknown verbs too), for reads the parameters (400), the datacenter (500), then the operations (409). An empty key is refused for `get-tree` and `delete-tree` as well. Entries `{}` count as operations.

**Base64 of `Value`**: standard alphabet with padding. Line feeds and carriage returns are skipped anywhere, a space is not. Bits left over are ignored (`dh==` is `v`, like `dg==`). N in `illegal base64 data at input byte N` counts bytes from 0:

| `Value` | N | Which byte |
|---|---|---|
| `YWJj!g==`, `YWJjd!==`, `YW Jj`, ` dg==`, `-_8=` | 4, 5, 2, 0, 0 | the first character out of the alphabet |
| `YWJjdg`, `dg`, `d`, `YWJjZ`, `YWJjYWJjY` | 4, 0, 0, 4, 8 | the text ends inside a group without padding: the begin of the group |
| `=`, `==`, `====`, `=dg=`, `YWJj=`, `YWJj====`; `d===`, `d=g=` | 0, 0, 0, 0, 4, 4; 1, 1 | `=` in the first or second place of a group: that `=` |
| `dg=` | 3 | the second `=` is missing: the length of the text |
| `dg=x`, `YWJjdg=!`, `dg=\nx` | 2, 6, 3 | another character where the second `=` belongs: **one before** that character |
| `dg===`, `dg==dg==`, `dg== `, `dg==x` | 4 | anything after the padding: its first character |

### 9.22 Numbers in a free-form map [`w9`]

`Proxy.Config` and the `Config` of an upstream. **Every number in `Proxy.Config` that came as JSON is stored as a 64-bit float**, whole ones too: `5` and `5.0` are both the msgpack float 5.0 on `0x04`. A number that came as a msgpack integer (`Catalog.Register` on `0x04`) **stays an integer** and is read back as one. The `Config` of an upstream was read over HTTP only, where it looks the same. In a transaction `Config` is not stored at all (9.21).

| Sent as JSON | Shown on HTTP |
|---|---|
| `5`, `5.0`; `1e2`; `-5`; `-0` | `5`; `100`; `-5`; `-0` |
| `9007199254740993` | `9007199254740992` (as msgpack integer: `9007199254740993`) |
| `18446744073709551615`; `9223372036854775807` | `18446744073709552000`; `9223372036854776000` |
| `100000000000000000000`; `1e21`; `1e300` | the same; `1e+21`; `1e+300` |
| `0.000001`; `0.0000001` | the same; `1e-7` |
| `1e400` | 400 `Request decode failed: json: cannot unmarshal number 1e400 into Go struct field NodeService.Service.Proxy.Alias.Config of type float64` |

`null`, bools, strings, `[]`, `{}` and nested values come back as sent. `/v1/catalog/node/:n`, `/v1/health/service/:s` and `/v1/catalog/service/:s` agree. No numbers in JSON: `05`, `+5`, `.5`, `5.`, `0x5`, `NaN`, `-` (400 with the decoder's text).

### 9.23 Bodies that end early or are badly chunked [`w10`]

The client sends less than it announced and closes its sending side (half-close), or resets the connection.

| Body | `PUT /v1/kv/:key` | `PUT /v1/catalog/register`, `PUT /v1/txn` |
|---|---|---|
| too short, or chunked without the last chunk | **500 `unexpected EOF`**, nothing stored | if the JSON value is not complete: 400 `Request decode failed: unexpected EOF` (register), nothing stored. **If it is complete, it is carried out: 200**, `Connection: close` |
| after a reset | nothing stored | the same rule: a complete value is carried out |
| a chunk size that is no hex number (`zz`, `-5`) | 500 `invalid byte in chunk length`, also when a good chunk came before; nothing stored | 400 with the same text after the prefix; after a chunk with a complete value 200, carried out (register) |
| no line break after a chunk | 500 `malformed chunked encoding` | |
| an empty chunk size | 500 `empty hex number for chunk length` | |
| a chunk size above 64 bits | 500 `http chunk length too large` | |
| `\n` instead of `\r\n` | 500 `chunked line ends with bare LF` | |

The error answers have `Content-Type: text/plain; charset=utf-8`. The server closes the connection after every answer in this table. `Connection: close` is in the answer to every bad chunked body and to a complete value with bytes missing, but **not** in the `unexpected EOF` answers to a short `Content-Length` body. Accepted: a chunk extension (`5;a=b`), zeros before the size (`0005`), a trailer.

Framing headers, on `PUT /v1/kv/:key`:

| Sent | Answer |
|---|---|
| `Transfer-Encoding: gzip`; `chunked, chunked` | 501, body `Unsupported transfer encoding`, closed |
| `Transfer-Encoding: chunked` with `Content-Length: 3` | 200: the chunks count |
| two equal `Content-Length` | 200 |
| two different ones; `-5`; `+5`; `x`; `5, 5` | 400, body `400 Bad Request`, closed |

### 9.24 Small ones [`w12`, `w18`]

**`DELETE` with a body.** A body of 1 KiB, or a chunked one, is read and dropped, and the connection serves the next request. With 300 KiB and 600 KiB the key is deleted, the answer has `Connection: close`, and the connection is closed. With 1024 bytes announced and none sent there is no answer within 5 s.

**`acquire` and `release` with `flags`** (`PUT /v1/kv/:key`)

| Request | Result |
|---|---|
| `acquire=S1&flags=5`; again with `flags=6`; again without `flags` | `true`; value and flags are written each time (`5`, `6`, `0`), `LockIndex` stays 1 |
| `acquire=S2` | `false`, nothing changes |
| a plain `PUT` of the held key | `true`; value and flags are written, `Session` stays, **`LockIndex` becomes 0** (all writes: below) |
| `release=S2`; `release=S1&flags=9`; `release=S1` again | `false`; `true` (value and flags written, session gone); `false`, nothing changes |
| `release` of a missing key | `false`, no key is made |
| `acquire` with an unknown ID, or one that is no UUID (`x`) | 500 `raft apply failed: invalid session "x"` |

**What a write does to `LockIndex`, `Session` and the indexes** [`w18`]. Each case began with a new key that was held or released, once with `LockIndex` 1 (locked once) and once with 2 (locked, released, locked again); N is that number. The two never differed. Sessions with `LockDelay` 0.

| Write | Held by S1 | Released |
|---|---|---|
| a plain `PUT`; `?cas=` with the right index; `set` and `cas` in `PUT /v1/txn` | **`LockIndex` 0**, `Session` stays S1 | **`LockIndex` 0** |
| `?cas=` with a wrong index or 0; `cas` in a transaction | `false`; 409: nothing changes | the same (0 was not tried) |
| `?acquire=S1`; `lock` | `LockIndex` stays N | N + 1 |
| `?acquire=S2`; `lock` | `false`; 409 | N + 1 |
| `?release=S1`; `unlock` | `Session` gone, `LockIndex` stays N | `false`; 409 |
| `DELETE`, then `PUT` or `?acquire=` | a new key: 0; 1 | not tried |

- **Every `set` writes 0, and an acquire counts on from what is there.** After a plain `PUT` or `cas` of a held key an `acquire` by the holder leaves 0, the release leaves 0, and the next acquire, by any session, makes 1. After a plain `PUT` or `cas` of a released key the next acquire makes 1 as well, whether it was 1 or 2 before. A `cas` that fails does not reset: the next acquire makes N + 1.
- **`Flags` and `Value` are those of the write** each time it is carried out, `Flags` 0 without the parameter; also for acquire, release, `lock` and `unlock`.
- `CreateIndex` stays with every write to a key that exists (after a `DELETE` it was not compared). `ModifyIndex` moves with each write that is carried out, **unless nothing changes**: the same `PUT`, or the same `acquire` by the holder, with the same value and flags leaves it. The first plain `PUT` with the same value and flags after a lock still moves it, as `LockIndex` goes to 0.
- **In a transaction** `Session` beside `set` and `cas` is accepted and ignored, S1 or S2, on a held, a released and a missing key: it neither locks nor unlocks, nor does it have to be the holder. `Index` beside `lock` is ignored. `LockIndex` is 400 `Failed to parse body: json: unknown field "LockIndex"`. Each entry of the answer shows the key after its own operation: `lock` S1, `set`, `lock` S1, `unlock` S1, `lock` S2 in one body answer `LockIndex` N (N + 1 on a released key), 0, 0, 0, 1.
- **On `0x04` a `set` or `cas` stores the `LockIndex` of its `DirEnt`** (`KVS.Apply` and `Txn.Apply`; 7 is stored as 7, and the next acquire makes 8), 0 if it is absent. `lock` and `unlock` ignore it. `Session` in a `set` or `cas` is ignored here too, and `CreateIndex` in a `set`.

**The session is destroyed** (`PUT /v1/session/destroy/:id`) [`w18`]:

| Key | `Behavior` `release` | `delete` |
|---|---|---|
| held, `LockIndex` N | `Session` gone, **`LockIndex` stays N**, value and flags stay, `ModifyIndex` moves | the key is gone |
| held, with `LockIndex` 0 after a plain `PUT` | `Session` gone, 0 stays | the key is gone |
| released before by this session | nothing changes | **nothing changes** |
| then `?acquire=S2` | N + 1 (1 after 0) | a new key: 1 |
| then a plain `PUT`, then `?acquire=S2` | 0, then 1 | a new key: 0, then 1 |

*Not recorded:* a session that ends by its TTL or by a check, and `delete-cas`, `delete-tree` on a held key.

**Prepared queries**

| Request | Answer |
|---|---|
| `GET /v1/query/`, `/v1/query/a/b`, `/v1/query/<id>/`, `/v1/query/<id>/execute/` | 500 `failed prepared query lookup: index error: UUID must be 36 characters`: the ID is the rest of the path |
| `PUT` and `DELETE /v1/query/` | 500 `Prepared Query lookup failed: failed prepared query lookup: index error: UUID must be 36 characters` |
| `GET /v1/query/a/b/execute`, `/v1/query/a/b/explain`, `/v1/query/execute`, `/v1/query/explain` | 404 `Query not found` |
| `GET /v1/query/<id>%2Fexecute` | executes the query |
| `OPTIONS /v1/query`; on `/v1/query/`, `/v1/query/<id>`; on `execute`, `explain` | 200, `Allow` `OPTIONS,GET,POST`, empty body; `OPTIONS,GET,PUT,DELETE`, body `{}`; `OPTIONS,GET`, body `{}` |
| a wrong method on `/v1/query/`, `/v1/query/<id>`; on `execute`, `explain` | 405, **`Allow` without `OPTIONS`**: `GET,PUT,DELETE`; `GET` |
| a wrong method on `/v1/query` | 405, `Allow: OPTIONS,GET,POST` |

| Parameter of `execute` | Result |
|---|---|
| `limit=` (empty), `0`, `-1` | no limit |
| `limit=%2B1` | 1 |
| `limit=1.5`; above 64 bits | 500 `Bad limit: strconv.Atoi: parsing "1.5": invalid syntax`; `... value out of range` |
| `connect=true` | only Connect-capable instances |
| `connect`, `connect=`, `connect=false`, `connect=0` | nothing: a query stored with `Connect` true stays so, `connect=false` does not switch it off |
| `connect=x` | 500 `Error parsing 'connect' value: strconv.ParseBool: parsing "x": invalid syntax` |
| `near=none` (unknown node) | all instances |

**A check whose `Node` differs from the request's in case only** is accepted by `catalog/register` (`case1` and `CASE1`; also with `Checks`, and with `ä` and `Ä`), and **the check is stored with its own spelling**. A space at the end is a difference: 500 `Node 'case4 ' for check 'c' doesn't match register request node 'case4'`. A registration of `CASE1` after `case1` changes the same node, name included. A transaction finds the node in another case, and its check keeps the spelling sent.

### 9.25 Regular expressions in `?filter=` [`w13`]

``Output matches `...` `` on `/v1/health/state/any`, against eleven checks whose `Output` is `a`, `_`, `5`, `é`, `٣` (U+0663), a space, a no-break space (U+00A0), a vertical tab (U+000B), `K` (Kelvin sign, U+212A), `k` and `éa`. All eleven are stored as sent.

**`\w`, `\d`, `\s`, `\b` and `[[:alpha:]]` know ASCII only; `\pL`, `.` and `(?i)` know Unicode.** The vertical tab is not in `\s`.

| Expression | Matches |
|---|---|
| `^\w$`, `^[\w]$` | `a`, `_`, `5`, `k` |
| `^\W$`, `^[^\w]$` | `é`, U+0663, space, U+00A0, U+000B, U+212A |
| `^\d$` | `5` |
| `^\D$` | all one-character outputs but `5` |
| `^\s$` | the space only |
| `^\S$` | all one-character outputs but the space |
| `^[\d_]$` | `_`, `5` |
| `\ba` | `a`, `éa` (`é` is no word character, so there is a boundary after it) |
| `\Ba` | none |
| `(?i)^k$` | `k`, U+212A |
| `^[[:alpha:]]$` | `a`, `k` |
| `^\pL$` | `a`, `é`, U+212A, `k` |
| `^.$` | all but `éa` |
| `^[[]$`; `^[a[]$` | none; `a` (both compile: a `[` in a class is a plain character) |
| `\Qa.b\E` | none (compiles) |
| `(?P<x>a)`, `(?<x>a)` | `a`, `éa` |
| `\z` | all eleven |
| `a{1000}`, `(a{10}){100}` | none (compile) |

An expression that does not compile is **500** `Failed to create boolean expression evaluator: Failed to compile regular expression "<expression>": error parsing regexp: <reason>`. The expression between the double quotes has its backslashes doubled (`"\\C"`), the part in the reason has not:

| Expression | Reason |
|---|---|
| `a{1001}` | ``invalid repeat count: `{1001}` `` |
| `(a{100}){100}`, `(a{11}){100}` | ``invalid repeat count: `{100}` ``: nested counts are multiplied, and 1000 is the most |
| `\C`, `\Z` | ``invalid escape sequence: `\C` ``, ``... `\Z` `` |
| `a(` | ``missing closing ): `a(` `` |

### 9.26 Snapshot, operator, agent and internal routes [`w23`, `w23-restore`, `w23-dead`]

Three servers; `s1` leads and `s2` follows. The restores had a cluster of their own.

**Parameters.** "Ignored" is the same answer as without the parameter; for `raft/peer` and `transfer-leader` that was the 500 for `id=nope`, which comes from behind the checks.

| Route | `ns=x`, `ns=default` | `partition=x`, `partition=default` | `index=abc`, `wait=abc`, `max_stale=abc`, `Cache-Control: max-age=abc` | `stale&consistent` | `dc=nope` |
|---|---|---|---|---|---|
| `GET /v1/snapshot` | **ignored** | **ignored** | **ignored** | **200**, `stale` counts | 500 |
| `PUT /v1/snapshot` | **ignored**, restored | **ignored**, restored | ignored, restored | 500, as `stale` | 500, nothing restored |
| `DELETE /v1/operator/raft/peer` | **ignored** | **ignored** | ignored | ignored | 500 (after the 400 for a missing `id` and `address`) |
| `POST /v1/operator/raft/transfer-leader` | **ignored** | **400** | ignored | ignored | **ignored** |
| `GET /v1/agent/members` | **ignored** | **400** | ignored | ignored | ignored |
| `GET /v1/agent/self`, `GET /v1/agent/host` | **ignored** | **ignored** | ignored | ignored | ignored |
| `PUT /v1/internal/service-virtual-ip` | 400 | 400 | ignored | ignored | ignored |

The 400 has the text of 3.3 (`Invalid query parameter: "partition" - Partitions are a Consul Enterprise feature`), the 500 is `No path to datacenter`. Empty `ns=` and `partition=` are ignored everywhere here. `GET /v1/snapshot` was asked on the leader and on the follower, `PUT` too.

**`PUT /v1/snapshot?stale`** is **500 `stale not allowed for restore`**, on the leader and on a follower, whatever the value (`stale=false`), also with `consistent`; nothing is restored. `max_stale=1s`, `consistent` and `cached` are ignored.

**Archives that are none.** 500, `text/plain; charset=utf-8`, no `X-Consul-*` header but the ACL one, nothing restored. The same text on the leader, on a follower and as `Error` on `0x05` at the leader:

| Body | Text |
|---|---|
| empty | `failed to decompress snapshot: EOF` |
| 1 and 9 bytes (`x` or zeros), `1f 8b` alone | `failed to decompress snapshot: unexpected EOF` |
| 10, 11, 100 and 1000 bytes (`x` or zeros) | `failed to decompress snapshot: gzip: invalid header` |
| an archive cut after 10 or 100 bytes; gzip of 100 bytes `x` | `failed to read snapshot file: failed reading snapshot: unexpected EOF` |
| an archive cut in the middle (inside `state.bin`) | `failed to read snapshot file: failed to read or write snapshot data: unexpected EOF` |
| an archive without its last byte, or without its last 8 (the gzip trailer) | `unexpected EOF` |
| a wrong CRC in the gzip trailer | `gzip: invalid checksum` |
| gzip of 1024 bytes `x` | `failed to read snapshot file: failed reading snapshot: archive/tar: invalid tar header` |
| a wrong sum of a file, a changed byte in it, or the file missing | `failed to read snapshot file: failed checking integrity of snapshot: hash check failed for "state.bin"` (or `"meta.json"`) |
| `SHA256SUMS` missing, or without the line of a file | `failed to read snapshot file: failed checking integrity of snapshot: file missing for "meta.json"` (or `"state.bin"`) |
| one more file `x` in the tar | `failed to read snapshot file: unexpected file "x" in snapshot` |
| a whole archive and one more byte | `unexpected EOF` |
| a whole archive and 100 more bytes `x` | `gzip: invalid header` |
| a whole archive twice | `15360 unread uncompressed bytes remain` (the size of the second tar) |

- If both files are at fault, either may be named: it varied between requests for the gzip of nothing and for the missing `SHA256SUMS`.
- A changed byte in the middle of the gzip gave `archive/tar: invalid tar header` in one run and `hash check failed for "state.bin"` in the other: it depends on what the byte unpacks to.

**A body that ends early** (short `Content-Length`, no last chunk, a bad chunk size), sent with a half-close, a reset, or a close after 5 s:

| What arrived | On the leader | On a follower |
|---|---|---|
| less than a whole archive (none, half, all but one byte) | 500 with the text of the table above, not restored | 500 `failed to copy snapshot in: readfrom tcp <follower>:<port>-><leader>:8300: unexpected EOF`, not restored |
| **the whole archive, then the end** (1 or 10 bytes less than announced, or no last chunk) | 500 `unexpected EOF`, **not restored** | the same 500, but **the archive is restored** |
| the whole archive in a chunk, then the chunk size `zz` | 500 `invalid byte in chunk length`, not restored | 500 `failed to copy snapshot in: ...: invalid byte in chunk length`, **restored** |
| the whole archive in a chunk, then 5 bytes of a chunk of 10 | 500 `unexpected EOF`, not restored | 500 as above, not restored |

- A follower does so after a reset and a close too, where nobody gets the answer. As long as the connection is open and the body not complete there is no answer and no restore (watched for 5 s). *Reading:* the follower sends the body on while it reads it, and the leader takes the end of that connection as the end of the archive (`rpc.md` section 6). An implementation should not copy this.
- With an answer the server closes the connection; `Connection: close` is only in the answers to chunked bodies. A whole chunked archive is restored, 200.

**A failed `GET /v1/snapshot`** (`dc=nope`, no leader) has no `X-Consul-Index`, `-Knownleader`, `-Lastcontact` or `-Query-Backend`: `Content-Type: text/plain; charset=utf-8`, `Content-Length`, `Vary` and the ACL header.

**Without a leader** (two of three servers killed; the one left had led, and in a second part had followed):

| Request | Answer |
|---|---|
| `GET /v1/snapshot`, also with `consistent`; `PUT /v1/snapshot` with a good archive, an empty body, 100 bytes `x` | 500 `No cluster leader` **within a second**; before the archive is judged |
| `GET /v1/snapshot?stale` | **200 with an archive**, `X-Consul-Knownleader: false`, `X-Consul-Lastcontact` the age |
| `PUT /v1/snapshot?stale`; `GET /v1/snapshot?dc=nope` | `stale not allowed for restore`; `No path to datacenter` |
| `GET /v1/kv/a`, `raft/configuration`, `transfer-leader`, `raft/peer`, autopilot `configuration` (`GET`, `PUT`), `health` and `state` | 500 `No cluster leader` after 7 to 19 s (four samples of each) |

**`PUT /v1/operator/autopilot/configuration`**

- **Order:** the size (413), the JSON with types, unknown keys and durations (400), `cas` (400), the datacenter (500). `?cas=` (empty) is 400 `Error parsing cas value: strconv.ParseUint: parsing "": invalid syntax`.
- The answer of the `GET` can be sent back. `CreateIndex` and `ModifyIndex` are read (a string is 400, `... Go struct field AutopilotConfiguration.CreateIndex of type uint64`) and have no effect: `CreateIndex` stays, `ModifyIndex` is that of the write, and only `?cas=` compares.
- **The body `null` is `{}`**: 200 `true`, every field gets its default. What stands behind the first value is not read (`null null`, `{} x`: 200). An empty body is 400 `Error parsing autopilot config: EOF`; `[]`, `""`, `1`, `true` are type errors. `"MaxTrailingLogs":null` and `"CleanupDeadServers":null` give the default, **`"LastContactThreshold":null` gives `0s`**.

**`raft/peer` and `transfer-leader`**

| Request | Answer |
|---|---|
| `raft/peer?id=`, `?id` | **500 `id "" was not found in the Raft configuration`** |
| `raft/peer?address=` | 500 `address "" was not found in the Raft configuration` |
| `raft/peer?id=&address=`, `?id=nope&address=`, `?id=&address=192.0.2.1:8300` | 400 `Must specify only one of ?id or ?address` |
| `transfer-leader?id=`, `?id` | as without `id`: 200 `{"Success":true}`, another server leads |
| `transfer-leader?id=%20` | 500 `Could not find address for server id  ` (the space is the ID) |
| `transfer-leader?address=192.0.2.1:8300` | `address` is ignored: 200 |

So an empty `id` or `address` counts as given on `raft/peer`.

**`GET /v1/agent/members`** on a server

- **`?segment=x` is 500 `Network segments are not supported in this version of Consul`**, before the filter. With `wan=1` it is 400 `Cannot provide a segment with wan=true`. `segment=` and `segment=_all` are the usual list.
- **`?wan` without a value, and `?wan=`, are the LAN list.** Any value gives the WAN pool: `1`, `true`, `x`, and also `0` and `false`.
- `?filter=` works on the WAN pool: `Name == "server-1.unsu-ref"` finds one member there, `Name == "server-1"` none (`[]`). `filter=` is no filter.

**`GET /v1/agent/host`**, names and types (values are not recorded). `i` is an integer, `f` a number with a point, `s` a string:

- `CollectionTime` `i`: nanoseconds since 1970. `Errors` `null`.
- `Memory`: `usedPercent` `f`; `i`: `total`, `available`, `used`, `free`, `active`, `inactive`, `wired`, `laundry`, `buffers`, `cached`, `writeBack`, `dirty`, `writeBackTmp`, `shared`, `slab`, `sreclaimable`, `sunreclaim`, `pageTables`, `swapCached`, `commitLimit`, `committedAS`, `highTotal`, `highFree`, `lowTotal`, `lowFree`, `swapTotal`, `swapFree`, `mapped`, `vmallocTotal`, `vmallocUsed`, `vmallocChunk`, `hugePagesTotal`, `hugePagesFree`, `hugePagesRsvd`, `hugePagesSurp`, `hugePageSize`, `anonHugePages`.
- `CPU`, a list: `cpu`, `stepping`, `cores`, `mhz`, `cacheSize` `i`; `vendorId`, `family`, `model`, `physicalId`, `coreId`, `modelName`, `microcode` `s`; `flags` a list of `s`. (Whole numbers have no point here, so `mhz` may be a float.)
- `Host`: `uptime`, `bootTime`, `procs` `i`; the others `s`.
- `Disk`: `usedPercent`, `inodesUsedPercent` `f`; `path`, `fstype` `s`; the others `i`.

**`OptimisticFailureTolerance`** equals `FailureTolerance` at every change that was seen (`CleanupDeadServers` false; `server.md` 9.2 has the same with non-voters):

| Voters | Dead | Both values | `Healthy`, status of `health` |
|---|---|---|---|
| 3 | 0 | 1 | true, 200 |
| 3 | 1 | 0 | false, 429 |
| 5 | 0 | 2 | true, 200 |
| 5 | 1 | 1 | false, 429 |
| 5 | 2 | 0 | false, 429 |
| 3, after `CleanupDeadServers` true had removed the two dead | 0 | 1 | true, 200 |
