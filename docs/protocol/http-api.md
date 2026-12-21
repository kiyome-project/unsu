# HTTP API core

Status: Phase 1 M2, 2026-12-21 (sections 6 and 7 and the Phase 1 rows of section 1 are new; sections 1 to 5 keep their Phase 0 text of 2026-12-20 apart from the marked updates). Covers the status, agent, catalog, health, KV, session and transaction routes plus the conventions every route shares (Phase 0), and the coordinate, prepared query, operator Raft and Autopilot, snapshot, agent self/members/host routes and the `near` and `node-meta` parameters (Phase 1 M2). Other route groups (ACL, config entries, connect, event, peering, discovery chain, ...) follow in the same form: scenario, recording, then this document. Gaps are marked *open*.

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
| `fixtures/wire/rpc/consul-2.1.1/snapshot.snap` | observed (project fixture, reference binary) | Input of the restore step in `snapshot` |

No Consul source was read for this document, in Phase 0 or in Phase 1 M2: not the MPL `api/` package at v2.1.1, not v1.16.1 `agent/structs`, and nothing else. `docs/protocol/licenses.md` lists what is allowed. Field sets, names and values are in the recordings; they are the reference for `compat-api` (spec 04 section 1, API-001 to API-004, API-006, BQ-1, BQ-2). This document records the conventions they share and the behaviour that is easy to get wrong.

## 2. Recording procedure

- `fixtures/api/record.sh [OUTDIR] [SCENARIO.toml ...]` takes the `reference` profile down (`-v`) and up before **each** scenario, waits with `devenv/reference/ready.sh` and records through the cluster's internal network `unsu_ref` (`http://10.89.240.31:8500`, the client agent's static address; no name is looked up). The datacenter is `unsu-ref`: three servers (`server-1` to `server-3`) and the client agent `client-1`, which every request goes through. No ACLs, TLS or gossip encryption.
- `ready.sh` now also waits for four passing `serfHealth` checks. Without that, a session created in the first seconds failed with `Missing check 'serfHealth' registration` (500); seen during recording runs, not held by any recording.
- Every scenario was recorded twice (second run into `/cache/target/rec2`) and compared with `./dev cargo xtask fixtures diff`: all ten are equal. The Phase 1 M2 scenarios were recorded twice on 2026-12-21 (into `target/rec-a` and `target/rec-b` of the worktree) and are equal as well; the committed recordings are the first run's.
- Normalisation, per scenario (reasons in the scenario comments):

| Rule | Where | Why |
|---|---|---|
| `index_keys` (`CreateIndex`, `ModifyIndex`, `LockIndex`, `x-consul-index`) become `<index:N>` by rank | `catalog`, `health`, `kv`, `session`, `txn`, `conventions` | Raft indexes depend on startup. A scenario stays rank-stable only if no startup-dependent index is in it, so node lists are filtered to the scenario's own nodes (`?filter=Node matches "ext-.*"`) and all data is in the scenario's own namespace (`ext-*` nodes, `app/`, `t/`, `conv/` keys). |
| UUIDs become `<uuid:N>` by first appearance | all | Session IDs, node IDs |
| `volatile_patterns = ['(rpc error making call: )+']` | `catalog`, `kv`, `session` | A forwarded RPC error is prefixed once or twice, depending on the server the client agent picked (`rpc error making call: Must provide node` or the same with the prefix doubled). |
| `volatile_keys = ["Index"]` | `txn` | The request carries a captured index in `check-index`, `cas` and `delete-cas`, and the answer's own `Index` differs. |
| `volatile_keys = ["x-consul-lastcontact"]` | `conventions` | Milliseconds since the serving server last heard from the leader; 0 on leader reads and 17 to 50 on stale and cached ones (seen with curl, not in the fixture, which masks it). |
| `volatile_keys` `DebugConfig`, `Coord`, `Stats` and the member identity keys | `agent-node` | The resolved configuration is machine specific (config is `docs/protocol/config.md`'s subject), coordinates and statistics are measured values. |
| `addresses`, `volatile_patterns` for bare IPs | `status`, `agent-node`, `conventions` | Compose network addresses |

- Steps that depend on replication wait for it: a `?stale` read can reach a server that has not applied the write yet and answer 404, so those steps repeat until the value is present and record the last answer.
- Blocking reads use captured indexes (`path_template` keeps the template in the recording). A blocking read that is *woken* by a concurrent write cannot be recorded: the recorder is sequential. Recorded blocking reads are the ones that return at once (index in the past) or that time out unchanged (index current, `wait=1s`). The wake-up behaviour in 3.4 comes from curl sessions.

## 3. Observed conventions (Consul 2.1.1, scenario `conventions`)

### 3.1 Responses

- **Content types.** JSON bodies are `application/json`. Writes whose body is empty (`PUT /v1/agent/service/register`, `/v1/agent/check/*`, `/v1/agent/maintenance`, `OPTIONS`) answer `application/json; charset=utf-8` with `Content-Length: 0`. `?raw` on KV answers `text/plain; charset=utf-8`; `?format=text` on agent health answers `text/plain`. Every error is `text/plain; charset=utf-8`, except the 409 of `PUT /v1/txn` (JSON, `application/json; charset=utf-8`).
- **Always present** (except on unknown paths, see 3.6): `Vary: Accept-Encoding` and `X-Consul-Default-ACL-Policy: allow` (the ACL default policy of this cluster, present although ACLs are off; wire casing *open*: the recordings keep lowercase header names).
- **Read endpoints that go through the server** (catalog, health, KV, session) carry `X-Consul-Index`, `X-Consul-KnownLeader: true`, `X-Consul-LastContact` and `X-Consul-Query-Backend: blocking-query`. Catalog and health reads add `X-Consul-Effective-Consistency` (`leader` by default, `consistent` or `stale` as requested). KV and session reads do not send it. Writes carry none of these headers. Agent-local reads (`/v1/agent/*`) carry none either.
- **A 404 on a KV read** has no `Content-Type`, an empty body, and still carries `X-Consul-Index`, `X-Consul-KnownLeader` and `X-Consul-Query-Backend` (the index is the table's current index, so a client can block on a missing key).
- **Gzip:** the `gzip` and `gzip-error` steps send `Accept-Encoding: gzip` and the bodies decode as plain JSON and text; the recorder's HTTP client decodes transparently and drops `Content-Encoding`, so whether and when the reference compresses is *open* (as are deflate and q-values).
- **`?pretty`** indents with 4 spaces and ends the body with a newline (`["unsu-ref"]` becomes `[\n    "unsu-ref"\n]\n`). Field order in the formatted body is the server's struct order (`LockIndex, Key, Flags, Value, CreateIndex, ModifyIndex` for a KV entry), not alphabetical; recordings sort keys, so the order is visible only in the `pretty` step's raw text.
- **JSON bodies** use PascalCase keys with the casing of the reference (`ServiceAI`, `ServiceSocketPath`, `TaggedAddresses`). Empty maps and lists are not omitted: `Meta: null` and `Tags: null` appear on catalog data registered without them, `{}` on agent-local data, `[]` for an empty result list. A KV entry with an empty value has `"Value": null`. Durations in session bodies are nanoseconds (`LockDelay: 15000000000`) but strings in the TTL (`"60s"`); in `/v1/agent/health/service/*` check definitions they are strings (`"0s"`).

### 3.2 Consistency modes

| Request | Observed |
|---|---|
| default | `X-Consul-Effective-Consistency: leader` |
| `?stale` | `X-Consul-Effective-Consistency: stale`, `X-Consul-LastContact` is the contact age (17 to 50 ms seen with curl, not in the fixture). A stale read right after a write can miss it (404) because it may be answered by a server that has not applied the entry. `?max_stale=10s` is accepted. |
| `?consistent` | `X-Consul-Effective-Consistency: consistent`, `X-Consul-LastContact: 0` (seen with curl, not in the fixture) |
| `?cached` | Only on routes served by the agent cache (catalog and health reads; KV is not cached and sends no `X-Cache`). First request `X-Cache: MISS`, then `X-Cache: HIT` with an `Age` header (`0`). `Cache-Control: max-age=60` on the request also gives a HIT. `X-Consul-Effective-Consistency` stays `leader`. |
| `?stale&consistent` | 400 `Cannot specify ?stale with ?consistent, conflicting semantics.` |
| `?cached&consistent` | 400 `Cannot specify ?cached with ?consistent, conflicting semantics.` |

### 3.3 Query parameters on every read

- `?dc=unsu-ref` is accepted; an unknown datacenter is 500 `rpc error making call: No path to datacenter` (also on `/v1/status/leader`). On `/v1/catalog/nodes` the failure still carries `X-Consul-Index: 1`, `X-Consul-KnownLeader: false`.
- `?peer=` is accepted and ignored (200). `?ns=` and `?partition=` are 400 with `Invalid query parameter: "ns" - Namespaces are a Consul Enterprise feature` and `Invalid query parameter: "partition" - Partitions are a Consul Enterprise feature`.
- Tokens: `X-Consul-Token`, `Authorization: Bearer` and `?token=` are all accepted with ACLs off (any value).
- `?filter=` (go-bexpr): an unknown selector is **500** `Failed to create boolean expression evaluator: Selector "Nope" is not valid`; a syntax error is 500 with the parser's position text (`1:1 (0): no match found, expected: "(", ...`). Both were recorded on `/v1/agent/services` (agent-local, no RPC prefix) and, for the selector, `/v1/catalog/nodes` (with the doubled or single `rpc error making call: ` prefix).

### 3.4 Blocking queries (BQ-1, BQ-2)

Recorded (scenario `conventions`, `kv`):

- `?index=0` returns at once with the current index. An index in the past returns at once. A current index with `wait=1s` (or `300ms`) returns after the wait with the same body and index. Units of `wait` are Go duration strings.
- `?index=abc` is 400 `Invalid index`; `?wait=abc` is 400 `Invalid wait time` (plain text, with the `Vary` and ACL headers).
- Indexes are per table, per prefix: a read of `app/a` answers `X-Consul-Index` equal to that key's `ModifyIndex`, a recursive or `keys` read answers the highest index of the prefix, and a missing key or prefix answers the table's index (also for a deleted key, so a delete is observable).

Observed in curl sessions (2026-12-20, wall-clock times, one run each):

- A write to a **different** key does not wake a blocking read of `app/a`: it returned after the full `wait=3s` (3.07 s) with the unchanged index. A write to the **same** key woke it after 0.53 s with the new index.
- A KV write does not wake a blocking read of `/v1/catalog/services` (full `wait=2s`, unchanged index).
- An index **ahead** of the current one (`index=current+1000`, `wait=2s`) blocks for the wait and returns the current index (not the one asked for).
- A table never written answers index `1` (`/v1/session/list` on a fresh cluster; `/v1/kv/<missing>` before the first write).
- Hash-based blocking (BQ-3): `GET /v1/agent/service/:id` answers `X-Consul-ContentHash` and the same value as `ContentHash` in the body (16 hex digits). `?hash=<value>&wait=2s` blocks for the wait while the service is unchanged (2.07 s) and returns after a re-registration with a changed definition in 0.54 s, with the new hash (`2cf7b5d20cb2d8a6` for the service `{ID: h1, Name: h}`; `d41dc4cd11932a65` after setting `Port: 9`).
- *Open:* the default wait (5 minutes), the maximum (10 minutes) and the jitter (`wait/16`) were not measured; the 3.07 s against a 3 s wait is consistent with a small positive jitter. Index going backwards after a snapshot restore (BQ-2) needs a restore scenario. `X-Consul-Query-Backend: streaming` (BQ-4) was **not** seen: `GET /v1/health/service/consul` and its `?stale` variant on the client agent answer `blocking-query`.

### 3.5 Methods

- A wrong method is 405, `text/plain`, body `method PUT not allowed`, with an `Allow` header listing the route's methods (`OPTIONS,GET` for `/v1/status/leader`, `OPTIONS,GET,PUT,DELETE` for KV). The same holds for `HEAD` (405, no body).
- `OPTIONS` is 200 with an empty body, `Content-Type: application/json; charset=utf-8` and the `Allow` header.

### 3.6 Unknown paths

- `/v1/nope`, `/v1/`, `/v1/status/leader/` (trailing slash): 404 `text/plain; charset=utf-8`, body `Invalid URL path: not a recognized HTTP API endpoint\n`. These carry **no** `Vary` or ACL header.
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
| `PUT /v1/txn` with a failing operation | 409 | `{"Results":null,"Errors":[{"OpIndex":1,"What":"failed to set key \"t/a\", index is stale"}]}` |

`PUT /v1/txn` answers 409 with the same shape for an unknown verb (`unknown KV operation: frobnicate`), a `get` of a missing key (`key "t/none" doesn't exist`) and a check that names a service registered earlier in the same transaction (`unknown service ID "svc1" for check ID "chk1"`). Some of these 409 bodies also carry the query metadata (`Index`, `LastContact`, `KnownLeader`, `ConsistencyLevel`, `NotModified`, `Backend`, `ResultsFilteredByACLs`) and the `X-Consul-KnownLeader` header; others do not (compare `rollback` with `get-missing-key-in-txn` in `txn.json`). A successful empty transaction (`[]`) carries the metadata too. *Open:* which 409 bodies carry the metadata depends on the failing step's path and was not reduced to a rule.

## 4. Per-group notes

Field sets are in the recordings; only behaviour is listed.

### 4.1 Status (`status`)

`GET /v1/status/leader` is a JSON string `"ip:8300"` (leader's server RPC address); `GET /v1/status/peers` a list of the three servers' addresses. No index headers. `?dc=unsu-ref` works, an unknown `dc` is the 500 above, `PUT` is 405. `members` and `catalog-nodes` steps from M3 are kept.

### 4.2 Agent (`agent-node`, `agent`)

- `GET /v1/agent/self` has the top-level keys `Config`, `DebugConfig`, `Coord`, `Member`, `Stats`, `Meta`, `xDS`. `Config` holds `Datacenter`, `PrimaryDatacenter`, `NodeName`, `NodeID`, `Revision`, `Server`, `Version`, `BuildDate`, `BindAddr`. `Meta` has `consul-network-segment` and `consul-version`; `xDS` lists `SupportedProxies` (`envoy` versions) and ports. `DebugConfig` and `Stats` are not recorded (*open*, config is `config.md`'s area).
- `GET /v1/agent/members` lists the LAN members (4), each with `Name, Addr, Port, Tags, Status, ProtocolMin/Max/Cur, DelegateMin/Max/Cur`; `Status` 1 is alive. Order varies between runs. `?wan=true` on a client agent answers `null`. `POST` is 405.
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

### 4.4 Health (`health`)

- `/v1/health/node/:node` and `/v1/health/checks/:service` are lists of check objects (`Node, CheckID, Name, Status, Notes, Output, ServiceID, ServiceName, ServiceTags, Type, Interval, Timeout, ExposedPort, Definition, CreateIndex, ModifyIndex`). Unknown node or service: 200 `[]`.
- `/v1/health/service/:service` is a list of `{Node, Service, Checks}`; `Checks` holds the service's checks **and** the node's checks (`ServiceID: ""`). `?passing` keeps only instances whose checks all pass: with a warning node check on `ext-1` and a critical check on `ext-2` the answer was `[]`. `?tag=` and `?filter=Service.Port == 8080` work.
- `/v1/health/state/:state` for `any`, `passing`, `warning`, `critical`; the filter above keeps the cluster's own `serfHealth` checks out of the recording. An unknown state (`bogus`) is 200 `[]`, not 400.

### 4.5 KV (`kv`)

- `GET /v1/kv/:key` is a one-element list `{LockIndex, Key, Flags, Value (base64), CreateIndex, ModifyIndex}` (plus `Session` while locked). `?raw` is the value bytes as `text/plain`. A missing key is 404, empty body. `?recurse` lists the prefix (404 when empty), `?keys` lists key names (with `?separator=/` the child "directories" are folded: `app/sub/`).
- `PUT` answers `true` or `false` (JSON); the RPC `KVS.Apply` reply for set and delete is `false` (`rpc.md` section 5), so the HTTP layer does not pass the RPC bool through. `?flags=` sets `Flags`. `?cas=N` writes only if `ModifyIndex == N`, `?cas=0` only if the key is absent; a failed CAS is 200 `false`. `DELETE` answers `true` also for a missing key; `DELETE ?cas=` with a wrong index answers `false`; `?recurse` deletes the prefix.
- Sessions: `?acquire=<sid>` answers `true` and sets `Session`, increments `LockIndex`; `LockIndex` becomes 1 on the first acquire; the same session acquiring again is `true` and leaves it at 1; another session gets `false`; `?release=<sid>` by a different session is `false`, by the holder `true` (the value is updated, `Session` removed, `LockIndex` kept); acquiring again after a release makes `LockIndex` 2. Destroying a session with behaviour `release` keeps the key and removes `Session`. An unknown session ID is the 500 above. (`LockIndex` is an index key in these recordings, so its rank equals its value only because 1 and 2 are the lowest numbers present.)
- *Open:* `?acquire` on a key that is already locked by another session with a non-zero `LockDelay` was not recorded (all sessions here use `LockDelay: 0s`); `Behavior: delete` on destroy is covered only by `session`, not by a held key.

### 4.6 Session (`session`)

- `PUT /v1/session/create` answers `{"ID": "<uuid>"}`. Defaults (empty body): `Behavior: release`, `LockDelay: 15000000000`, `Name: ""`, `TTL: ""`, `Node` = the agent's node, `NodeChecks: ["serfHealth"]`, `ServiceChecks: null`. A full body sets `Name`, `Node`, `Behavior`, `TTL` (min 10 s), `LockDelay` (a string such as `"5s"` in, nanoseconds out), `Checks`.
- `info/:id`, `list` and `node/:node` answer lists of session objects (`ID, Name, Node, LockDelay, Behavior, TTL, NodeChecks, ServiceChecks, CreateIndex, ModifyIndex`), all with index headers. Unknown ID or node: 200 `[]`. Several sessions are listed in the order of their random IDs, so a list is recorded with one session alive.
- `renew/:id` answers the session as a one-element list (also for a session without TTL); unknown is 404.
- `destroy/:id` answers `true`, also for an unknown or already destroyed ID.
- *Open:* TTL expiry (session invalidation after 2x TTL) and the effect of a failing health check were not recorded.

### 4.7 Transaction (`txn`)

- `PUT /v1/txn` takes a list of `{"KV": {...}}`, `{"Node": {...}}`, `{"Service": {...}}` and `{"Check": {...}}` operations (the public txn page documents a limit of 64 operations per request; not probed against the reference, *open*). KV verbs recorded: `set`, `get`, `get-tree`, `cas`, `check-index`, `check-not-exists`, `delete`, `delete-tree`, `delete-cas`, `lock`, `unlock`. Node, service and check: `set`, `get`, `delete`.
- Success: 200 `{"Results": [...], "Errors": null}`. A `set` result returns the entry with `Value: null`; `get` returns it with the value. `Results` of a delete-only transaction is `[]`.
- Failure: 409 `{"Results": null, "Errors": [{"OpIndex": n, "What": "..."}]}`; **nothing is applied** (a `set` earlier in the failing list left no key). Messages include `failed to set key "t/a", index is stale`, `failed to delete key "t/a", index is stale`, `failed index check for key "t/b", current modify index N != M`.
- Service delete needs the service name as well (`Must provide service name (Service.Service) when service ID is provided`, 409 `OpIndex 1`).
- Value must be valid base64 (400 otherwise); `GET /v1/txn` is 405.

## 5. Open items

- *open:* `agent/self` `DebugConfig` (masked in `agent-node` and `agent-self`; config is `config.md`'s area); `agent/metrics`, `agent/monitor`, `agent/reload`, `agent/join`/`leave`/`force-leave`, `agent/token/*` and the `agent/connect/*` routes.
- *open:* Blocking-query defaults (wait 5 min, max 10 min, jitter), hash blocking on health-by-service and index regression after a snapshot restore (BQ-2, BQ-3 beyond `agent/service`); streaming backend (BQ-4), which the client agent did not use.
- *open:* A woken blocking query as a fixture. The recorder is sequential; a concurrent writer step in `kiyome-xtask` would be needed.
- *open:* `X-Consul-Results-Filtered-By-ACLs`, `X-Consul-Default-ACL-Policy` with `acl.default_policy = deny`, and every ACL-gated response: the reference has no ACLs.
- *open:* Warning (429) status of agent health, gzip q-values and deflate, `Content-Length` versus chunked encoding (the recordings do not keep it).
- *open:* `?dc=` against a second datacenter, `connect` and `ingress` health routes, `/v1/catalog/gateway-services` and the `catalog` Connect variants. (`?near=` and `?node-meta=` on catalog and health: section 7.7.)
- *Open:* the status and body of `PUT /v1/coordinate/update` without `Coord` are unknown, because the reference process crashes instead of answering. Implementers answer an error and stay up; the exact status and text are not specified here. (section 7.1)
- *open:* Events, config entries, ACLs, peering, the remaining operator routes (`keyring`, `usage`, `utilization`, `autopilot/state` on a cluster with non-voters), `/v1/snapshot` under ACLs, and the internal and UI routes (API-010) are separate documents. Prepared queries, coordinates, operator Raft and Autopilot and the snapshot are section 7.
- *open:* 409 metadata fields in txn errors (3.7).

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
- **Read, update and delete take an ID, not a name:** `GET /v1/query/q1` is 500 `failed prepared query lookup: index error: UUID must be 36 characters` (it carries `X-Consul-KnownLeader: false`); an unknown full-length ID is 404 `Query not found`. Update of an unknown ID is 500 `Cannot modify non-existent prepared query: '<id>'` (also delete a second time); of a name 500 `Prepared Query lookup failed: failed prepared query lookup: index error: UUID must be 36 characters`.
- Validation (all 500 unless noted): no `Name`, `Template` or `Session` `Invalid prepared query: Must be bound to a session`; empty `Service.Service` `Invalid prepared query: Must provide a Service name to query`; `NearestN` below 0 `Invalid prepared query: Bad NearestN '-1', must be >= 0`; unknown `Session` `invalid session "<id>"` (as `raft apply failed: ...`); a name already used `name 'all' aliases an existing query name`; `Template.Type` other than `name_prefix_match` `failed compiling template: Bad Template.Type 'x'`; a bad `Regexp` `failed compiling template: Bad Regexp: error parsing regexp: ...`; a second template with an empty name `a query template with an empty name already exists`; malformed JSON 400 `Request decode failed: ...`; `PUT` or `DELETE` on `/v1/query` 405. A query bound to a session is deleted when the session is destroyed (the read is 404 `Query not found`).
- `GET /v1/query/:id-or-name/execute` answers `{Service, Nodes, DNS {TTL}, Datacenter, PeerName, Failovers, Index, LastContact, KnownLeader, ConsistencyLevel, NotModified, Backend, ResultsFilteredByACLs}`. `Index` is 1 in every answer seen and the header `X-Consul-Index` is 1 (not the catalog's index). `LastContact` is a duration in nanoseconds (masked). Each node is `{Node {ID, Node, Address, Datacenter, TaggedAddresses, Meta, CreateIndex, ModifyIndex}, Service {ID, Service, Tags, Address, Meta, Port, Weights, EnableTagOverride, Proxy, Connect, PeerName, CreateIndex, ModifyIndex}, Checks}`; `Checks` is `null` for a service without checks and holds the node's checks and the service's checks otherwise (all of them, also the ones named in `IgnoreCheckIDs`).
- Filtering (recorded): a critical check always removes an instance; `OnlyPassing` also removes warning ones; `IgnoreCheckIDs` takes the named checks out of that decision (the instance stays, with the check in `Checks`); `Tags` entries must all be present, a `!`-prefixed tag must be absent; `NodeMeta` and `ServiceMeta` must all match; `Connect` on the query or `?connect=true` keeps only Connect-capable instances (none here). `Failover.Datacenters` and `NearestN` naming datacenters that do not exist are skipped: the answer stays local, `Failovers` 0, no error (a second datacenter was not available, *open*). `DNS.TTL` is echoed in the answer.
- Order: without `near` the order of the nodes is not specified (see the open item below); every multi-node execution in the scenario therefore uses a `near`. With `near=<node>` (the `?near=` parameter of execute, or `Service.Near` in the stored query; both recorded, never both together) nodes are sorted by estimated distance from that node's coordinate: with the coordinates of `query` the order from `ext-3` is `ext-3, ext-1, ext-2` and from `ext-2` `ext-1, ext-3` (the third instance is critical and excluded). `?limit=n` cuts after sorting. `near=_agent` and `near=_ip` were not recorded: they depend on the client agent's own coordinate or the caller's address.
- Consistency: `?stale` gives `X-Consul-Effective-Consistency: stale` and `ConsistencyLevel: "stale"`; `?cached` gives `X-Cache: MISS` on the first request (3.2); `?dc=unknown` 500 `No path to datacenter`; `?limit=abc` 500 `Bad limit: strconv.Atoi: parsing "abc": invalid syntax` (no RPC prefix); unknown name 404 `Query not found` with `X-Consul-KnownLeader: false`; `PUT` on `execute` 405 `Allow: GET`.
- Templates (recorded): `Name` is a prefix, matched by longest prefix on execute and explain, after exact static names. `${name.full}` is the queried name, `${name.prefix}` the template's `Name`, `${name.suffix}` the rest, `${match(N)}` capture group N of `Regexp` against the **full** name (`match(0)` is the whole match; a group that did not match is empty). Expansion applies to string fields of `Service`, including each entry of `Tags`. `RemoveEmptyTags` drops tags that expand to the empty string: for `var-abc` the five tags expand to `abc, var-abc, var-, abc, var-abc`, for `var-` to `var-, var-, var-` (recorded). A name that matches the prefix but not the `Regexp` (`geo-web`, `geo-`) expands with empty captures: `Service` and the tags become `""` (recorded). A query whose `Name` is empty and which has a template matches every name (one allowed). A static query named like an expansion wins (`geo-web-v1` in `explain-static-over-template`).
- `GET /v1/query/:id-or-name/explain` answers `{Query, Index, LastContact, KnownLeader, ConsistencyLevel, NotModified, Backend, ResultsFilteredByACLs}`; `Query` is the stored query with the template expanded for the requested name (its `ID` and `Name` are the template's). A static query explains to itself.
- *Open:* whether the order without `near` is shuffled on every request (the first curl executions returned `ext-3, ext-1` against name order `ext-1, ext-3`, the same on each repeat; the public page says unknown `near` shuffles); which of `?near=` and `Service.Near` wins when both are given; failover to a real second datacenter (`Failovers` above 0), `Targets` and peers, `SamenessGroup`, ACL behaviour (`Token` hiding, `query:write`), `?near=_agent` and `_ip`, `Session` expiry by TTL, `?connect` on a mesh service, DNS use of a query (`dns.md` covers `*.query.consul` only through the existing recordings).

### 7.3 Operator Raft (`operator-raft`)

- `GET /v1/operator/raft/configuration` answers `{"Servers": [...], "Index": 0}` without index or consistency headers. Each entry is `{ID, Node, Address, Leader, ProtocolVersion, Voter, LastIndex}` (curl): `ID` the pinned node ID, `Address` `10.89.240.1x:8300`, `ProtocolVersion` the string `"3"`, `LastIndex` a number. The order is map order (differs between runs); `?stale` and `?dc=` behave as in 3.2 and 3.3. Recorded: `Index` and the masked list.
- `DELETE /v1/operator/raft/peer`: neither `?id` nor `?address` is 400 `Must specify either ?id with the server's ID or ?address with IP:port of peer to remove`; both is 400 `Must specify only one of ?id or ?address`; an unknown one is 500 `id "nope" was not found in the Raft configuration` (or `address "1.2.3.4:8300" ...`, RPC prefix once or twice). Success is 200 with an empty body (`application/json; charset=utf-8`). Removing a follower by `?address` dropped it from the configuration and left two voters, `FailureTolerance` 0, in the autopilot health, and `/v1/status/peers` with two entries (curl); the removal of a follower did not touch its serf membership in a check done after removing the leader (all four members stayed `alive`, curl). Removing the **leader** by `?id` answered 200, leadership moved to another server, and the removed server was still listed with `"Voter": false` (curl). Removing the same server again is 500 not-found in the follower case. Recorded: the errors, and one removal of `10.89.240.13:8300` as the last step (200; which server it was varies).
- `POST /v1/operator/raft/transfer-leader` without `id` answers 200 `{"Success": true}` (recorded) and a **different** server leads afterwards (curl); with `?id=<server ID>` of a follower the same, and that server leads (curl); `?id=` of the current leader is 500 `cannot transfer leadership to itself` (curl); an unknown `id` is 500 `Could not find address for server id nope` (recorded; no RPC prefix). `GET` and `PUT` are 405 with `Allow: OPTIONS,POST`.
- *Open:* `?stale` on `peer`, a removal of a non-voter, the ACL requirement (`operator:write`), the effect of a removal on a restarted server.

### 7.4 Operator Autopilot (`operator-autopilot`, `operator-autopilot-health`)

- `GET /v1/operator/autopilot/configuration` (no index or consistency headers): `{CleanupDeadServers: true, LastContactThreshold: "200ms", MaxTrailingLogs: 250, MinQuorum: 0, ServerStabilizationTime: "10s", RedundancyZoneTag: "", DisableUpgradeMigration: false, UpgradeVersionTag: "", CreateIndex, ModifyIndex}` on a fresh cluster (`CreateIndex` and `ModifyIndex` are 4 in curl: the configuration is written at bootstrap). Durations are strings.
- `PUT` answers `true`. A body that leaves a field out sets it to **its default** (recorded: `{"CleanupDeadServers": true}` after a custom configuration gave `200ms`, `250`, `0`, `10s`, `""`, `false`, `""`; `{}` gives `CleanupDeadServers: true`). `ModifyIndex` moves, `CreateIndex` stays.
- `?cas=<n>` writes only if `ModifyIndex == n`; otherwise the answer is 200 `false` and nothing changes (recorded: an old index, and `cas=0`). Without `cas` the write is unconditional. A non-number `cas` is 400 `Error parsing cas value: strconv.ParseUint: parsing "abc": invalid syntax`; a bad duration 400 `Error parsing autopilot config: time: invalid duration "xx"`; malformed JSON 400 `Error parsing autopilot config: invalid character 'x' looking for beginning of value`; unknown `dc` 500; `POST` 405 `Allow: OPTIONS,GET,PUT`.
- `GET /v1/operator/autopilot/health`: `{Healthy, FailureTolerance, Servers: [{ID, Name, Address, SerfStatus, Version, Leader, LastContact, LastTerm, LastIndex, Healthy, Voter, StableSince}]}` (curl); `LastContact` a duration string (`"73.649875ms"`, `"0s"`), `StableSince` an RFC 3339 time with whole seconds, `SerfStatus` `alive`, `Version` `2.1.1`. Healthy cluster: 200, `FailureTolerance` 1. **Unhealthy: 429** with the same body: right after start-up, before the servers have a log index, every entry has `Healthy: false`, `LastIndex: 1`, `Leader: false` for all, `FailureTolerance` 0 (seen by the recorder, which waits for 200; also seen once on a `?stale` read, which a follower had answered before it had caught up). Recorded: `Healthy`, `FailureTolerance`, errors; the list is masked.
- `GET /v1/operator/autopilot/state`: `{Healthy, FailureTolerance, OptimisticFailureTolerance, Servers: {"<node ID>": {ID, Name, Address, NodeStatus, Version, LastContact, LastTerm, LastIndex, Healthy, StableSince, ReadReplica, Status, Meta, NodeType}}, Leader, Voters: [IDs]}` (recorded with measured values masked). The enterprise-only keys (`RedundancyZones`, `Upgrade`, entry keys `RedundancyZone`, `UpgradeVersion`) are absent. `Status` is `leader` or `voter`, `NodeType` `voter`, `Meta` holds `consul-version` and, for some servers only, `consul-network-segment` (masked in the recording because it differed between servers). `StableSince` has nanoseconds here (RFC 3339 with fraction), unlike the health answer.
- *Open:* what changes the answers on a cluster with non-voters or failed servers (dead-server cleanup, `MinQuorum`, upgrade migration), and the 429 case of `health` beyond start-up.

### 7.5 Snapshot (`snapshot`)

- `GET /v1/snapshot`: 200, `Content-Type: application/x-gzip`, chunked body, headers `X-Consul-Index` (the Raft index of the snapshot; not recorded, it moves with background writes), `X-Consul-KnownLeader: true`, `X-Consul-LastContact` (0 on the leader, the contact age on `?stale`) and `X-Consul-Query-Backend: blocking-query`, and no `X-Consul-Effective-Consistency`. The body is a gzip tar of `meta.json`, `state.bin` and `SHA256SUMS`, in that order (`snapshot.md` has the format); `meta.json` holds `Configuration`, `ConfigurationIndex`, `ID`, `Index`, `Peers`, `Size`, `Term`, `Version` (1). The recorder checks the sums and records that shape only; no body bytes are committed. No `Digest` header was sent (`digest_ok` is false in the recording).
- `?dc=` unknown: 500 `No path to datacenter` (no RPC prefix); `POST` and `DELETE` are 405 with `Allow: OPTIONS,GET,PUT`.
- `PUT /v1/snapshot` restores. Success is 200 with an empty body and **`Content-Type: application/octet-stream`** (the public page says `text/plain`; the recording wins). The catalog afterwards is the snapshot's: a node registered before is gone (recorded with the archive of the RPC capture, which comes from another cluster; the node lists of `snapshot` before and after show it). An empty body is 500 `failed to decompress snapshot: EOF`; a body that is not an archive 500 `failed to decompress snapshot: unexpected EOF`; a restore with an unknown `dc` is 500 as well, but its text varied between the two recorded runs (`No path to datacenter` or `failed to half close snapshot connection: ...` with the connection addresses), so it is not held by the recording. After a restore the `X-Consul-Index` of reads goes by the restored state; whether it can move backwards (BQ-2) is not shown by `snapshot` alone, *open*.
- *Open:* `?stale` effects other than `X-Consul-LastContact`, an archive that fails its sums, a very large archive, the ACL requirement (`management`), a restore into a cluster with different servers.

### 7.6 Agent self, members and host (`agent-self`)

- `GET /v1/agent/self` on the client agent: `Config {Datacenter, PrimaryDatacenter, NodeName, NodeID, Revision, Server, Version, BuildDate, BindAddr}`, `DebugConfig` (masked), `Coord` (the agent's own coordinate, numbers masked), `Member`, `Stats`, `Meta {consul-network-segment, consul-version}`, `xDS` (as 4.2). `Member` is the agent's serf member in the shape of `/v1/agent/members`: `Name, Addr, Port (8301), Tags, Status (1), ProtocolMin/Max/Cur (1, 5, 2), DelegateMin/Max/Cur (2, 5, 4)`; `Tags` of a client: `build` (`2.1.1:<revision>`), `dc`, `id`, `role: node`, `segment`, `vsn`, `vsn_min`, `vsn_max`. Values of `Config` and `Member` are stable on the pinned cluster and are recorded in full.
- `Stats` is a map of maps of **strings**: `agent {check_monitors, check_ttls, checks, services}`, `build {prerelease, revision, version, version_metadata}`, `consul {acl: "disabled", known_servers, server}`, `runtime {arch, cpu_count, goroutines, max_procs, os, version}` (the Go version string), `serf_lan {coordinate_resets, encrypted, event_queue, event_time, failed, health_score, intent_queue, left, member_time, members, query_queue, query_time}`. A **client** has no `raft` key and no `serf_wan` (a server's `Stats` was not recorded, *open*). The measured leaves (`goroutines`, `cpu_count`, `max_procs`, the serf clocks and queue lengths, `health_score`) are masked.
- `GET /v1/agent/members` is a list of members (4 here, in map order). `?filter=` works on it (`Name == "server-1"`), unlike on `/v1/coordinate/nodes`: an unknown selector is 500 `Failed to create boolean expression evaluator: Selector "Nope" is not valid` and no match `[]`. `?segment=_all` is accepted. A server's `Tags` hold `acls`, `build`, `dc`, `expect`, `ft_fs`, `ft_si`, `grpc_tls_port`, `id`, `port` (`8300`), `raft_vsn`, `role: consul`, `segment`, `vsn`, `vsn_max`, `vsn_min`, `wan_join_port` (recorded for `server-1`; gossip detail is `gossip.md`).
- `GET /v1/agent/host` answers `{Memory, CPU, Host, Disk, CollectionTime, Errors}` (recorded as a key set; the values describe the machine and are masked, `Errors` is `null`). `Memory` is an object of numbers; `CPU` a list with one object per logical CPU (`cpu, vendorId, family, model, stepping, physicalId, coreId, cores, modelName, mhz, cacheSize, flags, microcode`); `Host` `{hostname, uptime, bootTime, procs, os, platform, platformFamily, platformVersion, kernelVersion, kernelArch, virtualizationSystem, virtualizationRole, hostId}`; `Disk` `{path, fstype, total, free, used, usedPercent, inodesTotal, inodesUsed, inodesFree, inodesUsedPercent}` (curl, key names only). `Content-Type: application/json`, chunked. `PUT` is 405 `Allow: OPTIONS,GET`. A reimplementation need not return host values byte for byte: only the key set and types.
- *Open:* `Stats` of a server (`raft`, `serf_wan`, `consul` keys), `DebugConfig` (`config.md`), `?wan` on a server, the ACL requirements (ACLs are off on the reference).

### 7.7 `near` and `node-meta` (`near-node-meta`)

- `?near=<node>` sorts a list by estimated round-trip time from that node's coordinate: the answer order for `near=ext-3` is `ext-3, ext-1, ext-2` and for `near=ext-2` `ext-2, ext-1, ext-3` with the coordinates of the scenario (ext-2 at 0, ext-1 at 1, ext-3 at 10 on the first axis); the name order is `ext-1, ext-2, ext-3`. Recorded on `/v1/catalog/nodes`, `/v1/catalog/service/:service`, `/v1/health/service/:service`, `/v1/health/checks/:service`, `/v1/health/state/:state` and with `?passing` and `?stale`; `/v1/health/node/:node` accepts it (one node). Sorting also applies when the list is filtered by `node-meta`.
- A node that is not known to the coordinate table, or `near=_agent` whose coordinate is the client agent's own, gives an order that **differs between runs** (curl, and one dropped recording, not kept, whose second run differed): the instances come back in an unspecified order, so tests must not depend on it. `near=_ip` was not tried here.
- `?node-meta=key:value` filters on node metadata: on `/v1/health/service/:service`, `/v1/health/checks/:service` and `/v1/health/state/:state` as on the catalog routes of `catalog`; repeating the parameter requires all pairs (`rack:r1` and `zone:z` gave only the node that has both). No match is 200 `[]`. A malformed value (`bad`, no colon) is **not an error**: 200 `[]` on both `/v1/health/service/:service` and `/v1/catalog/nodes`. `/v1/health/node/:node` ignores the parameter (the node's checks come back whatever it says).
- `/v1/health/service/:service` entries keep the order the sort gave; each entry's `Checks` list holds the service's checks and the node's checks as in 4.4.
- *Open:* `?near` on `/v1/health/connect/:service`, `/v1/health/ingress/:service`, `/v1/catalog/connect/:service`; `near=_ip`; a tie between nodes of equal distance; nodes with no coordinate mixed with nodes that have one.
