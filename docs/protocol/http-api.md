# HTTP API core

Status: Phase 0 draft, 2026-12-20. Covers the status, agent, catalog, health, KV, session and transaction routes plus the conventions every route shares. Other route groups (ACL, config entries, connect, event, operator, peering, snapshot, coordinate, query, discovery chain, ...) follow in the same form: scenario, recording, then this document. Gaps are marked *open*.

## 1. Sources (CR-1)

| Source | Licence | Used for |
|---|---|---|
| Consul HTTP API documentation, v2.1.x: <https://developer.hashicorp.com/consul/api-docs/status>, `/agent`, `/agent/service`, `/agent/check`, `/catalog`, `/health`, `/kv`, `/session`, `/txn` | public docs | Route paths, methods and parameters. Each scenario cites its pages in its header comment. The scenarios were written before the pages were read; on 2026-12-20 the Reviewer checked the session, kv, txn, agent/service, health and api-structure pages against them. The other pages (status, agent, agent/check, catalog) were not re-checked. |
| Consul HTTP API overview, <https://developer.hashicorp.com/consul/api-docs/api-structure> | public docs | Only `?pretty` and the ACL headers. Consistency modes, blocking queries, gzip and the `X-Consul-*` response headers are **not** taken from it: they rest on the recordings (and curl sessions) alone. |
| Recordings of the Consul 2.1.1 reference cluster: `fixtures/api/recorded/*.json`, made by `fixtures/api/record.sh` from `fixtures/api/scenarios/*.toml` (image pinned by digest in `devenv/compose.yaml`) | observed | Everything under "Observed" below |
| curl sessions against the same cluster on 2026-12-20 (blocking wake-ups, content hash, `X-Consul-LastContact`) | observed | Section 3.4 and the *open* items; these are not fixtures |

No Consul source was read for this document: not the MPL `api/` package at v2.1.1 and nothing else. `docs/protocol/licenses.md` lists what is allowed. Field sets, names and values are in the recordings; they are the reference for `compat-api` (spec 04 section 1, API-001 to API-004, API-006, BQ-1, BQ-2). This document records the conventions they share and the behaviour that is easy to get wrong.

## 2. Recording procedure

- `fixtures/api/record.sh [OUTDIR] [SCENARIO.toml ...]` takes the `reference` profile down (`-v`) and up before **each** scenario, waits with `devenv/reference/ready.sh` and records through the compose network (`http://consul-client:8500`). The datacenter is `unsu-ref`: three servers (`server-1` to `server-3`) and the client agent `client-1`, which every request goes through. No ACLs, TLS or gossip encryption.
- `ready.sh` now also waits for four passing `serfHealth` checks. Without that, a session created in the first seconds failed with `Missing check 'serfHealth' registration` (500); seen during recording runs, not held by any recording.
- Every scenario was recorded twice (second run into `/cache/target/rec2`) and compared with `./dev cargo xtask fixtures diff`: all ten are equal.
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
- **Always present** (except on unknown paths, see 3.6): `Vary: Accept-Encoding` and `X-Consul-Default-ACL-Policy: allow` (wire casing *open*: the recordings keep lowercase header names) (the ACL default policy of this cluster, present although ACLs are off).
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

- *open:* `agent/self` `DebugConfig` and `Stats`; `agent/host`, `agent/metrics`, `agent/monitor`, `agent/reload`, `agent/join`/`leave`/`force-leave`, `agent/token/*` and the `agent/connect/*` routes.
- *open:* Blocking-query defaults (wait 5 min, max 10 min, jitter), hash blocking on health-by-service and index regression after a snapshot restore (BQ-2, BQ-3 beyond `agent/service`); streaming backend (BQ-4), which the client agent did not use.
- *open:* A woken blocking query as a fixture. The recorder is sequential; a concurrent writer step in `kiyome-xtask` would be needed.
- *open:* `X-Consul-Results-Filtered-By-ACLs`, `X-Consul-Default-ACL-Policy` with `acl.default_policy = deny`, and every ACL-gated response: the reference has no ACLs.
- *open:* Warning (429) status of agent health, gzip q-values and deflate, `Content-Length` versus chunked encoding (the recordings do not keep it).
- *open:* `?near=`, `?node-meta=` on health routes, `?dc=` against a second datacenter, `connect` and `ingress` health routes, `/v1/catalog/gateway-services` and the `catalog` Connect variants.
- *open:* Prepared queries, coordinates, events, config entries, ACLs, peering, operator, snapshot and the internal and UI routes (API-010) are separate documents.
- *open:* 409 metadata fields in txn errors (3.7).
