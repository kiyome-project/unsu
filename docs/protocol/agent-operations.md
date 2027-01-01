# Operating an agent: join, leave, reload, maintenance, monitor, metrics, debug, keyring

Status: M13r, 2026-12-31: recordings E1, E2 and E3 of Consul 2.1.1, two runs each. M14r, 2026-12-31: E4 (sections 11 to 14), two runs each.

What is known from before is not repeated: signals and leaving (`agent.md` 9), maintenance checks (`agent.md` 4.4), the envelope of Serf queries, answers and relays, and the keyring files (`gossip.md` 8.5, 12.2, 13.5).

## 1. Method

Black box only: the official image of Consul 2.1.1 (pinned in `devenv/compose.yaml`), its CLI, HTTP API and log, and the packets between the agents. No Consul source, release note or changelog was read.

The CLI: `fixtures/cli/record-agent.sh` starts two clusters of its own and writes 213 cases to `fixtures/cli/agent/`, in the form of `golden/`. They stand apart, as `compat-cli` counts all of `golden/`. The `-h` texts of the commands with one level are in `golden/help-*` since Phase 1; those of `operator feature`, `usage`, `utilization` and `snapshot decode` are new.

The routes: `fixtures/server/m13/` has one script for each case, on `server/m9/lab.py`; what a run saw is in `logs/CASE-RUN.txt`, with the load of the machine (13 to 30 on 14 cores).

| Script | Section |
|---|---|
| `e2routes.py` every route: methods, parameters, bodies | 3 |
| `e2monitor.py` | 4 |
| `e2metrics.py` | 5 |
| `e2debug.py` | 6 |
| `e2keys.py`, `e2slow.py` which key a reload takes; `e2broken.py`, `e2order.py` reloads that fail | 7 |
| `e3.py` | 8 |
| `e4wire.py`, with `unknown.py` for a server that does not know a method | 11 |
| `e4log.py` | 12 |
| `e4reload.py` | 13 |
| `e4output.py` | 14 |

## 2. The commands (E1)

**For Enterprise only: `operator utilization`, and nothing else.** Every form of it prints `operator utilization requires Consul Enterprise` and ends with 1. `operator usage instances`, `operator feature list|get|set` and `snapshot decode` work. The `-partition` of `join` and `force-leave` is refused by the agent with 400 `Invalid query parameter: "partition" - Partitions are a Consul Enterprise feature`.

| Command | What the golden files do not say at once |
|---|---|
| `join` | 0 if **one** address could be joined, with the errors of the others on stderr; else `Failed to join any nodes.` and 1 |
| `leave` | an argument: the usage on **stdout**, `Error found unexpected args: [x]` on stderr, 1 |
| `force-leave` | silent and 0 for a failed, a left and also a living member; an unknown one: `No node found with name 'nope'` |
| `reload`, `keygen`, `maint` | ignore arguments |
| `maint -enable` | when it is on: says that it is on now, but **the old reason stays** |
| `maint` | the blocks of node and services come in changing order |
| `keyring` | `==> ...` on stdout, errors on stderr; `-remove` of an unknown key is a success; `-list -local-only` works, **`-list-primary -local-only` is refused** (`local-only can only be set for list requests`) |
| `rtt` | the same node twice gives a small estimate, not 0 |
| `monitor` | SIGINT, SIGTERM: 0. The agent ends: an empty line and `Remote side ended the monitor! ...`, both on stdout, 1 |
| `debug` | section 6 |
| `event` | prints `Event ID: ...`; the filters are regular expressions, checked by the agent |
| `watch` | without a child prints the JSON once and ends; with a child it stays; a child that ends with 3: `Error executing handler: exit status 3` and 1. **A wrong `-filter` is not refused: it asks again for ever**, after 5, 20, 45, 80 s (`events.md` 3.4), and ends with 0 at SIGINT |
| `exec` | the agents have `disable_remote_exec = true` by default: `0 / 0 node(s) completed / acknowledged` and **0**. A command that fails on a node: 2 |
| `operator usage instances` | `-datacenter=nope` is ignored; `Services` counts `consul` too |
| `operator feature get` | flags after the name are refused, `set NAME enabled -cas=1` takes them there; `get -format=json` prints a list; gates of 2.1.1: `api-gateway-upstream-routing`, `localized-dns` |
| `operator feature set` | a stale `-cas`: `Feature gate was not updated because policy index 1 did not match`, 1 |
| `snapshot decode` | one JSON object a line, `{"Data":{...},"Type":"SnapshotHeader"}` first. **Records of type KVS, Tombstone, Session, PreparedQuery and ConnectCA come with empty values**: the type is there, what is in it is not. **The private key of the Connect CA is printed in clear** (`ConnectCAProviderState`; masked in the golden file) |

- Without an agent (`gone-*`): `rtt`, `maint`, `event` and `exec` fail at `/v1/agent/self`, `watch` at `/v1/status/leader`, the others at their own route.
- The recorder masks IDs, times, estimates, indexes, generated and private keys (kinds `agent`, `watch`, `keys`, `maint` of `normalise.py`).

## 3. The routes (E2)

| Route | Methods | |
|---|---|---|
| `/v1/agent/join/:address` | PUT | `?wan` |
| `/v1/agent/leave`, `/v1/agent/reload` | PUT | |
| `/v1/agent/force-leave/:node` | PUT | `?prune`, `?wan` |
| `/v1/agent/maintenance` | PUT | `?enable=`, `?reason=` |
| `/v1/agent/monitor`, `/v1/agent/metrics`, `/v1/agent/metrics/stream` | GET | sections 4, 5 |
| `/v1/event/fire/:name` | PUT | `?node`, `?service`, `?tag`, `?dc`; the body is the payload |
| `/v1/event/list` | GET | `?name`; others have no effect (`events.md` 2.2) |
| `/v1/operator/usage`, `/v1/operator/features` | GET | |
| `/v1/operator/feature/:name` | GET, PUT | `?cas=` |
| `/v1/operator/utilization` | GET | 404 `operator utilization requires Consul Enterprise`; other methods 405 |
| `/v1/operator/keyring` | GET, POST, PUT, DELETE | section 8 |
| `/debug/pprof/...` | | 404 without `enable_debug` |

Another method: 405 with `Allow`. An action that worked: 200 with an empty body and `Content-Type: application/json; charset=utf-8`.

- `join`, `force-leave` and `event/fire` without the last part and its slash: 307 to the path with the slash. With an empty name: 500 `... failed to resolve : lookup : no such host`, 500 `agent: No node found with name ''`, 400 `Missing name`.
- **join**: one address, a list with a comma is a (wrong) name; `?dc=` is ignored. Errors: 500 `1 error occurred:\n\t* failed to join ...`.
- **`?wan=0` means yes**: any text does. A bare `?wan` means no for `join` (LAN). On a client: 500 `Must be a server to join WAN cluster`, `Must be a server to force-leave a node from the WAN cluster`.
- `force-leave` of a living member: `leaving` for a moment, then `alive` again. An unknown name with `?wan=1` gives the error with the name `''`.
- `maintenance`: `Missing value for enable`; `Invalid value for enable: "maybe"`; `1`, `t`, `0`, `f` are good.
- **event/fire**: a bad filter 500 (`Invalid node filter: ...`, `Cannot provide tag filter without service filter`); `?dc=nope` 500 `No path to datacenter`; a slash in the name is part of it. More than 300 bytes of payload: 413 `Event payload too large, received 340 bytes, max size: 300 bytes...`. A long name or filter leaves less room, then 500 (`events.md` 2.4). The answer has `LTime` 0.
- **event/list**: `[]` with `X-Consul-Index: 1`, later a huge number, made of the ID of the last event shown (`events.md` 2.3).
- `usage`: `?dc=nope`, `?global` and `?stale` change nothing in the body; `features?dc=nope`: 500 `No path to datacenter`.
- **feature** PUT: body `{"Enabled": bool}`, other fields are refused, `{}` is `false`; the answer is `{"Applied": ..., "Feature": {...}}`; a stale `cas` 200 with `Applied: false`; the same value again leaves `PolicyIndex`. No name 400 `feature gate name is required`, unknown 404 `unknown feature gate "nope"`.

## 4. `/v1/agent/monitor`

- 200 at once, chunked, **no `Content-Type`**. Only what is logged from then on. Written out about every 200 ms.
- `?loglevel=`: any case, `err` like `error`, empty or absent `info`; unknown 400 `Unknown log level: x`. **It does not depend on the agent's own level**: an agent at `warn` streams `trace`.
- `?logjson` gives JSON lines in any form, **also `logjson=false`**.
- **It never holds the agent, it loses lines.** A reader that did not read during 40 000 requests got some 1500 lines and nothing that says so; at its end the agent logs `[WARN] agent: Dropped logs during monitor request: dropped_count=118493`.
- While the agent leaves, the stream goes on until the HTTP server stops.

## 5. `/v1/agent/metrics`

- Keys `Timestamp`, `Gauges`, `PrecisionGauges`, `Points`, `Counters`, `Samples`. Gauges have `Name`, `Value`, `Labels`; counters and samples also `Count`, `Rate`, `Sum`, `Min`, `Max`, `Mean`, `Stddev`.
- **Shown is the last 10 s interval that is over.** Only in the first one after the start is it the current one, which still grows.
- The host name stands in the names of gauges only (`consul.c1.runtime.num_goroutines`, `consul.api.http`); not with `disable_hostname`.
- `?format=prometheus` (exactly so; another word gives JSON), or `Accept: application/openmetrics-text` with any `format`:
  - with `prometheus_retention_time`: `text/plain; version=0.0.4; charset=utf-8; escaping=underscores`, some 1050 lines, as most names are there before their first value, with 0 or `NaN`.
  - without it: **200, no body**, `X-Consul-Reason: Prometheus is not enabled since its retention time is not positive`.
- `/v1/agent/metrics/stream`: one indented JSON object each time an interval ends, chunked, without end.
- The names seen on a server and on clients are at the end of `e2metrics-*.txt`; all names are Phase 5.

## 6. `consul debug`

It needs these routes, in this order: `agent/self`, `agent/host`, `agent/self`, `agent/members?wan=1`; then side by side `agent/metrics/stream`, `agent/monitor?loglevel=TRACE`, `operator/raft/configuration`, and with `enable_debug` the `/debug/pprof` routes `heap`, `goroutine`, `profile`, `trace`.

| File | |
|---|---|
| `agent.json`, `host.json`, `members.json` | the bodies; `members.json` is `null` on a client agent |
| `listpeers.json` | **the table of `list-peers`, not JSON** |
| `metrics.json` | one JSON object for each finished interval, one after another |
| `consul.log` | at `TRACE` |
| `index.json`, `ports.json` | what was asked for; the ports |
| `<time>/heap.prof`, `goroutine.prof`; `profile.prof`, `trace.out` | only with `enable_debug` |

- Default: `consul-debug-<time>Z.tar.gz`, mode 0600, 5 min, interval 30 s. `-archive=false` leaves the directory.
- `duration must be longer than 10s`, but 10 s is taken; `interval must be longer than 10s`, but 5 s is taken and 4 s is not. An output that exists is refused, a missing directory is made.
- `-capture=X` still writes `index`, `listpeers` and `ports`. With static ones only it ends at once.
- SIGINT, SIGTERM: the archive is written, `Error encountered during collection: stopping collection due to shutdown signal`, **0**.
- `-since` starts another program (`hcdiag`); not followed.
- **The archive can hold secrets.** At debug a server logs `agent.server.rpc: Failed to resolve identity from token: token=<the token in clear>`; `/v1/agent/monitor` streams the same line. `/debug/pprof/cmdline` shows a key given with `-encrypt`. Both were found with test values.

## 7. Reload

`PUT /v1/agent/reload`, `consul reload` and SIGHUP do the same. 20 at once: all 200.

### 7.1 Which key takes effect

**`agent/self` proves nothing**: its `DebugConfig` shows the new file for every key, also for those without effect. The table is from what the agent does.

| | |
|---|---|
| Takes effect | services, checks, watches; `acl.tokens.default`; `log_level`; `dns_config` (`only_passing`, `node_ttl`), `recursors`; `node_meta`; `limits.http_max_conns_per_client`, `rpc_rate`, `rpc_max_burst`, `request_limits`; `discard_check_output`; `enable_debug`; `telemetry.prefix_filter`; `raft_snapshot_threshold`, `raft_snapshot_interval`; `config_entries.bootstrap`; TLS: a new certificate in the same file, `verify_incoming` |
| Accepted, **nothing said, no effect** | `http_config` (`response_headers`, `block_endpoints`), `enable_script_checks`, `disable_remote_exec`, `leave_on_terminate`, `retry_join`, `ui_config`, `autopilot`, `limits.kv_max_value_size`, `telemetry.metrics_prefix`, `telemetry.disable_hostname`, `ports`, `node_name`, `datacenter`, `server`, `data_dir` |

- `node_meta` is in `agent/self` at once, **in the catalog only with the next full sync**, 58 to 84 s later.
- A flag of the command line still wins over the file.
- `request_limits` was changed together with `rpc_rate`.

### 7.2 A file that is wrong

| | Answer | Then |
|---|---|---|
| syntax, unknown key, wrong type, bad duration, bad `encrypt`, reserved `node_meta`, bad check definition, a file that cannot be read | 500 with the text | nothing has changed |
| bad `log_level`, empty `data_dir`, two services with one ID | 200 | as if it were right |
| the file is gone | 200 | its services go |
| **found only while it is carried out**: key or certificate file missing, a service, check or watch that cannot be registered | 500 | **half of it is done** |

The order explains the last row:

1. log level and tokens;
2. **all services and checks are taken out**, also those from HTTP;
3. TLS;
4. services from the files, then those from HTTP; checks; watches;
5. DNS, limits, `discard_check_output` and the rest.

| Fails at | What is left |
|---|---|
| TLS | **no service and no check at all**, also those from HTTP. The catalog loses them at once |
| a service | the services before it in the file; those from HTTP are gone |
| a check | all services, the checks before it; checks from HTTP are gone |
| a watch | services and checks are right; step 5 is not done |

The next reload with a good file brings all back, also those from HTTP.

## 8. The keyring (E3)

### 8.1 The four queries

Names `_serf_list-keys`, `_serf_install-key`, `_serf_use-key`, `_serf_remove-key`. `Flags` 0, `Filters` nil, `RelayFactor` as asked (0). **`Timeout` 3.2 s in the LAN pool, 8 s in the WAN pool** (both with 3 and 4 members), as `d3` with 8 bytes: `d3 00000000bebc2000`, `d3 00000001dcd65000`.

| | Bytes | |
|---|---|---|
| Payload of the query | `07` + msgpack `{Key}` | the **raw bytes** of the key: `07 81 a3 "Key" da 0020 <32 bytes>`; `a0` for a list |
| Payload of the answer | `08` + msgpack `{Keys, Message, PrimaryKey, Result}` | |
| list | | `Keys` an array of **base64 texts**, primary first; `PrimaryKey` base64 |
| the others | | `Keys` nil, `Message` "", `PrimaryKey` "", `Result` true |
| refused | | `Result` false, `Message` `key size must be 16, 24 or 32 bytes`, `requested key is not in the keyring` or `removing the primary key is not allowed` |

- Texts of 32 bytes and more are `da` with two bytes of length (no `d9`), as everywhere in Serf's messages.
- The asking node answers itself without a packet. With a relay factor it sends its own answer through others too, and gets each several times.
- Install, list and use work with keys of 16 and 24 bytes too. Whole packets in hex: `e3-*.txt`.

### 8.2 `/v1/operator/keyring`

One question asks everything, one after another: the WAN pool, then the own LAN pool, then each other datacenter over RPC.

- **RPC `Internal.KeyringOperation`** `{Operation: "list"|"install"|"use"|"remove", Key: base64, RelayFactor, LocalOnly, Forwarded, Datacenter: "", ...}`; reply `{Responses: [{WAN, Datacenter, Partition, Segment, Keys, PrimaryKeys, Messages, Error, NumNodes}], ...}`. A server sets `Forwarded: true` when it asks another datacenter. A client agent sends the call to one server with `false`.
- GET: `[{"WAN", "Datacenter", "Segment", "Keys": {key: count}, "PrimaryKeys": {key: count}, "NumNodes"}]`.
- POST installs, PUT uses, DELETE removes: body `{"Key": "..."}`, other fields are refused (`Request decode failed: json: unknown field "Bogus"`), 200 with an empty body. The one of DELETE has `Content-Type: application/x-www-form-urlencoded`.
- `?local-only=true` leaves out WAN and the others, for GET only (400 `Invalid use of local-only: ...`); a bare one is `false`. `?relay-factor=` 0 to 5. `?dc`, `?stale`, `?list-primary` change nothing.
- An error is 500 with a list: `12 errors occurred:\n\t* WAN error: 4/4 nodes reported failure\n\t* s2.dc1: requested key is not in the keyring ...`, in changing order. A key that is not base64 fails before a query is sent.
- Both files are written anew at each change, primary first, 0600.

### 8.3 A node is away

| | |
|---|---|
| **silent, not yet `failed`** | the answer waits the whole timeout (3.2 s LAN, 8 s WAN), then **500 `1 error occurred:\n\t* dc1 (LAN) error: 3/4 nodes reported success`, without any key**. The others have made the change |
| `failed` | it is not counted: `NumNodes` 3, 200; install, use and remove succeed without it |
| it was only stopped and goes on | it reads the queries from its socket and has made every change |
| killed, and **the key was exchanged meanwhile** | it starts with its old file, `no installed keys could decrypt the message`, and stays outside the LAN pool. Nothing in the answers of the others tells of it |
| the server of another datacenter is silent | 500 `rpc error making call: EOF` after 16 to 22 s; nothing of the own datacenter is shown |

In run 2 the killed server still opened queries of the WAN pool that came with a key it had, and so came back there, with one key more than the others.

## 9. For M13 to decide

What Consul does here is hardly wanted. The plan has to say for each whether unsu does the same:

1. **A reload that fails half way and deregisters everything** (7.2). Better: check key files, services, checks and watches first.
2. Keys that a reload takes without a word and without effect (7.1): a warning in the log would do no harm.
3. A monitor that loses lines and does not say so in the stream; `logjson=false` that gives JSON (4).
4. Tokens in the log at debug, and so in `monitor` and `debug` (6): unsu must not do the same (no secret in a log line).
5. `keyring -list` that shows no key when one node is silent (8.3); the body of a 500 could carry both.
6. `-list-primary -local-only` refused (2); `?wan=0` as yes, bare `?wan` as no (3).
7. `snapshot decode` with empty records and with the CA's private key in clear (2); for a comparison of the output unsu would have to do the same.
8. `maint -enable` that keeps the old reason and says nothing (2).

## 10. Not tried

- The rights these routes need with ACLs.
- `auto_reload_config`.
- The rights that `usage` and the feature gates need; the key `feature_gates` of a server; gates whose minimum version is not reached.
- A log file on a full disk that has to turn over at that moment; two agents that write to one file.
- Metrics sinks (statsd and others); all metric names (Phase 5).
- More than two datacenters; the query timeouts in pools of other sizes.
- `debug -since`; `operator utilization -y`, which would send data out.
- Filters of events at the receiving node, handlers of watches, `_rexec` in KV: now in `events.md`.

## 11. Usage and feature gates between agents (E4)

### 11.1 `Operator.Usage`

| | |
|---|---|
| Request | the query options, flat, with `Datacenter`, `NodeMetaFilters` (nil), `PeerName`, and **`Global`** (bool) |
| Reply | the query meta, flat, and `Usage`: map of datacenter to `{Services, ServiceInstances, ConnectServiceInstances: map[kind]int, BillableServiceInstances, Nodes}` |

- `ConnectServiceInstances` has always the seven kinds `api-gateway`, `connect-native`, `connect-proxy`, `inference-gateway`, `ingress-gateway`, `mesh-gateway`, `terminating-gateway`, with 0.
- **The server that is asked answers itself, also a follower**, though the header says `X-Consul-Effective-Consistency: leader`; `LastContact` is that of the follower. Nothing is sent on to the leader.
- **`?consistent` at a follower is an error**: 500 `rpc error making call: node is not the leader` (`Error` is `node is not the leader`). Whether it works depends on which server the client agent has at that moment.
- `Datacenter: "nope"` is ignored. With `Global` the server asks one server of each datacenter it knows, itself through another server of its own, with `Global: false`.
- `?index=` gives `MinQueryIndex` and `MaxQueryTime`; `Index` is that of the last change of what is counted.

### 11.2 `Operator.FeatureGateSet`

| | |
|---|---|
| Request | **`{Datacenter, Enabled, ExpectedPolicyIndex, Name, Token}`** |
| Reply | `{Applied: bool, Feature: {...}}`, the 14 fields of `Operator.FeatureGateGet` (`rpc.md` 9.13) |

- `ExpectedPolicyIndex` is `?cas=`. **0 and absent are the same**: `cas=0` always sets, also a gate that was set before.
- A follower sends it on to the leader as it is.
- A stale index is no error: `Applied: false` and the gate as it stands. The same value again: `Applied: true`, no entry in the log, the index stays.
- `PolicyIndex` and `StatusIndex` are **one number for all gates**: after one is set, both have the new index.
- Unknown name: `Error` `unknown feature gate "nope"`, from a client over a follower `rpc error making call: rpc error making call: ...` and 404 all the same. Unknown datacenter: 500 `No path to datacenter`.

| | Before | Set | Unset |
|---|---|---|---|
| `DesiredEnabled`, `EffectiveEnabled` | false | true | false |
| `Source` | `registry-default` | `operator` | `operator` |
| `Reason` | `default-disabled` | `operator-enabled` | `operator-disabled` |

**The value is effective at once**, on all three servers and both clients at the first look 0.4 s later. The blocking `Operator.FeatureGateGet` of the client agents came back within 0.1 s, with the new `Index`. In an earlier run, whose log is not kept, the first call of a client in a new cluster got `Uninitialized: true` with `Features` empty and `Index` 1; it asked again 5 s later.

### 11.3 In the Raft log and in a snapshot

Three things, not one:

1. At the first election, type 31: `{Datacenter: "", Entry: {CreateIndex: 0, Key: "feature-gates-version", ModifyIndex: 0, Value: "2.1.0"}, Op: "upsert", Token: ""}`.
2. **The gates have a type of their own, byte `0xad`: type 45 with the bit 128 that says that who does not know it may skip it** (`snapshot.md` 5). One entry with the defaults, by the leader itself, right after the first; then one for each set:

```
{ExpectedPolicyIndex: 8, ExpectedStatusIndex: 8,
 Policy: {CreateIndex: 8, ModifyIndex: 8, Settings: {"localized-dns": {Enabled: true, Source: "operator"}}},
 Status: {CreateIndex: 0, ModifyIndex: 0, PolicyIndex: 8, RegistryDigest: "cf3cbf19...",
          Features: {<each gate>: {DesiredEnabled, EffectiveEnabled, Eligible, Reason, Source}}}}
```

   The leader writes the whole state, not the one change. The indexes in it are those **before** the entry; whoever applies it puts the entry's own index into `ModifyIndex` and `PolicyIndex`. `RegistryDigest` is the same in all runs: `cf3cbf1998effcf4db1541ad6881b697cf84f503b46214b41d340389dad68a50`. The bytes are in `e4wire-*.txt`.
3. In a snapshot there is no type 45. It is type 31, `feature-gates-state` with `CreateIndex` 0, whose `Value` is JSON:

```
{"Policy":{"Settings":{"localized-dns":{"Enabled":true,"Source":"operator"}},"CreateIndex":7,"ModifyIndex":34},
 "Status":{"PolicyIndex":34,"RegistryDigest":"cf3cbf19...","Features":{...},"CreateIndex":7,"ModifyIndex":34}}
```

   Before a gate is set `Settings` is `{}`.

After `kill -9` of all servers the gates are still set. Followers go through the old states again while they read their log.

### 11.4 A server that does not know the methods

The answers are those of a real server to a name it does not know.

| | Over HTTP | Command |
|---|---|---|
| `Operator.Usage` | 500 `rpc error making call: rpc: can't find method ...` | 1, `Error fetching usage information: Unexpected response code: 500 (...)` |
| `Operator.FeatureGateSet` | **503 `feature-gate policy is not yet initialized; retry after the leader has committed the first policy generation`**, which is not true | 1, `Error updating feature gate: Unexpected response code: 503 (...)` |

Each logs `[ERROR] agent.client: RPC failed to server: ...`. The agent goes on, other requests work. (`FeatureGateGet`: `rpc.md` 9.13.)

## 12. Log files (E4)

Keys `log_file`, `log_json`, `log_rotate_bytes`, `log_rotate_duration`, `log_rotate_max_files`; the flags have the same names. A flag wins over the file.

| `-log-file=` | |
|---|---|
| `/log/a.log`, `/log/agent`, `rel.log` | that very file; relative to the directory of the agent; no ending is added |
| `/log/d/` | **`/log/d/consul.log`** |
| `/log/d`, a directory | not started, 1: `==> Failed to setup logging: open /log/d: is a directory` |
| the directory is missing | the same with `no such file or directory`; it is not made |
| no right to write | the same with `permission denied` |
| the file is there | it is appended to, mode and owner stay |

- **A new file has the mode 0640.**
- stdout goes on with all of it. The file has the same lines, but not the block from `==> Starting Consul agent...` to `==> Log data will now stream in`. With `log_json` that block is on neither.
- **The current file keeps its name; the full one is renamed**: `a.log` becomes `a-<nanoseconds since 1970>.log`, the time of the renaming. The part behind the last point stays the ending: `a.b.log`.
- `log_rotate_bytes`: before a line is written, if this agent has already written at least so many bytes into the file. So a file is up to one line longer, and **what was in the file before the start does not count**: 9500 old bytes and a limit of 9000 gave a file of 18 kB. 0 and negative: no limit. No minimum: with 1 each line is a file.
- `log_rotate_duration`: counted from the start or the last turn, not from the age of the file; only a new line can cause it, so a silent agent keeps its file. Not given, and `0s`: 24 h (not waited for; 0s did not turn over within 9 s). **Negative: each line is a file, and one is empty.** A wrong text: `log_rotate_duration: invalid duration: "x": ...`, 1.
- Without `log_file` the other keys do nothing and say nothing.

| `log_rotate_max_files` | |
|---|---|
| 0, the default | all are kept |
| 2 | the two last beside the current one |
| negative | **none is kept but the current one** |

**What is counted and deleted is every file `a-*.log` of the directory**, in the order of the names, at each turn: files of an earlier start too, and those of others. A foreign `a-b.log` sorts behind the numbers: it was never deleted, but took one of the two places. `a2.log` was left alone.

While it runs:

- **It does not open the file again.** When it was renamed by hand, the agent went on in the renamed one. SIGHUP does not change that, so `logrotate` needs `copytruncate`.
- A reload with another `log_file`, `log_json` or `log_rotate_bytes`: 200, no effect.
- **Disk full**: nothing is said, nobody waits, stdout goes on, the lines are missing in the file. When there is room again it goes on, in the middle of a line that was cut.
- **Its directory is gone when it has to turn over**: nothing is said, and **no line reaches a file again until the next start**, also when the directory is back.

## 13. A reload and checks that have a result (E4)

**The definition is taken away and registered again; status and `Output` stay, the clock begins anew.**

| Reload with | Status, `Output` | Then |
|---|---|---|
| the same file | stay | nothing is sent, but for an `Output` that waited for the next full sync: that is sent now |
| other `notes` | stay | registered in the catalog, new `ModifyIndex`, same `CreateIndex` |
| **another `interval`, nothing else** | stay | the agent has it at once, **the catalog keeps the old one** until something else of the check changes |
| another URL | stay, with the text of the old URL, until the first run | |
| a TTL check that becomes an HTTP check with the same ID, and back | stay | |
| other port or tags of the service | stay | one registration with the service and its checks |
| the check in another service, same ID | stay | |
| `status = "critical"` for one that is passing | passing | `status` counts for a check that is not there yet |
| a TTL check that has expired | `critical`, `TTL expired` | |
| maintenance of the node, of a service | stays, with its reason | |

- **A check runs first after a random part of its interval**, as after a registration (`checks.md` 2): 0.2 to 4.0 s after the reload with 4 s. A reload each few seconds does not hold it up for ever, but moves it.
- **A TTL has its full time again**: beat, reload 8 or 11 s later, `critical` 15 s after the reload with a TTL of 15 s. Who reloads often keeps a dead service passing.
- **During the reload the agent's own API can show no services and no checks**, or half of them (seen in run 2, asked every 50 ms). The catalog never lost one.

A check or service that was away for one reload:

| | Comes back as |
|---|---|
| a check of the node | with the status and `Output` it had: read from its state file in `checks/state` |
| a check of a service | `critical`, empty |

### 13.1 The same service ID in a file and over HTTP

| | |
|---|---|
| registered over HTTP, then in a file | **the file wins at the reload**: port, tags, `meta` and check are its own, status and `Output` stay. **The files in `services/` and `checks/` are deleted**: when it goes from the config file it is gone |
| in a file, then registered over HTTP | what came last holds, at once; the checks of the file stay. The next reload brings back the file's. Nothing is left on the disk |
| in a file, deregistered over HTTP | gone; the next reload brings it back, `critical` |

## 14. `check_output_max_size` (E4)

No more than a number: it takes the place of 4096 in `checks.md` 3 and 6.

- Default 4096. **0 and negative do not start**: `==> check_output_max_size must be positive, to discard check output use the discard_check_output flag`. A text is refused too. **No maximum**, but the agent takes the memory at once for each check: 2147483647 ended one with 1 GiB, 1048576 is fine.
- **A reload does not change it**, and says nothing.
- In a check `output_max_size`, over HTTP `OutputMaxSize`: the smaller of the two holds. Negative: 400 `Invalid check: MaxOutputMaxSize must be positive`, from a file the agent does not start (`check "x": MaxOutputMaxSize must be positive`).

| In the check | Holds, with 8000 for the agent |
|---|---|
| 10; 5000; 9000 | 10; 5000; 8000 |
| **from a file, not given** | **4096** |
| from a file, `0` | 8000 |
| over HTTP, not given or 0 | 8000 |

So a value above 4096 does nothing for a check from a file that does not name one itself.

| Kind | Kept | Said |
|---|---|---|
| script | the last bytes | `Captured 100 of 12500 bytes\n...\n` in front |
| HTTP | the last bytes of the body | nothing |
| **TTL** | **the first bytes** | ` ... (captured 100 of 12500 bytes)` behind |

`discard_check_output` leaves all empty. A reload that turns it on leaves the last output of a TTL check until its next beat (`e4output.py`), and that one has none (`e2keys.py`).
