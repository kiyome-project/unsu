# What a client agent does

Status: M16, 2026-12-31, and M10b (11.7): recordings A1 to A9, B1 to B7, H1 to H3, S1 and S2 of Consul 2.1.1, two runs each.

## 1. Method

Black box only: the official image of Consul 2.1.1 (pinned in `devenv/compose.yaml`), its HTTP API, its log at level `debug`, the files in its data directory, and the packets between its agents. No Consul source, release note or changelog was read.

`fixtures/server/m9/` has one script for each case, named after it (`a2.py RUN`), on top of `lab.py`; what a run saw is in `logs/CASE-RUN.txt`, with seconds since its start. Every run has an `--internal` podman network of its own with static addresses, 10.92.86.0/24 and up, joined by address, and removes it with its containers and their volumes. `fake.py` puts members into the pool that do not exist, `stub.py` is a server's RPC port without a server behind it, `sub.py` a client for `Subscribe`. `lab.py` reads the calls on port 8300 from the packets on the bridge, looks at `/v1/catalog/node-services/:node` and `/v1/health/node/:node` of a server ten times a second (*catalog*), and at the agent's own `/v1/agent/services` and `/v1/agent/checks` twenty times a second (*itself*).

`fixtures/server/m10/` has B4 to B7 in the same way, on 10.92.111.0/24 and up; `feed.py` plays servers whose `Subscribe` goes wrong on purpose.

`fixtures/server/m16/` has H1 to H3 in the same way, on 10.92.161.0/24 and up.

Every section ends with the rulings of the M9 or M10 plan that it confirms or refutes.

## 2. When an agent syncs (A1)

`a1.py`: a server and three client agents with a `check_update_interval` of 5 min (the default), 10 s and 0; members that do not exist (`fake.py`) make the pool larger. 55 minutes a run.

### 2.1 A change

- **A change over HTTP is sent at once**, before or within some milliseconds of the 200 of its request: the call is on the wire 2 to 16 ms after the request came in. Three changes one after the other are three calls. Nothing is collected.
- **A request that changes nothing sends nothing**: the same registration, the same status with the same `Output`.

| Change | Call |
|---|---|
| a service with a check | **one `Catalog.Register` with `Service` and `Check`** |
| with several checks | one, with `Service` and the list `Checks` |
| a field of the service | one with `Service` alone, its checks are not in it; if checks change as well, they are |
| status or `Output` of a service's check, a check that comes for a service that is there | one with `Check` **and its `Service`** |
| a check of the node | one with `Check` alone |
| a service goes | one `Catalog.Deregister` with `ServiceID`; no call for its checks |
| a check goes | one with `CheckID` |

A maintenance mode is a check like others (`_service_maintenance:ID`).

### 2.2 A new `Output` with the same status

Sent once a second for 11 min, the status always `passing`:

| `check_update_interval` | Calls |
|---|---|
| 0 | every beat, at once |
| 10 s | 59 and 62, 5 to 16 s apart |
| 5 min | one in run 1, 7 min after the first beat; two in run 2, 3 min after it and 4 min after that |

- So the wait is **the interval, half of it more or less**, drawn anew each time (5 to 15 s, 150 to 450 s).
- What is sent is the newest `Output`, not the one that started the wait.
- **The full syncs in between do not send it either**, though the catalog has another `Output`.
- A new status goes at once, with the `Output` of that moment (2.1).

### 2.3 The full sync

| Alive members | Seconds from one full sync to the next, three agents, two runs |
|---|---|
| 4 | 61 to 119 (46 gaps) |
| 128 | 62 to 118 |
| 129 | 64 to 175 |
| 257 | 77 to 237 |

- That is 60 s and a random part on top: **up to 60 s with 128 members or less, up to 120 s from 129 on, up to 180 s with 257**. The least time stays 60 s: it is the spread that grows, not the interval. A change of the member count counts from the next draw on.
- After the start: at once, if a server is known (section 5.2).
- After a sync that failed: 15 to 29 s after its last try (section 8.3); without a reachable server the errors come 16 to 61 s apart, as each try takes some seconds of its own.
- When a server is found again: 1 to 4 s after it (section 7.2).

### 2.4 The tag that says "protocol 3"

`a1tags.py`: one client agent for each set of tags of a server that does not exist.

**It is `vsn_max`.** With `vsn_max` 2 the agent sends no `Coordinate.Update` and logs `[DEBUG] agent: Skipping coordinate updates until servers are upgraded` every 15 to 30 s, also with `vsn` 3. With `vsn_max` 3 it sends them, whatever `vsn` (3), `vsn_min` (3), `raft_vsn` (2) and `build` (1.0.0) say. Without `vsn_max` neither a call nor the line was seen within 70 s.

**Rulings.** M9-Q8 is confirmed in the change at once, the 60 s with a random part of as much again, and the 15 to 30 s after a refusal. The scaling of AE-001 is above. An unsu server must show `vsn_max` 3 to get coordinates.

## 3. What a sync repairs and what it removes (A2)

`a2.py`: a server s1 and a client agent c1 have the same services and checks over HTTP. Then somebody changes the entries of both nodes through `/v1/catalog/register` and `/v1/catalog/deregister`, with `SkipNodeUpdate`, and once without it for the node. The next full sync of each agent repairs all of it in one go; a server's agent works like a client's.

| Changed in the catalog | What the full sync does |
|---|---|
| a service the agent does not know (`foreign`), with a check | **deregisters the service, then the check in a request of its own** |
| a check it does not know: of the node, on a service of the agent's own | deregisters it |
| a service or a check of its own that is gone | registers it |
| a field of a service: `Tags`, `Port`, `Meta`, `Address`, `Service`, `Weights`, `TaggedAddresses`, `EnableTagOverride` (true in the catalog, false at the agent) | registers the service with the agent's values |
| `Tags` of a service with `EnableTagOverride` at the agent | **the catalog's tags stay, and the agent takes them over**: `/v1/agent/service/:id` shows them from then on |
| `Tags` and `Port` of such a service | one registration with the agent's port and the catalog's tags |
| a field of a check: `Status`, `Output`, `Notes`, `Name` | registers the check |
| the node: `NodeMeta`, `TaggedAddresses` | one registration with the node alone, before all others: its own values, so a foreign key of `NodeMeta` is gone |
| **a service with the ID `consul`** | **stays, on a client too**, with another name and port than the servers have. It was still there after a second full sync. A check on it is removed |
| a service with the *name* `consul` and another ID | is removed, on a server too |
| `serfHealth`: name, status, output | the agent leaves it alone. The leader puts it right within a minute, with the service `consul` of its server and the node's `ID` (`server.md` 5) |

The order: `Catalog.NodeServiceList`, `Health.NodeChecks` (both `AllowStale` with `MaxStaleDuration` 2 s), then the node, then the services, then the checks, one request after the other, the services and checks in no fixed order. **What is the same is not sent.** Each registration of a service or check carries `SkipNodeUpdate` and the node's fields.

**After the restore of an older snapshot** the catalog shows the old state until the next full sync: nothing wakes the agent. That was 5 to 72 s here and can be as long as the interval (section 2). Then the service registered since the snapshot is back, the changed one has its new port, the deregistered one is gone. Tags of a service with `EnableTagOverride` are those of the snapshot, as the catalog's count.

A sync that breaks off in the middle: section 8.3. Not tried: a server that is a follower; Connect services.

**Rulings.** M9-Q9 is confirmed but for one row: the service ID `consul` is left alone **on every agent, not on servers only**. That a deregistered service takes its checks with it does not spare the agent a request for each check.

## 4. The agent's routes at their edges (A3)

`a3.py`: one server, HTTP to its own agent; the body, code and answer of each request are in the log.

### 4.1 Check IDs and a service sent again

- **One check in a registration (`Check`, or `Checks` with one) is `service:ID`. Several are `service:ID:1`, `service:ID:2`, ... by position**; `Check` and `Checks` count together, and one with a `CheckID` of its own keeps that but takes a number away. The name is `Service 'NAME' check` unless `Name` is given.
- **The key for the ID differs**: `CheckID` in a service (`ID` there: 400, unknown field), `ID` for `/v1/agent/check/register` (`CheckID` there: 400, unknown field). Without it the ID is the `Name`.
- **A service sent again keeps all checks it had**, also those the new body lacks and those registered separately. `?replace-existing-checks` (bare or `=true`) removes every check the body lacks, the separate ones too; `=false` or `=x` counts as absent.
- **A check that is there keeps its status and `Output` when it is registered again**, whatever `Status`, TTL or `Notes` the new definition has, and with `replace-existing-checks` too.
- A check ID that belongs to another service, or to the node, is taken over by the last registration without a word.
- `"Check": {}` or `null` in a service: 200, no check. `"Checks": [{}]`: 400. **`"Checks": [null]` closes the connection without an answer.**

### 4.2 Refusals

Nothing is stored on a refusal. The order for a service: JSON, name, address, weights, meta, kind, checks valid, status of the checks.

| `/v1/agent/service/register` | Answer |
|---|---|
| no name | 400 `Missing service name` |
| `Address` `0.0.0.0` or `[::]` | 400 `Invalid service address` |
| `Weights` `{}` or `Passing` below 1 | 400 `Invalid Weights: Passing must be greater than 0`; the catalog's route takes it |
| a weight above 65535; so unsu also for a `Warning` below 0, which was not tried | 400 `Invalid Weights: DNS Weight must be between 0 and 65535` |
| bad `Meta` | 400 `Invalid Service Meta: ...` |
| a proxy without what it needs | 400 `Validation failed: ...` |
| `Status` of a check | 400 `Status for checks must 'passing', 'warning', 'critical'` |
| **200:** names with spaces, dots, umlauts; `Port` -1 and 70000; `Kind` `x`; a tagged address `0.0.0.0`; name or ID `consul` | |

| `/v1/agent/check/register` | Answer |
|---|---|
| no name | 400 `Missing check name` |
| no TTL | 400 `Invalid check: TTL must be > 0 for TTL checks` |
| HTTP, TCP and so on without an interval | 400 `Invalid check: Interval must be > 0 for Script, HTTP, H2PING, TCP, UDP or OSService checks` |
| both | 400 `Invalid check: Interval and TTL cannot both be specified` |
| `Status` | 400 `Bad check status` |
| a negative `OutputMaxSize` | 400 `Invalid check: MaxOutputMaxSize must be positive` |
| an unknown service | 404 `ServiceID "nope" does not exist` |
| a script | 500 `Scripts are disabled on this agent from remote calls; to enable, configure 'enable_script_checks' to true` |
| **200:** `TTL` as the number 5; HTTP and TCP in one check | |

- An unknown field, a duration that is none, an empty or cut body: 400 `Request decode failed: ...`. Something after the JSON object is ignored: 200.
- Deregistration of what is not there: 404 `Unknown service ID "nope". Ensure that the service ID is passed, not the service name.`, for a check `Unknown check ID "nope". Ensure that the check ID is passed, not the check name.`
- A wrong method: 405 with `Allow`. `GET /v1/agent/service/`: 404 `unknown service ID: `.

### 4.3 Beats, expiry, critical for too long

The other types of checks, thresholds and what a restart does to a check: `checks.md`.

- `update`: the status is looked at before the check: 400 `Invalid check status: 'good'`, also for an empty one and `maintenance`; then 404 for an unknown check. The keys may have any case.
- `Output` and `?note=` are cut to 4096 bytes and end in ` ... (captured 4096 of 5000 bytes)`. A beat without a note empties `Output`. The body of `pass`, `warn` and `fail` is ignored.
- A beat on a check that is not a TTL check: **500** `CheckID "t" does not have associated TTL`.
- **A TTL runs out after exactly the TTL** (2.00 s for 2 s): `critical`, `TTL expired (last output before timeout follows): last`; if there was no beat, `TTL expired`.
- `DeregisterCriticalServiceAfter`: less than a minute counts as `1m0s`. The service went 68 and 71 s after the `fail`, with `[INFO] agent: deregistered service with critical health due to exceeding health check's 'deregister_critical_service_after' timeout: service=... check=... timeout=1m0s`. **A check that was critical from its registration on and never beaten did not remove its service** within 217 s.

### 4.4 `/v1/agent/health/*` and maintenance

- 200 passing, **429** warning, 503 critical or maintenance; `health/service/name/:name` has the code of the worst instance. **Checks of the node count for every service**; a service without checks is passing with `Checks` `[]`. The order of instances varies.
- `?format=text` gives the word, any other `format` JSON. Unknown: 404 `ServiceId nope not found`. No ID: 500 `Missing serviceID`; no name: 500 `Missing service Name`.
- Maintenance that is on keeps its first reason when switched on again; switched off twice: 200. `enable=x` or empty: 400 `Invalid value for enable: "x"`. No ID: 400 `Missing service ID`.

### 4.5 Token and other parameters

`X-Consul-Token`, `?token=` and `Authorization: Bearer` of a registration go into the `Token` of its `Catalog.Register`. **`Token` in the body is taken and not sent**: the call had an empty one. `?ns` and `?partition`: 400. `?index=abc` and `?dc=other` are ignored.

Not tried: the same on a client agent (its registrations in the other sections were answered alike), Connect services beyond the refusal, ACLs that are on.

**Rulings.** M9-Q11: these are the texts and codes. M9-Q14: the token in the body does not reach the server as `Token` of the call.

## 5. Restart after `kill -9`, and the data directory (A4)

`a4.py`: a client agent with services and TTL checks over HTTP, killed and started again.

### 5.1 The files

Paths are below `data_dir`. All belong to the user of the agent.

| Path | Mode | Holds |
|---|---|---|
| `services/`, `checks/`, `checks/state/` | 0700 | made with the first entry, not at the start |
| `services/HASH` | 0600 | `{"Token": "", "Service": {...}, "Source": "remote"}`; `Service` has the fields of a sync (`ID`, `Service`, `Tags`, `Address`, `Meta`, `Port`, `Weights`, ...), `Port` missing if 0 |
| `checks/HASH` | 0600 | `{"Check": {...}, "ChkType": {...}, "Token": "", "Source": "remote"}`; `Check` as the health API shows it, `ChkType` the definition with its `TTL`, `Interval` and so on. A maintenance mode is a check with `ChkType` null and `Source` `local` |
| `checks/state/HASH` | 0600 | `{"CheckID": "t30-pass", "Output": "from-pass", "Status": "passing", "Expires": 1798625701}`: the last beat of a TTL check. `Expires` is that beat plus the TTL, in seconds since 1970 |
| `node-id`, `checkpoint-signature`, `serf/local.snapshot` | | 5.6; `node-id` is missing here as these agents get their ID by flag |

- **`HASH` is the SHA-256 of the ID** in hex, small letters (H2: true for each of them, `ü`, `/` and spaces in the ID included): a service or check has the same name in every run, and a check's state the same as the check.
- **`checks/HASH` keeps the status of the registration.** A later status is only in `checks/state/HASH`, and only TTL checks have that file: a beat writes it, an expiry does not. A check that nobody has beaten since its registration has none.
- They are written as `HASH-UUID.tmp` first and then renamed: a kill left such files in `services/` in both runs.

### 5.2 What is there after the start

- **No change that was answered 200 was lost.** One client wrote without a pause until the kill, six times services, six times deregistrations, six times beats, over both runs: all that were answered were there after the start, the last of them as little as some milliseconds old. In some cases the one without an answer was there too. A `kill -9` does not say what a power failure does.
- The agent has its services and checks before its HTTP port answers, and before its first sync.

| Check before the kill (down for 8 s) | Right after the start |
|---|---|
| beaten, TTL not yet over (30 s, 1 h): passing, warning or critical | **the same status and `Output`** |
| beaten, TTL over (5 s, or expired before the kill) | `critical`, **`Output` empty** |
| registered with `Status: passing`, never beaten, 30 s | **`critical`**, `Output` empty |
| registered without a status, never beaten | `critical`, `Output` empty |
| TCP check, passing | `critical`, `Output` empty, until its first run 2 to 4 s later. The catalog shows it too |
| maintenance of a service, of the node | still on |

- **Every TTL starts anew with its full time**: a check of 30 s that had 28 s left at the kill turned critical 30.0 s after the start, not 20 s. The text is then `TTL expired`, without the last output; without a restart it is `TTL expired (last output before timeout follows): from-pass`.
- A second kill, 45 s later and after the TTL had run out, brings back `critical` with an empty `Output`, no more `passing`.
- The first sync follows within 0.1 s of the start if a server is known, and sends all of this to the catalog.

So a service with `"Check": {"TTL": "30s", "Status": "passing"}` that nobody has beaten yet goes critical through a restart of its agent.

### 5.3 Damaged files

The agent **starts**, logs an error, and goes on without that entry. **The first sync then removes it from the catalog**; the damaged file stays where it is.

| Damage | Log | What follows |
|---|---|---|
| `services/HASH` cut or empty, or a file that is no JSON | `[ERROR] agent: Failed decoding service file: file=... error="unexpected end of JSON input"` | the service is gone, and deregistered from the catalog. Its checks go with it: `[WARN] agent: Failed to restore check: check=service:web/1 error="ServiceID \"web/1\" does not exist"` |
| `services/*.tmp` | `[WARN] agent: Ignoring temporary service file: file=...` | nothing; the file stays |
| `checks/HASH` cut or empty | `[ERROR] agent: Failed decoding check file: ...` | the check is gone, and deregistered. A maintenance mode ends |
| `checks/state/HASH` cut or empty | `[ERROR] agent: failed decoding check state: error="unexpected end of JSON input"` | the check is there and `critical`, `Output` empty |

### 5.4 Rulings

- **M9-Q6** (a damaged store refuses the start): Consul does the opposite and loses the service, also in the catalog. A deviation on purpose. The files are plain JSON, so **M16's import (P2-Q7) can read them**.
- **M9-Q7**: confirmed for the last status and for the TTL that starts anew. **Refuted** in two places: a TTL that ran out while the agent was down is `critical` at once in Consul, not one TTL late; and a check without a beat is `critical`, not in the status of its definition.

### 5.5 The files of every type (H2)

`m16/h2files.py`: 21 services and 18 checks over HTTP, each followed by its files, whole in `logs/h2files-?.txt`. **`m16/data/` is the data directory of run 1** after that, with one maintenance of a service and of the node and three beats; all its modes are 0600 (directories 0700), which git does not keep.

**A service.** One file for each, `{"Token", "Service", "Source"}`, always `"Source":"remote"`.

- **`Token` is the one of the request** (`X-Consul-Token`); the `Token` of the body is in no file (as in 4.5).
- Left out if empty: `Kind`, `TaggedAddresses`, `Port`, `Ports`, `SocketPath`, `Locality`. Always there: `ID`, `Service`, `Tags` and `Meta` (`null`), `Address`, `Weights` (1 and 1 filled in), `EnableTagOverride`, `Proxy` (`{"Mode":"","MeshGateway":{},"Expose":{}}`), `Connect` (`{}`, `{"Native":true}`), `PeerName`, `CreateIndex`, `ModifyIndex` (0).
- With an `Address` it has `lan_ipv4` and `wan_ipv4` in `TaggedAddresses` beside those that were sent. `Ports` stand without a `Port`.
- `Proxy` of a `connect-proxy` has all that was sent, `Upstreams` with `DestinationType` `service` and `Datacenter` `""` filled in. The gateways (`mesh-`, `terminating-`, `ingress-`, `api-gateway`) differ from a service in `Kind` alone.
- **`Connect.SidecarService` makes a second service** `ID-sidecar-proxy` with a file of its own, and is not in the file of the first. Beside `Token`, `Service` and `Source` this one has **`"LocallyRegisteredAsSidecar":true`**, and `"DisableSidecarDefaultChecks":true` if the definition brought a check.
- **`services/configs/` is a directory** (0700) with a file `SHA256(ID)` for each service with a `Kind`: `{"ServiceID": ..., "Defaults": {...}}`, what the servers answered for its defaults. It is made anew from the servers. A reader of `services/` meets it with the first proxy.
- Two spellings of an ID are two services with two files.
- **A service or check of a config file has no file.** But what happens to it has: a beat writes `checks/state/HASH`, a maintenance mode `checks/HASH`. If its ID comes over HTTP as well, it gets a file and the new values; **at the next start the definition of the config file wins and that file is removed**.
- Refused, so in no file: `AI` (400 `ai is ent only feature`).

**A check.** One file, `{"Check", "ChkType", "Token", "Source"}`. `ChkType` has all its fields always, in this order; those that a type does not use are empty (`""`, 0, `false`, `null`):

`CheckID`, `Name`, `Status`, `Notes`, `ScriptArgs`, `HTTP`, `H2PING`, `H2PingUseTLS`, `Header`, `Method`, `Body`, `DisableRedirects`, `TCP`, `TCPUseTLS`, `UDP`, `Interval`, `AliasNode`, `AliasService`, `DockerContainerID`, `Shell`, `GRPC`, `GRPCUseTLS`, `OSService`, `TLSServerName`, `TLSSkipVerify`, `Timeout`, `TTL`, `SuccessBeforePassing`, `FailuresBeforeWarning`, `FailuresBeforeCritical`, `ProxyHTTP`, `ProxyGRPC`, `DeregisterCriticalServiceAfter`, `OutputMaxSize`

- `Header` is an object of lists, `ScriptArgs` a list (`Args` of the request is there as `ScriptArgs`), `Interval`, `Timeout`, `TTL` and `DeregisterCriticalServiceAfter` are whole nanoseconds, all else as it was sent. `Header`, `Body` and `ScriptArgs` stand there in clear text.
- The type is in `Check.Type` (`http`, `tcp`, `udp`, `grpc`, `h2ping`, `script`, `docker`, `alias`, `ttl`, `maintenance`), not in `ChkType`. With `HTTP` and `TCP` both are kept and the type is `http`.
- `H2PingUseTLS` is `true` if it was not sent; 0 stays 0 for limits, intervals and `OutputMaxSize`, so the defaults are not in the file.
- Of a check that came with its service `ChkType.CheckID` and `ChkType.Name` are what the definition said, mostly empty; ID and name are in `Check`: `service:ID`, `service:ID:1` and so on, or its own. `Check.Interval` and `Check.Timeout` are empty there if there is none, `0s` for a check that came alone. `ServiceTags` is `null` without tags.
- The two default checks of a sidecar (`tcp` and `alias`) have files until the next start. **Then these files are gone and the checks are still there**, made anew from the service (`LocallyRegisteredAsSidecar`).
- JSON is on one line without a line end; `<`, `>` and `&` are `\u003c`, `\u003e`, `\u0026`, other letters are UTF-8.

**After a restart** all services and checks were there with the same definition, but for the one that a config file had too. Deregistering removes the files of the service, its sidecar, its entry in `configs/`, its checks and their state. **The way back works:** with `services/` and `checks/` moved away the agent starts with what its config files say, and with both moved back it has everything again.

### 5.6 The rest of the data directory (H2)

`m16/h2dir.py`; all names and modes are in `logs/h2dir-?.txt`.

| Path | Mode | Who | Holds |
|---|---|---|---|
| `node-id` | 0600 | each that found its ID by itself | **36 bytes: the UUID in small letters, no line end** |
| `checkpoint-signature` | 0644 | each, some seconds after the start | a UUID and a text for people; not with `disable_update_check` (not tried) |
| `serf/` | 0755; 0700 with `encrypt` | each | |
| `serf/local.snapshot`, `serf/remote.snapshot` (servers) | 0644 | each | `gossip.md` 14 |
| `serf/local.keyring`, `serf/remote.keyring` (servers) | 0600 | with `encrypt` | `gossip.md` 8.5 |
| `acl-tokens.json` | 0600 | with `acl.enable_token_persistence`, from the first `PUT /v1/agent/token/...` on | `{"replication": ..., "agent_recovery": ..., "default": ..., "agent": ..., "config_file_service_registration": ..., "dns": ...}` in clear text |
| `server_metadata.json` | 0600 | servers | `{"last_seen_unix":1798741163}` |
| `raft/peers.info` | 0755 | servers | a text for people |
| `raft/snapshots/TERM-INDEX-MS/` | 0755 | servers | `meta.json`, `state.bin` (0644). The directory `snapshots` is there from the start |
| `raft/wal/wal-meta.db`, `raft/wal/*.wal` | 0644 | servers, the default | the segment is 64 MiB at once |
| **`raft/raft.db`** | 0600 | servers with `raft_logstore.backend = "boltdb"` | the older store; then there is no `raft/wal/` |

- **A server that finds `raft/raft.db` goes on with it**, also without the key: nothing is lost, and no `raft/wal/` comes.
- **The other way round it loses data without a word**: a server with `raft/wal/` that is started with `boltdb` begins an empty `raft/raft.db` beside it. What the last snapshot had was there, a key written after it was gone (404), and no line of the log at `WARN` or `ERROR` said so. One server alone; with others it would get the rest from them (not tried).
- A client has nothing below `raft/`.

**Rulings.** **M16-Q8** needs two words more: `services/configs/` is not an entry and must be left out, or the first proxy refuses the start; and `LocallyRegisteredAsSidecar`, `DisableSidecarDefaultChecks` are fields of a service's file. The default checks of a sidecar may have no file. **M16-Q11** is confirmed: `raft/wal/` or `raft/raft.db`, and both can be there. **M16-Q12** is confirmed.

## 6. Definitions in the configuration (A5)

`a5.py`: a client agent with `services`, `service`, `checks` and `check` in its files; each refused form in an agent of its own.

| In the files | What the agent does |
|---|---|
| **the same service ID twice**, in `services` or in two files | **starts without a word; the last one counts** |
| the same ID in `services` and `service` of one file | the one in `service` counts |
| the same check ID in a service and in `check` or `checks` | the later one counts, a `check` of its own before the one in the service |
| two `service {}` blocks in one HCL file | exit 1, `decoding failed` |
| a check with a `service_id` whose service is in a later file | works |
| a check with an unknown `service_id` | exit 1, `Failed to register check 'k': ServiceID "nope" does not exist` |
| `ports` with a `default` | works; without `default`, or beside `port`: exit 1 |
| no name | exit 1, `Failed to register service "": Service name missing` |
| bad `meta`, a weight of -1, an unknown key, `EnableTagOverride` (only `enable_tag_override` works), a check without a kind or a name, a script that is not enabled | exit 1 |
| **taken here, refused over HTTP:** `address` `0.0.0.0`; `weights {}` (then 1 and 1); a check with the status `good` | starts |

**What a restart does**

- A service of the files is not written to `services/`, only the beats of its checks to `checks/state/`.
- **The status of its checks:** a check on a service of the files is back at its definition after a restart: `status` if it has one, else `critical`, with an empty `Output`, though its last beat is on the disk and its TTL not over. A check of the *node* in the same file keeps status and `Output` of the last beat, and so does a check of a service registered over HTTP, with a `Status` in its definition or without.
- **In a file and over HTTP with the same ID:** HTTP changes the service until the restart, then the file's is back and the stored one is deleted from `services/`. A service of a file that is deregistered over HTTP is back after the restart.
- **Taken out of the files:** deregistered from the catalog with its checks by the first sync after the restart. Its `checks/state/` stays behind.

`consul reload` and SIGHUP for services: section 9 and `agent-operations.md` 7.

**Rulings.** M9-Q12 is **refuted** for a double ID: Consul starts and takes the last. A definition that is refused does refuse the start, as ruled.

## 7. Without a server (A6)

What the cache does then, and after it: `cache.md` 5.

`a6.py`: c1 has never seen a server; c2 has one until it is killed. Every route is asked twice, all at the same time.

### 7.1 The answers

| Route | No server known: never seen, or failed in the pool | The only server was killed less than 5 s ago |
|---|---|---|
| all that need a server (KV, catalog, health, session, txn, query, coordinate, operator, `status/*`, `internal/ui`, `event/fire`, `agent/connect/ca/roots`), read and write alike, also with `?stale`, `?consistent`, `?dc=other`, `?index=` | **500 `No known Consul servers`, at once** | 500 `rpc error getting client: failed to get conn: rpc error: lead thread didn't get connection` after 9.7 to 9.9 s, also if the server was taken out of the list meanwhile |
| `GET` and `PUT /v1/snapshot` | the same, at once | 500 `dial tcp 10.92.88.22:0->10.92.88.12:8300: i/o timeout` after 10.0 s |
| `operator/raft/transfer-leader` | **503** `resolver error: resolver produced no addresses`, at once | 503 `connection error: desc = "transport: Error while dialing: dial tcp ...: connect: connection refused"`, at once |
| `agent/*` but the CA roots, `event/list` | 200, as with a server | the same |
| `/ui/` (off) | 404 | 404 |

- **Nothing is held when no server is known**, not even for `rpc_hold_timeout`.
- Catalog, health, session, query, coordinate and `internal/ui` errors come with `X-Consul-Index: 1`, `X-Consul-Knownleader: false`, `X-Consul-Lastcontact: 0` and `X-Consul-Query-Backend: blocking-query`; those of KV, `health/service/:name` and operator come without.
- `agent/connect/ca/roots` waits as long as the others, but in most cases its text is `No known Consul servers` even then.
- The server leaves the list when Serf calls it failed, some 5 s after the kill (`[INFO] agent.client: removing server: ...`). From then on the left column holds.

**Health of a service from the stream or the cache** is the exception:

| Request | Never seen a server | Had one, and had asked before |
|---|---|---|
| `health/service/own?cached` | 503 `max retries exhausted: failed after 5 attempts: rpc error: code = Unavailable desc = resolver error: resolver produced no addresses` after 11.8 to 13.4 s | **200 with the last answer**, at once, `X-Cache: HIT`, `X-Consul-Knownleader: false` |
| `health/service/own?index=5&wait=5s` | **200 `[]`** after the 5 s, `X-Consul-Knownleader: false` | 200 with the last answer, at once |
| `catalog/services?cached` | 500 `No known Consul servers` | 200 with the last answer, `X-Cache: HIT`, and even `X-Consul-Knownleader: true` |

### 7.2 What is registered meanwhile

- Registrations, deregistrations and beats are answered 200 at once, work in `/v1/agent/*`, and are kept over a `kill -9` of the agent.
- Each of them logs `[ERROR] agent.anti_entropy: failed to sync changes`, a full sync `failed to sync remote state: error="No known Consul servers"`.
- All of it reaches the catalog when a server is there: 9.7 and 12.2 s after the start of the killed one, which includes its election. In one run a sync that met it before the election was refused with `rpc error making call: No cluster leader` and came again 3 s later. **A service that was deregistered without a server goes from the catalog then**, with its checks.
- An agent that has never seen a server joins by `retry_join` every 30 s, and syncs 1.3 and 1.9 s after the join.
- After a restart it finds the pool again through the members it knew (`serf/local.snapshot`), clients too.

### 7.3 Rulings

- **M9-Q5**, the case without a server: **refuted** in text and time. It is not `No cluster leader` but `No known Consul servers`, and it comes at once. The agent's own routes work on: confirmed.

## 8. A server that goes under a client agent (A7)

`a7.py`: three servers and a client agent c1. Sixteen loops ask c1 for writes, reads and new sessions without a pause and four more hold blocking reads, each write with a key and each session with a name of its own, while one server is killed, frozen (SIGSTOP, the connections stay open) or stopped for 40 s: about 17000 requests a case.

### 8.1 What a client of the agent sees

| What happens | Writes and sessions | Default reads | `?stale` | How long |
|---|---|---|---|---|
| **the follower that c1 uses is killed** | **those in flight: 500 `rpc error making call: EOF`**, at once; later ones go to another server | in flight: **tried again at another server, 200** | the same | a moment |
| the leader that c1 uses is killed | in flight: the same 500. In the first 0.6 s: 500 at once with `rpc error making call: rpc error getting client: failed to get conn: dial tcp ...: connect: connection refused` or `...: lead thread didn't get connection`. Then they wait for the new leader, 1 to 3 s if it is near | in flight at c1's server: tried again; else the same errors | 200, or a few of the same errors | 6 to 14 s to the new leader |
| the leader that c1 does not use is killed | the same, in flight as `rpc error making call: rpc error making call: EOF` | the same errors | a few of the same errors, as c1 changes its server at each error and comes to the dead one too | the same |
| a follower that c1 does not use is killed | 200, some take 1 to 4 s | 200 | 200 | |
| **the server that c1 uses is frozen** | in flight: **500 `EOF` after 11 to 35 s**, when the agent gives up the connection | the same 500, not tried again | the same | the first call to another server came 6 to 11 s after the freeze; until then all loops waited, so a request made in between was not seen |
| the leader that c1 does not use is frozen | in flight: 500 `rpc error making call: rpc error making call: EOF` after 35 to 36 s | the same | 200 | |
| c1's server is stopped by SIGTERM | in flight: 500 `EOF`, one or none | tried again, 200 | 200 | a moment |

A blocking read whose server is killed is tried again and goes on; with a frozen one it either ends after its `wait` and 8 s more with 500 `rpc error making call: i/o deadline reached`, or, if the connection is given up before, goes on at another server and takes up to 49 s with `wait=20s`.

**What the answers are worth**, over all nine cases, both runs:

- **No write that got a 200 is missing**, nor a session.
- **A write that got a 500 may be there all the same**: of those that ended with `EOF`, from none to all of a case, for a killed server as for a frozen one. The error does not tell.
- **No write and no session was sent twice**: the agent tries reads again, as `[WARN] agent.client: Retrying RPC to server`, and writes never after they were sent, `[ERROR] agent.client: RPC failed to server`. No name of a session came twice.

### 8.2 Which server the agent uses

- **One server for all calls** until an error or a rebalance. After an error it goes to the next at once (`[DEBUG] agent.router.manager: cycled away from server`); without a leader it goes round the servers many times in the first half second.
- A server that gossip reports failed is removed: 5 to 8 s after a kill or a freeze (`[INFO]  agent.client: removing server`, later once more), and is back within 2 s of its return.
- **It does not go back** to the old server by itself.
- **It moves without a reason every 2 to 3 min**: `Rebalanced servers, new active server` came 121 to 172 s apart in 12 min of quiet, and picked one of the three at random, the same one too. Calls that run stay where they are, and so do the streams of `Subscribe` (11.3).

**Ruling.** M9-Q5 is confirmed where it matters: a write is not repeated by the agent, and reads are. Consul's error does not say that the write may have been done. An agent of ours that gives up its connection when gossip removes the server would do better than these 11 to 36 s.

### 8.3 A sync that loses its server on the way

`a7sync.py`: an agent with the services `own-1` and `own-2`; its only server is a program (`stub.py`) whose catalog lacks `own-2` and has `foreign`, `foreign-2` and `foreign-check` besides.

| What goes wrong | What the agent does |
|---|---|
| `Catalog.NodeServiceList` answers with an error | asks 6 times within 7 to 12 s, then gives up: **no write at all** |
| `Health.NodeChecks` answers with an error, or the connection ends there; the services have been read | the same: **no write at all**, neither registration nor removal |
| the write of the node is refused | **nothing after it is sent**: no service, no check |
| the write of one service, or the removal of one, is refused | all others are sent, in the same sync |
| the connection ends at a write | that one is not sent again; the others go over a new connection, in the same sync |
| the server does not know the node (`NodeServices` null) | registers the node and all of its own |

- After every one of these the whole sync, both reads included, comes again after 15 to 29 s, not after the full interval.
- A read is tried again on any error, a write that was refused or cut off is not. So the retry of a write is the next sync, which reads first.

**Ruling.** "A sync that breaks off removes nothing" (M9-Q9) is **what Consul does too, if it breaks off while reading**. After both reads each write stands alone: a server that goes in the middle of the writes leaves the rest of them undone, among them removals that are right all the same, as both lists had been read.

## 9. Signals and leaving (A8)

`a8.py`: c1 with the defaults of a client (`leave_on_terminate` true, `skip_leave_on_interrupt` false), c2 with both turned round. Each has a service and a beaten TTL check over HTTP, and a service in a file.

| | c1: SIGTERM, SIGINT | c2: SIGTERM, SIGINT | `PUT /v1/agent/leave` |
|---|---|---|---|
| Exit code | **0** | **1** | 0 |
| Log | `Gracefully shutting down agent...`, `client starting leave`, `Graceful exit completed`, `Exit code: code=0` | `Graceful shutdown disabled. Exiting`, `serf: Shutdown without a Leave`, `Exit code: code=1` | `client starting leave`, `Requesting shutdown` |
| Time from the signal to the end | 3.5 to 11 s: some 3.2 s after the leave, and at times 7 s more at `shutting down client` | below 1 s | the answer 200 comes at the very end, after 4 to 11 s |
| Catalog | **node, services and checks are gone 0.2 to 0.6 s after the signal**: the leader removes the node (`deregistering member: ... reason=left`) | all stay; 4 to 6 s later `serfHealth` turns `critical` (`Agent not live or unreachable`) | as for c1 |
| Member list | `left` | `failed` | `left` |

- **The agent sends no RPC for its leave**: no deregistration, only Serf's leave.
- **The data directory stays as it is.** After the next start the agent joins, and node, services, checks, status and `Output` of the beats are back with the first sync, 1.5 to 3.5 s after the start. This also holds after a leave: nobody clears its services.
- Without a server the leave takes the same steps and ends with 0.

**SIGHUP** (`Caught: signal=hangup`) reads the files again, does not end the agent, and syncs at once:

- A service in a new file is registered 30 ms later, a changed one is changed, one that is no longer in the files is deregistered. What came over HTTP stays.
- A file that cannot be read: `[ERROR] agent: Reload config failed: error="failed to parse ...: unexpected end of JSON input"`; the agent goes on with what it had.
- A changed `node_name` does nothing and logs nothing.

The `token` of a service in a file is the `Token` of its `Catalog.Register`.

Not tried: a second signal during the leave; which other keys a reload takes: `agent-operations.md` 7.

### 9.1 `rejoin_after_leave` (H3)

`m16/h3rejoin.py`: a server s1 that stays, servers s2 and s3, clients c1 and c2; s2 and c1 have the key. Nobody has `retry_join`; they join once over HTTP. Times are from the start of the container, at a load of 30.

| Stopped by | With the key | Without it |
|---|---|---|
| a leave: SIGTERM of a client, `consul leave` of a client or a server | **has joined again 0.4 to 0.7 s after its start** | **stays alone**, for the 45 s watched; one that is told to join is back at once |
| no leave: SIGKILL, SIGTERM of a server (its default, exit code 1) | is a member again, as fast | **the same** |

- **What counts is the key at the start, not at the leave**: left with the key and started without it: alone. Left without it and started with it: a member again.
- With the key the log says `serf: Ignoring previous leave in snapshot`, once for each line `leave` in `serf/local.snapshot`, then in both cases `serf: Attempting re-join to previously known node: s2: 10.92.163.12:8301` and `serf: Re-joined to previously known node: ...`.
- It asks **the members that the file has as alive, servers and clients, in random order, and is content with the first that answers**. In run 1 this was a client that was itself alone: the two then had each other and no server, until somebody joined one of them. Nothing tries again.
- A server does the same in both its pools (LAN and WAN), and comes back into Raft as a non-voter first.
- Without it the only signs are `agent.router.manager: No servers available` every 5 s and errors of the calls.
- **Events:** after a rejoin from the file `/v1/event/list` has those that were fired while the agent was away, and none from before it left. After a leave without the key and a join over HTTP it has none of either.

**Rulings.** **M16-Q13 is confirmed**: without the key a `leave` clears what the file knows, with it the line is ignored, clocks included. It holds for a server too, in both pools.

**Rulings.** M9-Q13 is confirmed in all points but SIGHUP, which does reload here (planned for M13). M9-Q14 is confirmed for a definition in a file.

## 10. The calls behind a question (A9)

`a9.py`: every question to c1, then the calls on its `0x04` connection. All have `Datacenter`; an empty `Source` is left out here.

### 10.1 DNS

| Question | Calls |
|---|---|
| `NODE.node` A | `Catalog.NodeServices` (`Node`, `AllowStale`) |
| `SERVICE.service` A and SRV, also `consul.service` | `Health.ServiceNodes` (`ServiceName`, `AllowStale`, `MaxStaleDuration` 87600 h, `HealthFilterType` 1); with a tag also `ServiceTags` and `TagFilter` |
| `SERVICE.connect` | the same with `Connect` |
| `SERVICE.virtual` | `Catalog.VirtualIPForService` |
| `NAME.query` | `PreparedQuery.Execute` with `Agent` (the agent's node) and `Source.Ip` (the client's address) |
| **PTR** | **`Catalog.ListNodes`; if no node has the address, `Catalog.ServiceNodes` with `ServiceAddress` and no `ServiceName`.** Both `AllowStale`. IPv6 the same |
| NS, SOA of the domain | `Health.ServiceNodes` of `consul` |

**Without a server** a name answers `SERVFAIL`; but **PTR answers `NXDOMAIN`**, as if the address had no name, NS an empty `NOERROR`, and SOA the SOA alone.

### 10.2 HTTP

| Route | Calls |
|---|---|
| `status/leader`, `status/peers` | `Status.Leader`, `Status.Peers`, with `Datacenter` |
| `catalog/datacenters` | `Catalog.ListDatacenters` with an empty body |
| `agent/self`, `agent/members`, `agent/metrics`, `agent/service*`, `agent/health/*`, `event/list` | **none** |
| `query/:q/execute`, `/explain` | `PreparedQuery.Execute`, `PreparedQuery.Explain`, `Agent` with the agent's node |
| `internal/ui/services` | `Internal.ServiceDump` |
| `catalog/services?cached` | `Catalog.ListServices` with `AllowStale`, `UseCache` and `MaxQueryTime` 10 min, then the same with `MinQueryIndex` and `AllowNotModifiedResponse`: the cache keeps a blocking call open |
| `health/service/:s?cached` | none here: `Subscribe` (section 11) |
| the other reads | the call of the same name as at a server (`rpc.md` 5.1) |

Without a server: `status/leader`, `status/peers` and `catalog/datacenters` 500 `No known Consul servers`; `agent/self` 200, as in section 7.

**Rulings.** M9-Q4 is confirmed, for PTR to the letter: `ListNodes` first, `ServiceNodes` with `ServiceAddress` second. The `NXDOMAIN` for PTR without a server is worth a ruling: it tells a resolver something false.

## 11. `Subscribe` on the RPC port (B1 to B3)

The transport is in `rpc.md` 8.2. Messages are written here as `{field: value}` without a schema, since none was read: the numbers are recorded, the names next to them are given by what the field holds.

### 11.1 The messages (B1)

`b1.py`: `sub.py` calls `/subscribe.StateChangeSubscription/Subscribe` at a server itself, while entries come, change and go.

**The request:**

| Field | Holds |
|---|---|
| 1 | the topic, a number (below) |
| 4 | an index to go on from (11.3); absent for a new stream |
| 5 | the datacenter |
| 9 | 1: everything of the topic, for topics that allow it |
| 10 | `{1: key}`: one name. `web` and `WEB` are the same |

Field 3 is a text in the agent's request with a token (11.2). A field of a wrong type or number is ignored.

**The answer** is a stream of messages, each with the index in field 1 and one of these:

| Field | Holds |
|---|---|
| 2: 1 | the snapshot ends here |
| 4 | `{1: message, 1: message, ...}`: several events of one index, each with its own field 1 |
| 10 | an event of a service's health: `{1: 1 if it goes, else absent, 2: instance}` |
| 11 | an event of a config entry: `{2: entry}` |
| 12 | an event of the service list: `{1: 1 if it goes, 2: name, 3: {}}` |

**The snapshot** comes at once: for a service **one message for each instance**, never a batch (6 instances, 6 messages), then `{1: index, 2: 1}`. All carry the same index. A service without an instance: only `{1: index, 2: 1}`. The service list comes as one batch.

**An instance** is `{1: node, 2: service, 3: check, 3: check, ...}`, the checks of the node and of the service together. `m10/b4.py` (B4) registered an instance with one field at a time, over RPC, for every field that `unsu-structs` has of a service, its proxy and a check; the numbers are what each event had more than the one without the field. Those of the node are from `b1.py`.

| Message | Fields |
|---|---|
| node | 1 `ID`, 2 `Node`, 3 `Address`, 4 `Datacenter`, 5 `TaggedAddresses` `{1: key, 2: value}` repeated, 6 `Meta` the same, 7 the indexes `{1: CreateIndex, 2: ModifyIndex}`, 10 `Locality` `{1: Region, 2: Zone}` |
| service | 1 `Kind`, 2 `ID`, 3 `Service`, 4 `Tags` repeated, 5 `Address`, 6 `Meta`, 7 `Port`, 8 `Weights` `{1: Passing, 2: Warning}`, 9 `EnableTagOverride`, 11 `Proxy`, 12 `Connect`, 14 the indexes, 15 `TaggedAddresses` `{1: key, 2: {1: Address, 2: Port}}`, 16 `{}`, 17 `SocketPath`, 19 `Locality`, 20 `Ports` `{1: Port, 2: Name, 3: Default}` repeated |
| `Connect` (service, 12) | 1 `Native`, 3 `SidecarService`, 4 `PeerMeta` `{1: SNI repeated, 2: SpiffeID repeated, 3: Protocol}` |
| `Proxy` (service, 11) | 1 `DestinationServiceName`, 2 `DestinationServiceID`, 3 `LocalServiceAddress`, 4 `LocalServicePort`, 5 `Config`, 6 `Upstreams` repeated, 7 `MeshGateway` `{1: Mode}`, 8 `Expose`, 9 `Mode`, 10 `TransparentProxy` `{1: OutboundListenerPort, 2: DialedDirectly}`, 11 `LocalServiceSocketPath`, 12 `EnvoyExtensions` repeated, 13 `AccessLogs`, 14 `LocalServicePorts` `{1: Port, 2: Name, 3: Default}` repeated |
| `Expose` (`Proxy`, 8) | 1 `Checks`, 2 `Paths` `{1: ListenerPort, 2: Path, 3: LocalPathPort, 4: Protocol, 5: ParsedFromCheck}` repeated |
| `AccessLogs` (`Proxy`, 13) | 1 `Enabled`, 2 `DisableListenerLogs`, 3 `Type`, 4 `Path`, 5 `JSONFormat`, 6 `TextFormat` |
| an entry of `EnvoyExtensions` (`Proxy`, 12) | 1 `Name`, 2 `Required`, 3 `Arguments`, 4 `ConsulVersion`, 5 `EnvoyVersion` |
| an entry of `Upstreams` (`Proxy`, 6) | 1 `DestinationType`, 2 `DestinationNamespace`, 3 `DestinationName`, 4 `Datacenter`, 5 `LocalBindAddress`, 6 `LocalBindPort`, 7 `Config`, 8 `MeshGateway` `{1: Mode}`, 9 `CentrallyConfigured`, 10 `LocalBindSocketPath`, 11 `LocalBindSocketMode`, 12 `DestinationPartition`, 13 `DestinationPeer`, 14 `DestinationPort` |
| check | 1 `Node`, 2 `CheckID`, 3 `Name`, 4 `Status`, 5 `Notes`, 6 `Output`, 7 `ServiceID`, 8 `ServiceName`, 9 `ServiceTags`, 10 `Definition`, 11 the indexes, 12 `Type`, 13 `{}`, 14 `ExposedPort`, 15 `Interval` and 16 `Timeout` as text |
| `Definition` (check, 10) | 1 `HTTP`, 2 `TLSSkipVerify`, 3 `Header` `{1: key, 2: {1: value, 1: value}}`, 4 `Method`, 5 `TCP`, 6 `Interval`, 7 `Timeout`, 8 `DeregisterCriticalServiceAfter`, 9 `OutputMaxSize`, 10 `ScriptArgs` repeated, 11 `DockerContainerID`, 12 `Shell`, 13 `GRPC`, 14 `GRPCUseTLS`, 15 `AliasNode`, 16 `AliasService`, 17 `TTL`, 18 `Body`, 19 `TLSServerName`, 20 `H2PING`, 21 `H2PingUseTLS`, 22 `DisableRedirects`, 23 `UDP`, 24 `OSService`, 25 `TCPUseTLS`, 26 `SessionName` |

- **Fields with an empty value are absent**, but some messages are always there, empty or not: 7, 11 (with 7, 8, 10, 13 in it), 12, 14, 16 of a service; 8 of each upstream; 10 (with 6, 7, 8, 17 in it), 11, 13 of a check.
- Consul's agent shows a node without them with `"TaggedAddresses":null,"Meta":null` (`m10/logs/b5ping-1.txt` and `-2.txt`, each answer with `mute`), as an absent map and an empty one are the same message. What it shows of a service without `Meta` or `Ports`, and of whole numbers above 2^53, was not recorded.
- **Not in the message**: `MutualTLSMode` of a proxy, `IngressHosts` of an upstream, `LocallyRegisteredAsSidecar`. The catalog's HTTP answer does not show them either.
- **A duration** is `{1: seconds, 2: nanoseconds}`, each absent if 0: `1500ms` is `{1: 1, 2: 500000000}`, `1ns` is `{2: 1}`, 0 is `{}`. A negative one is negative in both parts.
- **Numbers are varints; a negative one takes ten bytes** (a `Port` of -1 is 2^64 - 1). `Port` has 32 bits: of 2^40, which the catalog's HTTP answer still has, nothing is left.
- **`Config` of a proxy and of an upstream, and `Arguments`**, are a map `{1: key, 2: value}` repeated, and a value is one of: `{1: 0}` null, `{2: number}` as a double, whole numbers too, `{3: text}`, `{4: 0 or 1}`, `{5: {1: {1: key, 2: value}}}` a map, `{6: {1: value, 1: value}}` a list. **Here empty values are there**: `false` is `{4: 0}`, an empty list `{6: {}}`, an empty map `{5: {}}`.
- **`Weights`**: 0 for `Passing` is replaced by the default in the catalog already, whatever `Warning` is: `{1: 1, 2: 1}`. With a `Passing` of 77 a `Warning` of 0 stays, and is absent.
- An empty text in `Tags` stays, as an empty field 4; an empty value in `Meta` as `{1: key, 2: empty}`.
- **A check that an agent has registered comes with an empty `Definition`**: HTTP, TCP, UDP, GRPC, H2PING, TTL and alias checks alike have only `Type`, and `Interval` and `Timeout` as text (`1.5s`, `1m30s`). A definition gets there only through `Catalog.Register`; without a `Type`, the server sets `ttl`, `alias` or `script` if the definition has `TTL`, an alias or `ScriptArgs`.

**What makes an event:**

| Change | Events |
|---|---|
| an instance comes; a field of the service or of one of its checks changes, the `Output` too; a check comes or goes | the whole instance, with all its checks |
| the same registration again | none, though the Raft index goes on |
| the node's address, or a check of the node | every instance of the node, in one batch if there is more than one |
| an instance goes, or its node | field 1 is 1; of the instance **only the node's name and the service as it was, no checks**. Several instances of one node: one batch |
| the service gets another name | it goes from the old name and comes under the new one |
| several instances in one transaction | one batch |
| `WEB` beside `web` | the same stream |

**Topics.** Refusals name some of them; the others were found by writing config entries.

| Topic | Holds | Asked for |
|---|---|---|
| 1 `ServiceHealth` | the instances of a service, by its name | one key; all: `grpc-status` 2 `topic ServiceHealth does not support wildcard subscriptions` |
| 2 `ServiceHealthConnect` | its Connect-native instances and its proxies, by the *destination's* name | one key |
| 7 `ServiceList` | the names of the services. A name comes with its first instance and goes with its last | all; one key: `grpc-status` 3 `topic ServiceList can only be consumed using WildcardSubject` |
| 3 mesh, 4 service-resolver, 5 ingress-gateway, 6 service-intentions, 8 service-defaults, 9 api-gateway, 10 tcp-route, 11 http-route, 13 the bound gateway, 16 jwt-provider, 17 exported-services | config entries | all, or one key |
| 12, 15, 18 | nothing seen; an empty snapshot | |
| 14 `IPRateLimit` | nothing seen | all; one key is refused |
| 0 `Unknown`, 19 `GlobalRateLimit`, 20 `InferenceGateway`, 99 | not looked into | one key is refused: `grpc-status` 3 `cannot construct subject for topic NAME`, with the name of the topic, or its number if it has none (`99`) |

Neither field 9 nor 10: `grpc-status` 3 `either WildcardSubject or NamedSubject.Key is required`. Every refusal comes as headers alone, with status 200, `grpc-status` and `grpc-message`.

service-router, service-splitter, proxy-defaults and terminating-gateway show up in no topic.

### 11.2 When an agent subscribes (B2)

`b2.py`: c1 has the defaults, c2 `dns_config.use_cache`.

| Read at c1 | How |
|---|---|
| `health/service/:name` with `?index=` above 0 or `?cached` | **`Subscribe`, topic 1** |
| `health/connect/:name`, the same | **`Subscribe`, topic 2** |
| the same with `?near=` | blocking RPC |
| either without `?index=` and `?cached` | one RPC, though a stream for the name may run |
| everything else: `health/ingress`, `/checks`, `/state`, `/node`, all of `catalog/`, `kv/`, `query/`, `config/`, `internal/ui/`, `coordinate/` | RPC, blocking with `?index=` |
| `?cached` on `catalog/service`, `/connect`, `/services`, `health/ingress`, `discovery-chain`; `agent/connect/ca/roots` always | one RPC for the answer and at once a blocking one that keeps the cache fresh |
| DNS | c1: RPC for each question. **c2: `Subscribe` for service and connect names, also for one that does not exist**; prepared queries by RPC |

**One stream for each set of parameters, shared by all who ask**: the name, connect or not, `tag`, `passing`, `filter`, `node-meta` and the token make a stream each, though the request on the wire is the same: the server sends everything and the agent filters. `?stale`, `?consistent`, `?dc=` with the own datacenter, `?cached` and `WEB` instead of `web` join the stream that is there; they do not reach the server.

- `X-Consul-Query-Backend: streaming` marks the answers from a stream. `?cached` says `X-Cache: HIT` if the stream runs already.
- **The token** goes in field 3 of the request, as text; without one the field is absent.
- **A stream ends 20 min after its last reader**: each was ended by the agent 1200 s after the last request for it, by `RST_STREAM` with code 8 (cancel). One that was asked for once a minute went on until 1200 s after the last time.
- The next request after that begins anew, without an index.

**For M10.** Streaming is an optimisation of the agent alone: no answer needs it, as the same route goes by RPC with `near`. What a client can see are the header, the index of a service without an instance (11.3) and the behaviour when a server goes (11.3).

### 11.3 The index, and what ends a stream (B3)

`b3.py`: three servers, a client agent c1, and `sub.py` at every server; a client waits at c1 on `health/service/web?index=N&wait=60s` all the time.

**The index in HTTP answers**

| Read | From the stream (`?index=`, `?cached`) | Plain read |
|---|---|---|
| a service with instances | the index of the last event of that service, the same as the plain read's here | the last change of the service |
| a service without one | **the index at which the server made the snapshot: the last change of anything in the catalog, not of a key in the KV store** | the Raft index, KV writes included |

So the 214 against 216 of `http-api.md` 3.4.4 is not a fixed distance; for a service without an instance the two always drift apart.

- `?index=` below the stream's index: at once. Equal: waits. **Far ahead (1000000): waits the whole time and answers with the real, lower index**, as a plain blocking read does (`catalog/service`).

**The index in a request (field 4)**

| Index sent | What the server does |
|---|---|
| absent | snapshot, end, then events |
| the index of the last event, and the server still has that event | **no message at all**, only later events |
| any other: lower, far ahead, or the right one after which the server has kept no event | `{3: 1}` **first: forget all you have**; then snapshot, end, events |

- **A snapshot can be an old one**: the server keeps it for a while and sends the events since then after it. A stream that began 4.5 s after a change started with the state before the change (index 19), its end, and then the change (41).

**What happens to a stream**

| Event | The stream | c1 | The client that waits at c1 |
|---|---|---|---|
| another server becomes leader | **nothing**, on the old leader, the new one and the third; events go on | nothing | nothing |
| restore of a snapshot | **ends at every server** with `grpc-status` 10 `subscription closed by server, client must reset state and resubscribe` | subscribes again at once **without an index**, and has the restored state 10 ms later | **is not woken**: it had index 48, the restored state has 45. It came back at the next event (54). New reads show the restored state at once |
| the server is killed | the connection ends | subscribes at another server within 10 ms, **with the last index**; gets `{3: 1}` and a snapshot | **503 `error reading from server: EOF`**, at once |
| the server is stopped by SIGTERM | `grpc-status` 2 `subscription closed by server, server is shutting down` | the same as after a kill | **500 `subscription closed by server, server is shutting down`** |

- After the two errors the next read of the client is answered at once and in full.
- c1 logs each end as `[ERROR] agent.rpcclient.health: subscribe call failed: err=... failure_count=1 key=web topic=ServiceHealth`.
- c1 opens its new `0x08` connection to one server and all its streams go there.

**For M10.** An agent of ours needs nothing at a leader change; must take `grpc-status` 10 as "start anew without an index"; must drop its state at `{3: 1}`. A server of ours may answer every index with `{3: 1}` and a snapshot: Consul's does so too in most cases.

### 11.4 When a subscription fails (B5)

`m10/b5.py`: agents with the defaults, and servers that `m10/feed.py` plays: each key fails in its own way, then goes well. A client asks for each key once a second for 5 min, then once a minute; for some a second one waits. `m10/b5cut.py`: three Consul servers, one of them cut off from the others.

**The agent never gives up.** A key that always failed was tried 24 to 27 times in 26 min, to the end of the run.

| Failure in a row (`failure_count` in the log) | Seconds until the next try |
|---|---|
| 1 | 0 |
| 2, 3, 4, 5 | 0.2 to 0.4, 0.4 to 0.8, 0.8 to 1.6, 1.6 to 3.2 |
| 6, 7, 8, 9 | 3 to 6.4, 6 to 13, 13 to 26, 26 to 52 |
| 10 and more | 50 to 120 |

- **A read does not start a try**: with one read a second the tries came by this table alone. A read with other parameters (`&passing`) has a stream of its own and tries at once.
- A snapshot sets the count back: the next failure is number 1.
- After a failure the agent keeps its state, and the next request has the last index (field 4).

**What counts as a failure**

| The server's answer to the request | What the agent does |
|---|---|
| closes the connection; `grpc-status` 14, 8, 10 or 2 before any message | **5 tries make one failure**, about 1, 2, 4 and 5 s apart, 9 to 14 s in all: `max retries exhausted: failed after 5 attempts: rpc error: code = Unavailable desc = error reading from server: EOF` |
| `grpc-status` 12; any status after the first message; a message that is too large or out of place | a failure at once |

- With three servers each try goes over a new connection, as a rule to another server; with one server all go there, at the same intervals.
- Closed once, the snapshot came 0.9 s after the first request; closed 5 times, after 12 s; 20 times, 52 s; 60 times, about 6 min.

**What a read gets meanwhile**

| Read | Answer |
|---|---|
| the agent has a state | the last state, at once |
| none yet, and a failure falls into the wait | the error: **503** for a closed connection and status 14, **429** for 8, **500** for the others, with the text of the log |
| none yet, and the wait ends first | **200, `[]`, `X-Consul-Index: 1`** |
| one that waits with the index of the state when a failure comes | the error |

**The third row is a trap**: a client with a short `wait` takes a service whose stream does not come for one without instances.

**Odd streams**

| The server | The agent |
|---|---|
| sends nothing for 20 s, then a snapshot | takes it |
| never sends anything | keeps the stream and does not subscribe again; reads get `[]` as above |
| sends half of a snapshot, the other half 10 s later | shows nothing until the end of the snapshot |
| `{3: 1}` after a snapshot | **a failure**: `unexpected event type for service health view: *pbsubscribe.Event_NewSnapshotToFollow`. The waiting read gets a 500, the agent subscribes again at once |
| a snapshot without `{3: 1}` to a request with an index | a failure as well: `... *pbsubscribe.Event_EndOfSnapshot` |
| two messages with the same index after the snapshot, 10 s apart | takes both; **a read that waits with that index is not woken by the second**, new reads show it |
| an event with a lower index | takes it, the index goes down; a waiting read is not woken |
| a message of 1, 4, 5, 8 MiB (8388608 bytes) | takes it |
| one byte more, or 20 MiB | a failure, again and again: `ResourceExhausted desc = grpc: received message larger than max (8388609 vs. 8388608)` |
| a change above 1 MiB in several messages, all but the last with the index that the agent has already, the last with the new one (`m10/large.sh`, at an unsu server) | takes them; **a read that waits wakes once, with the last, and has the whole change** (10 of 10 changes, 8 instances each) |

**PINGs** (`m10/b5ping.py`). The agent sends an HTTP/2 PING every 30 s on a connection with a stream. **One without an answer for 10 s ends the connection**: at most 40 s after the server fell silent. It is a failure at once (no 5 tries), `keepalive ping failed to receive ACK within timeout`; a waiting read gets a 503 with that text, and the agent subscribes at another server in the same moment, with its last index. It is the same whether only the PINGs stay without an answer or every packet of the server is lost.

**A server without a leader** (port 8300 between it and the other two dropped for 60 s, once as a follower, once as the leader):

- **No stream ends**, neither that of the agent nor those of `sub.py`; nothing comes.
- A new `Subscribe` there is answered as always, with the old state and the end of the snapshot. So are `?index=1`, with and without `&passing`.
- After the cut the event that was missed came within 0.3 to 2.3 s, on all streams.
- The agent's RPCs go to another server meanwhile (`cycled away from server`), its streams stay.

**Rulings of the M10 plan.** Q7 (a server without a leader goes on with its state): confirmed. Q9 (close the connection instead of refusing): the agent treats it as it treats `grpc-status` 14, and "ten of them and the agent says `[]`" is wrong, it always comes back. Q10: 1 MiB is fine; **of a message above 8 MiB an agent of Consul never gets anything**, so 64 MiB is too much. Q13: `{3: 1}` first is right for a request with an index, and only there. The risk of an agent that gives up is none. Q12: PINGs must be answered within 10 s. Q4: `grpc-status` 10 is one more failure; a slow reader was not looked at.

### 11.5 The datacenter of a subscription (B6)

`m10/b6.py`: a server and a client agent of `dc1`, a server of `dc2` in the WAN pool; `other` is a datacenter that nobody knows.

| Field 5 at a server of `dc1` | What comes |
|---|---|
| absent, empty, `dc1` | the instances of `dc1` |
| `dc2` | the instances of `dc2`, with its indexes, and later events; with an index in field 4 first `{3: 1}`. The server fetches them |
| `other`, but also `DC1` and `DC2`: **the case of the letters counts** | nothing for 11 to 13 s, then `grpc-status` 14 `max retries exhausted: failed after 5 attempts: rpc error: code = Unavailable desc = resolver error: resolver produced no addresses` |

| Read at the client agent | `dc=dc2` | `dc=other`, `DC1`, `DC2` |
|---|---|---|
| plain | RPC through the server of `dc1` | 500 `rpc error making call: No path to datacenter`, at once |
| `?index=1&wait=2s` | `Subscribe` with `dc2` in field 5 at a server of `dc1`, `streaming` | **200, `[]`, index 1 after 2 s**; the agent subscribes again and again as in 11.4 |
| `?cached` | the same | **no answer for a long time**: none in 60 s, or 503 at the next failure. It takes five times the server's 11 s until the agent counts one |

**Rulings of the M10 plan.** Q16 (another datacenter: `grpc-status` 2 `No path to datacenter`) is not what Consul does: it is status 14 after some 12 s, and the text belongs to the RPC.

### 11.6 Several changes in one transaction (B7)

`m10/b7.py`: `/v1/txn` with two changes of one service, so with one Raft index.

- **All events of one index that a stream gets come in one message**: `{1: index, 4: {1: event, 1: event}}`, for instances on one node and on several, and for one that changes beside one that goes. A single event comes without the batch.
- **An instance is in it once, as it is at the end of the transaction**: changed twice, changed together with its check, or gone and come again (one event, not a `1: 1`). One that comes and goes again within the transaction makes no message.
- **The order in a batch is not that of the transaction** and differs from run to run.
- The address of a node with three instances and one of these instances: three events, one batch.
- Two topics are two messages, each on its stream. A new stream gets the instances one by one, never as a batch.

### 11.7 Agents on their defaults, at Consul's servers and at unsu's (M10b)

`m10/agents.py consul|unsu RUN`: three servers and two agents, c1 without any setting for streaming, c2 with `dns_config.use_cache`. Two runs at Consul's servers gave the same 59 facts (`logs/agents-consul-1.txt`), and two at unsu's the same again but for `health/connect`, which is empty there. `m10/full.py`, two runs each: thousands of streams, and servers without a place for more.

**What is not always the same at Consul's servers**, so a test may not ask for it:

| Moment | A client that waits at c1 gets |
|---|---|
| the server of the stream is stopped by SIGTERM | 500 `subscription closed by server, server is shutting down`; or 503 `error reading from server: EOF`; or nothing until its `wait` ends. The log of c1 has the end of the stream in each case |
| a restore | nothing until the next change (11.3); or 500 `stream reset requested` |
| the servers are restarted one after the other, one of them without its data | one answer `[]` for a service with an instance in some 4300, in one of seven runs; none in five runs at unsu's servers |

**Many streams of one agent** (`full.py many`, names with one instance each, `?cached`):

| Names | At a server of Consul | At one of unsu when a connection took 4096 streams |
|---|---|---|
| 0 to 4094 | right, at once | right, at once |
| up to 4600 | right, at once | **`?cached` no answer in 15 s; `?index=1&wait=2s` 200 `[]`** |

So an agent opens no second connection to the same server, and the stream above the number that HTTP/2 allows waits without an error. Therefore a connection to unsu takes as many as its address may have, 8192, and 64 more: the next one is refused, which the agent understands. The 4600 are right there since. One agent alone with 8600 names (`full.py past 1|3`):

| Names | One server | Three servers |
|---|---|---|
| the first 8192 | right, also after a change | right |
| the rest, `?cached` | 503 `max retries exhausted: …` after up to 14 s; after some minutes of asking most have no answer in 15 s | right, within 1.4 s |
| the rest, `?index=1&wait=2s` | **200 `[]`** | right |
| the rest, `?index=1&wait=60s` | the 503 | right |
| the rest, plain | right | right |

At the one server the agent was refused some 24 000 times in seven minutes, all on the connection that had its 8192 streams. The connection stayed, and so did what they answer. (`h2` ends one after 1024 calls whose message comes more than 5 s after the refusal; the agent sends the two together.)

**A server that refuses with `grpc-status` 14** (`full.py full 1|3`): two more agents at the address of c1 have its 8192 places at the server s1; then c1 is asked for 300 names with an instance.

| | One server | Three servers |
|---|---|---|
| `?cached` | 503 `max retries exhausted: failed after 5 attempts: rpc error: code = Unavailable desc =` and the text of the server, after up to 14 s | **right for all 300 within 1.4 s, nothing in the log of c1** |
| `?index=1&wait=2s` | 282 to 294 times 200 `[]`, else the 503 | right |
| plain | right | right |
| places are free again | 180 to 259 right within 50 s, all after 2 min | |

The agent does the same there as in 11.4. The 300 tries again and again cost the server (a debug build) some 10 % of a processor, and it did not grow.

## 12. consul-template and envconsul as clients (S2)

`s2.py`: the released images of consul-template v0.43.1 and envconsul v0.14.1 with `-consul-addr` only, each through `proxy.py`, which writes down every request, to one server without ACLs.

### 12.1 The requests

All are `GET`, with `Accept-Encoding: gzip` and `User-Agent: Go-http-client/1.1`; **consul-template puts `?stale=&wait=60000ms` on every read that can block**, and `index=N` from the second on. In the table without the two.

| consul-template | Request |
|---|---|
| `key`, `keyOrDefault`, `keyExists` | `kv/KEY`; with `@dc1` also `dc=dc1` |
| `ls`, `safeLs`, `tree` | `kv/PREFIX?recurse=`: `ls` too fetches the whole tree and sorts out itself |
| `service "web"` | `health/service/web?passing=1`; `"t.web"` also `tag=t`; `"web@dc1~_agent"` also `dc=dc1&near=_agent` |
| `service "web\|any"`, `"web\|passing,warning"` | `health/service/web` without `passing` |
| `services`, `nodes`, `node "n1"` | `catalog/services`, `catalog/nodes`, `catalog/node/n1` |
| `node` | `agent/self`, then `catalog/node/OWN-NAME` |
| `datacenters` | `catalog/datacenters`, without parameters |
| `connect "web"` | `health/connect/web?passing=1` |
| `caRoots`, `caLeaf "web"` | `agent/connect/ca/roots`, `agent/connect/ca/leaf/web` |
| `partitions`, `exportedServices` | 404 and 400 from Consul CE too; tried again after 0.25, 0.5, 1, 2, 4 s |

| envconsul | Request |
|---|---|
| `-prefix app` | `kv/app?recurse=&stale=`, **without `wait`**; when it stays, with `index=N` |
| `-service-query web` | `catalog/service/web?stale=` |

- **A key that is not there is a 404 with `X-Consul-Index`, and both wait on that index.** A 404 without the header would make them ask without a pause.
- The one function that needs a route of phase 4 is `connect`, with the two of the CA.

### 12.2 A tool that stays

- One blocking read for each thing in the template, for ever; the next one goes out within a second of the answer.
- **The agent goes away:** the waiting reads end; consul-template asks again at once, then after 0.25 s, 0.5 s and so on, with the *old* index and goes on where it was. The restarted server had the same or a higher index, so an index that goes back was not seen here.
- **envconsul asked once more, at once, and after that no more**: a minute with the server back brought no request and no new start of its program (both runs).

### 12.3 `-dedup`

Two consul-templates with the same template use sessions, locks and `flags`, all of phase 1. The key is `consul-template/dedup/HASH/data`:

1. `PUT session/create` with `{"Behavior":"delete","LockDelay":"1ms","Name":"Consul-Template de-duplication","TTL":"15.000000s"}`, `session/renew` every 7.5 s, `session/destroy` at the end, sent twice.
2. The lock: `GET` with `wait=15000ms`, then `PUT ?acquire=SESSION&flags=3304740253564472344` with the body `__NO_DATA__`, then `GET ?consistent=` to watch it.
3. The holder alone reads the things of the template and writes its data with `PUT ?flags=...`, **without `acquire`, on the key that it has locked**. The others wait on the key.
4. When the holder ends, the session's `delete` removes the key; the other gets the lock some milliseconds later.

### 12.4 Their own test suites

Run in containers without a network, with Consul 2.1.1 in the path.

| Suite | Needs | Against Consul |
|---|---|---|
| consul-template, the root package | starts `consul` from the path itself | 1 of 1 |
| `manager` | the same | 13 of 14; `TestRunner_command` wants a program that the image does not have |
| `dependency` | `consul`, `nomad`, `vault` | not run |
| `watch` | `consul`, `vault` | not run |
| `config`, `logging`, `renderer`, `signals`, `template`, `child`, `test` | no agent | not counted |
| envconsul | no agent at all: 12 tests | 12 of 12 |

They cannot be told to use an agent that is there; a program named `consul` in the path works, as with the `api` suite (section 13), and has to take the same config file. Today's unsu refuses that file, so both packages end with `failed to start consul server: api unavailable`.

**Rulings.** P2-Q4: our own templates with the released programs come first. Of the tools' suites only `manager` and the root package of consul-template say anything about Consul; `dependency` would say most and needs Nomad and Vault.

## 13. The test suite of the Go `api` module (S1)

`fixtures/sdk/`: the tests of `github.com/hashicorp/consul/api` v1.35.1 (MPL-2.0), run as a black box in containers without a network. `results.tsv` has each of the 233 tests with its phase and its results; no code of the suite is kept.

### 13.1 How it gets its agent

- It starts **`consul` from the path**: first `consul version -format=json`, then for nearly every test `consul agent -config-file /tmp/TestNAME.../config.json`. Two tests give a second `-config-file` and change it for a reload.
- The config file is JSON with these keys: `node_name`, `node_id`, `performance.raft_multiplier`, `bootstrap`, `server`, `data_dir`, `segments` (null), `disable_update_check`, `log_level`, `bind_addr`, `addresses`, `ports` (`dns`, `http`, `https`, `serf_lan`, `serf_wan`, `server`, `grpc`, `grpc_tls`), `acl` (`enabled`, `default_policy`, `tokens.agent`, `tokens.master`), `connect` (`enabled`, `ca_config.cluster_id`), `skip_leave_on_interrupt`, `peering.enabled`, `version`; for some tests `primary_datacenter`, `datacenter`, `node_meta`, `ca_file`, `cert_file`, `key_file`.
- `ports.https` is set in every file, a certificate in hardly any: Consul takes that.
- It is ready for a test when `status/leader` names one **and `agent/connect/ca/roots` answers 200 with a root in it**; many tests also wait until `serfHealth` of the server is in the catalog. An agent without a CA runs no test at all.
- It stops the agent with SIGINT.

### 13.2 Results

Measured again on 2026-12-31 (H1) with `main` of that day (M9, M10a, M11 Tasks 1 to 4, M12 Tasks 1 to 3).

| Phase | Tests | Consul | unsu, helped, 12-30 | unsu, helped, 12-31 |
|---|---|---|---|---|
| 1 | 125 | 125 | 74 | **116** |
| 2 | 15 | 15 | 1 | 2 |
| 3 (ACLs) | 16 | 16 | 0 | 0 |
| 4 (config entries, CA, connect, peering) | 34 | 34 | 0 | 0 |
| none: no agent, or `/debug/pprof` | 43 | 39 | 34 | 34 |
| **all** | **233** | **229** | **109** | **152** (65.2 %) |

- **Two runs: 152 and 151.** In the second `TestAPI_HealthState_NodeMetaFilter` failed, see below. Nothing that passed the day before was lost, and no test that passes has the route of the wrapper as its subject.
- **Against Consul 4 always fail**: `TestAPI_SetupTLSConfig`, `TestAPI_ClientTLSOptions`, `TestAPI_Peering_List` and `TestAPI_Peering_Read_ErrorHandling` want certificates from outside the module. With a process for each test all others pass; in one process `TestAPI_OperatorRaftLeaderTransfer` (2 of 3 runs) and `TestAPI_LockLockUnlock` (1 of 3) failed now and then.
- unsu as it was then refused the config file: `version`, `peering`, `ports.https` without a certificate (since 2027-01-01 it takes the first two, and `shim-helped/` leaves them in); `agent/connect/ca/roots` is 404. "Helped" is without these keys and with an answer for the roots (`shim-helped/`), so this is what unsu could do.

**The 31 failures outside of Phases 3 and 4**, each found by comparing requests and answers at Consul and at unsu:

| Tests (`TestAPI_`) | Request | Consul | unsu | Comes with |
|---|---|---|---|---|
| `AgentReload`, `AgentReload_MultiPort` | `PUT agent/reload`, then `agent/services` has the changed service of the file, the second with `Ports` | 200 | 404 | M13 |
| `AgentLeave` | `PUT agent/join/IP:PORT`, `PUT agent/leave`, then `agent/members` of the other | 200 | 404 | M13 |
| `AgentForceLeave`, `...Prune`, `...Options` | `PUT agent/force-leave/NAME`, `?prune=1` | 200 | 404 | M13 |
| `AgentMembersOpts` | `PUT agent/join/IP:PORT?wan=1` to a server of `dc2`, then `agent/members?wan=1` with a filter, also a bad one (500) | 200 | 404 | M13, if a server of another datacenter can join |
| `AgentMonitor`, `AgentMonitorJSON` | `GET agent/monitor?loglevel=debug`, `&logjson=true` | a stream | 404 | M13 |
| `OperatorKeyringInstallListPutRemove` | `operator/keyring` with `POST`, `GET`, `PUT`, `DELETE` | 200 | 404 | M13 |
| `OperatorUsage` | `GET operator/usage` | 200 | 404 | M13 |
| `AgentJoin` | `GET agent/self`, then `PUT agent/join/...` | `DebugConfig` has **`SerfAdvertiseAddrLAN`** | the key is missing, and the test ends there | M13 **and this key** |
| `AgentMetrics` | `GET agent/metrics` | 200 | 404 | M13 **and a gauge `consul.HOSTNAME.runtime.alloc_bytes`**: with this gauge alone the test passes, without it it fails |
| `EventFireList`, `Headers` | `PUT event/fire/NAME` | 200 | 404 | M14 |
| `AgentScriptCheck`, `AgentChecks_Docker` | a check with `ScriptArgs`; with `DockerContainerID` | 200 | 400, a later version | M11 |
| `ClientTxnWrite` | a transaction with a service and a check of it that has a `ServiceName` | 200 | 409 `unknown service ID` | a fault of unsu: `http-api.md` 9.21 |
| `OperatorRaftLeaderTransfer` | a server that joins after a change of leader is a voter within some 7 s | after 2.1 s | after 10 s | a fault of unsu: `server.md` 9.5 |
| `UnixSocket` | `addresses.http` with `unix://` | | refuses to start | no plan (M16-Q2 as a reserve) |
| `AgentService` | `GET agent/service/foo` | `ContentHash` `1d5d568c14309fa8` | another one | never: the value is Consul's own (M12-Q7) |
| `AgentServices_SidecarService` | `Connect.SidecarService` | 200 | 400, a later version | Phase 4 |
| `RawV2ExportedServices` | `/api/multicluster/v2/exportedservices/...` | 200 | 404 | Phase 4 |
| `DebugHeap`, `...Profile`, `...Goroutine`, `...Trace` | `/debug/pprof/...` | 200 | 404 | never (M13-Q8) |
| the four that fail at Consul too | | | | never |

- **A fault that shows now and then:** in 4 of 533 starts the agent of a server logged `the catalog does not follow the services and checks of this agent error="the answers do not belong together"` right after the leader had put its node into the catalog. It then did not try again for as long as the test ran (9 s), so the node had no `node_meta`. It failed one test in one run.

**Rulings.**
- **P2-Q3 is confirmed**: a program named `consul` in the path is all that the suite needs, with the two helps of M16-Q3.
- **M16-Q2: 164 can be reached, but only with M13.** 152, and 13 with M13, 2 with M11, 2 with M14, 1 with the transaction: **170**; 171 with the voter, 172 with the unix socket. Without the key and the gauge above it is 168, without the WAN join too 167.
