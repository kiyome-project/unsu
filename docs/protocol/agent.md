# What a client agent does

Status: M9r, 2026-12-30: recordings A1 to A9 of Consul 2.1.1, two runs each.

## 1. Method

Black box only: the official image of Consul 2.1.1 (pinned in `devenv/compose.yaml`), its HTTP API, its log at level `debug`, the files in its data directory, and the packets between its agents. No Consul source, release note or changelog was read.

`fixtures/server/m9/` has one script for each case, named after it (`a2.py RUN`), on top of `lab.py`; what a run saw is in `logs/CASE-RUN.txt`, with seconds since its start. Every run has an `--internal` podman network of its own with static addresses, 10.92.86.0/24 and up, joined by address, and removes it with its containers and their volumes. `lab.py` reads the calls on port 8300 from the packets on the bridge, looks at `/v1/catalog/node-services/:node` and `/v1/health/node/:node` of a server ten times a second (*catalog*), and at the agent's own `/v1/agent/services` and `/v1/agent/checks` twenty times a second (*itself*).

Every section ends with the rulings of the M9 plan that it confirms or refutes.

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

Not tried: a sync that breaks off in the middle or reads only a part; a server that is a follower; Connect services.

**Rulings.** M9-Q9 is confirmed but for one row: the service ID `consul` is left alone **on every agent, not on servers only**. That a deregistered service takes its checks with it does not spare the agent a request for each check.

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
| `node-id`, `checkpoint-signature`, `serf/local.snapshot` | | not looked at here; `node-id` is missing as these agents get their ID by flag |

- `HASH` is 64 hex digits and depends on the ID alone: a service or check has the same name in every run, and a check's state the same as the check.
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

## 7. Without a server (A6)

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
