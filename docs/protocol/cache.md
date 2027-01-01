# The agent's cache, and `?hash=`

Status: M12r, 2026-12-31: recordings D1 and D2 of Consul 2.1.1, two runs each.

What is known from before is not repeated: which routes of a server send `X-Cache`, refused `Cache-Control` values, streaming errors (`http-api.md` 9.5); when an agent subscribes, and that a stream ends 20 min after its last reader (`agent.md` 11.2).

## 1. Method

Black box only: the official image of Consul 2.1.1 (pinned in `devenv/compose.yaml`), its HTTP API and DNS, its log, its metrics, and the calls between agent and server read from the packets. No Consul source, release note or changelog was read.

`fixtures/server/m12/` has one script for each case, on `server/m9/lab.py`; what a run saw is in `logs/CASE-RUN.txt`. Each run has an `--internal` network of its own, 10.92.171.0/24 and up. The load of the machine (3 to 25 on 14 cores) is in each log. `cache.sh` runs the same with unsu's agent and compares (`unsu-known.txt` has the differences).

| Script | Section |
|---|---|
| `d1time.py` routes, `Age`, `Cache-Control`, keys, index, errors | 2, 3 |
| `d1kinds.py`, `d1many.py`, `d1stall.py` how entries follow changes | 4 |
| `d1idle.py` entries nobody asks for | 4.3 |
| `d1stale.py`, `d1gone.py`, `d1back.py` without a server, without a leader, and after it | 5 |
| `d1dns.py`, `d1node.py`, `d1query.py` DNS | 6 |
| `d2.py` `?hash=` | 7 |

## 2. Three kinds of entries

| Kind | Routes with `?cached` | First read | Later |
|---|---|---|---|
| **stream** | `health/service/:s`, `health/connect/:s` (not with `near`) | `MISS`, one `Subscribe` | `HIT`, `Age: 0` always |
| **refreshed** | `catalog/services`, `catalog/service/:s`, `catalog/connect/:s`, `health/ingress/:s`, `health/service/:s?near=`, `discovery-chain/:s`, `connect/intentions/match`; `agent/connect/ca/roots`, also without `?cached` | `MISS`, one call, and at once a blocking one with the index of the answer | `HIT`, `Age: 0` while the blocking call is out |
| **kept** | `catalog/datacenters`, `query/:id/execute` | `MISS`, one call | `HIT`, `Age` counts the seconds |

- `agent/connect/ca/leaf/:s` says `MISS` twice in a row, although the second read sends nothing.
- No `X-Cache`: `catalog/nodes`, `catalog/gateway-services/:g`, `health/checks/:s`, `config/...`, `internal/ui/...`, `connect/ca/roots`, `event/list`, `kv/...`.
- A `MISS` has no `Age`. No answer has a `Cache-Control`.
- A server's own agent has the same cache with the same headers.
- `X-Consul-Index`, `-Knownleader` and `-Lastcontact` are those of the answer in the cache; `-Effective-Consistency` is that of the request.

**What makes an entry of its own**

| | |
|---|---|
| `catalog/services` | `node-meta`, `filter`, the token |
| `catalog/service/:s` | `tag`, `node-meta`, `filter`, the token |
| `health/service/:s` | `tag`, `node-meta`, `filter`, `passing`, the token; `near` leaves the stream |
| `query/:id/execute` | `limit`, the token, **the name's upper and lower case** (not for services) |
| never | `stale`, `dc=` with the own name, `wait`, `index`, `pretty`, unknown ones, `limit` elsewhere; `near` for `catalog/service` |

- **`near` with `?cached` on `catalog/service` answers from the entry without it.** `query/:id/execute` ignores `near` likewise.
- `?cached&consistent`: 400 `Cannot specify ?cached with ?consistent, conflicting semantics.`
- **An error is not kept**: each read asks again. For the *refreshed* kind the agent goes on asking on its own after an error (a bad filter, `dc=nope`).
- A service that does not exist is an answer, and is kept.
- Ten first reads at once are one call for *stream*, *refreshed* and `query/:id/execute`; those that waited say `MISS` or `HIT`. With `max-age=0` each makes its own.

## 3. `Cache-Control`

Without `?cached` it does nothing. **For *stream* and *refreshed* entries it does nothing either**: `max-age=0` and `must-revalidate` are a `HIT` with `Age: 0`, even if the entry is long wrong (4). For *kept* entries:

| | |
|---|---|
| nothing | `HIT`, whatever the age |
| `max-age=N` | `HIT` up to N seconds, then a call and `MISS` |
| `max-age=0`, `must-revalidate`, alone or with `max-age=60` | always a call, `MISS` |
| `max-age=-1`, `max-age` without a value, `s-maxage`, `no-cache`, `no-store`, `only-if-cached` | no effect |
| **`stale-if-error=N`** | **no effect in any combination** (5.1) |

- The name in any case; of two `max-age` the last counts. The new answer replaces the entry.

**With an index**

| | `?cached&index=N&wait=W` |
|---|---|
| *stream*, *refreshed*, N below the entry's | at once, `HIT` |
| N equal or above | waits for a change or for W; `MISS`, with `Age` absent |
| *kept* | never waits |

## 4. How an entry follows a change

### 4.1 Streams

Always: the new state was in the next read, 2 to 8 ms after the answer to the registration. Five changes in each run, none lost.

### 4.2 Refreshed entries stop

**After each change that arrives, the agent sends the next blocking call only half of the time. If it does not, the entry stays as it is, with `HIT` and `Age: 0`.** Entries that equal the uncached answer 1 s after each of six changes, all of them changed at once, 4 to 15 s apart (`d1kinds.py`, of 40, run 1 / run 2):

| Change | 1 | 2 | 3 | 4 | 5 | 6 |
|---|---|---|---|---|---|---|
| `catalog/services` | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 |
| `catalog/service` | 40 / 40 | 16 / 18 | 7 / 10 | 4 / 5 | 2 / 1 | 0 / 1 |
| `health/service`, near | 40 / 40 | 22 / 16 | 10 / 12 | 8 / 7 | 4 / 3 | 3 / 0 |
| `health/service`, a stream | 40 / 40 | 40 / 40 | 40 / 40 | 40 / 40 | 40 / 40 | 40 / 40 |
| `discovery-chain` | 40 / 40 | 16 / 23 | 10 / 10 | 5 / 6 | 3 / 5 | 3 / 2 |
| `intentions/match` | 40 / 40 | 22 / 20 | 9 / 13 | 3 / 8 | 0 / 5 | 0 / 3 |

`d1many.py`, 100 entries and eight changes, says the same: 100, 46, 19, 8, 4, 2, 2, 1 and 100, 49, 29, 12, 9, 3, 2, 2 for `catalog/service`.

- The first change arrives, as the call for it is out already. It makes no difference whether somebody reads between the changes.
- The packets show it: the reply comes, and no call follows. In a first run, whose log is not kept, an entry was still wrong 6 min later, although it was read some hundred times a second.
- **What wakes it:** a read with an index equal to the entry's or above it (`MISS`, the new state), which is what a client that watches does: a watcher with `?cached&index=` saw every change. A restart of the agent.
- **What does not:** a plain `?cached`, `max-age=0`, `max-age=1`, `must-revalidate`, `stale`, `index=1`, `index=0`, a read without `?cached`.
- `NAME.node` over DNS with `use_cache` has no such fault (6).

**`catalog/services` does not even take the first change.** The agent's blocking call has `AllowNotModifiedResponse`. The server's reply to it has the new index and the new services, **and `NotModified: true`**, although a tag changed or a service came; the agent then keeps the old list and the old index. The replies for the other routes are taken. A read with a high enough `index` gets the new list.

Both are faults, not a model. **A server of ours must not set `NotModified` when something changed**: a 2.1.1 agent believes it.

### 4.3 Entries nobody asks for

Entries read once, then again after 5, 15, 25, 45, 60 or 78 min, each time others (`d1idle.py`):

- *Stream*: ends after 20 min (`agent.md` 11.2); a `MISS` after 25 min and later.
- *Kept*: **still a `HIT` after 78 min**, `Age: 4681`. No limit was found.
- *Refreshed*: still a `HIT` with `Age: 0` after 78 min, whether the refreshing goes on or not. A blocking call asks for 10 min; it comes back after 10.1 to 10.8 min, and then too the next one is sent only half of the time. Of 24 entries of `catalog/service` and `discovery-chain` in both runs 9 were asked for again after 10 min, 5 after 20, 1 after 30. `agent/connect/ca/roots` went on to the end in both runs.
- Nothing asked for them in between, so reading is not what keeps an entry.

## 5. Without a server

### 5.1 What is answered

The only server killed; the same 12 s and 150 s after it.

| | Answer |
|---|---|
| *stream* | `HIT`, `Age: 0`, the last state |
| *refreshed* | `HIT`, the last state, `Age` counts from the moment the blocking call broke |
| *kept*, no `Cache-Control`, or not older than `max-age` | `HIT` with its `Age` |
| *kept*, **`max-age=0` or `must-revalidate`** | **200 `MISS` with the old answer**, no word of the error |
| *kept*, older than `max-age=1` or `5` | 500 `No known Consul servers`, **with `stale-if-error=600` too** |
| *kept*, `max-age=1, must-revalidate` | the same 500 |
| never read before | 500 `No known Consul servers` |

- An entry that was refused once with 500 is still there: without `Cache-Control` it is a `HIT` again.
- There is no limit of age for any of them (up to 10 min seen).
- A server that hangs (SIGSTOP): the reads that need a call wait until the server is found dead (17 and 27 s), then the same as above; the others answer at once.

**A server without a leader** (two of three killed, 10 min): the broken blocking calls went to the survivor within 10 ms and stayed there; they are sent with `AllowStale`, so it takes them. `Age` of one entry counted to 13 at least and was 0 at the next look, 40 s after the kill. `query/:id/execute` works, with `X-Consul-Knownleader: false` and a `X-Consul-Lastcontact` of up to 610000. `agent/connect/ca/roots` needs the leader: its `Age` grew to 601. A read without `?cached` is 500 `No cluster leader` after 7 to 16 s.

### 5.2 When the server is back

- *Stream*: 3 to 27 s after the server leads again, as its pauses between tries say (`agent.md` 11.4). Then right.
- *Kept*: as before, by `max-age` alone.
- **Refreshed**: `d1back.py`, 20 entries of `catalog/service` for each outage; the services changed as soon as the server led again, looked at for 5 min:

| Server killed for | Followed, run 1 / run 2 | The others |
|---|---|---|
| 3 s (some 15 s until it led again) | 14 / 13 of 20, all within 10 s | the old state, `Age` goes on counting |
| 30, 90, 200 s | **0 / 0 of 20** | the same; one or two with `Age: 0` |

  A failed call is repeated only half of the time as well: the metric `consul.cache.fetch_error` counted some 30 failures for 20 entries within 20 s, then no try more, even with the server back for 5 min. A plain `?cached` does not wake them.

## 6. DNS

| `dns_config` | Service and connect names | `NAME.node` | Prepared queries | PTR |
|---|---|---|---|---|
| default, or `cache_max_age` alone | a call for each question | a call | a call | a call |
| **`use_cache`** | *stream* | *refreshed* (`Catalog.NodeServices`) | *kept* | a call, never from the cache |
| `use_cache`, `cache_max_age` 4 s | the same | the same, **no effect** | *kept*, asked again when 4 s old | |

- `allow_stale = false` and `max_stale` change nothing with `use_cache`.
- Names that do not exist are kept as well: NXDOMAIN without a call. A prepared query that does not exist is asked every time.
- **With `use_cache` and no `cache_max_age` (`0s`) a prepared query keeps its first answer**: asked every 10 s for 48 min, it gave the address of the start, although the service had moved forty times; the agent sent one call in all. With `cache_max_age` 4 s and 2 s one call every 4 to 5 s and 2 to 3 s.
- **`NAME.node` is refreshed without the fault of 4.2**: 30 names followed six changes, all of them. After an outage of 5 and 40 s all were right again within some 20 to 80 s.
- Without a server: names from the cache go on without a sign of it (90 s and more); a prepared query within `cache_max_age` too, then SERVFAIL. Without `use_cache` all SERVFAIL. **PTR is NXDOMAIN, not SERVFAIL, in every setting.**

## 7. `?hash=` (D2)

**One route has it: `GET /v1/agent/service/:id`.** `d2.py` asked 28 routes, among them `agent/services`, `agent/checks`, `agent/health/service/...`, `agent/connect/ca/leaf/:s`: none of the others sends `X-Consul-ContentHash`, none waits for a `hash`.

### 7.1 The parameter

- Waits if `hash` is exactly the present one; else answers at once. Upper case, a part of it, an empty one: at once. Of two the first counts. `index` does not matter, but `index=abc` is 400 `Invalid index`.
- `wait`: none, empty or `0s` is 5 min (304 to 315 s), `20m` is cut to 10 min (604 and 618 s). **A negative one does not end** (`-1s`: no answer in 25 min). Up to 1/16 is added to each (2 s: 2.04 to 2.12 s). `wait=1` and `abc`: 400 `Invalid wait time`.
- When the time is over: 200 with the whole body and the same hash.
- **Woken by a change, with the state right after it**: of a change and a change back at once the waiter got the first.
- The service goes: 404 `unknown service ID: web` at once. One that is not there: 404 at once, no waiting for it. The agent stops by SIGTERM: 200 with the old state before it ends.
- `stale`, `cached`, `filter`, `dc=nope`: ignored. HEAD: 405.
- Works the same without a server.

### 7.2 What is in the hash

| Changes it | Does not |
|---|---|
| name, ID, port, address, socket path | the same definition again |
| tags, **their order**, a tag twice | the order of the meta keys |
| meta | none or `[]`, none or `{}` |
| weights | weights of 1 and 1, which are the default |
| `EnableTagOverride`, tagged addresses | the token |
| `Kind`, `Proxy` with `Config` and upstreams | checks, their status, maintenance |
| `Connect.Native` | `Connect.SidecarService`, **`Locality`** |
| | the node: the same on another agent, on a server and after a restart |
| | `service-defaults` for the service; another service |

- **It is a number in hex without leading zeros**, so now and then 15 digits (`bf6250c86308214`), not always 16 as `http-api.md` says.

## 8. What unsu does instead

What Consul does here is hardly wanted. The rulings are in the plan of M12 (`docs/superpowers/plans/2026-12-31-m12-cache.md`), each difference that the recorded cases show is in `fixtures/server/m12/unsu-known.txt`, and `docs/operating.md` ("What an agent keeps") says it for operators.

1. Refreshed entries that stop, with `Age: 0` (4.2), and after an outage (5.2): **what follows, follows**, and `Age` counts without contact, for streams too (M12-Q1). A server that is silent or has no leader is noticed after 40 s at most, where Consul's agent says `Age: 0` for as long as it lasts (5.1; M12-Q25). No unsu client asks for `NotModified`, and a server sets it only for the very index that was sent (M4c-Q130).
2. `stale-if-error` without effect, though spec 04 (API-006) names it, and `max-age=0` that hides an error (5.1): the first has its effect, the second is a 500 (M12-Q2). An error that a server gave never brings the old answer (M12-Q18).
3. `Cache-Control` without effect on streams and refreshed entries (3): one rule for all kinds; in contact the age is 0, so nothing changes (M12-Q3).
4. A prepared query over DNS that keeps its first answer with `use_cache` (6): without `cache_max_age` each lookup asks, and without a server the last answer goes on for `max_stale` (M12-Q4).
5. PTR as NXDOMAIN without a server (6): SERVFAIL, and never from the cache (M12-Q5). No name is denied from the cache (M12-Q17).
6. `near` ignored on cached `catalog/service` (2): it is part of the key (M12-Q6, Q9).
7. The hash, 15 or 16 digits: 16, the first of a SHA-256, zeros in front too (M9-Q10). A client only compares it, so both are right. What is in it is that of 7.2; a negative `wait` is 5 min (M12-Q7).

## 9. Not tried

- ACLs and tokens with rights; a token only made another entry here.
- Other datacenters; prepared queries with failover.
- `http_config.use_cache = false` again (`http-api.md` has it), and `use_streaming_backend = false`.
- `EnableTagOverride` with tags changed in the catalog, for the hash.
