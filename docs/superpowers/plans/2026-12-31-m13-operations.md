# M13: Operating an Agent. Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** An operator runs unsu agents with the commands known from Consul: `join`, `leave`, `force-leave`, `reload`, `maint`, `monitor`, `keyring`, `keygen`, `rtt`, `debug`, `operator usage|feature`, `snapshot decode`, and the log flags. A reload does all or nothing. No secret leaves the agent through its log.

**Architecture:** `unsu-http` gets the routes and one trait `Operate`, which the binary implements, as only the binary holds config sources, log and the end of the process. What a reload may change lies in one value behind a `watch` channel (`Live`); all else keeps its `Arc<Config>` and is named when it differs. The keyring queries go into `kiyome-gossip`, as Serf answers them, not the product. Metrics are a small registry with 10 s intervals; its names come in Phase 5.

**Tech Stack:** Rust 1.99.0, tokio, tracing, `tracing-subscriber` (feature `fmt`, JSON lines are written by hand with `serde_json`), kiyome-gossip (new tag), `tar` and `flate2` (both in the lock already), Podman.

**Requirements:** CLI-001 to CLI-004, API-007, API-009 (route and form), SEC-001 (certificates by reload), SEC-002, SEC-004, ARC-6, spec 03 (reload), spec 10 (log keys).

**Sources:** `docs/protocol/agent-operations.md` (E1 to E4), `fixtures/cli/agent/`, `fixtures/server/m13/`, `config.md` §3, §9.8 and the row of the log keys, `gossip.md` §8.5, §12, §13.5, `rpc.md` §9.2, §9.13, `snapshot.md` §5, `2026-12-30-phase-2.md` (row M13, carries, exit criteria), the phase's `rulings.md` (M9-Q3, Q13, Q18 to Q21), M11-Q10, M12-Q16; `agent.md` §13.2 (H1: what the Go `api` suite wants of these routes).

---

## Scope check

| Part | Delivers | Depends on |
|---|---|---|
| **M13a** (Tasks 1 to 6) | keyring queries, log, the commands that need no new route, recording E4 (done), `join`/`leave`/`force-leave`/`monitor`, metrics | `main` with #62 and #63 |
| **M13b** (Tasks 7 to 9) | keyring over HTTP and RPC, usage and feature, `debug` | 7: tag of Task 1; 9: Tasks 5 and 6 |
| **M13c** (Tasks 10 to 13) | reload, the recorded cases, mixed clusters, documents | 10, 11: **M11 Task 6 and M12 Task 3 merged**, Task 2; 12, 13: all |

**What can run beside M11 and M12, and what is shared**

| Task | Beside M11/M12? | Files shared with them |
|---|---|---|
| 1 | yes, other repository | none |
| 2 | yes | `unsu/src/agent.rs` (flags), `unsu-config/src/{keys,config,flags}.rs`: lines are added, whoever merges second takes both |
| 3 | yes | `unsu-agent/src/local.rs`: a few lines in `maintenance` (Q12); M11 Tasks 5 to 7 work in that file |
| 4 | done | |
| 5 | yes | `unsu/src/agent.rs` (`run_until`), `unsu-http/src/lib.rs` (M12 Task 2 adds the cache to `Api`), `unsu-http/src/debug_config.rs` (two lines; Task 10 and M15 Task 2 work there too) |
| 6 | yes | `unsu-agent/src/client.rs` (one counter; M12 Task 5 works there); `unsu/src/agent.rs`, `unsu-config/src/{keys,config}.rs` (two `telemetry` keys) |
| 7 | yes | `unsu-http/src/lib.rs`; `docs/protocol/schema/` and the generated structs (M14 Task 2) |
| 8 | yes | `unsu-server/src/lib.rs` (M12 Task 4); `docs/protocol/schema/` and the generated structs |
| 9 | yes | none |
| 10 | **no** | `unsu-dns`, `unsu-config`, `unsu/src/agent.rs` |
| 11 | **no** | `unsu-checks/src/{plan,out}.rs`, `unsu-agent/src/{files,sync,local}.rs`, which M11 Tasks 5 to 7 rebuild; the runners of `sched.rs` must exist |
| 12 | after 11 | `.github/workflows/nightly.yml`, the job `compat-mixed` |

**One worker at a time has a shared file.** `.github/workflows/nightly.yml` and the job `compat-mixed` are changed by M11 (Tasks 8, 9), M12 (9), M13 (12), M14 (9) and M15 (8); `docs/protocol/schema/` with `cargo xtask structs-gen` by M13 (7, 8) and M14 (2). Who needs one of them asks the controller, merges, and gives it back.

One implementer: 2, 1, 3, 5, 6, 7, 8, 9; then 10, 11. With two: one takes 1, 7, 3, 9, the other 2, 5, 6, 8. Each task merges alone.

Not here: `event`, `watch`, `watches`, `exec` (M14); `retry_join` with cloud providers (M15); syslog, systemd checks, pid file (Phase 5); metric names beyond the four of Q14, and sinks (Phase 5); `auto_reload_config` (not recorded; stays refused as a flag); ACL rights of these routes (Phase 3); other datacenters in `keyring` (with WAN federation, Task 7 says so in its answer), the join of a datacenter's servers over WAN by themselves (Phase 4); `debug -since`; `operator utilization` beyond its Enterprise text.

## Global Constraints

- **Repositories.** unsu, branches `m13a` to `m13c` from `origin/main`, pull requests only. Task 1 in kiyome-crates by its rules (tag, no product name). ronin is never pushed; its session is told that a tag comes, as ronin uses the same crate.
- **Clean room (spec 02).** Read only unsu `docs/` and `fixtures/`, kiyome-crates, ronin, the sources of Rust crates and public RFCs. Never Consul or HashiCorp source, release notes or changelogs, never github.com/hashicorp. A recorded value cites its section; what none holds carries `// ruling: M13-Qn`, a text of unsu's own `// unsu text`. What is missing is recorded, never remembered.
- **Similarity (CR-4).** No run of 30 or more tokens shared with Consul's tree.
- **Test-cluster isolation.** Agents run only on podman `--internal` networks with static IPs and join by IP. No agent publishes a port. Teardown removes only what the run created; processes are stopped by PID.
- **Errors.** `unwrap_used`, `expect_used`, `panic`, `indexing_slicing` stay denied outside tests; no `unsafe`.
- **Secrets (SEC-004).** Keys, tokens and private keys are `Secret` from the first byte read to the last use. No `Debug`, no log field, no error text and no `format!` holds one. Test keys and tokens are invented and carry the word `test`.
- **Determinism (ARC-7).** Time and randomness come through `Env` and tokio's clock.
- **Tests** carry `// req: <ID>`.
- **Coverage and mutation.** COV-2 90/80 for all crates touched, `unsu-config` and `kiyome-gossip` 95/90 (COV-3); patch 90 %. No surviving mutant that Task 12 does not explain in `Config::reloaded`, in the build of the new `Local`, in `guard.rs` and in the masking.
- **Gates.** `./dev sh -c 'cargo fmt --all --check && cargo clippy --workspace --all-targets -- -D warnings && cargo nextest run --workspace && cargo deny check && cargo machete && cargo xtask layers && cargo xtask structs-gen --check && cargo xtask schema-check && cargo xtask exemptions --check && cargo xtask trace && typos'`, then `./dev cov`.
- **Git.** Conventional commits, `git commit -s`, no attribution lines.

## Review Focus

| Input or condition | What must hold | Source | Test (task) |
|---|---|---|---|
| A reload with any one fault: file, certificate, key pair, service, check, log level, a limit | 500 with the text; services, checks (also those from HTTP), status, certificate, log level, DNS are what they were | §7.2, Q1 | `a_faulty_reload_changes_nothing` (11) |
| A registration over HTTP while a reload is checked | It is there afterwards | Q2 | `a_registration_beside_a_reload_stays` (11) |
| `kill -9` at any step of a reload | The next start has the old or the new set, never none | Q2 | `kill_in_a_reload` (12) |
| A reload of an unchanged file | No status, output, timer or index moves; the catalog gets nothing | Q2 | `the_same_file_touches_nothing` (11) |
| Reloads more often than a TTL, its service dead | `critical` when the time since the last beat is over | §13, Q2 | `a_reload_is_no_beat` (11) |
| A gate set while an older server is in the cluster | Refused; no two servers have another state | §11.3, Q16 | `a_gate_is_not_set_beside_an_older_server` (8) |
| A rotation in a directory with files of others, or one that is gone | Theirs stay; no later line is lost | §12, Q15 | `files_of_others_stay`, `a_failed_rotation_loses_no_line` (2) |
| Every route, RPC and DNS name asked with a marked token, key and private key, at `trace` | The mark is in no log line, monitor line, archive, `agent/self`, error text | §6, Q4 | `no_secret_leaves` (2, 5, 9, 12) |
| `GET /v1/operator/keyring` from another machine, no ACLs | 403, unless `allow_write_http_from` names it | Q5 | `the_keys_are_not_for_everyone` (7) |
| One node stopped, `keyring -list` | The keys of the others are shown, the silent node is named, exit 1 | §8.3, Q6 | `a_silent_node_hides_nothing` (1, 7) |
| `use` of a key that a node does not have | It is refused there and the answer says where; no node loses its primary | §8 | `use_before_install` (1), the mixed cluster (12) |
| A monitor whose reader stands still | The agent never waits; the stream says how many lines are missing | §4, Q7 | `a_slow_monitor_is_told` (5) |
| `leave` over HTTP | The answer comes after the leave and arrives | logs e2slow (4.3 s), Q9 | `the_answer_of_a_leave_arrives` (5) |
| `-enable-script-checks` turned on in the file, then a reload | No script starts to run | §7.1, M11-Q10 | `a_reload_opens_no_scripts` (11) |

## Who may do what without ACLs

Until Phase 3 every caller who reaches the HTTP port is anonymous. What that means for each route, and what stops it:

| Route | What a stranger gets | Fence |
|---|---|---|
| `PUT leave` | the agent is gone until someone starts it; on servers, one after the other, the quorum | W |
| `PUT join/:address` | the agent sends gossip to an address of his choice; without `encrypt` a foreign pool merges with ours | W; `encrypt` |
| `PUT force-leave/:node` | nothing for a living node (it refutes), a failed one is forgotten earlier; `prune` | W |
| `PUT reload` | reads the files again: work, no new content | W; one at a time (Q3) |
| `PUT maintenance` | takes the node out of discovery | W |
| `PUT operator/feature/:name` | turns a gate for the whole cluster | W |
| **`operator/keyring`, all methods** | **the gossip keys in clear, which stay good after the port is closed; or a key of his own** | **W for reading too, and closed to other machines by default (Q5)** |
| `GET monitor` | names, addresses, times; work at `trace` | 16 at once (Q7); no secrets (Q4); `block_endpoints` |
| `GET metrics`, `metrics/stream` | numbers | 16 streams; `block_endpoints` |
| `/debug/pprof/*` | 404, always (Q8) | none needed |
| `agent/self`, `host`, `members` (what `debug` collects) | as today, secrets `hidden` | `block_endpoints` |

**W** = the fences of a write that exist today: `client_addr` is 127.0.0.1 by default; `allow_write_http_from` (empty: everybody, as recorded); `block_endpoints`; `guard.rs` against web pages, which counts all methods but GET, HEAD and OPTIONS as writes. `enable_debug` opens nothing at unsu.

So with a default config all of this is for the machine itself. Who sets `client_addr` to `0.0.0.0` opens all rows with W to the network, **as at Consul**, where the same caller can already deregister every service and empty the KV store. The new routes add `leave` to that, which no restart of a client repairs by itself. **Decided by the owner (2026-12-31): `leave`, `join` and `feature set` stay as in Consul**, open to whoever reaches the port; only the keyring is closed by default (Q5). `docs/operating.md` gets this table (Task 13).

## What a small input can cost

The rule of M9-Q18 holds: **stop while building, not after**.

| Task | Product | Bound |
|---|---|---|
| 1 | one query × all nodes × `RelayFactor`; each answer holds all keys | relay 0 to 5; answers counted once for each node; 16 keys in a ring |
| 1 | key queries from a peer × writes of the keyring file | a query that changes nothing writes nothing; the writes run one after another off the gossip task |
| 2 | log lines × targets (stderr, file, monitors) | one formatted text for each form, shared; a queue of 4096 lines and 4 MiB for each target, then lines are lost and counted |
| 2 | a line of 1 MiB from a name of a peer | cut to 64 KiB before it is escaped |
| 2 | `log_rotate_bytes = 1` × lines: a file for each | at least 64 KiB for a file |
| 2 | a rotation reads the names of the whole directory | once for each turn, at most once a second |
| 3 | `snapshot decode`: archive of 1 KiB × what it unpacks to | reads record by record with the limits of `snapshot inspect`; nothing is collected |
| 5 | monitors × lines at `trace` × 24 h | 16 monitors; the agent goes back to its own level when the last ends |
| 5 | `join` with a list, or a name with 1000 addresses | the comma list is one wrong name, as recorded; `Pool::join` has no bound of its own (each address up to 10 s, one after the other, and no other join of the pool meanwhile), so the route ends after 30 s, which frees the pool; 4 joins at once |
| 6 | series: method × path × status of any request | the path is the route's template, never what was asked; unknown routes are one series; 2048 series, then one series `overflow` counts |
| 6 | a stream's object × readers | formatted once for each interval |
| 7 | requests × 11.2 s of waiting | one keyring operation at a time in an agent, 8 wait, then 429; from 10 nodes on the wait of a pool doubles |
| 8 | `usage`: a small GET × all services | counts are kept by the state, or the read goes through the permits of `offload` |
| 8 | two `set` a second for ever: each writes the state of all gates | two gates, some 700 bytes; the same value again writes nothing |
| 11 | `check_output_max_size` × 8192 checks | 1 MiB for one, 32 MiB for the agent (Q18) |
| 9 | 5 min at `trace` in the memory of the command | streamed to files; free space ends it with what is there |
| 11 | `PUT reload` of 40 bytes × 32 MiB of files | one runs, all that came before it began share the next one (Q3) |

## Rulings

Each one is flagged for the review of this plan. *If wrong:* says what it costs to change it.

**The eight of `agent-operations.md` §9**

- **M13-Q1 (§9 point 1: a reload is all or nothing):** Load, then check everything that a start checks: files, limits, key pairs and CAs (`rpc_tls`, `https_tls`), DNS, log level, every service and check against the services there are. Only then change. Bad `log_level` and an empty `data_dir` are 500 too, though Consul says 200: they would refuse the next start. Two definitions with one ID are not (Q1a). The recorded texts stay where there are some. Watches come to the same place in M14. *If wrong:* one check is taken out.
- **M13-Q1a (two definitions with one ID):** 200, the last one counts, and one WARN names both, as at the start. The first draft of Q1 had a 500, as they would refuse the next start. They do not: M9-Q12 is refuted there (`agent.md` §6), and `validate` takes them too. With a 500 an agent that runs with such files could never reload. *If wrong:* one condition.
- **M13-Q2 (how it is committed):** The new `Local` is built in the closure of `Agent::change`, from the entries of that moment, so nothing registered meanwhile is lost; an error in it leaves disk and memory. An entry whose definition is equal keeps status, output, timer and runner, **and a TTL check the time that is left of it**. Consul gives every TTL its full time again at each reload (§13), so that whoever reloads often keeps a dead service passing; here a reload is no beat. A TTL that is changed counts from the last beat. A check that is changed keeps status and output, also with another type or service, and its next run comes after a random part of its interval (§13). **The agent's own API never shows an empty or half set** in between, as Consul's does. A file wins over what came over HTTP under the same ID, which is then no longer stored; what comes over HTTP afterwards holds until the next reload (§13.1). A check that was away for one reload comes back as a new one: `critical` or the `status` of its definition; Consul finds the old status of a node's check in its files. What comes after the commit (certificates, log level, DNS, limits) was built before it and cannot fail. *If wrong:* the function that compares.
- **M13-Q3 (many at once):** One reload runs. Whoever asks meanwhile waits for one further run and gets its result: files changed during the first are read. SIGHUP, route and command are the same, with the same text in the log. While the agent leaves: 500. *If wrong:* a mutex.
- **M13-Q4 (§9 points 2 and 4: warnings, secrets):** *Keys:* one WARN names all keys that differ and need a restart (`these settings need a restart: ports.http, node_name`), by name, never by value. The answer stays 200 and empty. `agent/self` shows **what is in effect**, not the file: a deliberate difference, as the shown value of Consul proves nothing. *Secrets:* no log line of any level holds one. Three means: `Secret` has no `Debug` and no `Display`; log lines of other crates are taken from a list of targets that Task 2 reads through, and all others end at `warn`; the test with the marked values. *If wrong:* the list of targets.
- **M13-Q5 (keyring is a write):** All methods of `/v1/operator/keyring` count as writes for `allow_write_http_from` and `guard.rs`. And: a caller from another machine (his address is neither loopback nor the one he connected to) is refused (403, naming the setting) **unless `allow_write_http_from` names him or `compat_mode` is on**. Consul gives the keys to every caller. This is the one route where reading harms for good. *If wrong:* the one condition goes, the first sentence stays. Phase 3 replaces it by `keyring:read`.
- **M13-Q6 (§9 point 5: the silent node):** The 500 keeps its recorded first lines and then names the nodes that did not answer; **no key goes into an error text**, as clients log these. For the keys there is a query parameter of unsu's own, `?partial`: 200 with the list, in it `Errors` and `Silent` beside what the others said. `unsu keyring -list` sends it, prints the keys that are known, the errors on stderr, exit 1. A Consul server ignores it, and the command shows its 500 as Consul's does. *If wrong:* the parameter goes.
- **M13-Q7 (§9 point 3: monitor):** When lines were lost, the stream says so where they are missing, with the recorded text and its `dropped_count`, in the form asked for; the agent logs it at the end, as recorded. `logjson=false` gives text, all else as recorded. 16 monitors at once, then 429. A reader that takes nothing for 60 s while lines wait is cut off. *If wrong:* three numbers and a line.
- **M13-Q8 (pprof):** There is none: Go's profiles do not exist in Rust, and a file in another form under that name helps nobody. `/debug/pprof/*` is 404 as recorded without `enable_debug`, `enable_debug = true` is named among the keys without effect, and `debug` prints the recorded warning. So nothing shows the command line over HTTP. On its own machine `ps` still shows `-encrypt`; the operating guide says to use the file. *If wrong:* a profiler is a project of Phase 5.
- **M13-Q9 (end of the process over HTTP):** `leave` leaves the pools, answers, then the HTTP server ends with that answer sent. All waits are those of M9-Q13; a second signal ends at once as today. The exit code is 0.
- **M13-Q10 (§9 point 6: small refusals):** `-list-primary -local-only` works at unsu (the two do not contradict). `?wan`: a bare one means yes, `0` and `false` mean no, unlike Consul: a script with `?wan=0` means no. In `compat_mode` as recorded. *If wrong:* one function.
- **M13-Q11 (§9 point 7: `snapshot decode`):** Private keys and tokens are printed as `hidden`; there is no switch, as who needs the key has the archive. The cost: the output differs from Consul's in `ConnectCAProviderState` (and in ACL tokens, provider configs and peering secrets from Phase 3 and 4 on), and nobody can move a CA with `decode`. The empty records (`KVS`, `Session`, `Tombstone`, `PreparedQuery`, `ConnectCA`, `Autopilot`) are printed empty as recorded: that keeps KV values, often secrets, out of it, and `compat-cli` stays equal. A record type that unsu does not know is printed with its type and size only. *If wrong:* a flag `-show-secrets`, 10 lines.
- **M13-Q12 (§9 point 8: `maint -enable` twice):** The new reason replaces the old one, over HTTP as in the command, and the recorded line is printed. An empty reason keeps the old one. A Consul agent keeps its own way; the command is the same. *If wrong:* as recorded, silently.

**The rest**

- **M13-Q13 (what a reload changes):** services, checks (Q2), `log_level`, `dns_config.*` and `recursors`, `node_meta`, `limits.http_max_conns_per_client`, `discard_check_output`, certificates, keys and CAs in `tls`, `verify_incoming`. Differences: `node_meta` reaches the catalog at once, not with the next full sync; all of `dns_config`, not only the two recorded keys. Without effect, though Consul has one: `raft_snapshot_*` (openraft fixes them at the start); keys that unsu does not use yet. TLS cannot be turned on or off, only changed. **Connections that exist keep their certificate and their rights**; the guide says so.
- **M13-Q14 (metrics):** The route has its recorded form, filled with four recorded names: `memberlist.node.instances`, `client.rpc`, `api.http`, one of each kind, and the gauge `runtime.alloc_bytes`, which the Go `api` suite looks for (`agent.md` §13.2). Rust has no count of what it has allocated, so the gauge is **the resident memory of the process** (`VmRSS`), larger than Go's figure at the same load; the guide says so. It is set at the start and once in each interval, so that every interval has it; where the system does not say it, it is missing.
  **What stands before the name of a gauge is the host name** (`consul.HOSTNAME.runtime.alloc_bytes`), not the node name, and nothing with `disable_hostname` (`agent-operations.md` §5; `e2metrics-*.txt`: `consul.c1.…`, for c2 `consul.runtime.…`). In the recordings both names are the same, so they do not prove which it is; the run of `AgentMetrics` does, as the suite gives its nodes names of their own. *If wrong:* one argument.
  `telemetry.prometheus_retention_time` and `disable_hostname` come into use, the other `telemetry` keys stay named as unused. Everything else about names is Phase 5; a dashboard that needs them does not work before.
- **M13-Q15 (log keys):** `log_json`, `log_file`, `log_rotate_*` in config and flags as in §12: names (`consul.log` in a directory, `a-<nanoseconds>.log` for a full file), appending, mode 0640 (a log shipper reads it through its group, and no secret is in it), the refusals at the start. Where unsu differs, as Consul loses or deletes something there:
  - **`log_rotate_max_files` counts and deletes only what unsu's own rotation names**: `a-` and then nothing but digits before the ending. `a-b.log` is somebody else's.
  - **A rotation that fails stops nothing**: the lines go on into the file that is open; without one (its directory is gone) stderr says it once, and once a minute it is tried again. After a full disk the first line says how many are missing, and it begins at the start of a line.
  - What was in the file before the start counts for `log_rotate_bytes`. Below 64 KiB counts as 64 KiB, a negative `log_rotate_duration` as 24 h; both are a WARN.
  - A reload changes only `log_level`; the file is not opened again (`logrotate` needs `copytruncate`, so it is written with `O_APPEND`).
  *If wrong:* one condition each. Who counts on foreign files being deleted finds them there.
- **M13-Q15b (`debug` without an archive):** If the archive cannot be made, the collected files stay, and the error names their directory; deleting them, as the first draft had it, loses the run. The exit code is 1 if the agent ends or a limit is reached. *If wrong:* a directory to delete by hand.
- **M13-Q16 (features):** unsu keeps and shows a gate as set (§11.2): effective at once, `source` and `reason` as recorded, one `PolicyIndex` for all gates, `cas=0` like none. Neither gate does anything before Phase 4; an agent of Consul in the cluster acts on them. In Raft it is the recorded entry, type 45 with the bit "may be skipped", in a snapshot the recorded `feature-gates-state` of type 31, so that a snapshot goes both ways. Two things are unsu's own:
  - **unsu writes an entry only when a gate is set**, none with the defaults at the first election (M4c-Q40 stays: the defaults are computed).
  - **The bit makes an older server skip the entry without a word, and then its state is another one for good.** So the leader sets a gate only if all servers can apply the entry (Q16a), else 503 with an unsu text. The guide: first update all servers.
  `RegistryDigest` is written as recorded; what it is made of is not known, and unsu does not compare it. *If wrong:* `set` is refused with a text.
- **M13-Q16a (who can apply an entry):** `build` cannot tell two builds apart, so each server has a gossip tag of its own, `unsu_log`, with a number that goes up with each new type of Raft entry, and with each new field or operation in one. No tag means older, also for a Consul server. The leader sets a gate only if every server of the datacenter has at least the number that the entry needs, also one that has failed but not left. An older server that joins after that is not refused: the leader logs an error, and the guide says what to do. *If wrong:* one more tag in `members -detailed`.
- **M13-Q17 (usage):** As §11.1: whoever is asked answers from its own state. But **with `?consistent` a follower asks its leader**, as for all other reads, where Consul gives 500 by the luck of which server the agent has. `Global` counts one datacenter until WAN. *If wrong:* one condition.
- **M13-Q18 (`check_output_max_size`):** Comes into use (Task 11), as in §14: agent and check, the smaller of the two, 4096 for a check from a file that names none, TTL checks keep the beginning and others the end; 0 and negative do not start; a reload does not change it (it is named in the warning). **The most is 1 MiB**; more counts as that, with a WARN: every output goes into the catalog of all servers. Memory is taken as the output comes, and the outputs count in the agent's 32 MiB. *If wrong:* a constant.
- **M13-Q19a (key queries need both verify flags):** unsu asks for gossip keys and answers with its own only with `encrypt_verify_incoming` and `encrypt_verify_outgoing`, stricter than Consul. *If wrong:* a pool in the middle of a move to encryption cannot use `keyring`.
- **M13-Q19b (no node is left without the key):** `use` asks for the keys first and is refused if a node that answers lacks the new one; `remove` is refused if a node has the key as its primary. Silent nodes are named and do not block, as a dead one must not stop a rotation. Two operators at once are not kept apart; documented.
- **M13-Q19c (replay):** An empty ring asks nothing, and the clock of a change is on disk before the change. So key queries are on only with a place for the snapshot.
- **M13-Q19d (the keys over RPC):** `Internal.KeyringOperation`, the list too, is answered only with `verify_incoming`, or `compat_mode`, or to the machine itself or the address of a member of the LAN or WAN pool that is alive or leaving. Members have the keys anyway. A failed one does not count: its address can be somebody else's by now. Consul does not check. *If wrong:* behind NAT or from an address that is not advertised, only `keyring` fails, and the error names the setting.
- **M13-Q20 (no TLS session of the RPC port goes on):** A session that is resumed shows no certificate, so after a change of the CA an old one could get in. Each connection does the whole handshake. *If wrong:* some CPU for each new connection.
- **M13-Q21 (TLS without `verify_outgoing`):** M4c-Q22 and Q45 stay: an agent with certificates for the RPC port speaks TLS to its servers, where Consul speaks in clear text. *If wrong:* in a move to TLS, agents that get certificates before their servers lose them; documented, servers first.
- **M13-Q22 (a lost `use`):** A node that was stopped in a rotation can keep the old key as its primary. Assumed, not proven: the datagrams are read in another order than they were sent. `remove` is refused then, and `use` again repairs it. Open for kiyome-gossip.

## The Go `api` suite: which task brings which test

The suite is a black box (M16, constraint "Suites of others"): no implementer opens or runs it. Before one of these tasks merges, the protocol team runs its tests by name (`fixtures/sdk/run.sh`, helped as in M16-Q3) on the branch and gives back "request, expected, got". **The task ends with its tests green.**

| Task | Tests (`TestAPI_`) | What they ask (`agent.md` §13.2) |
|---|---|---|
| 5 | `AgentJoin` | `GET agent/self` with `DebugConfig.SerfAdvertiseAddrLAN`, then `PUT agent/join/...` |
| 5 | `AgentLeave` | `join`, `leave`, then `agent/members` of the other |
| 5 | `AgentForceLeave`, `AgentForceLeavePrune`, `AgentForceLeaveOptions` | `force-leave/NAME`, `?prune=1` |
| 5 | `AgentMembersOpts` | `join/IP:PORT?wan=1` to a server of `dc2`, `members?wan=1` with a filter, a bad one is 500 |
| 5 | `AgentMonitor`, `AgentMonitorJSON` | `monitor?loglevel=debug`, `&logjson=true` |
| 6 | `AgentMetrics` | `metrics` with the gauge `consul.HOSTNAME.runtime.alloc_bytes` |
| 7 | `OperatorKeyringInstallListPutRemove` | `operator/keyring` with `POST`, `GET`, `PUT`, `DELETE` |
| 8 | `OperatorUsage` | `GET operator/usage` |
| 11 | `AgentReload`, `AgentReload_MultiPort` | a changed service of the file is in `agent/services` after `reload`, the second with `Ports` |

These are 13: Tasks 5 and 6 bring 9, 7 and 8 bring 2, 11 brings 2.

## Accepted risks

- A caller on the same machine can do all of the table above, as with Consul.
- A TLS session or stream that was opened with the old certificate goes on until it ends.
- An archive of `unsu debug` against a **Consul** agent can hold what that agent logs, tokens included. The command cannot know them; it says so in its help.
- `unsu keyring -use` right after `-install` with a node `failed`: that node stays out when it comes back (§8.3). The guide has the order: all nodes alive, install, `[n/n]`, use, `[n/n]`, remove.
- The files checked and the files of the next start can differ if someone edits between them.

## File structure

```
kiyome-crates/crates/kiyome-gossip/src/serf/keys.rs   the four queries: payloads, answers (pure)
kiyome-crates/crates/kiyome-gossip/src/pool.rs        Pool::key_op, answering
crates/unsu/src/logging.rs, logfile.rs                level handle, targets, JSON, monitors; rotation
crates/unsu/src/operate.rs                            Operate of the binary: reload, leave, monitor
crates/unsu-config/src/live.rs                        Live, Config::reloaded
crates/unsu-telemetry/src/metrics.rs                  the registry (the crate is there, layer 1)
crates/unsu-http/src/routes/agent/{operate,metrics}.rs, routes/operator/{keyring,usage,feature}.rs
crates/unsu-server/src/{keyring.rs,endpoints/{operator,internal}.rs}
crates/unsu-agent/src/{files,sync}.rs                 the set of files changes
crates/unsu-cli/src/{agent_ops,keyring,monitor,rtt,debug,decode,usage,feature}.rs
crates/unsu/tests/{operate,reload}.rs
fixtures/server/m13/{e4.py,compare.py,unsu-known.txt}
```

---

# M13a tasks (begin at once)

### Task 1 (repository: kiyome-crates): the keyring queries

**Requirements:** SEC-002. **Rulings:** Q6.

**Files:** Create: `crates/kiyome-gossip/src/serf/keys.rs`. Modify: `src/{serf/mod,serf/state,pool}.rs`, `tests/serf_queries.rs`, the changelog and version by the rules there.

**Interfaces:**

```rust
pub enum KeyOp { List, Install(SecretKey), Use(SecretKey), Remove(SecretKey) }
pub struct KeyReport { pub nodes: usize, pub replies: BTreeMap<String, KeyReply>, pub silent: Vec<String> }
pub struct KeyReply { pub ok: bool, pub message: String, pub keys: Vec<SecretKey>, pub primary: Option<SecretKey> }
impl<T: Transport> Pool<T> { pub async fn key_op(&self, op: KeyOp, relay: u8, timeout: Option<Duration>) -> Result<KeyReport, PoolError>; }
// PoolConfig::key_queries: bool, default false: a product that does not ask for it answers as today.
```

- [ ] **Step 1: failing tests** on the bytes of `fixtures/server/m13/logs/e3-*.txt` (copied as neutral vectors): `payloads_are_the_recorded_bytes` (raw key, `da 0020`, `a0`), `answers_are_the_recorded_bytes` (base64, primary first), the three refusals and `Keyring is empty (encryption not enabled)`; proptest `a_payload_never_panics`.
- [ ] **Step 2: failing tests** with pools: `all_nodes_answer`, `a_silent_node_hides_nothing` (3 of 4 replies and its name), `a_failed_node_is_not_counted`, `use_before_install`, `a_relayed_answer_counts_once`, `a_change_is_in_the_file_before_the_answer`, `off_by_default` (no answer), `an_answer_of_a_stranger_does_not_count` (a name that is no member).
- [ ] **Step 3: implement.** The timeout is `default_query_timeout` with the pool's gossip interval: 200 ms and 500 ms × 16 × 1 digit are the recorded 3.2 s and 8 s. From 10 living members on it is twice that; that is not recorded for these queries and gets a ruling. The wait ends once all living members have answered. A ring of 16 keys refuses a 17th; an answer that does not fit `query_response_size` is a refusal with a text, not silence. The file is written off the gossip task, in order. No key in `Debug`.
- [ ] **Step 4:** release by the rules there; tell the session of ronin that the default changes nothing for it.
- [ ] Commit: `feat(gossip): answer and ask the keyring queries`

### Task 2 (repository: unsu; first): the log

**Requirements:** SEC-004, spec 10. **Rulings:** Q4, Q7, Q15.

**Files:** Modify: `crates/unsu/src/{logging,agent}.rs`, `crates/unsu-config/src/{keys,config,flags}.rs`. Create: `crates/unsu/src/logfile.rs`.

**Interfaces:**

```rust
pub(crate) struct Log { /* level, targets, monitors, stderr, file */ }
impl Log {
    pub(crate) fn set_level(&self, l: Level);
    pub(crate) fn monitor(&self, l: Level, form: Form) -> Result<Lines, Busy>;  // ends with Drop
}
pub(crate) enum Form { Text, Json }
```

- [ ] **Step 1:** read through what `openraft`, `hyper`, `h2`, `rustls`, `axum`, `tower`, `redb` and the kiyome crates log below `warn`; write the list of targets that may go through, with the reason for each, as a comment at the constant. openraft can print entries, and entries hold KV values.
- [ ] **Step 2: failing tests:** `a_monitor_sees_more_than_the_log` (agent at `warn`, monitor at `trace`; stderr stays quiet), `the_level_goes_back_when_the_last_monitor_ends`, `a_lost_line_is_counted_in_its_place`, `nobody_waits_for_a_reader`, `json_lines_are_json` (control characters, quotes, a name in broken UTF-8; the keys as recorded in `e2monitor-*.txt`), `a_long_line_is_cut`, `a_level_changes_while_running`, `foreign_crates_end_at_warn`.
- [ ] **Step 3: `no_secret_leaves`,** the first form of it: a subscriber at `trace` around an agent with marked `encrypt`, tokens in header, query and body, and marked KV values; every line is searched for the mark, its base64 and its hex. It stays as a helper for Tasks 5, 7, 9 and 12.
- [ ] **Step 4: implement** level, targets, JSON, monitors.
- [ ] **Step 5:** `log_file` and rotation (§12), with `the_recorded_names` (each row of the first table), `a_file_turns_over_by_size`, `by_time`, `only_when_a_line_comes`, `the_oldest_goes`, **`files_of_others_stay`** (`a-b.log`, `a2.log`, `a-12x.log`, a directory `a-1.log`; two agents with `a.log` and `a-1.log`), **`a_failed_rotation_loses_no_line`** (directory gone and back; no right to rename), `a_full_disk_does_not_stop_the_agent` (and what the first line afterwards says), `copytruncate_works`, `the_file_is_0640`. The flags leave the list of unsupported ones.
- [ ] Commit: `feat(agent): log levels at run time, JSON, files, taps`

### Task 3 (repository: unsu): commands that need no new route

**Requirements:** CLI-001 to CLI-004. **Rulings:** Q11, Q12.

**Files:** Create: `crates/unsu-cli/src/{agent_ops,rtt,decode}.rs`. Modify: `src/command.rs`, `crates/unsu-agent/src/local.rs` (`Local::maintenance`, Q12), `crates/unsu/tests/commands.rs` (reads `fixtures/cli/agent/` too), `xtask/src/compat_cli.rs` (the same).

- [ ] **Step 1: failing tests:** the cases `keygen*`, `maint-*`, `rtt-*`, `decode*`, `utilization*`, `help-snapshot-decode`, `gone-{maint*,rtt*}` as goldens, `maint` with its blocks sorted. unsu's difference in `decode` (`hidden`) goes to the list of known differences with its reason.
- [ ] **Step 2: failing tests:** `keys_are_random_and_32_bytes`, `decode_prints_no_private_key` (a marked key in the archive, also in a record type that unsu does not know), `decode_reads_a_large_archive_in_little_memory`, `a_broken_record_ends_decode_with_1`, `a_second_reason_replaces_the_first`, `rtt_of_huge_coordinates_is_no_nan`.
- [ ] **Step 3: implement.** `decode` goes record by record over the reader of `inspect`.
- [ ] Commit: `feat(cli): keygen, maint, rtt, snapshot decode`

### Task 4: recording E4

Done: `agent-operations.md` §11 (usage and gates between agents, in Raft and in a snapshot), §12 (log files), §13 (checks across a reload), §14 (`check_output_max_size`); `fixtures/server/m13/logs/e4*.txt`.

### Task 5 (repository: unsu; after 2): join, leave, force-leave, monitor

**Requirements:** API-007, CLI-001. **Rulings:** Q7 to Q10.

**Files:** Create: `crates/unsu-http/src/routes/agent/operate.rs`, `crates/unsu/src/operate.rs`, `crates/unsu-cli/src/monitor.rs`, `crates/unsu/tests/operate.rs`. Modify: `crates/unsu-http/src/{lib,guard,conventions,debug_config}.rs`, `crates/unsu-server/src/{gossip_view,node}.rs`, `crates/unsu/src/agent.rs`, `crates/unsu-cli/src/{agent_ops,command}.rs`.

**Interfaces:**

```rust
pub trait Operate: Send + Sync {
    async fn join(&self, address: &str, wan: bool) -> Result<(), String>;
    async fn force_leave(&self, node: &str, wan: bool, prune: bool) -> Result<(), OperateError>;
    async fn leave(&self) -> Result<(), String>;      // answers once the pools are left
    async fn reload(&self) -> Result<(), String>;     // Task 11; until then 500 with an unsu text
    fn monitor(&self, level: &str, json: bool) -> Result<Lines, OperateError>;
}
```

(The workspace has no `async-trait` and gets none: the methods return boxed futures. The sketch shows the meaning.)

- [ ] **Step 1: failing tests** on `e2routes-*.txt`: every request there to these four routes, with status, headers and text (`the_recorded_requests_get_their_answers`): 307 without a name, partition 400, `?wan` on a client 500, 405.
- [ ] **Step 2: failing tests:** `the_answer_of_a_leave_arrives` (on a slow connection; the process ends with 0), `a_leave_and_a_signal_at_once`, `a_stopped_pool_answers_500`, `join_is_refused_from_outside_the_fence` and the same for each row W of the table above, one table-driven test `the_fence_holds_for_every_write`, which **takes its routes from the router**, so that a new one cannot be missed; `force_leave_releases_the_group` (M9-Q3 as amended).
- [ ] **Step 2a: failing tests** for what the suite wants beyond the routes:
  - `self_has_the_advertised_gossip_addresses`: `DebugConfig` has `SerfAdvertiseAddrLAN` and `SerfAdvertiseAddrWAN` in the form of the goldens (`fixtures/config/golden/addr-flags.fields`, `addr-default.fields`): `tcp://10.1.1.1:9301`, that is `advertise_addr` (WAN: `advertise_addr_wan`) with the port of the pool, never `serf_lan` (`rpc.md` §9.20).
  - `a_server_of_another_datacenter_joins_over_wan`: two servers, `dc1` and `dc2`, each its own cluster. `PUT agent/join/IP:PORT?wan=1` with the other's WAN address is 200; both show `s1.dc1` and `s2.dc2` alive with `?wan=1`; a filter finds one of them, a bad one is 500; the LAN lists, the catalog and the Raft configuration of both are what they were.
- [ ] **Step 3: failing tests** for monitor: `a_slow_monitor_is_told`, `logjson_false_is_text`, `the_seventeenth_waits_for_nobody` (429), `a_reader_that_left_frees_its_place`, `a_monitor_ends_with_the_agent`, `an_idle_monitor_stays` (no lines for an hour is no fault); `no_secret_leaves` over the stream.
- [ ] **Step 4: implement.** The monitor's reader is a body of its own, not in the log's task. The request of a monitor logs nothing for each line it sends.
  **`join?wan=1` needs no federation.** A server has its WAN pool since M4d, whose merge check asks only that every member is a server (`gossip.md` §2), and `Pool::join` takes the address as it is. So this is enough for `TestAPI_AgentMembersOpts`. What stays for Phase 4: that the servers of one datacenter join each other over WAN by themselves (`gossip.md` §2.1; the other servers of `dc1` do so only if they are joined too), `retry_join_wan`, and any call to the other datacenter.
- [ ] **Step 5:** goldens `join-*`, `leave*`, `force-leave-*`, `members-after-*`, `monitor-*`, `gone-*` of these.
- [ ] Commits: `feat(http): join, leave, force-leave`, `feat(http): monitor`

### Task 6 (repository: unsu): metrics

**Requirements:** API-009. **Rulings:** Q14.

**Files:** Create: `crates/unsu-telemetry/src/metrics.rs`, `crates/unsu-http/src/routes/agent/metrics.rs`. Modify: `crates/unsu-http/src/lib.rs`, `crates/unsu-agent/src/client.rs`, `crates/unsu-config/src/{keys,config}.rs`, `crates/unsu/src/agent.rs`.

- [ ] **Step 1: failing tests:** `every_interval_has_the_memory` (`runtime.alloc_bytes` above 0, right after the start too; `consul.HOST.runtime.alloc_bytes` with a host name that is not the node name; without it with `disable_hostname`), `the_form_is_the_recorded_one` (keys and their order, indentation, `Timestamp`), `the_last_interval_that_is_over`, `the_first_one_grows`, `the_host_name_is_in_gauges_only`, `prometheus_only_with_retention` (three requests of §5), `the_text_is_valid_exposition` (label values with quotes and newlines), `a_path_is_a_template` (10 000 different URLs make no new series), `too_many_series_are_one`, `a_stream_gives_one_object_for_each_interval`, `a_slow_reader_gets_the_newest`; Stddev of one value is no NaN in JSON.
- [ ] **Step 2: implement.** Two intervals are kept, no more. A count costs one lock at most and no allocation once its series is there.
- [ ] Commit: `feat(http): /v1/agent/metrics and its stream`

---

# M13b tasks

### Task 7 (repository: unsu; after the tag of Task 1): keyring

**Requirements:** SEC-002, CLI-001. **Rulings:** Q5, Q6, Q10.

**Files:** Create: `crates/unsu-server/src/{keyring,endpoints/internal}.rs` (M14 Task 2 needs the same file: whoever is first makes it), `crates/unsu-http/src/routes/operator/keyring.rs`, `crates/unsu-cli/src/keyring.rs`. Modify: `crates/unsu-server/src/{gossip,node,endpoints/mod}.rs`, `crates/unsu-http/src/guard.rs`, `docs/protocol/schema/{consul-2.1.1,samples}.toml` with `Internal.KeyringOperation` (§8.2) and the structs that `structs-gen` makes of it, `Cargo.toml` (tag).

- [ ] **Step 1: failing tests:** `Internal.KeyringOperation` with the recorded bodies; the texts of `e3-*.txt` and of `keyring-*` with their lines sorted; `the_wan_pool_comes_first`; `a_client_asks_one_server`; `forwarded_asks_no_further`.
- [ ] **Step 2: failing tests:** `the_keys_are_not_for_everyone` (loopback yes; the machine's own address yes; another address 403; named in `allow_write_http_from` yes; `compat_mode` yes; an IPv4 address in IPv6 form as the address), `a_web_page_gets_no_keys` (GET with `Origin`, `Sec-Fetch-Site`, a foreign `Host`), `a_silent_node_hides_nothing` with and without `?partial`, `no_key_in_an_error_text`, `no_secret_leaves` over all four operations, `a_bad_key_asks_nobody`, `the_ninth_that_waits_gets_429`.
- [ ] **Step 3: implement.** A caller that goes away does not stop an operation that has begun: a key must not be half installed for that reason. Other datacenters: with none in the WAN pool nothing is missing; with one, its row says in `Error` that unsu does not ask it yet.
- [ ] Commits: `feat(server): keyring over gossip and RPC`, `feat(cli): keyring`

### Task 8 (repository: unsu): usage and feature

**Requirements:** CLI-001, WIRE-001, FSM-1. **Rulings:** Q16, Q17.

**Files:** Create: `crates/unsu-http/src/routes/operator/{usage,feature}.rs`, `crates/unsu-cli/src/{usage,feature}.rs`. Modify: `docs/protocol/schema/{consul-2.1.1,samples}.toml` (`Operator.Usage`, `Operator.FeatureGateSet`, the entry of §11.3; so far they are tables in the document only) with the generated structs, `crates/unsu-rpc` (two methods), `crates/unsu-server/src/endpoints/operator.rs`, `crates/unsu-fsm/src/{apply,snapshot}.rs` (type 45), `crates/unsu-state`.

- [ ] **Step 1: schema first:** the bytes of `e4wire-*.txt` are samples of `schema-check`; they decode and encode to the same.
- [ ] **Step 2: failing tests** of the state: `the_recorded_entries_give_the_recorded_answers` (the three entries of §11.3; the indexes come from the entry that is applied, not from what it holds), `the_snapshot_has_type_31_only`, `a_late_entry_changes_nothing` (its expected indexes are old), `a_gate_is_not_set_beside_an_older_server`, `defaults_write_nothing`, `any_entry_is_no_panic` (gates that nobody knows stay in the state).
- [ ] **Step 3: failing tests** of the methods: `cas_0_always_sets`, `the_same_value_writes_nothing`, `an_unknown_gate_is_404_over_two_hops`, `a_follower_answers_usage_itself`, `consistent_usage_at_a_follower`, `a_consul_agent_waits_and_wakes`.
- [ ] **Step 4: failing tests** of routes and commands: the requests of `e2routes-*.txt` to `usage`, `features`, `feature/:name`, `utilization`; goldens `usage-*`, `feature-*`, `utilization*`, `help-operator-*`; `a_gate_survives_snapshot_and_restart`, `a_snapshot_of_consul_with_a_set_gate_is_read`, `two_sets_with_one_cas`, `a_blocking_gate_read_wakes` (Consul agents wait on it, `rpc.md` §9.13), `usage_counts_after_any_run_of_changes` (proptest against a plain count).
- [ ] **Step 5: implement.**
- [ ] Commit: `feat(operator): usage and feature gates`

### Task 9 (repository: unsu; after 5 and 6): debug

**Requirements:** CLI-001, API-009. **Rulings:** Q4, Q8.

**Files:** Create: `crates/unsu-cli/src/debug.rs`. Modify: `crates/unsu-cli/{Cargo.toml,src/command.rs}`.

- [ ] **Step 1: failing tests:** goldens `debug-*`, `gone-debug`; `the_archive_has_the_recorded_files` (names, `members.json` `null` on a client, `listpeers.json` a table), `it_is_0600_from_its_first_byte`, `a_signal_writes_what_is_there` (exit 0), `an_agent_that_ends_leaves_an_archive`, `nothing_existing_is_overwritten` (a file, a link, a directory that appears during the run), `a_name_from_the_agent_is_no_path`, `no_secret_leaves` over the unpacked archive.
- [ ] **Step 2: implement.** Work goes to a directory beside the target, 0700, which goes at the end; then the archive under its name by `link`, never by overwriting. `hcdiag` is not started: `-since` is refused with an unsu text.
- [ ] Commit: `feat(cli): debug`

---

# M13c tasks (after M11 Task 6 and M12 Task 3)

### Task 10 (repository: unsu; after 2): what can change while the agent runs

**Requirements:** SEC-001, spec 03. **Rulings:** Q4, Q13.

**Files:** Create: `crates/unsu-config/src/live.rs`. Modify: `crates/unsu-config/src/{config,tls}.rs`, `crates/unsu-http/src/{lib,serve/mod,debug_config}.rs`, `crates/unsu-dns/src/{lib,server}.rs`, `crates/unsu-server/src/{listen,forward,node}.rs`, `crates/unsu-agent/src/client.rs`, `crates/unsu/src/agent.rs`.

**Interfaces:**

```rust
/// What a reload replaces, all of it built and checked.
pub struct Effective { pub config: Arc<Config>, pub rpc: Option<RpcTls>, pub https: Option<Arc<ServerConfig>> }
pub type Live = watch::Receiver<Arc<Effective>>;
impl Config {
    /// `self` with what a reload may change taken from `new`, and the names of the other keys that differ.
    // Takes both apart field by field: a new field does not compile until someone has decided.
    pub fn reloaded(&self, new: &Config) -> (Config, Vec<&'static str>);
}
```

- [ ] **Step 1: failing tests:** `every_key_has_its_place` (for each key in `keys.rs` a changed value is in effect or named, never neither), `a_warning_has_names_no_values`, `the_next_handshake_has_the_new_certificate` for HTTPS, RPC in both directions and native TLS, `verify_incoming_counts_for_new_connections`, `a_connection_lives_through_it`, `tls_cannot_come_or_go`, `dns_answers_during_the_change`, `the_limit_counts_connections_that_are_there`, `self_shows_what_is_in_effect`.
- [ ] **Step 2: implement.** Who needs a reloadable value borrows it when it uses it; nobody copies it at the start. A request sees one state from beginning to end.
- [ ] Commit: `feat(agent): settings that change while it runs`

### Task 11 (repository: unsu; after 10): reload

**Requirements:** spec 03, ARC-6, SEC-001, CHK-001. **Rulings:** Q1 to Q4, Q13, Q18.

**Files:** Modify: `crates/unsu-agent/src/{files,sync,local}.rs`, `crates/unsu-checks/src/{plan,out}.rs` and `crates/unsu-config/src/{keys,config}.rs` (Q18), `crates/unsu/src/{operate,agent}.rs`, `crates/unsu-config/src/lib.rs` (`Sources` is kept), `crates/unsu-cli/src/agent_ops.rs`. Create: `crates/unsu/tests/reload.rs`.

**Interfaces:** `Agent::replace_files(&self, definitions: Vec<Definition>, own: Own) -> Result<Changed, ChangeError>`, one `change` as `files::register` and `settle` do it at the start: one function for both.

- [ ] **Step 1: failing tests:** `a_faulty_reload_changes_nothing`, table-driven over all rows of §7.2 and Q1, comparing the whole state before and after; `the_same_file_touches_nothing` (no write to disk, no sync, timers go on); `a_registration_beside_a_reload_stays`; `reload_is_start` (proptest: any old set, entries from HTTP, new files: after a reload the set is that of an agent which was stopped and started with the new files, statuses of checks apart); **`a_reload_is_no_beat`** (a TTL of 15 s, a reload every 3 s: `critical` 15 s after the last beat; also with other `notes`, and with a longer TTL); `the_recorded_reloads` (each row of both tables of §13, with Q2's differences named); `the_api_never_shows_less` (asked without a pause during 100 reloads).
- [ ] **Step 2: failing tests:** `a_flag_still_wins`, `a_deleted_file_takes_its_services`, `a_changed_check_runs_anew_and_its_old_runner_ends`, `a_reload_opens_no_scripts` (and a definition with a script is refused by the permission in effect), `twenty_at_once_run_twice`, `the_last_file_counts` (written while a reload runs), `sighup_route_and_command_are_one`, `sighup_during_the_start_is_kept`, `a_reload_in_a_leave_is_500`, `a_file_that_does_not_answer` (a FIFO in the config directory: that one reload fails in its time, the agent lives), `no_secret_leaves` with a bad `encrypt` and a bad token line in the file: the text of the 500 goes to whoever asked.
- [ ] **Step 3: implement:** read off the runtime (`spawn_blocking`) → check → build → `replace_files` → `Live` → log level → warnings. Delete the line "unsu cannot reload its config yet".
- [ ] **Step 4: `check_output_max_size`** (Q18): `the_table_of_outputs` (§14, both tables), `a_large_limit_takes_no_memory` (1 MiB for 8192 checks that say nothing); `OUTPUT_MAX` of `unsu-checks` becomes a value of the plan. The key leaves the list of ignored ones.
- [ ] **Step 5:** goldens `reload*`, `gone-reload`; the rows of `e2order-*.txt` with unsu's own results beside them.
- [ ] Commit: `feat(agent): reload, all or nothing`

### Task 12 (repository: unsu): the recorded cases, mixed clusters, kill -9

**Files:** Create: `fixtures/server/m13/{compare.py,unsu-known.txt}`. Modify: `fixtures/cli/compat.sh`, the job `compat-mixed` and its script, `.github/workflows/nightly.yml` (jobs `restart`, `operations`), `crates/unsu/tests/restart.rs`.

- [ ] **Step 1:** `e2*.py` and `e3.py` run with the program of an unsu agent, as M11 Task 9 does it. Each difference is a ruling's number in `unsu-known.txt`, or a fix in the task that owns it.
- [ ] **Step 2: `compat-mixed` with encryption** in its three clusters, started with `encrypt`; then a whole rotation (install, use, remove) asked once at an unsu agent and once at a Consul agent; every node ends with one key in file and memory, and nobody leaves the pool on the way. A node that is stopped during it, as in §8.3. unsu's own agent answers a list asked by Consul with `[n/n]`.
- [ ] **Step 3: `kill_in_a_reload`:** the loop of the job `restart` with reloads between two sets of files, 200 rounds; after each start the set is one of the two, and what came over HTTP is there.
- [ ] **Step 4: `no_secret_leaves` on the real cluster:** `trace` on all nodes, all cases of `compat-api` and `compat-cli` with marked tokens; the logs, one monitor and one archive for each node are searched.
- [ ] **Step 5:** the mutants of the functions named under Global Constraints.
- [ ] Commit: `test(operations): recorded cases, key rotation in mixed clusters, kill -9`

### Task 13 (repository: unsu; controller at the end): documents, review, close

- [ ] `docs/operating.md`: the section "Changes to the config need a restart" becomes "Reload" (what changes, what needs a restart, that existing connections stay); "Certificates are read once" goes; the list of commands that are missing shrinks to those of M14; the table "Who may do what without ACLs"; how to exchange a gossip key; log files; `encrypt` in the file, not as a flag.
- [ ] Whole-branch review with the table Review Focus; findings go to one fix round; status lines, `fixtures/cli/compat-known-failures.txt`, traces.
- [ ] Commit: `docs: operating an agent`

## Carries out of M13

| What | To |
|---|---|
| Rights: `keyring:*`, `operator:*`, `agent:write` for all routes here; then Q5's condition goes | Phase 3 |
| Watches are checked in a reload; `event`, `watch`, `exec` | M14 |
| `acl.tokens.*` by reload | Phase 3 |
| Gates that do something; secrets of CA and peering in `decode` | Phase 4 |
| Metric names beyond the four of Q14, sinks, `prefix_filter`; `rpc_rate`, `request_limits` and their reload; syslog; a profiler; `auto_reload_config` | Phase 5 |
| Keyring of other datacenters; the servers of a datacenter that join each other over WAN by themselves | Phase 4, with WAN |
| `raft_snapshot_*` by reload | if openraft lets it |
| A lost `use` at a stopped node (Q22) | the next kiyome-gossip |
| An option that closes open RPC connections after a CA has leaked; until then a restart does it | Phase 5 |

## Self-review

- **`agent-operations.md` §9:** 1 is Q1 to Q3; 2 and 4 are Q4 (4 also Q8); 3 is Q7; 5 is Q6; 6 is Q10; 7 is Q11; 8 is Q12. **Row M13 of the phase:** every command has a task (3, 5, 7, 8, 9, 11); log flags (2); metrics (6); encryption and keyring in `compat-mixed` (12).
- **Asked of this plan:** the eight rulings; files shared with M11 and M12 (scope check); the anonymous reader (table, Q5); bounds and products (table).
- **E4 is in:** §11 is Q16 and Q17 (Task 8), §12 is Q15 (2), §13 is Q2 (11), §14 is Q18 (11). No task waits for a recording any more.
- **The Go `api` suite:** the 13 tests of `agent.md` §13.2 that wait for M13 each have a task (table above). They bring the bound of Phase 2 (M16-Q2), which is not reached without them.
- **Input classes without a test:** two datacenters beyond a join and its members; a pool above 5 nodes in a rotation; a log file on a network drive that hangs (its own thread, so only lines are lost); clients of others that parse the 500 of `keyring` beyond its first lines.
- **Names across tasks:** `Log`, `Form`, `Lines` (2) in 5; `Operate` (5) in 11; `KeyOp`, `KeyReport` (1) in 7; `Live`, `Effective`, `Config::reloaded` (10) in 11; `no_secret_leaves` (2) in 5, 7, 9, 11, 12.
