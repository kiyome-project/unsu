# DNS Recursors Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** with `recursors` in its config, unsu passes DNS queries for names outside of its domain on to other resolvers, and follows the host name of a node or a service through them, as `dns.md` §19 records it of Consul.

**Architecture:** one new file, `crates/unsu-dns/src/recurse.rs`: ask the recursors one after the other, take only an answer that fits the question, hand it on with the client's ID. `Dns::reply` calls it after the lookup has given back its place. The pure answer builder does not change, but for the RA bit; host names are followed on the message that it made.

**Tech Stack:** what is there: tokio sockets, `hickory-proto` 0.26.4. No new dependency (REC-Q1).

**Spec:** DNSS-003 (`docs/spec/06-agent.md`), SEC-007, SEC-009, SEC-010 (`10-security-ops.md`), ADR-0010. Protocol: `docs/protocol/dns.md` §13, §14, **§19**; `config.md` §5.5 and the line on top-level `recursors`. Recording F9: `fixtures/dns/m6/recorded/f9.jsonl`, made by `f9()` and `resolver()` of `fixtures/dns/m6/probe.py`.

## Scope

One pull request, three tasks and the close, on a branch `dns-recursors` from `origin/main` **after M6b is merged**.

In: `recursors`, `recursor_strategy`, `recursor_timeout`, `-recursor`; UDP and TCP; the address behind a host name; `operating.md`, ADR-0010.

Out, and what happens instead:

| Item | Instead |
|---|---|
| A cache | every query goes out, as recorded (`resolver-got`: `ok.node-seq.test` came five times) |
| A host name under unsu's own domain as address | the CNAME stands alone, as today. Consul resolves it (§19). A difference that M6-Q36 kept; it does not need recursors and stays open |
| DNS over TLS or HTTPS to a recursor; checking DNSSEC | not there. The records of DNSSEC pass through |
| Another recursor for each domain | not there; that is the work of a resolver |

## Facts the protocol documents lack

For the protocol recorder (CR-3). **No task waits for them**; the last column counts until then.

| # | Question | Until then |
|---|---|---|
| R1 | What of EDNS goes to the recursor: sizes below 512 and above 4096, the DO bit, options (client subnet, cookie), CD; is there an OPT in the agent's own SERVFAIL | REC-Q7, Q8 |
| R2 | A class other than IN, AXFR and IXFR for a name outside | REC-Q7 |
| R3 | An answer with another ID, another question, no question, from another address; one larger than the client's size; a code other than those in §19 | REC-Q5, Q8 |
| R4 | A recursor whose port is closed (connection refused): is the next one asked at once | REC-Q9 |
| R5 | Following: the transport for a TCP client; TC=1 on the way; a prepared query; several SRV with several host names; TXT and other types; RD=0 | REC-Q10 |
| R6 | `recursors`: a host name that resolves; IPv6 with and without brackets; port 0; the same one twice; `""`; a go-sockaddr template; `recursor_strategy = "other"`; `recursor_timeout` 0 and negative | REC-Q11 |
| R7 | An unknown address: types other than PTR, and a partial name (`9.10.in-addr.arpa`) | REC-Q2 |
| R8 | RA in replies to bad packets (FORMERR, NOTIMP) | 1, as "every reply" in §19 |
| R9 | A recursor that is the agent itself | REC-Q6 |

## Global Constraints

Those of `2026-12-28-m6-dns.md` hold unchanged: repositories, similarity, `Env`, ARC-6, cluster isolation, commit form, coverage of `unsu-dns` (95 % of lines, 90 % of branches), 90 % of the patch. The lines that matter most here:

- **Clean room.** Read only unsu's `docs/` and `fixtures/`, kiyome-crates, ronin, sources of Rust crates and public RFCs. Never Consul's or HashiCorp's source, release notes or changelogs, never github.com/hashicorp. A protocol value cites its section (`// dns.md §19`); what no section holds carries `// ruling: REC-Qn`; texts and figures of our own carry `// unsu text` or `(unsu value)`.
- **Tests ask no resolver outside of the test.** Recursors in tests are sockets on `127.0.0.1`, port 0. No test may read `/etc/resolv.conf`.
- **Every test has `// req: <ID>`**: here `DNSS-003`, `SEC-007`, `SEC-009`, `SEC-010`.
- **No name that was asked, and no byte of a packet, in the log above `debug`** (REC-Q12).
- Gates before each commit:

```bash
./dev sh -c 'cargo fmt --all --check && cargo clippy --workspace --all-targets -- -D warnings && cargo nextest run --workspace && cargo deny check && cargo machete && cargo xtask layers && cargo xtask structs-gen --check && cargo xtask schema-check && cargo xtask exemptions --check && cargo xtask trace && typos'
```

then `./dev cov`.

## Review Focus

| Input | What could go wrong | Test (task) |
|---|---|---|
| 40 queries at once for names whose recursor never answers | they hold the 16 places, and names under `consul.` stop | `waiting_for_a_recursor_holds_no_lookup` (2) |
| A forged answer: right port, wrong ID, question or sender | the client gets the forger's address | `only_the_answer_to_the_question_counts` (2) |
| Two recursors that both send everything back to unsu | one query becomes an endless storm | `a_loop_ends` (2) |
| A query from `203.0.113.9` | an open resolver, which attacks others | `strangers_get_no_recursion` (2) |
| A recursor's answer with a chain of 1000 CNAMEs, a CNAME loop, or names that are pointers to pointers | time or memory without bound | `a_chain_is_short` (3), fuzz target `dns_reply` (2) |

## Rulings

- **REC-Q1 (dependency):** no `hickory-resolver`, and nothing else new. It is a caching stub resolver for programs: it takes queries apart, retries, caches and builds answers anew. §19 wants the opposite, a relay: one try each, no cache, bytes as they came. What is needed is a socket, a deadline and a check. ADR-0010 gets an amendment, as its sentence "Recursion uses `hickory-resolver` (already a ronin dependency)" no longer holds. *If wrong* (TLS to recursors is wanted): the crate goes behind `ask`.
- **REC-Q2 (what goes out):** a query whose lookup found `Found::Outside`, or `Found::Nothing` for a name that is not under `domain` or `alt_domain`. That is one condition, `zone.of(name).is_none()`, and covers unknown addresses under `in-addr.arpa` and `ip6.arpa` with any type (§19, R7). A lookup of an address that *fails* is SERVFAIL as before and does not go out. **A name under `domain` or `alt_domain` never goes to a recursor**, there or not. *If wrong:* the condition.
- **REC-Q3 (places):** a wait for another resolver holds none of the 16 places, no place for long work and no `Permit`: `Dns::reply` gives them back first. Waiting has places of its own, for UDP and TCP apart: `min(128, open files / 32)` each (unsu value; 32 with `LimitNOFILE=1024`), half of them at most for one client address, counted by `unsu_server::Conns`. One place is one question, one socket and at most one answer. **When none is free: SERVFAIL at once**, over TCP after the second of `REFUSAL` (M6-Q21); it does not wait, as the client asks again by itself. So a dead recursor stops recursion, never `consul.`. At the default timeout, 128 places are 64 queries a second of one or more clients while a recursor is dead. *If wrong:* one constant.
- **REC-Q4 (time):** `recursor_timeout` for each recursor, one try, connecting over TCP included (§19); all of them together 10 s (unsu value, as `LOOKUP_TIME`), which bounds a long list. unsu warns at the start if timeout times number is more. *If wrong:* the constant.
- **REC-Q5 (forged answers):** each exchange has a **new UDP socket**, bound to port 0, so that the kernel picks the port at random, and `connect`ed, so that it drops what other addresses send. The ID has 16 random bits **from the operating system**: the last two bytes of `env.ids().generate()`, a version 4 UUID. `env.rng()` must not be used: `kiyome_core::Rng` says that it is not for secrets. An answer counts only with QR=1, opcode 0, our ID, and one question with our name (ASCII case ignored), type and class. Everything else is ignored and the wait goes on, so that a forger cannot end it. One exception: a failure code with our ID and no question is a failure, as some resolvers send FORMERR so. unsu keeps no answer, so a forged one hurts one question, not all later ones. Equal questions under way are one exchange (Q6), which takes the birthday attack of RFC 5452 §5 away. Letters are not mixed at random (0x20): some resolvers fail at it. *If wrong:* the check is one function.
- **REC-Q6 (loops):**
  - *The agent itself:* the config is refused if a recursor is one of the agent's own DNS addresses with `ports.dns`; on `0.0.0.0` or `::`, that is any loopback address, `bind_addr` and `advertise_addr`.
  - *A resolver that sends everything back* cannot be seen at the start. There, **equal questions under way share one search**: type, name without case, RD, CD, DO, EDNS size and transport are equal. The query that comes back waits for the search that it came from, and does not start another; the loop ends with the timeout. Without this, two recursors that both point back would double each query up to the limit of the places, and keep that up. *If wrong:* the places of Q3 still bound the number, not the duration.
  - *Amended after the review of Task 2:* a search that failed answers equal questions with SERVFAIL for another 5 s (RFC 9520 §3.2), since a forwarder that asks again after a SERVFAIL would start the loop anew. Only failures are kept. A loop in which a resolver changes the name each time does not end; the places of Q3 bound its number. `operating.md` says never to name a resolver that sends everything back.
- **REC-Q7 (what the recursor gets):** a query that unsu builds, never the client's bytes: the name as the client wrote it, type (also unknown ones), RD (also 0), CD, class IN, and with EDNS an OPT with the client's size, held to 512..=4096, and its DO bit. **Options are left out**: a cookie is between two hosts, and the client subnet would tell strangers who asks. **AXFR, IXFR and classes other than IN are not passed on**: REFUSED as today. *If wrong:* R1, R2.
- **REC-Q8 (what the client gets):** the bytes of the first recursor that answers NOERROR or NXDOMAIN, **unchanged but for the ID and the spelling of the name in the question**, which are the client's: RA, AA, TC, AD, TTLs, unknown types, OPT and all. Neither is followed further or asked again over TCP (§19). Any other code asks the next one. All failed: SERVFAIL, AA=0, RA=1, no records. Over UDP the answer is never larger than what the client offered (512 bytes without EDNS, at most 4096): a larger one becomes the header and question with **TC=1**, so that the client asks over TCP. **ANY is relayed** like any type: the recursor decides what it says, and size and Q3 and Q13 bound it. RA=1 in all replies that unsu builds itself, to those who may recurse (Q13). *If wrong:* R3.
- **REC-Q9 (a dead recursor):** nothing is remembered: `sequential` begins with the first each time, as Consul does (§19), so **a dead first one costs every query its timeout**. An error of the socket (port closed, no route) asks the next one at once. A warning at most once a minute names the recursor. `random` shuffles the list with `kiyome_core::rng::shuffle` for each search. `operating.md` advises a timeout of 500 ms and to name only resolvers that run. *If wrong* (users complain): put one that failed at the end for 30 s, about 15 lines.
- **REC-Q10 (host names):** after the answer is built, unsu takes the targets of its CNAME, and of SRV, which are not under `domain` or `alt_domain`, and asks for **A** (§19), over the client's transport, as the client's RD. Not for type CNAME, and not for clients who may not recurse. It takes from the answer only what hangs together: CNAMEs from the target on, at most 8 links (unsu value), then the A records of the last name. A chain without an address counts too, and a name of Consul's domain at its end is not followed further (`h-half`, `h-back`). Records follow the CNAME, or for SRV go into the additional section; **TTLs stay for a node; for a service or a prepared query they become that of the answer's own record**. NXDOMAIN, failure or no free place: the CNAME stands alone, NOERROR. At most 8 host names of an answer are followed (unsu value), all at once, each with a place of its own. A chain goes in whole or not at all; if one does not fit beside a CNAME, or came with TC=1, the answer has TC=1. Beside SRV it is only left out. Answers above 4096 bytes are not read, as the time to parse grows with the square of the size (M6-Q21). *If wrong:* R5.
- **REC-Q11 (config):** `ip`, `ip:port`, `[ipv6]`, `[ipv6]:port`, an IPv6 address alone; port 53 by default. Refused at the start, by `unsu validate` too: **a host name** (`Invalid recursor address: …`; Consul would look it up, and a start of unsu must not depend on DNS), port 0, an address that is unspecified or multicast, a strategy other than the two. `recursor_timeout` of 0 or less is refused by `positive_dur_or`. The same one twice counts once. `-recursor` can be repeated and comes before the list of the file (§19). *If wrong:* R6.
- **REC-Q12 (privacy):** names asked, answers and IDs only at `debug`; the warning says `recursor 192.0.2.1:53 did not answer` with the count left out. **No text of Consul's is copied for this**: its log line names what was asked. `operating.md` says that a recursor sees every name it is asked, in plain text, private addresses (PTR) and the host names of nodes among them.
- **REC-Q13 (who may recurse):** **only clients with an address of an inner network**: loopback, `10/8`, `172.16/12`, `192.168/16`, `100.64/10`, `169.254/16`, `fc00::/7`, `fe80::/10`, after `to_canonical()`. All others are answered as by an unsu without recursors: REFUSED with RA=0 outside, a CNAME alone inside. Consul has no such limit (nothing in §19 or `config.md`); an open resolver is found within hours and used against others, and one wrong firewall line is enough. As SEC-010 demands, `compat_mode = true` turns it off. The limit does not stop a forged *inner* sender; a border router does. It hits networks with public addresses inside, common with IPv6. **Question 1 for the user.** *If wrong:* one function and its paragraph.
- **REC-Q14 (parsing strangers' answers):** a relayed answer is read up to the end of its question and no further. Only an answer that Q10 uses is parsed as a whole, by `hickory-proto`, up to 4096 bytes. Both go into a fuzz target `dns_reply`, which the CI job finds by itself. *If wrong:* nothing; a crash there is a bug.

**Accepted:** plain DNS can be read and changed by whoever sits on the way to the recursor. A client can fill half the places with names that no one answers; the other half remains. A recursor can answer 128 questions with 64 KiB each over TCP: 8 MiB.

## File structure

```
crates/unsu-config/src/{keys,config,flags}.rs   three keys, the flag
crates/unsu/src/agent.rs                        -recursor
crates/unsu-http/src/debug_config.rs            DNSRecursors, DNSRecursorStrategy, DNSRecursorTimeout
crates/unsu-server/src/server.rs                the warning about open DNS
crates/unsu-dns/src/recurse.rs                  NEW: ask, accept, relay, chain
crates/unsu-dns/src/{find,serve,packet,lib,fuzzing}.rs
crates/unsu-dns/tests/recurse.rs                NEW
crates/unsu-dns/tests/common/recursor.rs        NEW: the stub, after probe.py
fuzz/fuzz_targets/dns_reply.rs, fuzz/seeds/dns_reply/, fuzz/Cargo.toml
docs/operating.md, docs/adr/0010-dns-server.md
```

---

### Task 1: the keys

**Files:** `unsu-config` (`keys.rs`, `config.rs`, `flags.rs`, `tests/dns.rs`), `unsu/src/agent.rs`, `unsu-http/src/debug_config.rs`, `unsu-server/src/server.rs`.

**Interfaces**, new fields of `unsu_config::Dns`:

```rust
/// `recursors`, in their order; none: no recursion.
pub recursors: Vec<SocketAddr>,
/// `recursor_strategy`, `sequential`.
pub recursor_strategy: RecursorStrategy,
/// `recursor_timeout`, 2 s, for each of them.
pub recursor_timeout: Duration,

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecursorStrategy { Sequential, Random }
```

and `Flags::recursors: Vec<String>`, as the list of `retry_join` there.

- [ ] **Step 1: failing tests.** `recursors_and_their_defaults`: none gives `[]`, `Sequential`, 2 s; `["192.0.2.1", "192.0.2.2:5300", "2001:db8::1", "[2001:db8::2]:54", "192.0.2.1:53"]` gives four, with ports 53, 5300, 53, 54. `bad_recursors_are_refused`, a table: `resolver.test`, `resolver.test:53`, `""`, `192.0.2.1:0`, `192.0.2.1:99999`, `0.0.0.0`, `224.0.0.1`, each an error that begins with `Invalid recursor address: `; strategy `"other"`; timeouts `"0s"` and `"-1s"`. `an_agent_is_not_its_own_recursor` (Q6): `127.0.0.1:8600` by default, refused; `127.0.0.1:8601`, taken; with `addresses.dns = "0.0.0.0"` also `127.0.0.2:8600` and `bind_addr`, refused; with `ports.dns = -1` all taken. In `agent.rs`: `-recursor=192.0.2.1 -recursor=192.0.2.2` before the file's. `keys_without_effect` loses its three lines. `debug_config`: the values of `fixtures/config/hcl1/golden/list-recursors.txt`, and `[]`, `sequential`, `2s` without. A start warning for timeout times number above 10 s.
- [ ] **Step 2:** run them: FAIL.
- [ ] **Step 3: implement.** `keys.rs`: the three become keys with an effect. `config.rs`: in `dns()`, with `t.strings`, `t.str`, `t.positive_dur_or`; parse `SocketAddr`, else `IpAddr` with port 53, after taking the brackets off. The check of Q6 needs addresses and ports, so it goes where the whole `Config` is known. `agent.rs`: `"recursor"` leaves `UNSUPPORTED`; the help text is there already. `server.rs`: with recursors, `dns_warning` adds who may recurse (Q13).
- [ ] **Step 4:** PASS; gates; commit `feat(config): recursors, their strategy and timeout`.

The keys have an effect only with Task 2; both are in one pull request.

### Task 2: ask, check, relay

**Files:** `recurse.rs`, `find.rs`, `serve.rs`, `packet.rs`, `fuzzing.rs`, `fuzz/`, `tests/recurse.rs`, `tests/common/recursor.rs`.

**Interfaces:**

```rust
// packet.rs: Asked gets `dnssec_ok: bool` (the DO bit of the OPT's TTL, which client_size skips now).

// recurse.rs
/// What a recursor is asked. Equal ones share a search (ruling: REC-Q6), so the name is in lower
/// case in the key, and as the client wrote it in the packet.
pub(crate) struct Question { pub query: Query, pub rd: bool, pub cd: bool, pub dnssec_ok: bool, pub edns: Option<u16>, pub tcp: bool }

pub(crate) enum Verdict { Answer, Failure, Ignored }

/// Whether `packet` answers `question` that was sent with `id` (ruling: REC-Q5).
pub(crate) fn accept(question: &Question, id: u16, packet: &[u8]) -> Verdict;

/// `reply` for the client that asked `asked` (ruling: REC-Q8).
pub(crate) fn relay(asked: &Asked, reply: &[u8]) -> Vec<u8>;

pub(crate) enum NoAnswer { Failed, NoPlace }

pub(crate) struct Recursion { /* config, env, places: [Conns; 2], searches, slow: Rare */ }
impl Recursion {
    /// `None` without recursors.
    pub(crate) fn new(config: &Config, env: Env) -> Option<Arc<Self>>;
    /// ruling: REC-Q13
    pub(crate) fn serves(&self, client: IpAddr) -> bool;
    pub(crate) async fn ask(&self, question: Question, client: IpAddr) -> Result<Arc<[u8]>, NoAnswer>;
}

// find.rs: `place` is what the lookup holds, dropped before a recursor is asked (ruling: REC-Q3).
pub(crate) async fn reply(&self, packet: &[u8], client: SocketAddr, tcp: bool, place: impl Send) -> (Option<Vec<u8>>, bool);
```

`Dns::answer` keeps its signature and passes `()`.

- [ ] **Step 1: the stub.** `tests/common/recursor.rs`, one recursor on UDP and TCP with the same port, written after `resolver()` in `probe.py`: what it does stands in the first label (`ok`, `raoff`, `aa`, `nx`, `empty`, `servfail`, `refused`, `notimp`, `formerr`, `slow`, `tc`, `alias`, `half`, `back`; with `1` in front only recursor 1 does it). It keeps what it got (name, type, RD, OPT, port of the sender).
- [ ] **Step 2: failing unit tests** in `recurse.rs`:
  - `only_the_answer_to_the_question_counts`: `Answer` for the right one and for a name in other capitals; `Ignored` for QR=0, another ID, opcode 4, no question with NOERROR, two questions, another name, type or class, 11 bytes, and type 65 against 97 (only the name has no case); `Failure` for SERVFAIL, REFUSED, NOTIMP, FORMERR with the question or with none.
  - `a_relayed_answer_is_the_recursors`: all bytes equal but ID and spelling; 513 bytes for a client without EDNS give TC=1, no records and at most 512 bytes; 1232 offered and 1232 sent pass; over TCP 60 000 pass.
  - `who_may_recurse`: each network of Q13, its first and last address and the one beyond; `::ffff:10.0.0.1` may; `203.0.113.9` and `2001:db8::1` may not, but with `compat_mode` do.
- [ ] **Step 3: failing tests on sockets** in `tests/recurse.rs`:
  - `the_next_is_asked_after_a_failure`: each failure code, a timeout and a closed port; not after NXDOMAIN or an empty answer. The closed port takes less than 100 ms.
  - `waiting_for_a_recursor_holds_no_lookup`: 40 queries for `slow` names, then `web-1.node.consul` over UDP and TCP within 200 ms.
  - `without_a_place_there_is_servfail`: places set to 4 for the test: the third query of one address is SERVFAIL within 100 ms over UDP and after 1 s over TCP, a query of `127.0.0.2` goes through; the places are free after the timeout.
  - `a_forged_answer_is_not_waited_out`: the recursor sends ten wrong answers, then the right one; another socket sends the right one with the right ID. The client gets that of the recursor.
  - `ports_and_ids_differ`: 50 queries, more than 40 different ports and more than 45 different IDs.
  - `a_loop_ends`: two recursors that send every query to unsu, one of them with letters in random case. One query: SERVFAIL after two timeouts, and at most 8 packets at the recursors.
  - `equal_questions_share_a_search`: 5 clients, one packet; each gets its own ID and spelling.
  - `strangers_get_no_recursion`: `Dns::answer` with the client `203.0.113.9`: REFUSED, RA=0, and the recursor got nothing.
  - `what_a_recursor_gets`: name, type 65280, RD=0, size 1232, DO, CD; 9000 becomes 4096; no option; nothing for AXFR, class CH, or a name under `consul`.
  - `random_asks_both`: 40 queries, both answer.
  - `the_log_has_no_names`: at `warn` the recursor's address, without the name asked.
  - `a_stop_does_not_wait_for_recursors`: `shutdown()` within 2 s while 20 queries wait.
- [ ] **Step 4:** run them: FAIL.
- [ ] **Step 5: implement.**
  - The search: `tokio::sync::OnceCell<Option<Arc<[u8]>>>` in a `Mutex<HashMap<Key, Weak<..>>>`; whoever comes first runs `get_or_init`, the others wait there; dead entries go with `retain` when one is put in, so the map is never larger than the places. If the first client's task ends, the next one that waits runs the search. The mutex is never held across an `await`.
  - An exchange over UDP: bind `0.0.0.0:0` or `[::]:0`, `connect`, `send`, `recv` in a loop until `accept` does not say `Ignored`, all within `timeout(recursor_timeout, …)`. The buffer has one byte more than the size asked for, so a longer answer is seen and becomes TC=1. Over TCP: `TcpStream::connect`, length and query, length and answer.
  - `find.rs`: after the block with `with_places`, `drop(place)`, then the condition of Q2. Without a `Recursion`, or for strangers, nothing changes. RA: `m.metadata.recursion_available = true` on `answer()`'s message and on `Read::Refuse`'s, in `find.rs`, not in `answer.rs`. For all failed, `Found::Outside`'s message with the code SERVFAIL. `NoPlace` over TCP is a refusal (the `bool`).
  - `serve.rs`: hands `place` to `reply` instead of holding it. The UDP loop, `GRACE` and the places of TCP stay.
- [ ] **Step 6:** PASS.
- [ ] **Step 7: the fuzz target.** `fuzzing::reply(data)`: the first bytes make a question and the client's size, the rest is the packet; `accept`, then `relay`. It asserts: an `Answer` has our ID and QR=1; the relayed answer is never above the client's size and has the client's ID and name. Seeds: the relayed `response_hex` of agent `seq` in `f9.jsonl`, each behavior once, and the unit test over all prefixes of the seeds as for `dns_query`. Run it 10 minutes: `./dev fuzz` with the new name; no crash.
- [ ] **Step 8:** gates; commit `feat(dns): queries for other names go to the recursors`.

### Task 3: host names, the replay, the documents

**Files:** `recurse.rs`, `find.rs`, `fuzzing.rs`, `tests/recurse.rs`, `docs/operating.md`, `docs/adr/0010-dns-server.md`.

**Interfaces:**

```rust
/// The records of `reply` from `target` on: CNAMEs, then addresses; and whether it was cut short
/// (ruling: REC-Q10).
pub(crate) fn chain(reply: &[u8], target: &Name) -> (Vec<Record>, bool);
```

- [ ] **Step 1: failing tests.**
  - `a_chain_is_short`: `alias`, `half` and `back` as in `f9.jsonl`; 9 links give 8; a CNAME loop ends; records of a name that nothing points to, AAAA and an owner in other capitals (this one counts); 4097 bytes give none; TC=1 is told.
  - `host_names_are_followed`: node 77 and 88 s, service with `service_ttl` 10 s, prepared query with its own TTL; SRV with 10 host names asks for 8; a chain that does not fit into 512 bytes: CNAME alone with TC=1; type CNAME and `web-1.node.consul` as address ask nobody; a stranger gets the CNAME alone.
  - `the_recording_of_recursors` (replay): all lines of `f9.jsonl` with the agents `seq`, `fast`, `port`, `dead`, `flag` and `none`, 87 each, compared with `common::recording::load_m6("f9")` as `tests/m6.rs` does. One server for all: `on_loopback` with the datacenter `m6`, for which it gets that as a parameter; the nodes of `f9()`; an agent is a `Dns` with its own `recursors`, at stubs on loopback; a dead one is a socket that nobody reads. The agents run at the same time. Lists of the lines with a kept difference stand in the test: 5 for each agent, `h-consul` with A, AAAA and ANY, `s-consul` with A and SRV. **492 of 522 lines equal, 30 kept**; every other difference is a bug or goes to the coordinator. `random` has its own test in Task 2.
- [ ] **Step 2:** run them: FAIL.
- [ ] **Step 3: implement.** `chain` with `Message::from_vec`. In `find.rs` after `answer()`: collect the targets from the message, at most 8 different ones; ask in a `tokio::task::JoinSet`, which ends them if the client's task ends; put each chain in if `packet::encode` of the message still fits `asked.room()`. `answer.rs` stays as it is. The fuzz target calls `chain` too and asserts at most 8 links and a list that hangs together.
- [ ] **Step 4:** PASS, the replay in less than 60 s.
- [ ] **Step 5: `operating.md`,** in plain English as the rest:
  - "Not there yet" and "Let your resolver ask unsu": the sentences on `recursors` go. The advice stays first: **let the resolver of the machine send only `consul.` to unsu**; it has a cache, and goes on when unsu does not run.
  - New: "Pass other names on", with `recursors`, strategy and timeout. **unsu may then stand in `/etc/resolv.conf`** if it listens on port 53, as that file has no port (`ports.dns = 53` needs `CAP_NET_BIND_SERVICE`). What it means: no cache; when unsu stops, the machine has no DNS but for a second `nameserver` line, and that one says "no such name" for `consul.` whenever unsu is slow. Programs in containers get the file of the host; `127.0.0.1` there is the container.
  - **Never name a resolver that itself sends everything to unsu**, nor `127.0.0.53` or a local dnsmasq that asks unsu for more than `consul.`.
  - Who may recurse, what the others get, and `compat_mode` with its other effect: it turns off the checks against web pages too.
  - A dead first recursor: each query waits; `recursor_timeout = "500ms"`; `random` spreads it.
  - Places and memory in "Limits of DNS"; what a recursor learns (Q12); the row of port 8600, "It passes nothing on" and the sentence "turns all of these checks off, and nothing else" are corrected.
  - "What differs from Consul": strangers, host names as recursors, larger answers get TC=1, options are left out, a host name under `domain`.
- [ ] **Step 6: ADR-0010,** an amendment with the date and the reason of Q1.
- [ ] **Step 7:** gates; commits `feat(dns): the address behind a host name comes from the recursors`, `docs: recursors`.

### Task 4 (controller): the close

- [ ] Review and security review by members who wrote none of it; the second gets the Review Focus, Q3, Q5, Q6, Q13.
- [ ] Try the release binary once on an internal podman network (no way out), joined by static IP: dnsmasq as recursor, unsu on port 53 and in `/etc/resolv.conf` of a container; `getent hosts` for a name of each kind; then stop dnsmasq and ask for a `consul.` name.
- [ ] Measure there: relayed queries a second, and lookups of a node while 128 queries wait, against the figure without them. More than 20 % less goes back to Task 2.
- [ ] Rulings and what stays open into the ledger; R1 to R9 to the protocol recorder.
- [ ] Pull request `feat(dns): recursors`; merge when CI is green. No direct push to `main`.

## Self-review

- Each line of §19 has a ruling and is replayed: RA (Q8), relay (Q8), next one (Q8, Q9), timeout (Q4), strategies (Q9), transport (Q7, Q8), port and host name (Q11), PTR (Q2), host names (Q10). Its last sentence, a name under Consul's domain, is a kept difference.
- Signatures were read in the code: `Dns::reply`, `answer`, `Asked`, `encode`, `Zone::of`, `with_places`, `Conns::take(IpAddr, u32, u64)`, `Rare::due`, `positive_dur_or`, `Env::ids`, `unsu_sys::open_files`, `on_loopback`; in `hickory-proto` 0.26.4 `Metadata::recursion_available`, `Edns::set_dnssec_ok`, `Message::from_vec`. The code read was `plans-m7` at `2dd53e8`; M6b can still move lines.
- Not proven: that some 130 more places do not slow lookups (Task 4 measures), and the count of 492.
- Question 1 for the user (Q13): may only inner networks recurse by default? The way out today is `compat_mode`, which also opens the HTTP API to web pages; a list of networks as a key of its own would be better for sites with public addresses inside. Tasks 1 and 2 go on with the ruling.
