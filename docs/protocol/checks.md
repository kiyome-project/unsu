# What an agent's checks do

Status: M11r, 2026-12-31: recordings C1 and C2 of Consul 2.1.1, two runs each, and what a restart or a second registration does to a running check.

What is in `agent.md` is not repeated here: the IDs of checks, what a registration refuses, TTL beats and expiry (4.1 to 4.3), checks after `kill -9` (5.2), checks in files (6).

## 1. Method

Black box only: the official image of Consul 2.1.1 (pinned in `devenv/compose.yaml`), its HTTP API, its log, the files in its data directory, the processes in its container, and what arrives at the target of a check. No Consul source, release note or changelog was read.

`fixtures/server/m11/` has one script for each case on top of `server/m9/lab.py`; what a run saw is in `logs/CASE-RUN.txt`. Every run has an `--internal` podman network of its own, 10.92.131.0/24 and up, with static addresses. `target.py` is what the checks are pointed at: HTTP, HTTPS, gRPC, HTTP/2 and UDP with an answer by plan, and ports that hang, close, reset or talk rubbish. `fakedocker.py` answers the routes of Docker's public API. `bench.py` starts the target, and reads `/v1/agent/checks` 10 to 30 times a second: times of the agent's side are good to 0.1 s, times of a request to some milliseconds.

**The machine was busy.** Each log has a line every 10 s with the load (9 to 17 over all runs, on 14 cores) and by how much a sleep of 100 ms was late (40 ms at worst). Every time below was the same in both runs within what it is rounded to.

| Script | Section |
|---|---|
| `c1time.py` interval, timeout, first run | 2 |
| `c1.py` 158 checks against the target; `c1tls.py` an agent with a CA | 3 to 5 |
| `c2script.py`, `c2off.py` scripts | 6 |
| `c1docker.py` Docker, OS services | 7 |
| `c1alias.py` aliases | 8 |
| `c2count.py` thresholds | 9 |
| `c2gone.py` `DeregisterCriticalServiceAfter` | 10 |
| `c3again.py` a definition sent again | 11 |
| `c3restart.py` restart | 12 |

## 2. When a check runs (C1)

- **Before its first run a check is `critical` with an empty `Output`**, or has the `Status` of its definition; `Status` `""` is none. The first result replaces it, whatever the thresholds say (9).
- **The first run comes after a random part of the interval**, evenly spread: 40 checks with 20 s ran first after 0.1 to 19.2 s, in another order in each run; one check registered eight times with 8 s after 1.0 to 7.6 s. The same for every type.
- **The interval counts from the end of a run to the start of the next.** Answers that take 1.5 s with an interval of 2 s: a request every 3.5 s. Answers that take 3 s with 1 s: every 4 s. A check never overlaps itself.
- **The least interval is 1 s.** `1ns` to `999ms` run every second, with `[WARN] agent: check has interval below minimum: check=... minimum_interval=1s`; `/v1/agent/checks` shows the interval as it was sent (`100ms`). `1001ms` and `1500ms` are kept. A negative one: 400, as none.
- **The timeout is 10 s if there is none, `0s` or a negative one, 30 s for a script.** It does not depend on the interval, and may be longer: `30s` with an interval of `5s` is 30 s. `1ms` is taken as it is; there is no least one.
- **UDP and Docker do not keep to the timeout** (5, 7).
- `Interval` and `Timeout` as a number are nanoseconds.
- A definition with two kinds: HTTP before TCP, TCP before gRPC, HTTP before a script and before Docker, whatever `Type` says: `/v1/agent/checks` calls TCP with gRPC `grpc`.

`/v1/agent/checks` has `Type` `http`, `tcp`, `udp`, `grpc`, `h2ping`, `script`, `docker`, `ttl`, `alias`. For a check of the *node* from a file it is empty. `Interval` and `Timeout` are `0s` where a check of the node has none, and empty for a check that came with a service.

## 3. HTTP (C1)

### 3.1 The request

```
GET /x HTTP/1.1
Host: 10.92.131.1:8001
User-Agent: Consul Health Check
Accept: text/plain, text/*, */*
Accept-Encoding: gzip
Connection: close
```

- A new connection for each run.
- `Method` goes out as it is written: `put` stays small, `PURGE` works. `A B`: `critical`, `net/http: invalid method "A B"`.
- `Body` goes with every method, GET too, with `Content-Length` and without a `Content-Type`. A HEAD has no `Accept-Encoding`.
- `Header` replaces `User-Agent` and `Accept`; several values are several lines. `Host` sets the host. **Names go out as they are written**: `x-lower` stays small, and `host` is a second line beside the real `Host`. `User-Agent: [""]` and `Accept: []` change nothing in the default. A name with a space: `net/http: invalid header field name "a b"`.
- The path is sent as it is (`/a%20b/../c?x=1`), a fragment is not. `http://user:password@host` becomes `Authorization: Basic`, **and the password stands in every `Output`**.
- **Redirects are followed**, 301, 302 and 307 alike, with a `Referer`. After a 302 a POST is a GET without its body, after a 307 it is sent again. `Output` names the first URL and the last answer. The eleventh is an error. `DisableRedirects`: the 302 is the result, `critical`. A 302 without `Location` too.
- HTTPS offers `http/1.1` by ALPN and not `h2`: a target with HTTP/2 alone gets no request it can read, and the check runs into its timeout.

### 3.2 The result

| Code | Status |
|---|---|
| 200 to 299 | `passing` |
| 429 | `warning` |
| all others, 300, 302, 304 and 600 too | `critical` |

`Output` is `HTTP GET http://10.92.131.1:8001/code-200: 200 OK Output: ` and the body: the method and the URL as defined, the status line's code and reason as they came (`299 Odd`, `200 ` without a reason).

- **Of a long body the last 4096 bytes are kept**, not the first, and nothing says that something is missing. `OutputMaxSize` 10 keeps ten; 9000 and 0 are 4096 (with `check_output_max_size`: `agent-operations.md` 14). The text before the body does not count. The cut is by bytes: it can go through a character. Bytes that are no UTF-8 are U+FFFD in the JSON.
- A body in gzip is unpacked. One that is not what it says, or that ends too soon: the status is that of the code, `Output` has what came, and the log has `[WARN] agent: Check error while reading body: check=... error="unexpected EOF"`.
- **So a body that hangs does not make a check fail**: with the header 200 and then nothing, or a body that drips, the check is `passing` after the timeout with the part that came.

| The target | `Output` (`critical`) |
|---|---|
| refuses | `Get "http://10.92.131.1:8009/x": dial tcp 10.92.131.1:8009: connect: connection refused` |
| hangs, answers too late, or packets vanish | `Get "http://.../late-3": context deadline exceeded (Client.Timeout exceeded while awaiting headers)` |
| closes | `Get "http://.../closes": EOF` |
| resets | `Get "http://.../": read tcp 10.92.131.11:57746->10.92.131.1:8005: read: connection reset by peer`; now and then `write: broken pipe` or `connect:` |
| is no HTTP | `Get "http://.../": net/http: HTTP/1.x transport connection broken: malformed HTTP response "rubbish"` |
| has a name that is none | `Get "http://nope.invalid/": dial tcp: lookup nope.invalid on 10.92.131.1:53: no such host` |
| redirects for ever | `Get "/redirect-loop": stopped after 10 redirects` |

- **The `Output` of a reset has the port of the connection in it**, so it differs with every run. The same goes for UDP and H2PING.
- **A URL that is none is taken with 200** and fails when it runs: `parse "10.92.131.1:8001/x": first path segment in URL cannot contain colon`, `Get "ftp://...": unsupported protocol scheme "ftp"`, `Get "http:///x": http: no Host in request URL`, `parse "http://[::1/x": missing ']' in host`.

## 4. TLS (C1)

`TLSServerName` and `TLSSkipVerify` work alike for HTTPS, gRPC with `GRPCUseTLS`, H2PING and TCP with `TCPUseTLS`.

| The agent | CA | Own certificate shown |
|---|---|---|
| `tls.defaults` with CA, certificate and key alone | **the system's, not its own** | no |
| the same with `enable_agent_tls_for_checks` | its own | yes, with `TLSSkipVerify` too |
| CA alone with `enable_agent_tls_for_checks` | its own | none |

- SNI is `TLSServerName`; without it none for an address. **The agent's own `server_name` is not used.**
- Errors: `tls: failed to verify certificate: x509: certificate signed by unknown authority`; `... x509: certificate is valid for target.test, not wrong.test`, and the wrong name is found before the unknown CA. In front stands `Get "https://...": ` for HTTP, `Failed to dial to 10.92.131.1:8011: ` for H2PING, `rpc error: code = Unavailable desc = connection error: desc = "transport: authentication handshake failed: ..."` for gRPC, nothing for TCP.
- To a port without TLS: HTTPS waits for the timeout if the server waits for a whole request; the others `tls: first record does not look like a TLS handshake`.

## 5. TCP, UDP, gRPC, H2PING (C1)

### 5.1 TCP

Connects, sends nothing, closes. `passing`, `TCP connect 10.92.131.1:8003: Success`, also if the target closes or resets at once. With `TCPUseTLS` the handshake has to succeed: `TCP+TLS connect ...: Success`.

`critical`: `dial tcp 10.92.131.1:8009: connect: connection refused`; packets that vanish `dial tcp ...: i/o timeout`; nobody has the address `connect: no route to host` or the timeout, whichever is first; a handshake that hangs `context deadline exceeded`; no port `dial tcp: address 10.92.131.1: missing port in address`; an empty port is 0.

### 5.2 UDP

- Sends one **empty datagram** and waits for any answer, an empty one too: `passing`, `UDP connect 10.92.131.1:8021: Success`.
- A closed port (ICMP): `critical`, `read udp 10.92.131.11:59013->10.92.131.1:8009: read: connection refused`.
- **The timeout does not hold for the answer.** With 2 s, an answer after 3 s was `passing`. **A target that says nothing stops the check for good**: one datagram, then no other run in 230 s, without a line in the log. The status stays what it was: `critical` with an empty `Output` if this was the first run.

### 5.3 gRPC

- HTTP/2 without TLS by default, `/grpc.health.v1.Health/Check` with `content-type: application/grpc`, `user-agent: grpc-go/1.83.2`, `te: trailers` and a `grpc-timeout` of what is left of the timeout, in microseconds (`1999079u`). The service is what follows the first `/` of the address; `host:port` and `host:port/` ask for no service. A new connection each time; TLS needs ALPN `h2` from the server.
- SERVING (1): `passing`, `gRPC check 10.92.131.1:8010/g-1: success`.
- All other values `critical`: `gRPC 10.92.131.1:8010/g-2 serving status: NOT_SERVING`, and `UNKNOWN`, `SERVICE_UNKNOWN`, for an unknown number the number.
- Errors `critical`: `rpc error: code = NotFound desc = not here`, `code = Unimplemented desc = ...`; too late `rpc error: code = DeadlineExceeded desc = context deadline exceeded`, and ` while waiting for connections to become ready` behind it if the connection hangs; refused `rpc error: code = Unavailable desc = connection error: desc = "transport: Error while dialing: dial tcp 10.92.131.1:8009: connect: connection refused"`.
- A connection that the target resets is `critical` too, with one of these, by the moment (case `grpc-resets` of `fixtures/server/m11/logs/c1-1.txt` and `c1-2.txt`): `rpc error: code = Unavailable desc = connection error: desc = "error reading server preface: connection reset by peer"`; the same with `"transport: failed to write client preface: write tcp 10.92.141.11:59013->10.92.141.1:8005: write: connection reset by peer"`; `rpc error: code = Unavailable desc = write tcp ...: write: broken pipe`, or `write: connection reset by peer`.

### 5.4 H2PING

- **With TLS unless `H2PingUseTLS` is `false`.** ALPN `h2` is offered, but a server that chooses none is good enough. Preface, one PING, GOAWAY after the answer: `passing`, `HTTP2 ping was successful`.
- `critical`: no connection `Failed to dial to 10.92.131.1:8009: dial tcp ...: connect: connection refused`; no answer `HTTP2 ping failed: context deadline exceeded`; HTTP/1 `HTTP2 ping failed: http2: failed reading the frame payload: http2: frame too large, note that the frame header looked like an HTTP/1.1 header`.

## 6. Scripts (C2)

### 6.1 The process

- `ScriptArgs` (`Args` over HTTP and in files too) is started as it is, without a shell; the first word is looked up in `PATH`. `Script` as a text: 400, unknown field. `Shell` without Docker does nothing.
- **User and environment are the agent's**: uid, gid, `HOME`, `PATH`, all variables of the agent. Nothing is added about the check or its service. Working directory of the agent, umask 0022, stdin `/dev/null`, no other open files, and the agent's nice value.
- **A process group of its own**, in the agent's session.

### 6.2 The result

| End | Status | `Output` |
|---|---|---|
| exit 0 | `passing` | what it wrote |
| exit 1 | `warning` | |
| any other code, or a signal | `critical` | what it wrote, nothing about the code or the signal |
| cannot start | `critical` | `fork/exec /nope: no such file or directory`; `exec: "nope": executable file not found in $PATH`; `fork/exec /etc/passwd: permission denied`; `fork/exec /tmp/plain: exec format error`; `exec: no command` |

- stdout and stderr together, in the order of writing; nothing is trimmed.
- **A long output keeps its last 4096 bytes behind a line that says so**: `Captured 4096 of 10000 bytes\n...\n`. `OutputMaxSize` 10: `Captured 10 of 10000 bytes\n...\n1999\n2000\n`; above 4096 it is 4096.

### 6.3 Too long

- At the timeout (30 s without one) **the process group gets SIGKILL**, no SIGTERM before it: a script that ignores or notes TERM, INT, HUP and QUIT saw none. `critical`, `Timed out (2s) running check\n\n` and what it had written; without output `Timed out (30s) running check`. Log: `[WARN] agent: Timed out running check: check=... timeout=2s`.
- **Children in the group die with it, one with a session of its own (`setsid`) goes on for ever.** The log then has `Check failed to kill after timeout: check=... error="no such process"` too.
- **A script has ended when nobody holds its output any more.** `sleep 6 & echo done` takes 6 s and is `passing`; `sleep 1005 & echo done` with 3 s runs into the timeout, `critical`, and the child is killed. A child with its output elsewhere stays behind for ever.
- **A check that is deregistered or replaced does not end its script.** It runs to its end, and its result is still used if the check exists (11).
- When the agent leaves by SIGTERM the script gets no signal and goes on until the agent has ended. What comes after that was not seen, as the container ends with the agent.

### 6.4 Where scripts are not allowed

| Switched on | Over HTTP | In a file |
|---|---|---|
| nothing, or `-enable-script-checks=false` | 500 `Scripts are disabled on this agent from remote calls; to enable, configure 'enable_script_checks' to true` | exit 1 |
| `enable_local_script_checks` | the same 500 | runs |
| `enable_script_checks`, alone or with the other | 200 | runs |

- Flags and keys do the same. **Docker checks count as scripts.** A service whose second check is a script is refused whole.
- The order: the check's own errors (400), an unknown service (404), then this 500.
- In a file: `Error starting agent: error="Failed to register check 'f1': Scripts are disabled on this agent; to enable, configure 'enable_script_checks' or 'enable_local_script_checks' to true &{f1 f1 ...}"` with a dump of the definition; for a service `Failed to register service "web": Scripts are disabled ...` without one.
- Without ACLs a warning at the start (`using enable-script-checks without ACLs and without allow_write_http_from is DANGEROUS, ...`), and one or two at every registration of a script.

## 7. Docker and OS services (C1)

Measured against `fakedocker.py`, not against Docker.

- `DOCKER_HOST` of the agent's environment, else `unix:///var/run/docker.sock`. Paths have no version in front.
- Three requests a run: `POST /containers/ID/exec` with `{"AttachStdin":false,"AttachStdout":true,"AttachStderr":true,"Tty":false,"Cmd":["check","it now"]}`; `POST /exec/EXEC/start` with `{"Detach":false,"Tty":true}`; `GET /exec/EXEC/json`, of which `ExitCode` counts and `Running` does not.
- 0 `passing`, 1 `warning`, others `critical`. **`Output` is the raw stream**: the answerer's frame headers (8 bytes before each part) were in it. Cut as for scripts, with the line in front; `OutputMaxSize` has no effect.
- **`Timeout` has no effect**: with 2 s an answer after 4 s was `passing`, without one an answer after 15 s.
- 404: `create exec failed for unknown container missing`. 409: `create exec failed since container stopped is paused or stopped`. No Docker: `create exec failed for container x: Post "http://%2Fvar%2Frun%2Fdocker.sock/containers/x/exec": dial unix /var/run/docker.sock: connect: no such file or directory`.
- `Shell` beside `ScriptArgs` changes nothing. `DockerContainerID` without a script: 400 `Invalid check: TTL must be > 0 for TTL checks`.

**An OS service on Linux does not exist in Consul 2.1.1**: over HTTP 500 `not implemented`, in a file exit 1 with `Failed to register check 'os1': not implemented`. unsu does the same until Phase 5; its runner for systemd (spec 06 §3) will have nothing to be compared with.

## 8. Aliases (C1)

An alias has no interval of its own; `Interval` and `Timeout` are taken and shown, a TTL is refused: 400 `Invalid check: TTL must be not be set for Alias checks`. A beat on it: 500, as for any check that is not TTL.

| What it points to | Status | `Output` |
|---|---|---|
| all passing | `passing` | `All checks passing.` |
| no checks | `passing` | `No checks found.` |
| one that is not | the worst status | `Aliased check "NAME" failing: ` and that check's `Output`; its name, not its ID; which one of several varies between runs |
| the service is not there | `critical` | `Service nope could not be found on node ` (nothing after it on the own agent), `... on node a2` |
| **the node is not there** | **`passing`** | `No checks found.` |
| no answer from the servers | `critical` | `Failure checking aliased node or service: ` and the RPC's error |

- `AliasService` is the **ID**, not the name.
- **`AliasService` alone** looks at the agent's own state: at its registration, at once when the **status** of a check of the service changes (a new note alone does nothing), and every 60 s. Checks of the node count too, but only the 60 s notice them: a `critical` one 59 s after its registration, both runs. When it went, the alias stayed `critical` until the next change of the service.
- **`AliasNode`**, the own node too, asks the servers: `Health.NodeChecks` with `AllowStale`, a `MaxStaleDuration` of 15 s and a `MaxQueryTime` of 1 min as a blocking query, and `Catalog.NodeServices` when no check of the service is found. A change on the other node is there within 0.1 s. Checks of the node count for its services, `serfHealth` among them: a dead agent makes the alias `critical`.
- **An alias that is a check of the node, or of the service it points to, sees itself.** Registered without a `Status` it is `critical`, finds itself `critical` and stays so for ever. With `Status` `passing` it works until the first failure and never recovers. Its `Output` grows by `Aliased check "n-al" failing: ` each time. An alias in another service is fine.

## 9. Thresholds (C2)

`SuccessBeforePassing` S, `FailuresBeforeWarning` W, `FailuresBeforeCritical` C. All results below fit one rule:

1. There are two counters, for successes and for failures. **They start at the threshold**, so the first result after a registration, a new definition or a start counts at once.
2. `passing` **and `warning`** are successes: successes + 1, failures 0. From S successes on the check gets the status of the result.
3. `critical` is a failure: failures + 1, successes 0. From C failures on `critical`; else from W on **`warning`, with the `Output` of the failure**.
4. Below the thresholds nothing changes, **`Output` neither**. The log says `[WARN] agent: Check failed but has not reached warning/failure threshold: check=c3 status=critical failure_count=1 warning_threshold=3 failure_threshold=3` or `Check passed but has not reached success threshold: check=s3 status=passing success_count=1 success_threshold=3`.

| Definition | Results | Status after each |
|---|---|---|
| none | P C P W C | P C P W C |
| S 3 | P P P P C P P P | P P P P C C C P |
| S 3 | P P C P P W P P | P P C C C **W** P P |
| S 3 | W P P C W P P | W P P C C C **P** |
| C 3 | P C C C C P | P P P C C P |
| C 3 | C C C C | **C** C C C |
| C 3, `Status` `passing` | C C C C | **C** C C C |
| C 3 | P W C C C | P W W W C |
| W 1, C 3 | P C C C P | P W W C P |
| W 2, C 4 | P C C C C P | P P W W C P |
| W 2, C 4 | P C W C W C W C C C C | P P W W W W W W W W C |

- The thresholds are for HTTP, TCP, UDP, gRPC and H2PING (measured), and are counted from 0: 0, 1 and nothing are the same. **W is C if it is missing or 0.** W above C, so also W without C: 400 `Invalid check: FailuresBeforeWarning can't be higher than FailuresBeforeCritical`; a negative C gives the same. A negative S or W is taken: S as 0, W as 1.
- **TTL checks take the fields and ignore them.**

## 10. `DeregisterCriticalServiceAfter` (C2)

- **The agent looks every 30 s**, and removes what has been `critical` for the time or longer. So a service goes 60 to 90 s after its check became critical with `1m`; measured 61 to 90 s.
- The time counts from the **first result** `critical`. A check that has not run yet, a TTL check without a beat or an expiry, even with `Status` `critical`: nothing happens. This is why the check of `agent.md` 4.3 did not remove its service. A status that thresholds hold back does not count.
- Results that are `critical` again, with another `Output` or not, do not restart it. **`passing` and `warning` do.** So does the same definition sent again (11): sent 40 s after the first, the service went 30 s later than the others.
- **A restart of the agent starts it anew**: nothing about it is on the disk.
- Every type does it: HTTP, TCP, TTL that failed or expired, aliases. One check of several is enough. On a check of the node it has no effect.
- `1s` is `1m0s`, with `[WARN] agent: check has deregister interval below minimum: check=after-1s minimum_interval=1m0s`; `0s` and `-1m` are none.
- The service is deregistered as by a request. Log: see `agent.md` 4.3.

## 11. A definition sent again (C3)

- **Status and `Output` stay** until the next result, whatever `Status` the definition has. For some milliseconds a poll can see the new check before the old status is back: `critical` (or the new `Status`) with an empty `Output`.
- The old runner ends, the new one starts as after a registration: **its first run after a random part of the interval, its thresholds satisfied by one result, its time for 10 anew.** The same definition is no exception. A service sent every 0.7 s with a check of 3 s still ran, 5 to 7 times in 11 s: some of the first runs come sooner than the next registration.
- The new fields hold from then on: URL, interval, `OutputMaxSize`, thresholds, service. That a check comes with its service, or with `?replace-existing-checks`, makes no difference.
- Taken away and registered again is a new check: `critical`, empty.

**Another type does not end the old runner.** HTTP and then TCP under the same ID: both run, each at its interval, and each writes its result, so the status goes back and forth every three seconds for as long as the agent runs. The same for HTTP and then TTL (the expiry once, HTTP again and again), TTL and then HTTP (`critical` when the old TTL runs out), HTTP and then an alias. HTTP again replaces only the HTTP runner. A deregistration ends all of them; after a restart only the last definition runs.

**In the middle of a run** (an answer that takes 4 s, or a script):

| | The registration or deregistration | The old run's result |
|---|---|---|
| HTTP, replaced by HTTP or taken away | **waits until the answer is there or the timeout is over** (3.5 s) | not used |
| HTTP, replaced by TCP | at once | used (its runner goes on) |
| TCP with TLS, a script | at once | **used, after that of the new one**: `new`, then `old`, then `new` |

While one waits, the agent answers reads at once. **Every other registration waits with it**, one of another check too (3.2 to 4.1 s).

## 12. A restart (C3)

`c3restart.py`: 21 checks on two agents, one ended by SIGKILL, one by SIGTERM, both away for 3 s. Both came back alike.

| | After the start |
|---|---|
| definitions over HTTP | all there, in `checks/HASH`, with the service in `services/HASH` |
| **status and `Output` of every type but TTL** | **gone: `critical`, empty, until the first run**; also with `Status` `passing` in the definition |
| TTL with a beat | status and `Output` of the beat, from `checks/state/HASH`, if the TTL is not over; else `critical`, empty |
| the first run | after a random part of the interval, as after a registration: a check with 60 s was still `critical` 20 s after the start |
| counters of the thresholds | gone: the first result counts at once, a failure that would have been the third of four too |
| the time of 10 | starts anew |
| an alias | right at once, from what the others have then: `critical` until they have run |

**Only TTL checks have a file in `checks/state/`.** So every restart of an agent sends its services through `critical` at the servers' until the first run, up to an interval long.

## 13. For M11 to decide

What Consul does here is hardly wanted. What unsu does is in the plan of M11, by the ruling behind each:

1. UDP that stops for good at the first lost answer (5.2), Docker without a timeout (7). M11-Q1: both keep their timeout.
2. The runner that stays when the type changes (11). M11-Q2: it ends.
3. An alias that sees itself (8). M11-Q3, Q20: it does not.
4. A registration that waits for a running HTTP request (11). M11-Q4: it does not wait.
5. A script whose result still counts after its check was replaced (11). M11-Q5: it counts for nobody.
6. `critical` after every restart (12): unsu's agent keeps the state of checks. M11-Q6.
7. An HTTP check that passes though its body hangs (3.2). M11-Q7: as in Consul.
8. OS services: no such check on Linux (7). M11-Q8: refused, Phase 5.

## 14. Not tried

- Windows, an agent with ACLs, `enable_script_checks` with ACLs.
- A real Docker; HTTP through a proxy; IPv6; names with several addresses.
- UDP under loss after a first success; it follows from 5.2, but was not run.
- What other checks do while the machine sleeps or the clock jumps.
