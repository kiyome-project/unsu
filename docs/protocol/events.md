# Events, watches and `exec`

Status: M14r, 2026-12-31: recording F1 of Consul 2.1.1, two runs each.

What is known from before is not repeated: events on the wire (`gossip.md` 5, 13.4), the routes with their methods and errors (`agent-operations.md` 3), the output of the commands (`agent-operations.md` 2, `fixtures/cli/agent/`).

## 1. Method

Black box only: the official image of Consul 2.1.1 (pinned in `devenv/compose.yaml`), its HTTP API, CLI and log, the packets between the agents, and handlers that note what they get. No Consul source, release note or changelog was read.

`fixtures/server/m14/` has one script for each part, on `server/m9/lab.py`; what a run saw is in `logs/CASE-RUN.txt`, with the load of the machine.

| Script | Section |
|---|---|
| `f1events.py` filters, list, index, limits | 2 |
| `f1watch.py` watches of an agent, handlers, definitions | 3 |
| `f1exec.py` | 4 |
| `f1acl.py` tokens | 5 |

## 2. Events

### 2.1 Filters

Every agent gets every event; each decides for itself whether to keep it. An event that does not match is not in its list, does not wake a reader and starts no handler.

| Filter | Is matched with |
|---|---|
| `node` | the node name, not the ID |
| `service` | **the ID of a service of this agent, not its name**: a service `api` with the ID `x1` is found by `x1`, not by `api` |
| `tag` | a tag **of a service that matches `service`**; a tag of another service does not count |

- All are regular expressions, **not anchored** (`node=c` finds `c1` and `c2`), upper and lower case differ, `(?i)` works. An empty one is none.
- Only services registered with the agent count: a server's own `consul` is never found. The state of the checks does not matter, nor maintenance.
- It is decided when the event comes. A service that comes later does not bring the event back.
- An event with `?dc=` is one of that datacenter only.

### 2.2 `/v1/event/list`

- **The last 256** that matched, in the memory of the agent. After a restart, and on an agent that joins later, the list is empty.
- **In the order in which they came to this agent**, which is not that of `LTime` and differs between agents. On the agent (or server) that sent them it is the order of sending. Two events can have the same `LTime`. Many events at once come out of order nearly always.
- **An event can be lost**: in one of seven runs an agent missed two of some 30 events sent within 0.1 s (that log is not kept).
- The same name and payload again is a new event.
- `?name=` is exact. `node`, `service`, `tag`, `filter`, `dc` and `stale` have no effect, also with nonsense.
- `_rexec` is never in the list (4).

### 2.3 The index

`X-Consul-Index` is made of the ID of the last event in the answer: **the first 8 bytes of the UUID xor the last 8**, as a number of 64 bits. For `?name=` it is the last one of that name; `1` for an empty list.

- It says nothing about before and after. **A reader waits only if its index is equal to the current one**; any other, higher or lower, is answered at once.
- `?wait=` as usual, down to 100 ms. When the time is over: the same list, the same index.
- Another event does not wake a reader with `?name=`. The first event of that name wakes one with `index=1`.
- `Invalid index`, `Invalid wait time`: 400.

### 2.4 Size

1. The payload: 300 bytes (413).
2. The whole message to the gossip pool: 512 bytes, name twice, filters and payload. 500 `rpc error making call: error broadcasting event: ...`, with `user event exceeds configured limit of 512 bytes before encoding` or `encoded user event exceeds configured limit of 512 bytes after encoding`.

| Name | Filter | Longest payload |
|---|---|---|
| 51 | | 300 |
| 100 | | 212 |
| 150 | | 112 |
| 200 | | 12 |
| 1 | 100 | 300 |
| 1 | 200 | 208 |

## 3. Watches

### 3.1 What a handler gets

A watch asks the agent's own HTTP API with `?index=`, from 127.0.0.1 or from the address of `client_addr`. **An agent without an HTTP or HTTPS port does not start** (`watch plans require an HTTP or HTTPS endpoint`).

| Type | Parameters | Body | Nothing there |
|---|---|---|---|
| `key` | `key` | the entry, as an object, **not a list** | `null` |
| `keyprefix` | `prefix` | list of entries | `null` |
| `services` | `filter` | `{"web":["v1"]}`; the order of the tags changes | |
| `nodes` | `filter` | as `/v1/catalog/nodes` | |
| `service` | `service`, `tag` (text or list), `passingonly` | as `/v1/health/service/:s` | `[]` |
| `checks` | `service` or `state`, else all | as `/v1/health/state/any` | `[]` |
| `event` | `name`, else all | the list, with the old events too | `[]` |

JSON on one line with a line feed at its end. Keys of KV entries in the order `Key`, `CreateIndex`, `ModifyIndex`, `LockIndex`, `Flags`, `Value`, `Session`; the last is `""` when there is none.

- **Script**: the body on stdin, `CONSUL_INDEX` in the environment beside what the agent has. Directory and user are those of the agent.
- **HTTP**: `POST` (or `method`) with `Content-Type: application/json`, `X-Consul-Index`, `User-Agent: Go-http-client/1.1`, a new connection each time. A `Content-Type` in `header` comes in addition, as a second line.
- `datacenter` works. `token`: section 5.

### 3.2 When it runs

- **At the start of the agent and at each reload, always**, also if nothing is there and if nothing has changed.
- Then **if the answer is another one**. An index that moved with the same answer does not count (`nodes`, when a service changes). A key written with the same value: no run. With other flags: a run.
- Another `Output` of a passing check gave no run, as the agent sends it later (`agent.md` 2).
- **One run at a time for each watch.** What changes meanwhile is dropped but for the last state: a handler of 4 s with a change each second saw 1st, 3rd and last. Each watch has its own turn.
- Whether the handler succeeds does not matter: it is not run again.
- Events sent together come as one run with the whole list. The handler has to find out which are new.

### 3.3 Handlers that fail

| | Log |
|---|---|
| exit code not 0 | `[ERROR] agent: Failed to run watch handler: watch_handler=[...] error="exit status 3"` |
| program not there | the same, `executable file not found in $PATH` |
| output, stdout and stderr | `[DEBUG] agent: watch handler output: ...` |
| HTTP status not 2xx | `[ERROR] agent: http watch handler failed with output: watch=URL status="500 Internal Server Error" output=...` |
| no connection, TLS | `[ERROR] agent: Failed to invoke http watch handler: watch=URL error=...` |
| no answer | the same, `context deadline exceeded`, after **10 s** or `timeout` |

- A redirect 302 is followed, with GET and without the body.
- **A script has no time limit.** One that hangs blocks its watch for ever, and **stays when a reload takes the watch away**.
- `handler`, one text for the shell, still works: `[WARN] agent: The 'handler' field in watches has been deprecated and replaced with the 'args' field`.
- `enable_script_checks` is not needed.

### 3.4 Without a server

`[ERROR] agent.watch.watch: Watch errored: type=key error="..." retry=5s`. The waits are **5, 20, 45, 80 s**, 5 s times the square of the number of tries. Nothing wakes it earlier: 44 to 49 s passed until the handler saw a change made after the server was back. **Then the handler runs, also if nothing has changed.** The same holds for every other error, such as 403.

An agent that starts has no server at first, so its first run (but for `event`) comes 5 s after the start.

### 3.5 Definitions that are refused

At the start `Error starting agent: error=...`, at a reload 500 `Failed reloading watches: ...` (`agent-operations.md` 7.2: half of the reload is done). **`consul validate` finds none of them.**

| | |
|---|---|
| no `type` | `Failed to parse watch (...): Watch type must be specified` |
| unknown, also `Key` | `Unsupported watch type: bogus` |
| `connect_roots`, `connect_leaf` | `Watch type connect_roots is not allowed in agent config`; **`agent_service` is taken** |
| `key`, `keyprefix`, `service` without theirs | `Must specify a single key to watch`, `... prefix ...`, `... service ...` |
| `service` and `state` | `Cannot specify service and state` |
| a parameter of another type, an unknown one | `Invalid parameters: [bogus]` |
| wrong type | `Expecting key to be a string`, `Expecting passingonly to be a boolean` |
| no handler | `Must define a watch handler` |
| `handler` and `args` | `Only one watch handler allowed` |
| `handler_type: "odd"` | `Handler type 'odd' not recognized` |
| `http` without its settings | `Handler type 'http' requires 'http_handler_config' to be set`, `Requires 'path' to be set`, `Failed to parse timeout: ...` |

Taken without a word: `args: []`, `args` as one text, a `state` that is none, a `path` that is no URL, any `method`, unknown keys in `http_handler_config`, a wrong `filter`.

### 3.6 `consul watch`

With a program it does the same as an agent: `CONSUL_INDEX`, stdin, one run at a time, the last state always. SIGINT: 0. But a program that ends with another code than 0 ends the watch with 1.

## 4. `consul exec`

### 4.1 The course

| | Who | |
|---|---|---|
| 1 | CLI | `GET /v1/agent/self`; session `{"Name":"Remote Exec","Node":<its agent>,"Behavior":"delete","TTL":"15s","NodeChecks":["serfHealth"],"LockDelay":15 s}` |
| 2 | CLI | `PUT /v1/kv/_rexec/<session>/job?acquire=<session>` |
| 3 | CLI | some 200 ms later `PUT /v1/event/fire/_rexec?node=&service=&tag=`, body `{"Prefix":"_rexec","Session":"<session>"}` |
| 4 | agent | reads `job` (stale, then again consistent if it is not there: `remote exec aborted, job spec missing`) |
| 5 | agent | writes `<node>/ack`, empty |
| 6 | agent | runs it, writes `<node>/out/00000`, `00001`, ... and at the end `<node>/exit`, the code as text |
| 7 | CLI | `GET /v1/kv/_rexec/<session>/?keys&wait=2000ms&index=`, and each new key once |
| 8 | CLI | nothing new for `-wait`: destroys the session, `DELETE ...?recurse`, destroys the session once more |

All keys are written with `acquire` of that session, so they go with it. The CLI renews the session every 5 s; the TTL cleans up behind one that was killed.

`job`: `{"Command":"hostname","Wait":2000000000}`; with `-shell=false` `{"Args":["echo","a  b"],"Wait":...}`; from stdin (`-`) `{"Script":"<base64>","Wait":...}`. `-prefix` stands in the key and in the event. `-wait-repl` is the pause between 2 and 3.

### 4.2 The agent

- **Only with `disable_remote_exec = false`.** Else it logs `[INFO] agent: ignoring remote exec event, disabled.` and writes nothing, so the CLI does not know of it.
- `Command` runs with `/bin/sh -c`, `Script` as a file `/tmp/rexec<number>`, `Args` as they are. User, directory and environment are those of the agent. Stdout and stderr come mixed.
- **Output**: a piece when there is something new, some 0.5 s later at most, or when 4096 bytes are full. The number is hexadecimal with 5 digits (`0000a`).
- **Silence**: an empty piece each `Wait`, so the CLI goes on waiting.
- A program that is not there: exit code 255, the reason only in the log of the agent.
- **There is no time limit, and nobody ends the command.** After SIGINT the CLI removes session and keys and ends with 1; the command goes on to its end, and the agent logs `failed to write output for remote exec job: ... invalid session`.
- It logs the command (`[INFO] agent: remote exec script: script=...`).

### 4.3 The CLI

- It knows of no node before its `ack`, so nothing says that one is missing. **`0 / 0 node(s) completed / acknowledged` ends with 0**, with no `ack` as with a filter that finds nobody.
- 2 if a code was not 0, or if an `ack` came without an end (the agent was killed: `0 / 1 node(s)`).
- It always waits `-wait` (2 s) after the last news, so every call takes at least that.
- **Limit**: the job with its base64 must fit into one KV value of 512 KiB: a script of 370 000 bytes runs, one of 400 000 gives `Failed to create job file: Unexpected response code: 413 (...)`.
- `-datacenter=other`: the session is made there, bound to one of its servers, with the name `Remote Exec via s1@dc1` and without `NodeChecks` (`Remote exec in foreign datacenter, using Session TTL`, `Binding session to remote node t1@dc2`), and all other requests get `?dc=`. Asked of a server's agent this works. **From a client agent it fails**: `Failed to create session: Unexpected response code: 500 (cross datacenter lock must be created at server agent)`.

### 4.4 The event by hand

`PUT /v1/event/fire/_rexec` is taken like any other. A payload that is not JSON is an error in the log of the agent. **Who may write below `_rexec/` and fire that event runs programs on every agent that has it on.**

## 5. ACLs

| | Needs |
|---|---|
| `event/fire/:name` | `event:write` on the name, else 403 `Permission denied` |
| `event/list` | `event:read` on each name; the others are left out, with `X-Consul-Results-Filtered-By-Acls: true` (not without a token). The index is that of the last one shown |
| `exec`, the CLI | `agent:read` on its agent, `session:write`, `key:write` on `_rexec/`, `event:write` on `_rexec` |
| `exec`, each agent | its `agent` token: `key:write` on `_rexec/`; without it there is no `ack`, only an error in its log |
| a watch | the `token` of its definition; without one it asks without a token: **the `agent` token is not taken** (no `default` token was set here) |

## 6. For M14 to decide

What Consul does here is hardly wanted. The plan has to say for each whether unsu does the same:

1. `service=` that matches the ID, not the name (2.1). Scripts depend on it; the same, and a line in `operating.md`.
2. The list out of order (2.2): sorting by `LTime` would be better to read, but the index must stay that of the event that came last, else a reader with `?index=` misses one.
3. The index (2.3) must be made the same way: clients compare it only, but two agents then agree on it.
4. A script handler without a time limit that outlives its watch (3.3): end it with its group, as for checks (`checks.md`).
5. Watches that need up to 80 s after an outage (3.4), and `validate` that finds no wrong watch (3.5).
6. A watch without a loopback port: unsu can ask itself without HTTP, and then needs no port.
7. A command that goes on after the CLI has gone (4.2), and no limit for its output in KV. The same is safest for scripts; a limit would be a new key.
8. `exec` that ends with 0 when nobody took part (4.3): the same, as scripts see the code.

## 7. Not tried

- Event filters that a member of another kind sends and that are no regular expression.
- `connect_roots`, `connect_leaf` and `agent_service` with `consul watch`; `tls_skip_verify` with a CA of the system.
- Watches over an HTTPS port alone, over a unix socket.
- `exec` with thousands of nodes; an output above 100 KB.
- The waits of a watch after the fourth try.
