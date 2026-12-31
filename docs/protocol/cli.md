# CLI core: commands, flags, environment, golden output (CLI-001 to CLI-003)

Status: Phase 1 M2, 2026-12-21. Task 4 of the M2 protocol plan. Covers the OSS command list (CLI-001), the global HTTP flags and environment variables (CLI-002) and the golden output of the CLI core commands (CLI-003). Everything below is recorded against the pinned reference image or quoted from a public docs page named in section 1; gaps are marked *open*. M7 (2026-12-29) added `lock` in detail (section 6.5), the settings (3.3 to 3.5), the errors of a connection (4.1) and many edge cases of section 6, from the recordings of section 2.1.

## 1. Sources (CR-1)

| Source | Licence | Used for |
|---|---|---|
| Public docs, read 2026-12-21: <https://developer.hashicorp.com/consul/commands> | public docs | Environment variable list and meanings, exit-code statement, autocomplete, command list |
| Public docs, read 2026-12-21: `.../consul/commands/` pages `lock`, `members`, `catalog/nodes`, `catalog/services`, `catalog/datacenters`, `services/register`, `services/deregister`, `kv/get`, `kv/put`, `kv/delete`, `kv/export`, `kv/import`, `operator/raft`, `operator/autopilot`, `snapshot/save`, `snapshot/restore`, `snapshot/inspect`, `info`, `version`, `validate` | public docs | Command descriptions, usage lines, documented flags, documented exit codes (sections 5 and 6) |
| `consul <command> -h` output of the pinned image `docker.io/hashicorp/consul:2.1.1@sha256:a88c5e1c766c8060c70310127b045ab9073b97e7bbeb81da63906c8e23738e04` (black box), recorded as `fixtures/cli/golden/help-*` | observed | Command and subcommand lists, flag names, flag defaults, HTTP flag to environment variable mapping |
| Runs of the same image's `consul` binary against the `reference` compose profile (section 2), recorded in `fixtures/cli/golden/` by `fixtures/cli/record.sh` | observed | Every output, error text and exit code in sections 4 to 6 |
| Runs of the same binary in one container with agents of its own (section 2.1), recorded in `fixtures/cli/more/` by `fixtures/cli/record-more.sh` | observed | HTTP requests, session and key contents, signals, times, settings and edge cases |
| `fixtures/snapshot/consul-2.1.1/snapshot.snap` (Task 5, `docs/protocol/snapshot.md`) and its `inspect.txt` and `inspect.json` | observed | Input of the `snapshot inspect` cases; the recordings here are byte-identical to Task 5's files |
| `docs/protocol/licenses.md`; `fixtures/feature-delta/consul-2.1.1.txt` | project | Licence rules; the plain command list was cross-checked against it |

No Consul source was read, and no release notes or changelogs. The CLI source of 2.x is BUSL-1.1 (`licenses.md` section 4) and was not opened. Help text of Consul is recorded as observed facts (flag names, usage lines, defaults); `unsu` writes its own help text (CLI-004, CR-6).

## 2. How the golden files are made

`fixtures/cli/record.sh [OUTDIR]` takes the `reference` cluster (three servers, one client agent `client-1` at 10.89.240.31, datacenter `unsu-ref`, internal network `unsu_ref`) down with `-v`, brings it up, waits with `devenv/reference/ready.sh`, runs every case once against the client agent and takes the cluster down again. A case runs `podman exec unsu_consul-client_1 consul ...`, so the agent address is the container's own default (`http://localhost:8500`; no flag is passed). `validate` needs no agent: it runs in a throw-away container with `--network none` and the committed files of `fixtures/cli/config/` mounted read-only at `/c`. No agent sits on a network with egress.

Per case NAME the recorder writes in `fixtures/cli/golden/`:

| File | Content |
|---|---|
| `NAME.cmd` | the arguments after `consul`, shell-quoted (`printf %q`); a few cases show a placeholder such as `<id of a follower>` where the real argument is chosen at run time |
| `NAME.stdin` | the bytes fed on stdin (only when the case feeds stdin) |
| `NAME.stdout`, `NAME.stderr` | the two streams, after normalisation (section 7) |
| `NAME.code` | the exit status |

189 cases. Groups by name prefix: `help-*` and `usage-*` (sections 4 and 5), `members*`, `catalog-*`, `services-*`, `kv-*`, `lock-*`, `autopilot-*`, `raft-*`, `snapshot-*`, `info`, `version*`, `validate-*`. Cases run in file order on one cluster, so later cases see the state of earlier ones (`kv-get-recurse-after-delete` follows `kv-delete-recurse`). The order of `record.sh` is part of the recording.

Determinism: the whole recording was made twice, each time from a freshly created cluster, and `diff -r` of the two directories is empty (three earlier runs, made before the last three `help-license`, `help-namespace` and `help-partition` cases were added, were also identical). A consumer compares its own output to a golden file after applying the same normalisation (section 7).

`info` and `version` are recorded but differ by design (OQ-03, `docs/spec/12-decisions.md`): `unsu` reports compat version 2.1.1 and its own version separately, and its revision, build date and Go runtime lines cannot equal the reference's. Their golden files fix the format, not the values.

### 2.1 The second recording: `record-more.sh`

`fixtures/cli/record-more.sh OUTDIR` records what one run of a command against a healthy cluster does not show. It uses nothing of the `reference` cluster. One container on an `--internal` network holds the `consul` binary of the pinned image, agents on loopback addresses (`s1` at 127.0.0.11 is a server alone, `c1` at 127.0.0.31 a client, more for some cases) and the scripts `more.py` (`lock`) and `more_f4.py` (the rest). Most commands run through a logging proxy, one for each process, so every HTTP request is seen.

`fixtures/cli/more/CASE.txt` holds blocks with a title line `## what: command`. The next line is the exit code (`-N`: ended by signal N), then come the lines of `stdout` and `stderr`. A block `requests` has one line for each request: method, path, body, status and answer; a key-value answer is shown as `key flags=… value=… session=…`. Four things in it are not in the order of time or are left out:

- `GET /v1/agent/self`, which each `lock` sends first, stands without its answer.
- The reads that watch a held lock and the renewals of the session stand together under `-- while held`; what follows stands under `-- at the end`. For a lock that waited, its last read and its write to `.lock` are therefore under `-- at the end`. A blocking read that repeats stands once, `(once or more)`; `(xN)` counts equal lines.
- `PUT /v1/session/destroy` stands last. In truth it overlaps the clean-up of the key.
- Session IDs are `<id-1>`, `<id-2>` … in the order in which a file shows them, changing numbers are `<n>`, `<rest>`, `<port>`, `<pid>`, `<time>`. A usage text is replaced by `(usage, not kept)`, the stack trace of a crash by `(a stack trace, not kept)`.

`times.json` holds seconds, one list for each measurement. Two runs from nothing give the same `.txt` files (`diff -r -x times.json` is empty). The seconds differ; the texts below give the range over both runs. Only the files of the first run are committed.

## 3. Global HTTP flags and environment variables (CLI-002)

### 3.1 Flags

Every command that talks to an agent lists a block "HTTP API Options" in its `-h` output. The flags, with their environment variable and text (from `help-*`), are:

| Flag | Environment variable | Meaning (observed help text, paraphrased) |
|---|---|---|
| `-http-addr=<address>` | `CONSUL_HTTP_ADDR` | address and port of the HTTP agent; IP or DNS name, port required. Default `http://localhost:8500`. `CONSUL_HTTP_SSL=true` makes the scheme `https` |
| `-token=<value>` | `CONSUL_HTTP_TOKEN` | ACL token for the request; unset means the agent's own token |
| `-token-file=<value>` | `CONSUL_HTTP_TOKEN_FILE` | file holding the token; takes precedence over `-token` and `CONSUL_HTTP_TOKEN` |
| `-ca-file=<value>` | `CONSUL_CACERT` | CA file for TLS |
| `-ca-path=<value>` | `CONSUL_CAPATH` | directory of CA certificates |
| `-client-cert=<value>` | `CONSUL_CLIENT_CERT` | client certificate when `verify_incoming` is on |
| `-client-key=<value>` | `CONSUL_CLIENT_KEY` | client key when `verify_incoming` is on |
| `-tls-server-name=<value>` | `CONSUL_TLS_SERVER_NAME` | SNI host name |
| `-datacenter=<value>` | none named | datacenter to query; default is the queried agent's |
| `-stale` | none named | permit a non-leader server to answer; no effect on writes |

Which commands carry which flags (from the "HTTP API Options" blocks of the `-h` recordings):

| Commands | Flags |
|---|---|
| `members`, `info` | the eight TLS and token flags only (no `-datacenter`, no `-stale`) |
| `catalog *`, `services register`, `services deregister`, `kv *`, `lock`, `operator raft *`, `operator autopilot *`, `snapshot save`, `snapshot restore` | all ten |
| `snapshot inspect`, `validate`, `version` | none (they do not contact an agent) |

Enterprise-only flags in the `-h` text of many commands: `-namespace`, `-partition` (and `-segment` on `members`, `-redundancy-zone-tag`, `-disable-upgrade-migration`, `-upgrade-version-tag` on `autopilot set-config`). The text names them Enterprise features; what OSS does with a value is in section 3.5.

### 3.2 Environment variables

From the commands page (section 1); "docs" marks a statement made only there.

| Variable | Statement |
|---|---|
| `CONSUL_HTTP_ADDR` | address of the agent to talk to; with an `https://` scheme `CONSUL_HTTP_SSL` is implied true (docs) |
| `CONSUL_HTTP_TOKEN`, `CONSUL_HTTP_TOKEN_FILE` | API access token, or a file holding it |
| `CONSUL_HTTP_AUTH` | HTTP Basic credentials as `username:password` (docs; not in any `-h` text) |
| `CONSUL_HTTP_SSL` | boolean, default false: enables the HTTPS scheme |
| `CONSUL_HTTP_SSL_VERIFY` | boolean, default true: certificate verification (docs; not in any `-h` text) |
| `CONSUL_CACERT`, `CONSUL_CAPATH`, `CONSUL_CLIENT_CERT`, `CONSUL_CLIENT_KEY`, `CONSUL_TLS_SERVER_NAME` | as in the flag table |
| `CONSUL_GRPC_ADDR` | like `CONSUL_HTTP_ADDR` for the agent's gRPC listener (docs) |
| `CONSUL_NAMESPACE` | Enterprise only: use one namespace (docs) |

Docs: "CLI flags always take precedence over environment variables". Sections 3.3 and 3.4 record it. The docs page also states that the CLI offers opt-in shell autocompletion installed with `consul -autocomplete-install`; not probed (*open*).

### 3.3 What wins, addresses, tokens

From `fixtures/cli/more/f4-settings.txt` and `f4-tls.txt`; the command was `kv get k` each time.

- A flag wins over its variable. An empty flag and an empty variable count as not given.
- Token: the first of `-token-file`, `-token`, `CONSUL_HTTP_TOKEN_FILE`, `CONSUL_HTTP_TOKEN` that is given. The content of a token file is trimmed of white space at both ends; an empty file counts as not given, and the next one is used. A file that is not there: exit 1, `Error connecting to Consul agent: Error loading token file /nofile : open /nofile: no such file or directory`. A file variable with a wrong name does no harm beside `-token`.
- The token goes into the header `X-Consul-Token`. `-datacenter=X` is `?dc=X`, `-stale` is `?stale=`.
- `CONSUL_HTTP_AUTH=user:pass` gives `Authorization: Basic …`. The first colon divides; `user` alone is a user with an empty password.
- `CONSUL_NAMESPACE=X` adds `?ns=X`, `CONSUL_PARTITION=X` adds `?partition=X`. `CONSUL_GRPC_ADDR`, `CONSUL_GRPC_CACERT`, `CONSUL_GRPC_CAPATH`, `CONSUL_DATACENTER` and `CONSUL_STALE` have no effect on `kv get`, even with a file that is not there.

| `CONSUL_HTTP_ADDR` | Result |
|---|---|
| `host:port`, `http://host:port`, `:port` | works |
| `host` without a port | port 80 (443 was not recorded) |
| not set | `localhost:8500` |
| `http://host:port/base` | requests go to `/base/v1/…` |
| `http://host:port/` | requests go to `/kv/k`, **without** `/v1` |
| `http://host:port/base/` | requests go to `/base//v1/…` |
| `host:port/base` | taken as a host name; the lookup fails |
| `unix:///path` | works; the text of an error names `http://localhost/v1/…` and `dial unix /path: …` |
| `/path` | taken as `localhost:80` |
| `http://user:pass@host:port` | taken as a host name; the lookup fails and the text **shows user and password** |
| `HTTP://…`, `tcp://…`, `ftp://…` | exit 1, `Error connecting to Consul agent: Unknown protocol scheme: HTTP` |

### 3.4 TLS

- The scheme is `https` if the address says so **or** if `CONSUL_HTTP_SSL` is true. `true` turns `http://` into https; `false` does not undo `https://`.
- Boolean words are `1`, `t`, `T`, `true` … and `0`, `false` … . Any other word is **no error**: `CONSUL_HTTP_SSL=yes` gives https, `CONSUL_HTTP_SSL_VERIFY=no` leaves the check on. Each prints its line twice on stderr: `<time> [WARN]  consul-api: could not parse CONSUL_HTTP_SSL, using HTTPS: error="strconv.ParseBool: parsing \"yes\": invalid syntax"`, and `… could not parse CONSUL_HTTP_SSL_VERIFY, TLS certificate verification remains enabled: error=…`.
- `CONSUL_HTTP_SSL_VERIFY=false` or `0` turns the check off, without a warning.
- `CONSUL_CACERT` wins over `CONSUL_CAPATH`: with a wrong file and a right directory the check fails. An empty directory is no error by itself.
- The CA file is read even for `http`: a wrong name is exit 1, `Error connecting to Consul agent: Error loading CA File: open /nofile: no such file or directory`; a file without a certificate `… Couldn't parse PEM in: /tmp/w/junk.pem`.
- `CONSUL_TLS_SERVER_NAME` replaces the name that is checked. A certificate without its key, or a key without its certificate: `Error connecting to Consul agent: both client cert and client key must be provided`.

### 3.5 Proxies, redirects, Enterprise flags

Proxies (`f5-proxies`): `HTTP_PROXY` (also `http_proxy`) and `HTTPS_PROXY` are honoured, `NO_PROXY` too, as an address, a network (`10.0.0.0/8`) or `*`. A loopback address never goes through a proxy. `ALL_PROXY` has no effect. **The token goes to the proxy** in plain text for `http`. The name of the agent is then looked up by the proxy.

Redirects (`f5-redirects`) are followed, ten at most (`stopped after 10 redirects`). After a 301, 302 or 303 a `PUT` becomes a `GET`, and **`kv put` still says `Success!`** although nothing was written; after a 307 or 308 it stays a `PUT` with its body. The token goes to the new place in each case, another port and another host name included; `Authorization` goes to another port, not to another host name. A 307 without `Location`: `Unexpected response code: 307 (…)`.

Enterprise flags (`f7-enterprise`): the CLI sends them and the agent refuses, exit 1:

| Flag | Text of the agent |
|---|---|
| `-namespace=X`, `default` too | `Unexpected response code: 400 (Invalid query parameter: "ns" - Namespaces are a Consul Enterprise feature)` |
| `-partition=X`, `default` too | the same with `"partition" - Partitions are a Consul Enterprise feature` |
| `members -segment=X` | `Unexpected response code: 500 (Network segments are not supported in this version of Consul)`; `_all`, the default, and an empty value work |
| either flag, empty | not sent, works |

`catalog nodes -namespace` and both flags of `lock` do not exist (`flag provided but not defined`). `autopilot set-config` takes `-redundancy-zone-tag`, `-disable-upgrade-migration` and `-upgrade-version-tag`; the agent stores them and `get-config` shows them.

## 4. Exit codes and usage errors

The commands page says only: "In erroneous cases, a non-zero exit status will be returned." Observed:

| Situation | Exit code | Output | Cases |
|---|---|---|---|
| success | 0 | stdout | most cases |
| `consul -h`, `consul <command> -h`, `consul --version` | 0 | help or version text on **stdout** | `help-top`, `help-version-flag`, `help-*` |
| `consul` with no argument, `consul bogus` | 127 | top-level usage on **stderr**, stdout empty | `help-none`, `help-unknown` |
| `license`, `namespace`, `partition` (Enterprise commands) | 127 | same as an unknown command | `help-license`, `help-namespace`, `help-partition` |
| a group command with no or an unknown subcommand (`kv`, `kv bogus`) | 1 | the group's usage on stderr | `usage-kv`, `usage-kv-unknown` |
| missing argument, runtime error, HTTP error | 1 | one line on stderr (examples in section 6) | many |
| unknown flag | 1 | `flag provided but not defined: -bogus`, then `Usage:` and every flag with its environment variable on stderr | `members-bad-flag` |
| bad value for a typed flag | 1 | `invalid boolean value "maybe" for -cleanup-dead-servers: ...`, flag list, then `Failed to parse args: ...` | `autopilot-set-config-bad-bool` |
| `lock -child-exit-code` and the child failed | 2 | see 6.5 | `lock-child-fails-exit-code` |
| `members` without a row: no match for `-status` or `-filter`, `-wan` on a client agent or on a server with `ports.serf_wan = -1` (which know no WAN member), or an answer `null` | 2 | stdout and stderr empty | `members-status-failed`, `members-wan`, `f11-tables`, `f6-errors` |

The `-h` output of a leaf command prints a description, the "HTTP API Options" block, then "Command Options". `consul operator autopilot state -h` prints the usage line of `get-config` (`help-operator-autopilot-state`): a quirk to reproduce or to decide against under CLI-004.

Too many arguments: `Too many arguments (expected 1, got 2)` for `kv get`, `kv delete`, `kv export`, `snapshot save` and `inspect`, with `(expected 0, got 1)` for `catalog nodes`; `Error! Too many arguments (expected 1 or 2, got 3)` for `kv put` and `Error! Too many arguments (expected 1, got 2)` for `kv import`. `members x` and `operator raft list-peers x` do not look at the argument and succeed.

### 4.1 The agent does not answer as it should

From `f6-errors.txt`, for each command against servers of our own. The text is the command's own beginning, then the reason. All are one line on stderr, exit 1.

| Command | Beginning |
|---|---|
| `members` | `Error retrieving members: ` |
| `info` | `Error querying agent: ` |
| `catalog datacenters`, `nodes`, `services` | `Error listing datacenters: `, `Error listing nodes: `, `Error listing services: `; with `-node` `Error listing services for node: ` |
| `services register`, `deregister` | `Error registering service "x": `, `Error deregistering service "": ` (always empty) |
| `kv get`, `kv export`, `lock` | `Error querying Consul agent: ` |
| `kv put`, with `-acquire` too | `Error! Failed writing data: ` |
| `kv put -cas` | `Error! Did not write to k: ` |
| `kv delete`, `-recurse`, `-cas` | `Error deleting key k: `, `Error! Did not delete prefix k: `, `Error! Did not delete key k: ` |
| `kv import` | `Error! Failed writing data for key a: ` |
| `operator raft list-peers` | `Error getting peers: Failed to retrieve raft configuration: ` |
| `operator raft remove-peer` | `Error removing peer: ` |
| `operator raft transfer-leader` | `Error transfering leadership: Failed to transfer leadership ` |
| `operator autopilot get-config`, `set-config`; `state` | `Error querying Autopilot configuration: `; `Error querying Autopilot state: ` |
| `snapshot save`, `restore` | `Error saving snapshot: `, `Error restoring snapshot: ` |

| What happens | Reason |
|---|---|
| refused | `Get "http://127.0.0.1:1/v1/kv/k": dial tcp 127.0.0.1:1: connect: connection refused` (`Put`, `Delete`, `Post` for the others; the whole URL with its query) |
| the connection is closed without an answer | `Get "http://…": EOF` |
| 500, 403 | `Unexpected response code: 500 (<body>)`, blanks at the end of the body cut, the body not shortened (9000 bytes) and its control characters as they are |
| 404 | the same with `404 ()`; but `kv get` says `Error! No key exists at: k`, and with `-recurse` or `-keys` nothing, exit 0; `kv export` prints `[]` |
| 200 with something that is no JSON | `invalid character '<' looking for beginning of value`; an empty body `EOF` |
| https, another CA | `Get "https://…": tls: failed to verify certificate: x509: certificate signed by unknown authority` |
| https, wrong name | `… x509: certificate is valid for server.dc1.consul, localhost, not x.test` |
| https to a port that speaks http | `Get "https://…": http: server gave HTTP response to HTTPS client` |
| http to a TLS port | `Get "http://…": read tcp 127.0.0.1:N->127.0.0.1:N: read: connection reset by peer` (our server; what an agent answers was not recorded) |
| no answer | **nothing for 100 s, in every one of the 29 commands tried**: there is no limit of the CLI's own within that time |

Writes read their answer loosely: with an empty 200, `kv put`, `kv delete`, `kv import`, `services register` and `deregister`, `remove-peer` and `snapshot restore` all report success. An answer `null` crashes `lock` and `set-config` (exit 2).

### 4.2 Standard output is closed or full

`f10-output.txt`: a command whose stdout is closed ends by SIGPIPE (141 for a shell) at its first line, with nothing on stderr. That holds for commands that write too: `kv import` of 300 entries ended **after the first key**, and `lock -verbose` before it started its child. When stdout cannot take the text (`/dev/full`), each command tried printed nothing on stderr and gave **exit 0**.

## 5. Command list (CLI-001)

`consul -h` (`help-top`, exit 0) lists 34 commands. The list is identical to the one in `fixtures/feature-delta/consul-2.1.1.txt`.

| Command | Subcommands (from `consul <command> -h`) |
|---|---|
| `acl` | `auth-method`, `binding-rule`, `bootstrap`, `policy`, `role`, `set-agent-token`, `templated-policy`, `token` |
| `agent` | none (flags; section 5.1) |
| `catalog` | `datacenters`, `nodes`, `services` |
| `config` | `delete`, `list`, `read`, `write` |
| `connect` | `ca`, `envoy`, `expose`, `proxy`, `redirect-traffic` |
| `debug`, `event`, `exec`, `force-leave`, `info`, `join`, `keygen`, `leave`, `login`, `logout`, `maint`, `members`, `monitor`, `reload`, `rtt`, `validate`, `version`, `watch` | none |
| `intention` | `check`, `create`, `delete`, `get`, `list`, `match` |
| `keyring` | none (install, list, remove, use, ... are options; recorded in `fixtures/cli/agent/`) |
| `kv` | `delete`, `export`, `get`, `import`, `put` |
| `lock` | none |
| `operator` | `autopilot`, `feature`, `raft`, `usage`, `utilization` |
| `peering` | `delete`, `establish`, `exported-services`, `generate-token`, `list`, `read` |
| `resource` | `apply`, `apply-grpc`, `delete`, `delete-grpc`, `list`, `list-grpc`, `read`, `read-grpc` |
| `services` | `deregister`, `export`, `exported-services`, `imported-services`, `register` |
| `snapshot` | `decode`, `inspect`, `restore`, `save` |
| `tls` | `ca`, `cert` |
| `troubleshoot` | `ports`, `proxy`, `upstreams` |

Notes:

- The public commands page lists the same names minus `config` and `resource`, and its sidebar adds `license`, `namespace` and `partition`. The binary does not know those three (exit 127, section 4), which matches CLI-001's "Enterprise commands return the OSS error". `config` and `resource` exist in 2.1.1 CE (`resource` is an experimental surface, `docs/protocol/feature-delta.md` section 2).
- `operator` has three entries beyond the Phase 1 core (`feature`, `usage`, `utilization`); `snapshot decode` is not on the docs pages read. Their flags and output: `agent-operations.md` 2 and `fixtures/cli/agent/` (E1; only `utilization` is for Enterprise); `help-operator` and `help-snapshot` hold their one-line descriptions.
- Leaf commands of `acl`, `config`, `connect`, `intention`, `peering`, `resource`, `tls`, `troubleshoot`, `operator feature`, `usage`, `utilization`, `services export` and the other agent commands are outside this task; only the group-level `-h` text is recorded.
- Subcommand lists were read from the group `-h` text; `keyring` takes its action from flags, so it has no subcommand list.

### 5.1 `consul agent` flags, server subset (M4a task 2)

Sources: `consul agent -h` of the pinned image (`help-agent.stdout`; a fresh run is byte-identical), the public page <https://developer.hashicorp.com/consul/commands/agent> (read 2026-12-21 through a summarising fetch tool), and runs recorded in `fixtures/config/golden/` (`docs/protocol/config.md` section 9, recorded by `fixtures/config/record.sh`). No source was read. The page has no sentence on precedence over files; that rule comes from the config docs (`config.md` section 3) and the observations below.

`help-agent` lists 69 options: `-datacenter` under "HTTP API Options" and the rest in "Command Options". The server subset, with the observed help text (paraphrased) and what a run showed:

| Flag | Help text | Observed effect |
|---|---|---|
| `-server` | switches the agent to server mode | `ServerMode` true. Without it `-bootstrap-expect` fails (`config.md` 9.8) |
| `-dev` | starts the agent in development mode | memory only, a server; field list in `config.md` 9.5 |
| `-bootstrap` | sets the server to bootstrap mode | `Bootstrap` true; with `-bootstrap-expect` they are mutually exclusive |
| `-bootstrap-expect=<n>` | sets the server to expect bootstrap mode | needs `-server`; refused with `-dev` |
| `-retry-join=<addr>` | address of an agent to join at start with retries; repeatable | appends to file lists, flag entries first (`prec-all`). `-join` is a deprecated alias per the help text |
| `-retry-interval=<duration>` | time between join attempts | `RetryJoinIntervalLAN` (`7s` in `prec-all`) |
| `-retry-max=<n>` | maximum join attempts; 0 retries forever | `-retry-max=2`: three attempts, then exit 1 (`fail-retry-max`) |
| `-data-dir=<path>` | data directory for agent state | required for a server: `data_dir cannot be empty` |
| `-node=<name>` | name of this node, unique in the cluster | `NodeName` |
| `-node-id=<id>` | unique ID; default a random ID that persists in the data directory | `NodeID` (pinned in every golden case) |
| `-bind=<addr>` | bind address for cluster communication | `BindAddr`; the advertise address follows it (`config.md` 9.2) |
| `-advertise=<addr>`, `-advertise-wan=<addr>` | advertise address; WAN address instead of `-advertise` | `AdvertiseAddrLAN`, `AdvertiseAddrWAN`, `TaggedAddresses` (`addr-flags`) |
| `-serf-lan-bind=<addr>`, `-serf-wan-bind=<addr>`, `-serf-lan-port=<n>`, `-serf-wan-port=<n>`, `-server-port=<n>` | Serf listener addresses and ports; server port | `SerfBindAddrLAN`, `SerfBindAddrWAN`, `SerfPortLAN`, `SerfPortWAN`, `ServerPort`, `RPCBindAddr` (`addr-flags`) |
| `-client=<addr>` | bind address for client access (RPC, DNS, HTTP, HTTPS, gRPC) | `ClientAddrs` |
| `-datacenter=<name>` | datacenter of the agent | `Datacenter` |
| `-config-file=<path>` | JSON or HCL file, by extension; repeatable | section 5.2 |
| `-config-dir=<path>` | directory of files in alphabetical order; repeatable. The help text says `.json`; `.hcl` files are read too (`config.md` section 3) | section 5.2 |
| `-config-format=<hcl\|json>` | files are in this format whatever the extension | `config.md` section 3 |
| `-hcl=<fragment>` | HCL fragment; repeatable | section 5.2 |
| `-encrypt=<key>` | the gossip encryption key | keyring files, `config.md` 9.6 |
| `-disable-keyring-file` | do not back up the keyring to a file | no `serf/*.keyring` files |
| `-raft-protocol=<n>` | Raft protocol version; default the latest | 3 is accepted, 2 is refused |
| `-ui` | enables the built-in static web UI | `UIConfig.Enabled` true; `GET /ui/` answers 200 (ad hoc) |
| `-rejoin`, `-node-meta=<k:v>`, `-log-level`, `-pid-file`, `-protocol` and the remaining flags | see `help-agent.stdout` | `-node-meta` merges with `node_meta` of files; the rest not run |

Enterprise-only per the help text: `-segment`, `-read-replica`, `-non-voting-server`.

### 5.2 Order of sources

From `config.md` 9.4 (observed): `-config-file` and `-config-dir` sources apply in command-line order (a scalar from a later file wins; lists append; maps merge); flags beat all files whatever their position; `-hcl` fragments beat flags and files. Docs: `-data-dir` is "required for all agents"; a server without it exits 1 with `data_dir cannot be empty`.

## 6. Core commands

All output is the normalised form (section 7). Texts are quoted exactly as recorded; trailing newline behaviour is that of the files. Case names are file stems in `fixtures/cli/golden/`.

### 6.1 members

Usage `consul members [options]`. Flags: `-detailed`, `-filter=<string>`, `-partition`, `-segment` (Enterprise), `-status=<regex>`, `-wan`. Docs: lists the members the agent knows, with state.

- Plain (`members`): a table, columns `Node Address Status Type Build Protocol DC Partition Segment`, two-space-or-more padding, one row per member; servers have segment `<all>`, clients `<default>`, partition `default`; address is the gossip address with port 8301; `Build` is `2.1.1` (the build tag is cut at the colon).
- `-detailed`: columns `Node Address Status Tags`; Tags is the comma-separated, key-sorted Serf tag set (`acls=0,ap=default,build=2.1.1:294ca169,dc=unsu-ref,...`), consistent with `docs/protocol/gossip.md`.
- `-status=alive`: same table; `-filter='Name=="server-1"'`: only that row. An empty match prints nothing and exits 2 (section 4).
- `Status` is `alive`, `leaving`, `left` or `failed` (`leaving` was not seen). The expression of `-status` is searched, not anchored (`ail` finds `failed`, `^ail` nothing), and case counts. An empty one finds all. A wrong one: exit 1, ``Failed to compile status regexp: error parsing regexp: missing closing ): `(` ``. The default shows `left` members too.
- `-wan` on a server: names `sa.m7`, port 8302, all servers of the datacenter (`gossip.md` 2.1). `-filter` runs in the agent; a wrong field is a 500.
- Order (`f11-tables`): servers, then clients; in both by name, capitals before small letters. `left` and `failed` members stand among the others.

### 6.2 catalog

- `catalog datacenters`: one datacenter name per line (`unsu-ref`).
- `catalog nodes`: columns `Node ID Address DC`; ID is the first eight characters of the node ID (`00000000`). `-detailed`: columns `Node ID Address DC TaggedAddresses Meta`, full ID, `TaggedAddresses` as `lan=..., lan_ipv4=..., wan=..., wan_ipv4=...`, `Meta` as `consul-network-segment=, consul-version=2.1.1`; without tagged addresses the cell is blank. A server has them without any setting, but not always at once (`f17-catalog`): at first it can stand there with `TaggedAddresses` `null` and `Meta` only `consul-version`, for 0 to 1.8 s over 24 starts of a single server; then all four addresses (here each the bind address) and `consul-network-segment` come together (`server.md` 5.1). `-service=consul` and `-node-meta=consul-version=2.1.1` filter. `-near=_agent` sorts by estimated round trip time, so row order is not stable (sorted in the recording). No match: `No nodes match the given query - try expanding your search.` on **stderr**, exit 0 (`catalog-nodes-nomatch`; this page said stdout before).
- `catalog services`: one service per line; `-tags` pads the name and appends the comma-separated tags (a service with no tags still prints its padded name followed by spaces, as for `consul` in `catalog-services-tags`). `-node=server-1` lists that node's services; an unknown node gives `No services match the given query - try expanding your search.` on **stderr**, exit 0 (`catalog-services-unknown-node`; this page said stdout before).
- Order (`f11-tables`): nodes as the agent gives them, by name without regard to case (`alpha dead gone Mid sa`). Services by name with capitals first (`Mm aa consul zz`); the tags are sorted too and those of all instances are put together (`1,2,x`).

### 6.3 services register and deregister

Docs: both act on the local agent; `[FILE...]` are service definition files in HCL or JSON (`config/service.json` is `{"Service": {"Name": ..., "Port": ..., "Tags": [...]}}`); flags for argument registration apply only when no file is given.

| Case | Result |
|---|---|
| `register -name=web -port=80 -tag=a -tag=b -meta=k=v -id=web-1 -address=10.0.0.1` | stdout `Registered service: web`, exit 0 |
| `register /tmp/service.json` | `Registered service: fweb`, exit 0 |
| `register /tmp/nofile.json` | stderr `Error: config: Open failed on /tmp/nofile.json. open /tmp/nofile.json: no such file or directory`, exit 1 |
| `register` or `register -id=x` | stderr `Service registration requires at least one argument or flags.`, exit 1 |
| `deregister -id=web-1` | `Deregistered service: web-1`, exit 0 (the output prints the ID; registering printed the name) |
| `deregister /tmp/service.json` | `Deregistered service: fweb`, exit 0 |
| `deregister -id=web-1` again | stderr `Error deregistering service "": Unexpected response code: 404 (Unknown service ID "web-1". Ensure that the service ID is passed, not the service name.)`, exit 1 (the quoted name is empty in this path) |
| `deregister` | stderr `Service deregistration requires at least one argument or -id.`, exit 1 |

`catalog-services-after-register` and `-after-deregister` show the effect (`fweb f` and `web a,b` rows appear, then go).

More of `register` (`f12-services`):

- The body holds the fields given and always `"Check":null,"Checks":null`. From a file `Weights` with 1 and 1 are added; from flags not.
- `-kind=X` is `Kind`, any word is taken (`nothing` too); `connect-proxy` is refused by the agent, since no flag gives it a destination. `-socket=X` is `SocketPath`, also beside `-port`.
- `-tagged-address=lan=10.0.0.1:81` is `TaggedAddresses`; the port is needed: `Invalid Tagged address: address 1.2.3.4: missing port in address`. Without `=`: `invalid value "lan" for flag -tagged-address: Missing "=" value in argument: lan`. The same text for `-meta`. A second `-meta` with the same key wins. `-tag=a,b` is one tag. A port of 70000 is taken.
- Flags and a file: exit 1, `Service registration requires arguments or -id, not both.` (`deregister`: `Service deregistration requires …`).
- A file is a config file of an agent: HCL or JSON by its extension, `service` and `services`, several `services` blocks in HCL, other keys of the agent beside them. The services go in the order `services`, then `service`. A key that the agent does not know: `Error: failed to parse FILE: 1 error occurred:` and `\t* invalid config key service.bogus`. A file without a service, or an empty one: nothing, exit 0. A directory works (its files). `-` is no stdin. A token in the file is not sent.
- **All files are read before the first request.** If the second does not parse or does not pass the agent's own checks, nothing is registered. If the agent refuses one, the command stops there; what came before stays.
- `deregister FILE` uses the ID, or the name if there is none. A word that is no file is an error, not a service ID.

### 6.4 kv

Usage lines (docs): `kv get [options] [KEY_OR_PREFIX]`, `kv put [options] KEY [DATA]`, `kv delete [options] KEY_OR_PREFIX`, `kv export [PREFIX]`, `kv import [options] [DATA]`. Data for `put` is a literal, `-` for stdin or `@path`; for `import` JSON, `-` for stdin or `@path` (docs). Recorded: literal, stdin, and `@path` for `put`; stdin, literal, `@path` and `-prefix` for `import`.

| Case | stdout | stderr | Exit |
|---|---|---|---|
| `put app/a 1` | `Success! Data written to: app/a` | | 0 |
| `put app/c -` (stdin `from stdin` plus the newline the recorder adds) | `Success! Data written to: app/c` | | 0 |
| `put` | | `Error! Missing KEY argument` | 1 |
| `get app/a` | `1` | | 0 |
| `get -detailed app/b` | seven lines `CreateIndex`, `Flags`, `Key`, `LockIndex`, `ModifyIndex`, `Session`, `Value`, the label padded to a 17-column value column; `Session` is `-` when none | | 0 |
| `get -base64 app/b` | the value Base64-encoded | | 0 |
| `get -recurse app` | one `key:value` line per key; a value that ends in a newline adds an empty line (`app/c:from stdin` then a blank line) | | 0 |
| `get -recurse -detailed app/a` | the detailed block of each matching key, blocks separated by an empty line | | 0 |
| `get -keys app/` | one key per line | | 0 |
| `get nokey` | | `Error! No key exists at: nokey` | 1 |
| `get` | | `Error! Missing KEY argument` | 1 |
| `put -cas -modify-index=1 app/a 2` (stale) | | `Error! Did not write to app/a: CAS failed` | 1 |
| `put -cas -modify-index=<current> app/a 3` | `Success! Data written to: app/a` | | 0 |
| `put -cas -modify-index=0 app/new 1` | `Success! Data written to: app/new` | | 0 |
| `put -cas app/a 4` (no index, key exists) | | `Error! Did not write to app/a: CAS performed with index=0 and key already exists.` | 1 |
| `delete -cas -modify-index=1 app/a` | | `Error! Did not delete key app/a: CAS failed` | 1 |
| `delete -cas -modify-index=<current> app/a` | `Success! Deleted key: app/a` | | 0 |
| `delete nokey` | `Success! Deleted key: nokey` | | 0 (deleting a missing key succeeds) |
| `delete -recurse app/` | `Success! Deleted keys with prefix: app/` | | 0 |
| `export app/` or `export` | JSON array, tab-indented, one object per key with keys `key`, `flags`, `value` (Base64) in that order; the empty value is `""` | | 0 |
| `import -` with that JSON on stdin | one line `Imported: <key>` per entry | | 0 |
| `import -prefix=sub/ '[{"key":"x",...}]'` | `Imported: sub/x`; the key is stored as `sub/x` | | 0 |
| `import '[]'` | nothing | | 0 |
| `import notjson` | | `Cannot unmarshal data: invalid character 'o' in literal null (expecting 'u')` | 1 |

The numeric `CreateIndex` and `ModifyIndex` are masked as `<index>` (section 7); the CAS cases take the real index from a `get -detailed` just before.

`put` (`f8-put`):

| Case | Text | Exit |
|---|---|---|
| `-acquire -session=S`, own or free | `Success! Lock acquired on: lock` | 0 |
| the same, held by another | stderr `Error! Did not acquire lock` | 1 |
| `-release -session=S` | `Success! Lock released on: lock` | 0 |
| the same, not held by S | stderr `Error! Did not release lock` | 1 |
| either without `-session` | stderr `Error! Missing -session (required with -acquire and -release)` | 1 |
| a session that is not there | stderr `Error! Failed writing data: Unexpected response code: 500 (raft apply failed: invalid session "…")` | 1 |
| `-session` alone; `-modify-index` without `-cas` | no effect, a plain write | 0 |
| `-acquire -release` | only `acquire` is done | 0 |
| `-acquire -cas` | only `cas` is done | as `-cas` |
| `-flags=-1` | `invalid value "-1" for flag -flags: parse error`; up to 18446744073709551615 works | 1 |
| `-base64` with a wrong text | stderr `Error! Cannot base 64 decode data: illegal base64 data at input byte 4`, and **what could be decoded is written all the same**, `Success! Data written to: b64` | 0 |
| 524289 bytes | stderr `Error! Failed writing data: Unexpected response code: 413 (Request body(524289 bytes) too large, max size: 524288 bytes. See …)` | 1 |

A value that begins with `-` is data (`put dash -x`); so is everything after the key. `@` alone and a missing file: `Error! Failed to read file: open : no such file or directory`. Bytes that are no UTF-8 are sent as they are. An empty stdin with `-` writes an empty value. A newline behind the Base64 text on stdin is not an error.

Keys (`f8-keys`): `put` refuses a leading `/` before it sends, `Error! Failed writing data: Invalid key. Key must not begin with a '/': /lead`; `get`, `delete` and `export` cut one. Percent-encoded are the blank, `% ? # ! * ( ) ' " < > [ ] { } | ^ \` and the backtick, control characters and every byte above 127; not `/ & = + : ; , @ $ ~ . - _`. The agent then:

| Key | Effect |
|---|---|
| `a//b`, `a/./b`, `a/../b` | the agent redirects (307) and **another key** is written or read: `a/b`, `a/b`, `b`. The text names the key as typed |
| `.` and `..` | errors 400 and 404 |
| a blank in front or behind | 500, `invalid key name, leading/trailing spaces are not allowed` |
| tab, newline | 400 with an empty body: `Unexpected response code: 400 ()` |
| empty | `put`: 400 `Missing key name`; `get`, `delete`: `Error! Missing KEY argument` |

`delete` (`f8-delete`): `-recurse` is a prefix of the text, not of a path (`-recurse a` deletes `a`, `a/b` and `ab`). **`-recurse` with an empty key, with `/` or without a key deletes everything**, `Success! Deleted keys with prefix: `, exit 0. `-recurse -cas`: `Cannot specify both -cas and -recurse!`. `-modify-index` without `-cas`: `Cannot specify -modify-index without -cas!`. `-cas` without an index or with 0: `Cannot delete a key that does not exist. Provide a -modify-index greater than than 0.`

`get` (`f9-get`): the bytes come out as they are and a newline follows, also with `-detailed` and `-recurse`. Control characters are not changed, but for `-detailed` (`f17-export`; this page said for all): in a key or a value a tab becomes blanks and a form feed a newline; so does a vertical tab become blanks (tried in a value). No form prints JSON or escapes a key. `-base64` works with both. With `-keys` the separator is sent always, `/` by default: `-keys d/` over `d/a/x`, `d/a/y`, `d/b` gives `d/a/` and `d/b`; `-separator=` lists each key; another text cuts behind its first occurrence after the prefix. With `-recurse -keys` all keys are listed without values. `-keys` wins over `-detailed`. `-keys` and `-recurse` without a key take all keys, and find nothing with exit 0; `get ""` alone is `Error! Missing KEY argument`.

`export` (`f9-get`) takes a prefix of the text too; one that finds nothing prints `[]`, exit 0. **Escapes in its keys** (`f17-export`): `<` `>` `&` are `\u003c` `\u003e` `\u0026`, U+2028 and U+2029 `\u2028` and `\u2029`; `"` and `\` are `\"` and `\\`; U+0008, tab, newline, form feed and carriage return are `\b` `\t` `\n` `\f` `\r`, the two other control characters tried `\u0001` and `\u001f` (hex in lower case). `'`, `/`, U+007F, U+0080, `ü` and an emoji stand as they are, in UTF-8. A byte that is not UTF-8 comes out as the character U+FFFD, unescaped; `/v1/kv/` itself writes `\ufffd` there and the rest as above. The layout is a tab for each level, `"key": "k"` with one blank, and a newline at the end.

`import` (`f9-import`):

- One `PUT` for each entry in order, `Imported: KEY` after each. The whole text is parsed first: `Cannot unmarshal data: …`, nothing written. But a wrong Base64 value or a key that is refused stops it **in the middle**; what came before is written: `Error base 64 decoding value for key c: illegal base64 data at input byte 0`, exit 1.
- `flags` and `value` may be missing. Names of the fields are read in any case. Unknown fields are ignored, except `namespace` (sent as `?ns=`, refused by OSS). `null` is an empty list.
- `-prefix=p` puts `p/` in front, with one slash in any case.

### 6.5 lock

Usage (docs): `consul lock [options] prefix child...`. A lock, or with `-n` greater than 1 a semaphore, is created under the prefix and the child runs only while it is held. Docs: `-n` default 1 and must be equal for all lockers of a prefix; `-timeout` bounds acquisition (default 0); `-name` names the session; `-monitor-retry` default 3; the child gets `CONSUL_LOCK_HELD=true` in its environment; `SIGTERM` then `SIGKILL` on termination; `-child-exit-code`: "Exit 2 if the child process exited with an error". `-try` is deprecated for `-timeout`. Other flags in `-h`: `-pass-stdin`, `-shell`, `-verbose`.

| Case | stdout | stderr | Exit |
|---|---|---|---|
| `-verbose locks/ok true` | `Setting up lock at path: locks/ok/.lock`, `Attempting lock acquisition`, `Starting handler`, `Child terminated, releasing lock`, `Cleanup succeeded` | | 0 |
| `-n=2 -verbose locks/sem true` | first line `Setting up semaphore (limit 2) at prefix: locks/sem`, then the same four lines | | 0 |
| `-n=0 locks/sem true` | | `Lock holder limit must be positive` | 1 |
| `-shell locks/fail 'exit 3'` | | `Error running handler: exit status 3` | 0 |
| `-child-exit-code -shell locks/fail 'exit 3'` | | `Error running handler: exit status 3` | 2 |
| `-shell locks/out 'echo from-child'` | `from-child` (child stdout passes through) | | 0 |
| `locks/split sh -c 'echo hi; exit 3'` | an empty line | `Error running handler: exit status 3` | 0 |
| `lock` or `lock locks/x` | | `Key prefix and child command must be specified` | 1 |
| second locker with `-timeout=2s` while another holds `locks/held` | | `Shutdown triggered or timeout during lock acquisition` | 1 |
| the same with `-verbose` | `Setting up lock at path: locks/held/.lock`, `Attempting lock acquisition` | same | 1 |

Without `-child-exit-code` a failing child is reported on stderr but the exit code is 0. The rest of this section is from `fixtures/cli/more/f1-*`, `f2-*` and `f3-*`. The lock is the client's own convention: the agent sees plain key-value and session requests. Two programs exclude each other only if they agree on everything in 6.5.1 and 6.5.2.

#### 6.5.1 A lock (`-n=1`, the default)

| What | Value |
|---|---|
| Key | `<prefix>/.lock` |
| `Flags` | `3304740253564472344` (0x2ddccbc058a50c18), in the query of the `acquire` and of the `release` |
| Value | empty (`null` in the API); the requests have no body |
| `Session` | the session of the holder |
| Session, as created | `{"Name":"Consul lock for '<child words>' at '<prefix>'","TTL":"15s"}` and a newline |
| Session, as stored | `LockDelay` 15 s, `Behavior` `release`, `TTL` `15s`, `NodeChecks` `["serfHealth"]`, `ServiceChecks` `null` |

The words of the child stand in the name joined by one blank each, without quotes (`f1-names`), so a password among them can be read by everyone who may list sessions. `-name=X` is the whole name; an empty `-name=` is the default name. While another one waits there is only its session beside the key: it writes nothing (`f1-lock`).

Prefix (`f1-names`): one leading `/` is cut, in the key and in the name. `p`, `p/` and `p//` all give `p/.lock`; the name of the session shows the prefix as typed. An empty prefix gives the key `.lock`. The path is percent-encoded (`p%2F?#` is sent as `p%252F%3F%23`).

The key is there already (`f1-existing`):

| `<prefix>/.lock` before | Result |
|---|---|
| other flags, with or without a session (the flags of a semaphore too) | exit 1, `Lock acquisition failed: Existing key does not match lock use`; the key stays as it was |
| the flags of a lock, no session, any value | taken; the value is gone, the key is deleted at the end |
| the flags of a lock, a session of somebody else | waits |
| other keys below the prefix | not looked at, they stay |

#### 6.5.2 A semaphore (`-n` above 1)

| Key | `Flags` | Value | Session |
|---|---|---|---|
| `<prefix>/<session id>`, one for each that holds **or waits** | `16210313421097356768` (0xe0f69a2baa414de0) | empty | that session |
| `<prefix>/.lock`, one | the same | `{"Limit":2,"Holders":{"<session id>":true,"<session id>":true}}` | none |

The JSON has no blank and no newline, `Limit` stands first, and the holders are in the order of their IDs (six pairs of six). The session is created with `{"Behavior":"delete","Name":"…","TTL":"15s"}` and a newline. It has the same name rule, and the same `LockDelay` and checks as that of a lock.

- When the last holder leaves, `.lock` is first written with `{"Limit":2,"Holders":{}}`, then deleted.
- A third one with `-n=2` writes its own key and waits. It comes in when a holder takes itself out of `Holders`.
- One with another `-n` ends at once, exit 1, `Lock acquisition failed: semaphore limit conflict (lock: 2, local: 3)`, also when `Holders` is empty. It has written its own key by then and leaves key and session behind; they go when the TTL ends.
- `-n=1` at the prefix of a semaphore: `Lock acquisition failed: Existing key does not match lock use`. `-n=2` at the prefix of a lock: `Lock acquisition failed: Existing key does not match semaphore use`, again with its own key left behind.
- The list is read with `?recurse` on the prefix as typed, so with prefix `ren` the keys below `ren1/` are in the answer too. They have no effect.
- `p//` works, but each read of the list goes through a 307. An empty prefix is refused: exit 1, `Lock setup failed: missing prefix`.

What stands in `.lock` before (flags of a semaphore, `f1-existing`):

| Value | Result |
|---|---|
| empty | taken as a new one |
| other order of the fields, blanks, more fields | read; the next write has the form above, without the other fields |
| holders without a key of their own below the prefix | dropped by the next one that comes in |
| no JSON | exit 1, `Lock acquisition failed: lock decoding failed: invalid character 'j' looking for beginning of value` |
| `"Holders":null` | the program crashes, exit 2 |

Other keys below the prefix are not looked at, not even one with the flags and without a session. They do not keep `.lock` from being deleted.

#### 6.5.3 The requests in order

`LF` and `SF` are the two flags numbers, `S` the own session, `P` the prefix.

| Step | Lock | Semaphore |
|---|---|---|
| start | `GET /v1/agent/self`, `PUT /v1/session/create` | the same, then `PUT /v1/kv/P/S?acquire=S&flags=SF` |
| look | `GET /v1/kv/P/.lock?wait=15000ms` | `GET /v1/kv/P?recurse=&wait=15000ms` |
| somebody else holds it | the same with `&index=N`, again and again | the same with `&index=N` |
| take | `PUT /v1/kv/P/.lock?acquire=S&flags=LF`, no body | `PUT /v1/kv/P/.lock?cas=N&flags=SF` with the JSON; `cas=0` if there is no `.lock` |
| watch, while the child runs | `GET /v1/kv/P/.lock?consistent=`, then with `&index=N` again and again | `GET /v1/kv/P?consistent=&recurse=`, then with `&index=N` |
| renew | `PUT /v1/session/renew/S` | the same |
| release | `PUT /v1/kv/P/.lock?flags=LF&release=S` | `GET /v1/kv/P/.lock`, `PUT /v1/kv/P/.lock?cas=N&flags=SF` without itself, `DELETE /v1/kv/P/S` |
| clean up | `GET /v1/kv/P/.lock`, `DELETE /v1/kv/P/.lock?cas=N` | `GET /v1/kv/P?recurse=`; `DELETE /v1/kv/P/.lock?cas=N` if nobody has a key there any more |
| end | `PUT /v1/session/destroy/S` | the same |

- `Cleanup succeeded` or, if somebody else has come in or waits, `Cleanup aborted, lock in use` (both only with `-verbose`, both exit 0).
- The session is renewed 7.6 s after the start and then every 7.5 s (15.2, 22.7, 30.3 s), also while it waits (`f2-wait`).
- If `acquire` answers `false`, because the lock delay of a dead holder still runs, it reads with `?wait=` and tries again, about every 5 s (`f1-dead`).
- After a holder that was killed with SIGKILL, the next one had finished its (empty) child after 44.4 s for a lock and 27.7 s for a semaphore: the TTL runs out late, and for a lock the 15 s of lock delay come on top. A semaphore has no such delay, since its own key is deleted and not released.

#### 6.5.4 `-timeout`, `-monitor-retry`

- `-timeout=D` is sent as `wait` and bounds the wait for a lock that is held: exit 1 after D and up to 1.1 s more, `Shutdown triggered or timeout during lock acquisition`. The session is not destroyed: it stays until its TTL ends. 0, the default, waits for ever with reads of 15 s. `-try=D` does the same.
- `-timeout` does **not** bound an agent that takes the connection and does not answer: with `-timeout=2s` the command still ran after 40 s (`f2-fail`).
- `-timeout=-1s`: exit 1, `Timeout must be positive`. `-timeout=5`: `invalid value "5" for flag -timeout: parse error`. `-monitor-retry=-1`: `Number for 'monitor-retry' must be >= 0`.
- An error while it waits ends it at once, whatever `-monitor-retry` says: exit 1, `Lock acquisition failed: failed to read lock: Unexpected response code: 500 (…)`. An error of the first request: `Error querying Consul agent: …`.
- `-monitor-retry=N` counts only while the child runs: after a read that fails (a status 500 or a refused connection) come N more, one second apart, and then the lock counts as lost. A failure of 1.5 s is survived with the default 3 and not with 0 (`f3-errors`).

#### 6.5.5 The lock is lost, the agent is gone

Lost at once are: the session destroyed; the key deleted; the key released by somebody else; for a semaphore also its own key deleted, `.lock` deleted, or itself taken out of `Holders` (`f3-lost`). A key that somebody only overwrites, with the session still on it, is not lost.

The child gets SIGTERM, and SIGKILL if it is still there 5 s later. Then the release and the clean-up run as usual. Only `-verbose` says so, on stdout: `Lock lost, killing child`, `Terminating child pid N`, then `Child terminated` or `Child did not exit after grace period of 5s` and `Killing child pid N`. A child that died by a signal gives `Error running handler: signal: killed` on stderr. **The exit code is 0**, with `-child-exit-code` too as long as the child ended with 0.

Seconds from the event, over both runs (`times.json`; `f3-outage` has three rounds in each):

| Event | SIGTERM to the child | Exit of `consul lock` |
|---|---|---|
| lost as above | 0.01 to 0.09 | 0, exit within 0.5 s (5.2 s if the child ignores SIGTERM) |
| the agent is killed | 3.0; with `-monitor-retry=0`: 0.0, with 10: 10.0 | 1, together with the child |
| the agent is stopped with SIGTERM | 3.0 to 4.1; with 0: 0.0, with 10: 10.0 | 1 |
| a client agent stays, the only server is killed | 3.0 to 3.5; with 0: 0.06 to 0.4, with 10: 10.2 to 10.4 | 1 |
| every answer is a 500 | 3.1; with 0: 0.05, with 5: 5.1 | 1 |
| the agent does not answer (SIGSTOP) | **none within 100 s**, whatever `-monitor-retry` says | still running |

SIGKILL to a child that ignores SIGTERM followed 5.0 s after the SIGTERM in each round. The exit code 1 comes from the release that fails, on stderr: `Lock release failed: failed to release lock: Put "http://…/v1/kv/P/.lock?flags=…&release=…": dial tcp …: connect: connection refused` (without `failed to release lock: ` for a semaphore), or `… Unexpected response code: 500 (…)`.

**Two holders at once are possible** (`f3-two`). The holder's client agent was frozen while the cluster went on. A second `consul lock` at a server had the lock 21 to 22 s later, the second place of a semaphore after 8.9 s, and 20 s after that both children still ran. When the agent answered again the first child got its SIGTERM within 0.01 s.

#### 6.5.6 Signals to `consul lock`

| Signal | While the child runs | While it waits for the lock |
|---|---|---|
| SIGINT, SIGTERM | the child gets the same signal and a SIGTERM at once, SIGKILL after 5 s; then release and clean-up; exit 0 | nothing until the lock is its own; then it is given back at once without a start of the child; stderr `Shutdown triggered during lock acquisition`, exit 0 |
| a second SIGINT | goes to the child too; does not shorten the 5 s | not recorded |
| SIGHUP | ends `consul lock` itself (by the signal, no text). **The child goes on**, key and session stay until the TTL ends | ends it at once |

With `-verbose` the first line is `Shutdown triggered, killing child`. The signals go to the direct child only. With the default shell and the words `prog; true` that is the shell: it died, the program under it went on without the lock (`f3-signals`, *a shell between*). `exec prog` or `-shell=false` reaches the program. The child is in the process group of `consul lock`, so Ctrl-C in a terminal reaches all of them.

#### 6.5.7 The child

- `-shell` is true by default (`f3-child`). The words are joined by one blank and run as `$SHELL -c "<joined>"`, with `/bin/sh` if `SHELL` is not set or empty. So `a b` as one word arrives as two, `$HOME` is replaced, an empty word disappears, and `;` starts a second command. This explains `lock-unquoted-words`: `sh -c echo hi; exit 3`. `-shell` on the command line changes nothing; the earlier sentence here, that it avoids this, was wrong.
- `-shell=false`: the words reach the program as they are.
- Everything after the prefix belongs to the child, flags too (`w prog -n=2`); `--` is not cut.
- The environment is that of `consul lock` with `CONSUL_LOCK_HELD=true` added. `CONSUL_HTTP_TOKEN` is therefore passed on; the value of `-token` is not.
- Standard input is empty unless `-pass-stdin` is given. Output and errors of the child go to those of `consul lock`.

| Child | stderr | Exit, exit with `-child-exit-code` |
|---|---|---|
| ends with 3 | `Error running handler: exit status 3` | 0, 2 |
| dies by a signal | `Error running handler: signal: killed` (`terminated`) | 0, 2 |
| not found, with the shell | the shell's text, `Error running handler: exit status 127` | 0, 2 |
| not found, `-shell=false` | `Error starting handler: exec: "nosuch": executable file not found in $PATH`; with a path `Error starting handler: fork/exec /nosuch: no such file or directory` | 0, 2 |
| `""` | nothing; with `-shell=false` `Error starting handler: exec: no command` | 0, not recorded |
| `SHELL=/nosuch` | `Error starting handler: fork/exec /nosuch: no such file or directory` | 0, not recorded |

Open: a holder whose agent stays while the cluster has no leader for some seconds; signals to the child when `consul lock` runs in a terminal; SIGQUIT (left out on purpose: it makes the program print about itself).

### 6.6 operator autopilot

Docs: `get-config` shows the configuration, `set-config` modifies it, `state` shows the state; `set-config` and `get-config` need `operator:write` and `operator:read`.

- `get-config`: eight lines `Name = value`: `CleanupDeadServers = true`, `LastContactThreshold = 200ms`, `MaxTrailingLogs = 250`, `MinQuorum = 0`, `ServerStabilizationTime = 10s`, `RedundancyZoneTag = ""`, `DisableUpgradeMigration = false`, `UpgradeVersionTag = ""`. These are the defaults of a fresh cluster.
- `set-config` flags: `-cleanup-dead-servers=<true|false>`, `-last-contact-threshold=<dur>`, `-max-trailing-logs=<n>`, `-min-quorum=<n>`, `-server-stabilization-time=<dur>`, and the Enterprise-named `-disable-upgrade-migration`, `-redundancy-zone-tag`, `-upgrade-version-tag`. Success prints `Configuration updated!` (stdout, exit 0). `get-config` afterwards shows exactly the changed fields (`autopilot-get-config-after`). With no flag it still prints `Configuration updated!` and exits 0. `set-config` keeps the fields it was not given (read-modify-write), unlike the HTTP `PUT` which resets omitted fields (`http-api.md` section 7.4). A bad boolean exits 1 (section 4). `f13-operator`: it reads the configuration and writes all of it with `?cas=<ModifyIndex>`. If somebody was faster (the answer is `false`), it prints `Configuration could not be atomically updated, please try again` on **stdout** and exits 1. A bad value of a flag is printed twice, before the usage and as `Failed to parse args: …` after it.
- `state` (pretty): `Healthy`, `Failure Tolerance`, `Optimistic Failure Tolerance`, `Leader` (server ID), a `Voters:` block of IDs, a `Servers:` block, one entry per server ID in ascending order with `Name`, `Address` (RPC port 8300), `Version`, `Status`, `Node Type`, `Node Status`, `Healthy`, `Last Contact`, `Last Term`, `Last Index` and a `Meta` block with `"key": "value"` lines. `-format=json` prints the same content as indented (four spaces) JSON: `Healthy`, `FailureTolerance`, `OptimisticFailureTolerance`, `Servers` (a map by ID with `ID`, `Name`, `Address`, `NodeStatus`, `Version`, `LastContact`, `LastTerm`, `LastIndex`, `Healthy`, `StableSince`, `ReadReplica`, `Status`, `Meta`, `NodeType`), `Leader`, `Voters`. `-format=bogus`: stderr `Unknown format: bogus`, exit 1. The JSON agrees with `GET /v1/operator/autopilot/state` (`docs/protocol/http-api.md`).
- Masked in the recording: leader identity, per-server `Status` (`leader` or `voter`), `Last Contact`, `Last Term`, `Last Index`, `StableSince`, and the order of the `Voters` ids (section 7).

### 6.7 operator raft

Docs: `list-peers -stale`; `remove-peer -address="IP:port"` or `-id`; `transfer-leader -id=...` ("If empty, leadership transfers to a random server agent"); the return code indicates success or failure.

- `list-peers`: header `Node ID Address State Voter RaftProtocol Commit Index Trails Leader By`; rows (order not constrained, section 7); `Voter` is `true`, `RaftProtocol` `3`; the leader's `Trails Leader By` is `-` and a follower's is `N commits`. `-stale` accepted.
- The rows stand in the order of the API, which was the same each time under one leader; the leader is not always first (`f11-tables`). `Trails Leader By` is `1 commit` for one. With no leader `list-peers` fails (`Error getting peers: Failed to retrieve raft configuration: Unexpected response code: 500 (No cluster leader)`), but `-stale` works: all rows are `follower`, and the last cell shows a number near 2^64 (`18446744073709… commits`), since 0 stands for the leader's index (`f13-operator`). The first seconds, and a server restarted alone, where `-stale` fails as well: `http-api.md` 7.3.
- `transfer-leader -id=<follower>` and `transfer-leader` (no ID): stdout `Success`, exit 0. Unknown ID: stderr `Error transfering leadership: Failed to transfer leadership Unexpected response code: 500 (Could not find address for server id nope)`, exit 1 (the misspelling is part of the text).
- `remove-peer -id=<server-3 id>`: stdout `Removed peer with id "00000000-0000-4000-8000-000000000003"`, exit 0; the list then has two rows. `-address=127.0.0.53:8300`: `Removed peer with address "127.0.0.53:8300"`. Both flags: stderr `Error removing peer: cannot give both an address and id`, exit 1, nothing sent. Neither flag: stderr `Error removing peer: an address or id is required for the peer to remove`, exit 1. Unknown `-id`: stderr `Error removing peer: Unexpected response code: 500 (rpc error making call: id "nope" was not found in the Raft configuration)`, exit 1; unknown `-address`: the same with `address "1.2.3.4:8300" was not found in the Raft configuration`. The `rpc error making call: ` prefix repeats once or twice, by which server the agent forwarded to (normalised, section 7).
- The recorder pins the leader to `server-1` (an unrecorded `transfer-leader`) before `remove-peer`, so the removed and remaining servers are the same on every run.
- Taking a snapshot right after `remove-peer` can fail with `Unexpected response code: 500 (Raft error when taking snapshot: cannot take snapshot now, wait until the configuration entry at N has been applied (have applied M))` (seen in a trial run, not committed); the snapshot cases therefore run before the Raft cases.

### 6.8 snapshot

Docs: `save [options] FILE`, `restore [options] FILE`, `inspect [options] FILE`. Archive bytes are not recorded (see `fixtures/snapshot/consul-2.1.1/` and `docs/protocol/snapshot.md`).

| Case | stdout | stderr | Exit |
|---|---|---|---|
| `save /tmp/backup.snap` | `Saved and verified snapshot to index <index>` | | 0 |
| `save -append-filename=version,dc /tmp/named.snap` | same line | | 0; the file is `named-2.1.1-unsu-ref.snap` (`snapshot-save-files`) |
| `save` | | `Missing FILE argument` | 1 |
| `save /tmp` | | `Error renaming "/tmp.unverified" to "/tmp": rename /tmp.unverified /tmp: file exists` | 1 |
| `restore /tmp/backup.snap` | `Restored snapshot` | | 0 |
| `restore /tmp/nonexist.snap` | | `Error opening snapshot file: open /tmp/nonexist.snap: no such file or directory` | 1 |
| `restore` | | `Missing FILE argument` | 1 |
| `inspect` | `snapshot.snap` of Task 5: a block `ID`, `Size`, `Index`, `Term`, `Version`, then a table `Type Count Size` ordered by size, descending | | 0 |
| `inspect -format=json` | JSON: `Meta` (`ID`, `Size`, `Index`, `Term`, `Version`), `Stats` (list of `Name`, `Sum`, `Count`), `StatsKV` (`null` without `-kvdetails`), `TotalSize`, `TotalSizeKV`, indented three spaces | | 0 |
| `inspect -kvdetails` | the plain output plus a `Key Name Count Size` table grouped to depth 2, and a `Total` row | | 0 |
| `inspect -kvdepth=1` without `-kvdetails` | plain output (no error) | | 0 |
| `inspect /tmp/nonexist.snap` | | `Error opening snapshot file: open /tmp/nonexist.snap: no such file or directory` | 1 |
| `inspect` | | `Missing FILE argument` | 1 |
| `inspect` of a file that is not a snapshot | | `Error reading snapshot: failed to decompress snapshot: gzip: invalid header` | 1 |
| `inspect -format=bogus` | | `Error outputting enhanced snapshot data: Unknown format: bogus` | 1 |

`-append-filename`: `version` and `dc` stand before the last extension, always in this order whatever the order given, each once (`a.b.snap` becomes `a.b-2.1.1-m7.snap`, `a` becomes `a-2.1.1-m7`). `node`, `status` and any other word do nothing and are no error; ` dc` with a blank is another word.

`save` (`f14-save`):

- It writes a temporary file `FILE.unverified.tmpN`, then `FILE.unverified` (both names are known from error texts), reads it back, and renames it over FILE. An old FILE is replaced whatever its mode (also 0400), a link is replaced and not followed; the new file has mode **0600**. An old `FILE.unverified`, also as a link, does no harm.
- When it fails, FILE stays as it was and `.unverified` is gone. A connection cut in the middle: `Error writing unverified snapshot file: unexpected EOF`. A body that is no whole snapshot: `Error verifying snapshot file: failed to read snapshot file: …`. A directory that is not there: `Error writing unverified snapshot file: open …`.
- `-stale` is `?stale=` and prints the same. Without a leader only `-stale` works.
- `restore` sends the file in chunks without looking at it. The agent refuses a bad one: `Error restoring snapshot: Unexpected response code: 500 (failed to read snapshot file: failed checking integrity of snapshot: hash check failed for "state.bin")`. `restore -stale` succeeds.

`inspect` (`f15-inspect`):

- Sizes: below 1024 `N` and `B`, then divided by 1024 with one decimal, `.0` left out: `1KB`, `1.1KB`, `100KB`, `1.5MB`, `10MB`.
- Order: by size, largest first; equal ones by name. The same in the table of the keys.
- The size of the first record holds the 12 bytes in front of it.
- Type names: `KindServiceName` (34), `RaftLogVerifierCheckpoint` (41), `UpdateManualVirtualIPRequestType` (43), `Census` (44), `ACL` (4); one that it does not know is `Unknown(37)`, tried up to 255. It reads such a record and goes on.
- `-kvdetails`: a key counts for its first `-kvdepth` parts, 2 by default (`/lead/x` has an empty first part). 0 puts all into one row with an empty name; -1 crashes. `-kvfilter=a` takes the keys that begin with this text; the first table stays whole. If none does, the second table is left out. Without `-kvdetails` the filter has no effect.
- `-kvdetails -format=json`: `StatsKV` is a list of `Name`, `Sum`, `Count` in the order of the table, `TotalSizeKV` its sum; `null` and 0 if there is none.
- A bad file gives exit 1 and no table: cut `Error reading snapshot: failed to read snapshot file: failed to read or write snapshot data: unexpected EOF`; cut by one byte, or with bytes behind the end, `Error reading snapshot: unexpected EOF`; a wrong checksum `… failed checking integrity of snapshot: hash check failed for "state.bin"`; empty `Error reading snapshot: failed to decompress snapshot: EOF`; a record that ends too early `Error extracting snapshot data: failed to decode msg type KVS, error unexpected EOF`.
- The tar must end with exactly its two empty blocks. One padded to 10240 bytes, as many tar programs write it, is refused: `Error reading snapshot: 4608 unread uncompressed bytes remain`.

### 6.9 info, version

- `info`: `section:` headers (`agent`, `build`, `consul`, `runtime`, `serf_lan` on a client agent) and tab-indented `key = value` lines, sections and keys sorted. `build` has `prerelease`, `revision`, `version`, `version_metadata`; `consul` has `acl`, `known_servers`, `server`. A server also prints `raft` and `serf_wan` (docs sample sections); not recorded (*open*). Numbers outside `agent`, `build` and `consul` are masked as `<n>`. Differs by design (OQ-03).
- `version`: four lines, `Consul v2.1.1`, `Revision 294ca169`, `Build Date 2026-11-30T11:31:51Z`, `Protocol 2 spoken by default, understands 2 to 3 (agent will automatically use protocol >2 when speaking to compatible agents)`, then an empty line. `-format=json`: `Version`, `Revision`, `Prerelease`, `BuildDate`, `RPC` (`Default`, `Min`, `Max`), indented three spaces. `-format=bogus`: stderr `Unknown format: bogus`, exit 1. Differs by design (OQ-03).

### 6.10 validate

Docs: "Returns 0 if the configuration is valid, or 1 if there are problems." Flags `-config-format=<hcl|json>`, `-quiet`. Inputs are in `fixtures/cli/config/`.

| Case | Output | Exit |
|---|---|---|
| `ok.hcl`, `ok.json`, the directory `dir-ok` (an HCL and a JSON file), two files | stdout `Configuration is valid!` | 0 |
| `-quiet ok.hcl` | nothing | 0 |
| `bad-type.hcl` (`ports.http = "x"`) | stderr `Config validation failed: failed to parse /c/bad-type.hcl: decoding failed due to the following error(s):`, an empty line, `'ports.http' expected type 'int', got unconvertible type 'string'` | 1 |
| `unknown-key.hcl` | stderr `Config validation failed: failed to parse /c/unknown-key.hcl: 1 error occurred:`, then `\t* invalid config key bogus_key`, then two empty lines | 1 |
| `bad-syntax.hcl` | stderr `Config validation failed: failed to parse /c/bad-syntax.hcl: At 3:2: object expected closing RBRACE got: EOF` | 1 |
| missing path | stderr `Config validation failed: config: Open failed on /c/nonexistent.hcl. open /c/nonexistent.hcl: no such file or directory` | 1 |
| no argument | stderr `Must specify at least one config file or directory` | 1 |
| `-config-format=json ok.hcl` | stderr `Config validation failed: failed to parse /c/ok.hcl: invalid character 'o' in literal null (expecting 'u')` | 1 |

The agent's own checks run too (`f16-validate`). Only the first error is shown, after `Config validation failed: `:

| Config | Text |
|---|---|
| no `data_dir`, server or not; an empty file | `data_dir cannot be empty` |
| `data_dir` is a file | `data_dir "/tmp/w/afile" is not a directory` |
| `bootstrap_expect = 3` without `server` | `'bootstrap_expect > 0' requires 'server = true'` |
| with `bootstrap = true` | `'bootstrap_expect > 0' and 'bootstrap = true' are mutually exclusive` |
| `advertise_addr = "0.0.0.0"` | `Advertise address cannot be 0.0.0.0, :: or [::]` |
| two listeners on one port | `HTTP address 127.0.0.1:8500 already configured for DNS` |
| `ports { http = 70000 }` | `1 error occurred:` and `\t* ports.http: invalid port: 70000` |
| `datacenter = "a b"` | `datacenter can only contain lowercase alphanumeric, - or _ characters. received: "a b"` |
| `node_ttl = "5"` | `1 error occurred:` and `\t* dns_config.node_ttl: invalid duration: "5": time: missing unit in duration "5"` |
| `retry_join = "10.0.0.1"` | `… 'retry_join' source data must be an array or slice, got string` |
| two `service` blocks in one file | `… 'service' expected a map or struct, got "slice"`; several `services` blocks work (`f12-services`) |
| unknown extension | `file /tmp/w/cfg/a.txt has unknown extension; must be .hcl or .json, or config format must be set` |

- Two unknown keys are both named (`2 errors occurred:`, `\t* invalid config key …` each), two wrong types too. An unknown key beside a wrong type is not named.
- Valid all the same: an `encrypt` key of a wrong length, certificate files that are not there, `verify_incoming` without a CA, a service with an empty name, `bind_addr` of another host, a key twice, `disable_coordinates = true` (without a warning).
- Warnings go to stderr, one line each, and the exit code stays 0: `bootstrap_expect > 0: expecting 3 servers`; for 1 `BootstrapExpect is set to 1; this is the same as Bootstrap mode.` and `bootstrap = true: do not enable unless necessary`; `The 'acl_datacenter' field is deprecated. Use the 'primary_datacenter' field instead.`; a node name that DNS cannot show. **With an error none of the warnings is shown.** `-quiet` drops the warnings too.
- Several files are checked after they are put together, so each may be incomplete.
- `-config-format=hcl` reads a `.json` file whose content HCL can read. `-config-format=yaml`: `-config-format must be either 'hcl' or 'json` (the quote is missing).

## 7. Normalisation (CLI-003)

`fixtures/cli/normalise.py` (run as `python3 -I normalise.py KIND`, stdin to stdout) is applied to stdout and stderr of every case. A consumer applies the same script to its own output before comparing. Rules:

| Rule | Applies to | Why |
|---|---|---|
| `rpc error making call: ` repeated, collapsed to one | all | the prefix repeats once or twice, by the server the agent forwarded to (a follower server adds one, `rpc.md` 9.4) |
| `CreateIndex` and `ModifyIndex` values become `<index>` | `kv get -detailed` | Raft indexes depend on background writes |
| `to index N` becomes `to index <index>` | `snapshot save` | same |
| rows after the header sorted | `members*`, `catalog nodes*`, `catalog services*` | gossip and catalog order varies between runs (`-near` is by round trip time) |
| as above, plus `State` (`leader`, `follower`), `Commit Index` and `Trails Leader By` masked (`<state>`, `<index>`, `<lag>`), runs of two or more spaces collapsed to two | `operator raft list-peers` | which server leads varies; padding follows the masked words |
| `Leader` id, `Status`, `Last Contact`, `Last Term`, `Last Index` and in JSON `StableSince`, `LastContact`, `LastTerm`, `LastIndex`, `Status`, `Leader` masked; the `Voters` id list sorted | `operator autopilot state` | leader and timing vary |
| numbers masked as `<n>` outside the `agent`, `build` and `consul` sections | `info` | runtime and gossip statistics |

Not masked, because they were identical in every run: node IPs (the network is static), node IDs, the datacenter name, the build and revision strings, the Go runtime version in `info`, and the numbers inside `snapshot inspect` of the committed archive. A node ID listed with the `Failure Tolerance` line in `autopilot state` is also stable (pinned IDs).

The golden files sort table rows (`members*`, `catalog nodes*`, `catalog services*`, `operator raft list-peers`), so they do not constrain the row order of those commands; an implementation may print any order. The orders seen are in sections 6.1, 6.2 and 6.7.

## 8. Open items

1. `CONSUL_GRPC_CACERT` is named by the spec (CLI-002) but by neither the commands page nor any `-h` text. It has no effect on `kv get`; what it does for the commands that use gRPC is open. Autocomplete was not probed.
2. `lock`: the points at the end of section 6.5.
3. `info` on a server (raft and `serf_wan` sections).
4. Help text of commands outside Task 4's list was recorded only as group-level `-h`; flags, outputs and exit codes of those commands are for later tasks. Closed for the commands that operate an agent, events, `watch`, `exec` and the rest of `operator`: `agent-operations.md` 2.
5. What an agent's HTTPS port answers to plain http, seen through the CLI. The default port of `https://host`.
6. The member status `leaving`.
