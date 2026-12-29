# CLI core: commands, flags, environment, golden output (CLI-001 to CLI-003)

Status: Phase 1 M2, 2026-12-21. Task 4 of the M2 protocol plan. Covers the OSS command list (CLI-001), the global HTTP flags and environment variables (CLI-002) and the golden output of the CLI core commands (CLI-003). Everything below is recorded against the pinned reference image or quoted from a public docs page named in section 1; gaps are marked *open*. M7 (2026-12-29) added `lock` in detail (section 6.5) from the recordings of section 2.1.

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

Enterprise-only flags in the `-h` text of many commands: `-namespace`, `-partition` (and `-segment` on `members`, `-redundancy-zone-tag`, `-disable-upgrade-migration`, `-upgrade-version-tag` on `autopilot set-config`). The text names them Enterprise features; what OSS does with a value is *open* (not probed).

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

Docs: "CLI flags always take precedence over environment variables". None of these variables was exercised by a recorded run: precedence between `-token-file`, `-token` and the variables, `CONSUL_HTTP_AUTH` and `CONSUL_HTTP_SSL_VERIFY` are *open* until a later task records them. The docs page also states that the CLI offers opt-in shell autocompletion installed with `consul -autocomplete-install`; not probed (*open*).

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
| `members` that matches no member (`-status=failed`) or `members -wan` on a client agent | 2 | stdout and stderr empty | `members-status-failed`, `members-wan` |

The `-h` output of a leaf command prints a description, the "HTTP API Options" block, then "Command Options". `consul operator autopilot state -h` prints the usage line of `get-config` (`help-operator-autopilot-state`): a quirk to reproduce or to decide against under CLI-004. Why `members -wan` exits 2 on a client agent, and whether that is the same code path as an empty `-status` match, is *open*.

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
| `keyring` | none (flags: install, list, remove, use, ... are options; not recorded) |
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
- `operator` has three entries beyond the Phase 1 core (`feature`, `usage`, `utilization`); `snapshot decode` is not on the docs pages read. Their flags are *open* (outside Task 4's list); `help-operator` and `help-snapshot` hold their one-line descriptions.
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
- The golden files sort the rows (section 7) and do not constrain row order; Consul's order is *open*.

### 6.2 catalog

- `catalog datacenters`: one datacenter name per line (`unsu-ref`).
- `catalog nodes`: columns `Node ID Address DC`; ID is the first eight characters of the node ID (`00000000`). `-detailed`: columns `Node ID Address DC TaggedAddresses Meta`, full ID, `TaggedAddresses` as `lan=..., lan_ipv4=..., wan=..., wan_ipv4=...`, `Meta` as `consul-network-segment=, consul-version=2.1.1`. `-service=consul` and `-node-meta=consul-version=2.1.1` filter. `-near=_agent` sorts by estimated round trip time, so row order is not stable (sorted in the recording). No match: `No nodes match the given query - try expanding your search.` on stdout, exit 0.
- `catalog services`: one service per line; `-tags` pads the name and appends the comma-separated tags (a service with no tags still prints its padded name followed by spaces, as for `consul` in `catalog-services-tags`). `-node=server-1` lists that node's services; an unknown node gives `No services match the given query - try expanding your search.` on stdout, exit 0.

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

`catalog-services-after-register` and `-after-deregister` show the effect (`fweb f` and `web a,b` rows appear, then go). Registration with `-kind`, `-socket` and `-tagged-address` is *open*: not recorded. One unrecorded probe registered a service with an arbitrary `-kind` value without an error; nothing is fixed about validation.

### 6.4 kv

Usage lines (docs): `kv get [options] [KEY_OR_PREFIX]`, `kv put [options] KEY [DATA]`, `kv delete [options] KEY_OR_PREFIX`, `kv export [PREFIX]`, `kv import [options] [DATA]`. Data for `put` is a literal, `-` for stdin or `@path`; for `import` JSON, `-` for stdin or `@path` (docs). Recorded: literal, stdin, and `@path` for `put`; stdin, literal and `-prefix` for `import` (`@path` for `import` is *open*).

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

The `-keys -separator=b` case (`kv-get-keys-separator`) lists every key under `app/` unchanged; the separator semantics beyond that are *open*. The numeric `CreateIndex` and `ModifyIndex` are masked as `<index>` (section 7); the CAS cases take the real index from a `get -detailed` just before. Flags `-acquire`, `-release` and `-session` of `put` are not recorded (*open*).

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
- `set-config` flags: `-cleanup-dead-servers=<true|false>`, `-last-contact-threshold=<dur>`, `-max-trailing-logs=<n>`, `-min-quorum=<n>`, `-server-stabilization-time=<dur>`, and the Enterprise-named `-disable-upgrade-migration`, `-redundancy-zone-tag`, `-upgrade-version-tag`. Success prints `Configuration updated!` (stdout, exit 0). `get-config` afterwards shows exactly the changed fields (`autopilot-get-config-after`). With no flag it still prints `Configuration updated!` and exits 0. `set-config` keeps the fields it was not given (read-modify-write), unlike the HTTP `PUT` which resets omitted fields (`http-api.md` section 7.4). A bad boolean exits 1 (section 4).
- `state` (pretty): `Healthy`, `Failure Tolerance`, `Optimistic Failure Tolerance`, `Leader` (server ID), a `Voters:` block of IDs, a `Servers:` block, one entry per server ID in ascending order with `Name`, `Address` (RPC port 8300), `Version`, `Status`, `Node Type`, `Node Status`, `Healthy`, `Last Contact`, `Last Term`, `Last Index` and a `Meta` block with `"key": "value"` lines. `-format=json` prints the same content as indented (four spaces) JSON: `Healthy`, `FailureTolerance`, `OptimisticFailureTolerance`, `Servers` (a map by ID with `ID`, `Name`, `Address`, `NodeStatus`, `Version`, `LastContact`, `LastTerm`, `LastIndex`, `Healthy`, `StableSince`, `ReadReplica`, `Status`, `Meta`, `NodeType`), `Leader`, `Voters`. `-format=bogus`: stderr `Unknown format: bogus`, exit 1. The JSON agrees with `GET /v1/operator/autopilot/state` (`docs/protocol/http-api.md`).
- Masked in the recording: leader identity, per-server `Status` (`leader` or `voter`), `Last Contact`, `Last Term`, `Last Index`, `StableSince`, and the order of the `Voters` ids (section 7).

### 6.7 operator raft

Docs: `list-peers -stale`; `remove-peer -address="IP:port"` or `-id`; `transfer-leader -id=...` ("If empty, leadership transfers to a random server agent"); the return code indicates success or failure.

- `list-peers`: header `Node ID Address State Voter RaftProtocol Commit Index Trails Leader By`; rows (order not constrained, section 7); `Voter` is `true`, `RaftProtocol` `3`; the leader's `Trails Leader By` is `-` and a follower's is `N commits`. `-stale` accepted.
- `transfer-leader -id=<follower>` and `transfer-leader` (no ID): stdout `Success`, exit 0. Unknown ID: stderr `Error transfering leadership: Failed to transfer leadership Unexpected response code: 500 (Could not find address for server id nope)`, exit 1 (the misspelling is part of the text).
- `remove-peer -id=<server-3 id>`: stdout `Removed peer with id "00000000-0000-4000-8000-000000000003"`, exit 0; the list then has two rows. Neither flag: stderr `Error removing peer: an address or id is required for the peer to remove`, exit 1. Unknown `-id`: stderr `Error removing peer: Unexpected response code: 500 (rpc error making call: id "nope" was not found in the Raft configuration)`, exit 1; unknown `-address`: the same with `address "1.2.3.4:8300" was not found in the Raft configuration`. The `rpc error making call: ` prefix repeats once or twice, by which server the agent forwarded to (normalised, section 7).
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

`-append-filename`: the docs name `version,dc,node,status`; `-h` names only `version` and `dc`. Only `version` and `dc` are recorded. `node` and `status` are *open*: one unrecorded probe with `node,status` did not change the file name; no fixture backs it.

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

Only parse and decode errors are recorded. Semantic validation errors (the agent's own checks such as a missing `data_dir` for a server) are *open*.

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

The golden files sort table rows (`members*`, `catalog nodes*`, `catalog services*`, `operator raft list-peers`), so they do not constrain the row order of those commands; an implementation may print any order. What order Consul prints is *open*. Unrecorded observation only: `members` and `catalog nodes` printed rows by node name in the runs seen, and `list-peers` printed the leader first.

## 8. Open items

1. Environment variable effects (precedence, `CONSUL_HTTP_AUTH`, `CONSUL_HTTP_SSL_VERIFY`, `CONSUL_GRPC_ADDR`, `CONSUL_NAMESPACE` on OSS) are documented, not recorded; `CONSUL_GRPC_CACERT` is named by the spec (CLI-002) but by neither the commands page nor any `-h` text, so its meaning is open; autocomplete not probed.
2. Exit code 2 for `members -wan` on a client agent and for an empty `-status` match: cause unknown.
3. `lock`: the three points at the end of section 6.5.
4. `kv`: `put -acquire/-release/-session`, `get -keys -separator` semantics, `import @file`.
5. `snapshot save -append-filename` values `node` and `status`.
6. `info` on a server (raft and `serf_wan` sections).
7. `validate`: semantic (non-parse) errors; `-config-format=hcl` on JSON input.
8. Help text of commands outside Task 4's list was recorded only as group-level `-h`; flags, outputs and exit codes of those commands are for later tasks.
9. OSS handling of the Enterprise flags (`-namespace`, `-partition`, `-segment`).
10. `services register -kind`, `-socket`, `-tagged-address`.
