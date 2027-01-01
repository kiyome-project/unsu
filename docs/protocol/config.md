# Agent configuration

Status: 2026-12-26: `null` inside a list of a `.json` file (3.1, 5.8); the limits of `node_meta`, and `tagged_addresses` (5.1). 2026-12-24: section 3.1 (repeated names and unusual forms in one file or `-hcl` fragment) and section 3.2 (syntax) are new, observed on 2.1.1. M4d task 1, 2026-12-23: sections 9.9 (leave on signals) and 9.10 (the advertise address with several interfaces) are new, observed on 2.1.1; section 11 updated. Phase 0 draft (2026-12-20). Public documentation plus black-box `consul validate` observations. Gaps are marked *open*. The go-sockaddr template evaluator spec (spec 03 section 6) is *open* and not covered here.

## 1. Sources (CR-1)

| Source | Licence | Used for |
|---|---|---|
| https://developer.hashicorp.com/consul/docs/agent/config (v2.1.x) | public documentation | formats, load order, reloadable list |
| https://developer.hashicorp.com/consul/docs/agent/config/config-files (v2.1.x) | public documentation | examples, page index |
| https://developer.hashicorp.com/consul/docs/reference/agent/configuration-file/{general,bootstrap,join,log,node,address,acl,tls,dns,telemetry,service-mesh,ui,auto-config,encryption} (v2.1.x) | public documentation | key types, defaults, notes |
| https://developer.hashicorp.com/consul/docs/reference/service (v2.1.x) | public documentation | service definition fields |
| https://developer.hashicorp.com/consul/docs/register/health-check/vm (v2.1.x) | public documentation | check fields, `check`/`checks` |
| https://developer.hashicorp.com/consul/docs/automate/watch (v2.1.x) | public documentation | `watches` |
| `consul agent -h`, `consul validate` from `docker.io/hashicorp/consul:2.1.1@sha256:a88c5e1c766c8060c70310127b045ab9073b97e7bbeb81da63906c8e23738e04` | black box (CR-2) | flag semantics, merge/validation behaviour, marked "observed" |
| Runs of the same image by `fixtures/config/hcl1/record.sh`, 2026-12-24 | black box (CR-2) | sections 3.1 and 3.2 |
| `devenv/reference/*.hcl`, `fixtures/wire/capture/*.hcl`, `fixtures/wire/capture/service.json` | this repo | keys in use |

No Consul source was read. Types marked "(inferred)" are not stated by the docs. "Not stated" in the Reloadable column means the docs page does not say; this is *open* unless a row says otherwise. No docs page states a type or reloadability for most keys.

## 2. File formats

- HCL and JSON. The agent decides by extension: `.hcl` or `.json`.
- JSON is a single object with the same keys as HCL. HCL blocks such as `ports { }` are JSON objects.
- Durations are strings with a unit (`"10s"`). A bad duration fails at startup (docs).
- Keys are snake_case. Observed: `retry-join` is rejected as "invalid config key"; the unknown-key error names the key. Observed: a mixed-case key (`Datacenter`) is accepted and applied, unless the lower-case one is in the same file (section 3.1).
- Observed: a value of the wrong type fails with a decode error naming the path (`'ports.dns' expected type 'int', got unconvertible type 'string'`).
- Observed: an unknown key fails validation; several are all reported (section 3.1).
- Observed: `consul validate` reports "Configuration is valid!" on stdout and warnings on following lines (for example `bootstrap_expect = 2: A cluster with 2 servers will provide no failure tolerance`).

## 3. Sources and merge rules

CLI flags: `-config-file=<path>` (repeatable; JSON or HCL by extension), `-config-dir=<dir>` (repeatable; files read in alphabetical order), `-hcl=<fragment>` (repeatable), `-config-format=hcl|json` (forces the format regardless of extension), `-auto-reload-config`.

| Rule | Source | Detail |
|---|---|---|
| Order | docs | Files and directories load in lexical order. Later sources merge into earlier ones; usually the later value overrides. Event handlers append. Exact behaviour is per option (*open* for most options). |
| CLI vs files | docs | Command-line arguments take precedence over configuration files. |
| Directory | `agent -h` | Every `.json` file in the directory is read, in alphabetical order (the help text says `.json`; `.hcl` is also read, see below). |
| Directory, observed | observed | `consul validate <dir>` read both `.hcl` and `.json` files and printed `skipping file <path>, extension must be .hcl or .json, or config format must be set` for a `.txt` file; the run succeeded. |
| Extension-less file | observed | `consul validate noext` fails: `file <path> has unknown extension; must be .hcl or .json, or config format must be set`. With `-config-format=hcl` it is valid. |
| Duplicate scalar | observed | Within one HCL file `bootstrap_expect = 3` then `bootstrap_expect = 1` is accepted and the later value is used (the text `BootstrapExpect is set to 1` that follows is the usual warning for the value 1, not one about the duplicate). |
| Duplicate list, object or mixed kinds in one file | observed | HCL: lists append, a second object is refused. JSON: the last value replaces the earlier. Section 3.1. |
| Multiple files | observed | A directory with `a.hcl` (`retry_join`, `ports { grpc }`) and `b.json` (`retry_join`, `ports { dns }`, different `datacenter`) validates. The merged result is not shown by `validate`; a live agent shows it in `/v1/agent/self` `DebugConfig`: scalars take the later value, lists append, maps and the nested `ports` merge key by key (section 9.4). |
| Required | observed | `data_dir` empty fails: `data_dir cannot be empty`. A file that holds only `datacenter = ` gives the same error: `=` at the end of the file with no value is no syntax error, and `data_dir` is missing (section 3.1, `form-no-value`). |
| Exclusion | observed | `bootstrap = true` with `bootstrap_expect > 0` fails: `'bootstrap_expect > 0' and 'bootstrap = true' are mutually exclusive`. |
| Warnings | observed | `bootstrap_expect = 1` warns "same as Bootstrap mode"; `bootstrap_expect = 2` warns about no failure tolerance. |
| Both `service` and `services` | observed | Valid in one JSON file. |

Reload: `SIGHUP`, `consul reload` and `PUT /v1/agent/reload` (spec 03) reload a subset; with `auto_reload_config = true` or `-auto-reload-config` the agent watches the files. Docs say not all changes are respected. Reloadable (docs, the reloadable-configurations section of the agent page, paraphrased): ACL tokens, bootstrapped config entries, global registry config, health check definitions, discard check output, HTTP client address, log level, metric prefix filter, node metadata, `raft_snapshot_threshold`, `raft_snapshot_interval`, `raft_trailing_logs`, RPC rate limits, reporting, HTTP max connections per client, service definitions, TLS configuration (only when TLS is already enabled; `verify_incoming`, `verify_outgoing`, `verify_server_hostname`, `ca_file`, `ca_path` are not applied by auto-reload), license, watches.

**Observed (E2):** `agent-operations.md` 7 has the keys that take effect, those that are accepted without effect, and what a wrong file does. It goes before the column "Reloadable" below, which is from the docs.

### 3.1 One file or one `-hcl` fragment: repeated names and unusual forms (observed)

Recorded by `fixtures/config/hcl1/record.sh`. Each file `fixtures/config/hcl1/cfg/CASE.{hcl,json}` is one case; `golden/CASE.txt` holds what `consul validate`, an agent with `-config-file` and, for `.hcl`, an agent with `-hcl` (the text of the file without its last newline) did with it. A running agent is described by the `DebugConfig` fields that differ from an agent without the file. The case names below are those files; JSON cases start with `json-`. A case that starts with `two-` is a directory with two files (section 3.2). A fragment with a NUL byte cannot be given as `-hcl` and was not tried so. All cases were recorded twice with the same result.

**The three ways agree.** In every case `validate` refuses what the agent refuses, with the same text, and `-hcl` gives the values of the file. The differences:

- Prefix: the agent prints `==> ` and `validate` prints `Config validation failed: ` before the message. Both write errors to stderr, with nothing on stdout, and exit with code 1.
- Name of the source: `failed to parse <path>: ...` for a file, `failed to parse flags-0.hcl: ...` for the first `-hcl` fragment, `flags-1.hcl` for the second.
- A fragment without a final newline: a heredoc that ends it is refused (below), and an error at the very end of the text names the last line, not the line after it (`form-name-only`, `string-dollar-open`).

**A repeated name gives no warning**, neither from `validate` nor in the agent's log, when the file is accepted.

#### Repeated name in HCL

| Repeated | Result | Cases |
|---|---|---|
| scalar and scalar of the same type | the last value is used, on one line or several, at the top level and inside a block or an object | `scalar-lines`, `scalar-one-line`, `scalar-three`, `scalar-bool`, `scalar-bool-rev`, `scalar-client-addr`, `scalar-in-block`, `scalar-in-attr`, `meta-key-dup`, `meta-key-dup-attr`, `heredoc-dup` |
| the same, last value `""` | `""` is used, it does not count as absent: `datacenter cannot be empty` | `scalar-empty-last` |
| **list and list** | **appended** in the order of the text; equal elements stay (`[1, 2]` and `[2, 3]` give `1, 2, 2, 3`); an empty list adds and removes nothing | `list-lines`, `list-one-line`, `list-multiline`, `list-three`, `list-apart` (another key between them), `list-overlap`, `list-empty-first`, `list-empty-last`; other keys: `list-start-join`, `list-recursors`, `list-cidrs`; inside a block: `list-in-block` (`telemetry.prefix_filter`), `list-in-service` (`service.tags`) |
| **object and object**, for a key that takes one object | **refused**: `'ports' expected a map or struct, got "slice"`. It makes no difference whether they are attributes (`ports = { }`), blocks (`ports { }`) or a mixture, whether the keys inside differ, whether one is empty, or whether they share a line | `ports-{attr,block}-{attr,block}-{diff,same}`, `ports-attr-block-attr`, `ports-block-one-line`, `ports-attr-one-line`, `ports-three`, `ports-empty-last`, `limits-block`, `limits-attr`, `performance-block`, `performance-attr`, `tls-outer`, `tls-outer-attr`, `tls-siblings` (`tls { https }` and `tls { grpc }`), `tls-list-outer`, `telemetry-list-outer`, `dns-ttl-outer`, `headers-outer`, `twice-acl`, `twice-autopilot`, `twice-addresses`, `twice-ui-config`, `twice-config-entries` |
| the same one level down | refused, the message names the path: `'tls.defaults' expected a map or struct, got "slice"` | `tls-inner`, `twice-acl-tokens` (`acl.tokens`), `twice-ui-metrics-proxy`, `twice-service-proxy` |
| object and object, for a map of strings | refused: `'node_meta' expected type 'map[string]string', got unconvertible type '[]map[string]interface {}'` | `meta-block`, `meta-attr`, `meta-mixed`, `meta-empty-last`, `dns-ttl-inner` (`dns_config.service_ttl`), `service-meta-twice` (`service.meta`) |
| `connect.ca_config` twice | refused: `'connect.ca_config' expected type 'map[string]interface {}', got unconvertible type '[]map[string]interface {}'` | `ca-config-inner` (`ca-config-once` is the control) |
| `service { }` twice, `check { }` twice | **refused**, `'service' expected a map or struct, got "slice"`, with different names, the same name, or parts of one service; also as attributes; also `check` twice inside a service (`'service.check' ...`) | `service-block`, `service-attr`, `service-same-name`, `service-block-parts`, `check-block`, `service-check-twice` (`service-block-once` is the control) |
| a key that takes a list of objects: `services`, `checks`, `watches`, `service.checks`, `service.proxy.upstreams`, `config_entries.bootstrap` | appended, as lists (`[{ }]`), as blocks (`services { }`), and as one of each in either order | `services-list`, `services-block`, `services-list-block`, `services-block-list`, `checks-list`, `watches-list`, `watches-block`, `service-checks-twice`, `service-checks-block`, `twice-service-upstreams`, `twice-config-entries-bootstrap` |
| `service { }` and `services = [ ]` | both are registered; `DebugConfig` lists those of `services` first although `service` stands first in the file | `service-and-services` |

The refusals for objects read, in full, on stderr (an empty line in the middle):

```
==> failed to parse /cfg/ports-block-block-diff.hcl: decoding failed due to the following error(s):

'ports' expected a map or struct, got "slice"
```

This is about one file. Two files, or two `-hcl` fragments, that both have `ports` merge key by key (sections 3.2 and 9.4).

A list of objects in place of one object follows the same line (the general rule is in section 3.2): `ports = [{ dns = 8601 }]` is accepted and used (`ports-list-of-one`), two elements are refused like two blocks (`ports-list-of-objects`, `ports-list-twice`). `tls "https" { ... }` is `tls { https { ... } }` (`tls-label-once`); two such blocks with different labels are refused, `'tls' expected a map or struct, got "slice"` (`tls-label`).

#### Repeated name of mixed kinds in HCL

"Decode" stands for `decoding failed due to the following error(s):`, an empty line and the text. All messages follow `failed to parse <source>: `.

| First, then second | Result | Case |
|---|---|---|
| `retry_join`: string, list | refused: `At 2:14: root.retry_join: unknown type for string *ast.ListType` | `mixed-string-list` |
| `retry_join`: list, string | refused: `At 2:14: unknown slice type: *ast.LiteralType` | `mixed-list-string` |
| `retry_join`: string, string; or one string alone | refused, decode: `'retry_join' source data must be an array or slice, got string` | `mixed-string-string`, `mixed-string-once` |
| `retry_join`: list of strings, list with an int | refused, decode: `'retry_join[1]' expected type 'string', got unconvertible type 'int'` | `mixed-list-types` |
| `retry_join`: list, object | refused, decode: `'retry_join[1]' expected type 'string', got unconvertible type 'map[string]interface {}'` | `mixed-list-object` |
| `retry_join`: object, list | refused: `At 2:15: root.retry_join[0]: not an object type for map (*ast.LiteralType)` | `mixed-object-list` |
| `datacenter`: string, list | refused: `At 2:14: root.datacenter: unknown type for string *ast.ListType` | `mixed-scalar-key-list-last` |
| `datacenter`: list, string | refused: `At 2:14: unknown slice type: *ast.LiteralType` | `mixed-scalar-key-list-first` |
| `datacenter`: one list with one element | accepted, the element is the value | `mixed-scalar-key-list-once` |
| `datacenter`: a list with two elements, or two lists with one | refused, decode: `'datacenter' expected type 'string', got unconvertible type '[]interface {}'` | `mixed-scalar-key-list-two`, `mixed-scalar-key-list-twice` |
| `ports`: int, block | refused: `At 2:7: root.ports: unknown type *ast.ObjectType` | `mixed-int-object` |
| `ports`: block, int | refused: `At 2:9: unknown slice type: *ast.LiteralType` | `mixed-object-int` |
| `ports`: block with a value of the wrong type, good block | refused, for being two (text above) | `mixed-inner-type-first` |
| `raft_trailing_logs`: `"x"`, 101 | refused although the last value is good, decode: `'raft_trailing_logs' expected type 'int', got unconvertible type 'string'` | `mixed-type-first` |
| `raft_trailing_logs`: `"101"`, 102; or `"101"` alone | refused, the same text | `mixed-number-string-int`, `mixed-number-string-once` |
| `raft_trailing_logs`: 101, `"x"` | refused: `strconv.ParseInt: parsing "x": invalid syntax` | `mixed-type-last` |
| `raft_trailing_logs`: 101, `"102"` | **accepted, 102** | `mixed-int-number-string` |
| `raft_trailing_logs`: 101, 102.5 | refused: `At 2:22: root.raft_trailing_logs: unknown type *ast.LiteralType` | `mixed-int-float` |
| `raft_trailing_logs`: 101.5, 102 | accepted, 102 | `mixed-float-int` |
| `datacenter`: `"dc2"`, 5 | **accepted, `"5"`** | `mixed-string-int` |
| `datacenter`: 5, `"dc2"` | refused: `strconv.ParseInt: parsing "dc2": invalid syntax` | `mixed-int-string` |
| `datacenter`: 5 alone | refused, decode: `'datacenter' expected type 'string', got unconvertible type 'int'` | `mixed-int-for-string-once` |
| `leave_on_terminate`: `false`, `"true"` or 1 | refused: `At 2:22: root.leave_on_terminate: unknown type *ast.LiteralType` | `mixed-bool-string`, `mixed-bool-int` |
| `leave_on_terminate`: `"false"`, `true` | refused: `At 2:22: root.leave_on_terminate: unknown type for string *ast.LiteralType` | `mixed-string-bool` |

So for two scalars the kind of the first value decides how the second is read. The kinds were tried with these keys only.

#### Repeated name in JSON

In a `.json` file **the last value replaces every earlier one**, whatever its kind. Nothing is appended or merged, and there is no warning.

| Repeated | Result | Cases |
|---|---|---|
| scalar, also inside an object | last | `json-scalar`, `json-scalar-in-object` |
| list | last list alone; a last `[]` leaves none | `json-list`, `json-list-shorter`, `json-list-empty-last` |
| object | last object alone, also one level down: the keys of the first are gone; a last `{}` leaves the defaults | `json-ports-diff`, `json-ports-same`, `json-ports-empty-last`, `json-meta`, `json-limits`, `json-tls` |
| `service`, `services` | the last alone | `json-service`, `json-services` |
| mixed kinds, last one good | last; an earlier value of a wrong type does no harm | `json-mixed-string-list`, `json-mixed-int-object`, `json-mixed-type-first` |
| mixed kinds, last one bad | refused, decode: `'retry_join' source data must be an array or slice, got string`; `'ports' expected a map or struct, got "float64"` | `json-mixed-list-string`, `json-mixed-object-int` |
| last value `null` | the default, not the earlier value | `json-mixed-null-last`, `json-ports-null-last` |

A `null` as the whole value of a key is the default (`json-null-once`; also for `retry_join`, the two lists of 5.8 and `http_config`). **Inside a list of strings `null` is not left out: it is the empty string**, and what that means depends on the key: it stops the agent in `allow_write_http_from`, blocks every endpoint tried in `block_endpoints` (table in 5.8), and is dropped in `retry_join`, as `""` is (`[null]` and `[""]` give an empty `RetryJoinLAN`, `["192.0.2.1", null]` gives `["192.0.2.1"]`) (item `w21` of `fixtures/api/server-agent/`). `null` in other lists was not tried. `{"datacenter": ["dc3"]}` and `{"ports": [{"dns": 8601}]}` are accepted as in HCL, two elements are refused (`json-scalar-key-list-once`, `json-ports-list-of-one`, `json-ports-list-of-objects`).

**JSON text in a `.hcl` file or in `-hcl`** is read, but by the HCL rules for repeated names, and with a syntax of its own (section 3.2, "braces"): a repeated list is appended (`form-json-text-list`), a repeated `ports` refused (`form-json-text`). `form-json-text-once` is the control.

#### Upper and lower case of names

A name is matched without regard to case: `Datacenter`, `Retry_Join`, `Ports { DNS = 8601 }` alone are accepted and applied (`scalar-case-once`, `list-case-once`, `ports-case-once`, `json-case-once`). Together with the lower-case name in one file the other spelling is refused, in either order: `invalid config key Datacenter` (`scalar-case`, `scalar-case-rev`, `list-case`, `ports-case`, `json-case`, `json-case-rev`).

#### Forms of HCL

Accepted (the value is used):

| Form | Cases |
|---|---|
| A comma after an attribute or block at the top level, before the next one on the same line or on the next, or as the last thing of the file | `form-comma-one-line`, `form-comma-newline`, `form-comma-after-block`, `form-comma-last` |
| Items on one line with or without commas, in a block and in an object value; a comma after the last | `form-block-spaces`, `form-block-commas`, `form-object-spaces`, `form-object-commas`, `form-object-comma-last` |
| Quoted names, of attributes and blocks, spaced or not; a quoted and a bare spelling are the same name | `form-quoted-name`, `form-quoted-unspaced`, `form-quoted-block`, `scalar-quoted-dup` |
| No space between a value and the next name: after a string, a **number** (`101datacenter = "dc2"`), a list, a block; before a quoted name | `form-nospace-string`, `form-nospace-number`, `form-nospace-list`, `form-nospace-block`, `form-nospace-quoted` |
| Line breaks between the name, `=` and the value (scalar, list, object), and before `{` of a block | `form-value-next-line`, `form-equals-next-line`, `form-list-next-line`, `form-object-next-line`, `form-brace-next-line` |
| Comments `#`, `//`, `/* */` between the parts of an attribute | `form-comment-after-equals`, `form-comment-inline` |
| **Nothing after `=` at the end of the file**: the attribute counts as absent. The attributes before it are kept, also an earlier one of the same name | `form-no-value`, `form-no-value-last`, `form-no-value-dup` |
| Extra commas in a list: `["a", ]`, `[,]` (empty), `["a",, "b"]` | `form-list-comma-last`, `form-list-comma-only`, `form-list-comma-double` |
| Integers `-1`, `0x65` (101), `0145` (octal, 101), `101.0`, `1e3`; `101.5` for an integer key gives 101, in JSON too | `form-minus`, `form-hex`, `form-octal`, `form-float`, `form-exponent`, `form-float-fraction`, `json-float-fraction` |

Refused (each message after `failed to parse <source>: `):

| Form | Message | Case |
|---|---|---|
| `a = - 1` | `At 1:22: Unknown token: 1:22 SUB -` | `form-minus-space` |
| `a = +101` | `At 1:22: Unknown token: 1:22 ADD +` | `form-plus` |
| `[1 2]`, `["a" "b"]`, two elements on two lines without a comma | `At 1:17: error parsing list, expected comma or list end, got: NUMBER` (`STRING`) | `bad-list-first`, `bad-list-first-one-line`, `bad-list-last`, `form-list-no-comma`, `form-list-newlines` |
| the same in an EARLIER duplicate, with a good later one | the same: the file is refused | `bad-list-first`, `bad-string-list-first`; JSON: `invalid character '2' after array element` (`json-bad-list-first`) |
| no space after a bool: `truedatacenter = "dc2"` | `At 1:22: Unknown token: 1:22 IDENT truedatacenter` | `form-nospace-bool` |
| a bare word as value | `At 1:14: Unknown token: 1:14 IDENT dc2` | `form-bare-word` |
| **`null`** as value, alone, before or after a good value, for a scalar, list or object | `At 1:14: Unknown token: 1:14 IDENT null` | `null-once`, `null-first`, `null-last`, `null-list-last`, `null-object-last` |
| `null` in a list | `At 1:28: unexpected token while parsing list: IDENT` | `null-in-list` |
| nothing after `=`, more attributes below | `At 2:1: Unknown token: 2:1 IDENT raft_trailing_logs` (the next name) | `form-no-value-then` |
| `ports { dns = }` | `At 1:15: Unknown token: 1:15 RBRACE }` | `form-no-value-in-block` |
| a name alone | `At 2:1: key 'datacenter' expected start of object ('{') or assignment ('=')` | `form-name-only` |
| two commas at the top level; a comma as the first thing in a block | `At 1:20: expected: IDENT \| STRING \| ASSIGN \| LBRACE got: COMMA` | `form-comma-double`, `form-block-comma-first` |
| `;`, single quotes, `:` in place of `=` after a bare name | `At 1:19: illegal char` | `form-semicolon`, `form-single-quotes`, `form-object-colon` |
| a trailing comma in a JSON file | `invalid character '}' looking for beginning of object key string` | `json-comma-last` |

#### Heredocs

The key is `syslog_facility`, which takes any text.

| Form | Result | Case |
|---|---|---|
| `<<EOT`, lines, `EOT` | the lines, each with its newline, the last one too: `"one\ntwo\n"`. A key that refuses a newline refuses it (`datacenter ... received: "dc2\n"`) | `heredoc-text`, `form-heredoc`, `form-heredoc-indent` |
| empty: `EOT` right after `<<EOT` | `""`; what follows is read normally | `heredoc-empty` |
| a second heredoc with the same delimiter later in the file | both are read | `heredoc-empty`, `heredoc-same-delimiter`, `heredoc-dup` (same key: the last value) |
| a line that only begins with the delimiter (`EOT b = 1`, `EOTX`), as the first or a later line | text, not the end | `heredoc-delimiter-prefix`, `heredoc-delimiter-prefix-later`, `heredoc-delimiter-longer`, `heredoc-dash-delimiter-prefix` |
| the delimiter with a space after it | text, so here `At 5:1: heredoc not terminated` | `heredoc-delimiter-space` |
| `<<EOT`, closing delimiter indented | it ends the heredoc; its indentation becomes the end of the value: `"  text\n  "` | `heredoc-close-indented` |
| `<<-EOT`, closing delimiter indented by n characters, every line by n or more | n characters are taken off each line; spaces and tabs alike | `heredoc-dash`, `heredoc-dash-close-some`, `heredoc-dash-tab`, `heredoc-dash-empty` |
| `<<-EOT`, one or all lines indented by less than the closing delimiter | nothing is taken off any line | `heredoc-dash-text-less`, `heredoc-dash-close-more` |
| **`<<-EOT`, closing delimiter at the start of its line** | **refused**: `heredoc not terminated`, whether the text is indented or not | `heredoc-dash-close-less`, `heredoc-dash-plain` |
| as the last thing of the text, with a final newline | accepted | `heredoc-end`, `heredoc-end-dash` |
| the same **without a final newline**, in a file or in `-hcl` | refused: `At 4:4: heredoc not terminated` | `heredoc-end-no-newline`, `heredoc-end-dash-no-newline`, and the `-hcl` part of `heredoc-end`, `heredoc-end-dash` |
| in a list | accepted, the newline is part of the element | `heredoc-in-list` |
| `<< EOT` | refused: `At 1:21: invalid characters in heredoc anchor` | `heredoc-space-before-delimiter` |

#### `${...}` and `%{...}` in strings

Taken literally, never evaluated and never refused as such: `"a ${b} c"`, `"${1 + 2}"`, `"a %{ if b } c"`, `"a %{b"` and, unchanged with both characters, `"a $${b} %%{c}"` (`string-dollar`, `string-dollar-expression`, `string-percent`, `string-percent-open`, `string-dollar-escaped`, `form-interpolation`; heredoc: `heredoc-interpolation`; JSON: `json-string-dollar`). Two effects of `${`: between `${` and `}` a `"` does not end the string, and it stays in the value (`"a ${b("c")} d"`, `string-dollar-quotes`), and a `${` without its `}` runs past the closing quote: `At 2:1: literal not terminated` (`string-dollar-open`). The escapes `\t`, `\"` and `\u00e9` are read (`string-escapes`).

#### Several errors in one file

- Two unknown names are both reported: `2 errors occurred:` and one line `* invalid config key NAME` (after a tab) for each. The same unknown name twice, as attribute or block, is reported once (`unknown-two`, `unknown-twice`, `unknown-block-twice`, `json-unknown-two`, `json-unknown-twice`). The order of the lines is not fixed: it differed between two loads of the same text. The recorder sorts them.
- Two values of a wrong type are both reported, one line each (`decode-two`).
- With a value of a wrong type and an unknown name, only the first kind is reported (`decode-and-unknown`); likewise a repeated `ports` hides unknown names inside it (`unknown-nested-dup`).
- A syntax error is reported with its line and column. Of two, one is reported (section 3.2).

Deprecated `start_join` is accepted and its addresses appear in `RetryJoinLAN`. `validate` prints `The 'start_join' field is deprecated. Use the 'retry_join' field instead.` on stderr; the agent logs the same text at WARN on stdout, once from `agent` and once from `agent.auto_config` (`list-start-join-once`; the same once each for a repeated key, `list-start-join`).

### 3.2 Syntax of a config file (observed)

How 2.1.1 reads the text of one source, by the same recorder and in the same form as section 3.1; the case names are files of `fixtures/config/hcl1/`. Forms that section 3.1 has already are named there and not repeated. Messages are given without their prefix (`==> failed to parse <source>: `). `L:C` stands for the line and column.

#### Which reader

| Source | Read as |
|---|---|
| `.json` file | JSON (below) |
| `.hcl` file and `-hcl`, first character other than space, tab, CR or LF is `{` | the "braces" form: JSON-like, with rules of its own (below); not HCL in braces and not strict JSON |
| `.hcl` file and `-hcl`, everything else | HCL |

A comment before the `{` makes the text HCL, which has no top-level `{`: `At 2:1: expected: IDENT | STRING got: LBRACE` (`file-braces-comment-before`, `file-braces-text-before`).

#### Characters and lines

- **White space** is space, tab, LF and CR. A line break has no meaning of its own outside comments, strings and heredocs. Refused with `illegal char`: form feed, vertical tab, NBSP (U+00A0), NEL (U+0085), U+2028, Ctrl-Z (`file-form-feed`, `file-vertical-tab`, `file-nbsp`, `file-next-line`, `file-line-separator`, `file-ctrl-z`).
- **CRLF** is accepted everywhere a line break is: between attributes, in lists, comments and heredocs. In a heredoc (text and delimiter lines) and inside `${ }` the CR is dropped, so the value has LF alone (`file-crlf`, `file-crlf-heredoc`, `file-crlf-heredoc-dash`, `file-crlf-heredoc-only-open`, `file-crlf-heredoc-only-close`, `file-crlf-string-interp`, `file-crlf-block-comment`).
- **A CR alone** is white space, not a line end: it separates attributes (`file-cr-only`, `file-cr-in-line`), it does not end a comment (`# c<CR>a = 1` is one comment, `file-cr-comment`), it does not count as a line (`pos-cr`), and it stays in a string and in a heredoc (`file-cr-in-string`, `file-cr-in-heredoc`).
- **A byte order mark** is refused, at the start as anywhere else outside a string: `At 1:1: illegal char` (`file-bom`, `pos-bom`, `file-bom-only`, `file-bom-twice`, `file-bom-comment`, `file-bom-middle`, `name-bom-inside`). Inside a string it is text (`str-bom-inside`). UTF-16 is refused the same way (`file-utf16`).
- **Bytes that are not UTF-8** are refused also inside strings, heredocs and comments: `illegal UTF-8 encoding` (`str-invalid-utf8`, `hd-invalid-utf8`, `hd-dash-invalid-utf8`, `cmt-invalid-utf8`, `cmt-block-invalid-utf8`); where a name could start: `illegal char` (`file-invalid-utf8`).
- **A NUL byte** is refused: `unexpected null character (0x00)` (`file-nul`, `file-nul-end`, `cmt-nul`); in a string the message is `literal not terminated` (`str-nul`).
- **U+E123**, and of the private-use characters tried only this one, is refused also in strings, heredocs and comments: `unicode code point U+E123 reserved for internal use` (`str-private-use`, `hd-private-use`, `cmt-private-use`; accepted: `str-private-use-e000`, `-e122`, `-e124`, `-f8ff`).
- A file that is **empty**, or holds only white space or comments, is accepted and sets nothing (`file-empty`, `file-newline`, `file-whitespace`, `file-comments`).

#### Comments

- `#` and `//` run to the next LF or to the end of the text, with or without a final newline (`cmt-hash-eof`, `cmt-slash-eof`, `cmt-hash-empty-eof`, `cmt-after-value-eof`). `/* */` may span lines and be the last thing (`cmt-multi-line`, `cmt-block-eof`, `cmt-empty`, `cmt-stars`). A backslash at the end of the line does nothing (`cmt-backslash-end`).
- `/* */` does **not nest**: the first `*/` ends it (`cmt-nested`; what is left over is refused in `cmt-nested-twice`, `cmt-star-close`). Quotes and the other comment marks have no meaning inside (`cmt-quote`, `cmt-non-ascii`, `cmt-hash-contains-close`, `cmt-block-in-line`), nor comment marks inside a string (`str-comment-inside`).
- A comment may stand between any two parts: before and after `=`, between a name, a label and `{`, inside lists and objects, before a comma. No space is needed before it, after a name, number, bool or string (`cmt-before-equals`, `cmt-hash-before-equals`, `cmt-slash-after-equals`, `cmt-before-brace`, `cmt-hash-before-brace`, `cmt-between-names`, `cmt-hash-after-name`, `cmt-slash-after-name`, `cmt-hash-after-number`, `cmt-slash-after-number`, `cmt-block-after-number`, `cmt-hash-after-string`, `cmt-hash-after-bool`, `lst-comments`, `lst-comment-before-comma`, `lst-comment-only`, `obj-comments`). A `#` in a one-line list takes the rest of the line, `]` included (`lst-comment-swallow`).
- An unclosed `/*`, `/*/` too: `comment not terminated`, at the end of the text (`cmt-unclosed`, `cmt-unclosed-star`, `cmt-unclosed-short`). A single `/`: `expected '/' for comment`, at the `/` (`cmt-single-slash`, `cmt-single-slash-eof`, `name-slash`). `--` is no comment (`cmt-double-dash`).

#### Names

- **Bare name:** starts with a letter or `_`, goes on with letters, digits, `_`, `-` and `.`. Letters and digits are those of Unicode: `é`, `日`, `ʰ` can start a name, `٣` can follow, not start (`name-dash`, `name-dash-double`, `name-dash-last`, `name-dot`, `name-dot-last`, `name-underscore`, `name-underscore-first`, `name-underscore-only`, `name-digit-last`, `name-upper`, `name-non-ascii`, `name-non-ascii-inside`, `name-cjk`, `name-modifier-letter`, `name-non-ascii-digit`). Not allowed (`illegal char`): `$ : @ *`, a combining accent, `€`, `Ⅷ`, a first `٣` (`name-dollar`, `name-colon`, `name-at`, `name-star`, `name-combining`, `name-symbol`, `name-letter-number`, `name-non-ascii-digit-first`).
- A dot has no meaning: `ports.dns = 8601` is one unknown name, `invalid config key ports.dns` (`name-top-dotted`, `name-top-dotted-quoted`). Other unknown names are printed as they read: `retry-join`, `é`, `ports.a b` (`name-top-dash`, `name-top-non-ascii`, `name-unknown-in-map`).
- `true` and `false` are no names, `null` is one (`name-true`, `name-false`, `name-top-true`, `name-null`). What starts with a digit, `-` or `.` is none either: `expected: IDENT | STRING | ASSIGN | LBRACE got: BOOL` (`NUMBER`, `FLOAT`, `SUB`, `PERIOD`, `ADD`, `HEREDOC`, `LBRACK`) (`name-digit-first`, `name-number`, `name-top-number`, `name-negative`, `name-float`, `name-exp`, `name-hex`, `name-dash-first`, `name-dot-first`, `name-plus`, `name-heredoc`, `name-list`).
- **Quoted name:** any string (next heading), read the same way: escapes give the character, so `"\u0064atacenter"` is `datacenter`; spaces, dots, `"true"`, `${a}` and the empty name are allowed (`name-quoted-escape`, `name-quoted-u`, `name-top-quoted-escape`, `name-quoted-escaped-quote`, `name-null-char-escape`, `name-quoted-space`, `name-quoted-dot`, `name-quoted-true`, `name-quoted-non-ascii`, `name-quoted-interpolation`, `name-quoted-interpolation-quote`, `name-empty`; refused `name-quoted-bad-escape`, `name-quoted-newline`, `name-quoted-single`). An unknown empty name reads `invalid config key ` with nothing after it (`name-top-empty`).
- Bare, quoted and escaped spellings of one name are duplicates of each other (`name-quoted-dup`).
- In a map with free names (`node_meta`, `http_config.response_headers`) the case is kept, and `a` and `A` are two names (`name-case-two`, `name-case-two-meta`).

#### Labels on blocks

- `name "label" { ... }` is `name { label { ... } }`, with any number of labels, each quoted or bare, also over several lines (`tls-label-once`, `label-bare`, `label-newline`, `label-map-of-map`, `label-inside-block-ok`; two: `label-two-ok` with its control `label-two-control`, `label-two-inside`). The label is therefore looked up as a name, without regard to case (`label-case`), and an empty body is an empty object (`label-empty-body`).
- So a label on a block that has no such key inside is an **unknown name**: `service "web" { ... }` is refused with `invalid config key service.web`, whether or not the body has a `name`; `services "web" { }`: `invalid config key services[0].web`; two of them: `services[0].a` and `services[1].b` (`label-service`, `label-service-name`, `label-services`, `label-services-two`, `label-two`, `label-two-unknown`, `label-two-map`, `label-empty`). For a map of strings it is a value of the wrong type: `'node_meta[a]' expected type 'string', got unconvertible type 'map[string]interface {}'` (`label-map`, `label-inside-block`).
- A label needs a block: with `=` the message is `nested object expected: LBRACE got: ASSIGN`, at the `=` (`label-attr`, `label-attr-scalar`, `label-attr-scalar-bare`, `label-list`); with nothing, `key 'tls "https"' expected start of object ('{') or assignment ('=')` (`label-no-body`). A number or a comma in its place: `expected: IDENT | STRING | ASSIGN | LBRACE got: NUMBER` (`COMMA`) (`label-number`, `label-comma`).
- The same block twice, one with a label and one without, is refused in either order with a message that has no position: `At -: root.raft_logstore[0]: map must have string keys`; the number is the index of the one without a label (`label-and-plain`, `label-then-plain`). Two with the same label are refused like two objects (`label-same-twice`).

#### Strings

A string stands in double quotes and on one line. Characters other than `\`, `"` and `${` are taken as they are, a tab, U+0001 and U+007F included (`str-tab`, `str-control`, `str-non-ascii`, `str-replacement-char`, `str-empty`). Two strings side by side are not joined (`str-adjacent`).

| Escape | Value | Case |
|---|---|---|
| `\a` `\b` `\f` `\n` `\r` `\t` `\v` | U+0007, U+0008, U+000C, U+000A, U+000D, U+0009, U+000B | `str-esc-a`, `-b`, `-f`, `-n`, `-r`, `-t`, `-v` |
| `\\` `\"` | `\` `"` | `str-esc-backslash`, `str-esc-quote` |
| `\u` with 4 hex digits, `\U` with 8 | the character | `str-esc-u`, `str-esc-big-u` |
| `\ud83d\ude00` (surrogates) | two times U+FFFD, not one character | `str-esc-u-surrogate` |
| `\x` with 2 hex digits, `\` with 3 octal digits | the byte: `\x41` and `\101` are `A`. `\xe9` and `\351` show as U+FFFD in `DebugConfig`; whether the byte or U+FFFD is kept inside is *open* | `str-esc-x`, `str-esc-octal`, `str-esc-x-high`, `str-esc-octal-high` |
| `\400`, `\U00110000` (out of range) | **the process panics**: `panic: unquote "<\400>" err: invalid syntax` and a stack trace on stderr, exit code **2**; a name too | `str-esc-octal-range`, `str-esc-big-u-range`, `str-esc-octal-777-in-name` |
| any other: `\q` `\/` `\'` `\$` `\%` `\e` `\ ` and a backslash before the line end; too few digits (`\0`, `\x4`, `\u00e`) | refused: `illegal char escape`, at the first character that does not fit | `str-esc-unknown`, `-slash`, `-single-quote`, `-dollar`, `-dollar-brace`, `-percent`, `-e`, `-space`, `-newline`, `-octal-short`, `-x-short`, `-u-short` |

**A line break inside the quotes** is refused, `literal not terminated` (`str-newline`, `file-crlf-string`), except inside `${ }`. So are a string without its closing quote and one that ends in `\"` (`str-unclosed`, `str-unclosed-then-quote`, `str-unclosed-eof`, `str-esc-last`).

**`${` ... `}`** is text, kept with its marks (section 3.1), but changes how the text up to its `}` is read:

- `{` and `}` are counted; the part ends at the `}` that closes the `${`. So `${b ${c} d}`, `${b {c} d}` and `${}` are fine, and `${a {b}` is not closed (`str-interp-nested`, `-braces`, `-empty`, `-two`, `-unclosed-inner`). Quotes do not hide a brace: in `"${"a}b"}"` the part ends at the first `}` and the string at the next quote (`str-interp-inner-string-brace`).
- A `"` does not end the string, in pairs or alone (`str-interp-inner-string-odd`), and a line break is allowed and kept (`str-interp-newline`).
- An escape must be a valid one (`str-interp-unknown-escape`, `str-interp-inner-unknown-escape`) but is **not replaced**: `"\t${a\tb}\t"` is a tab, the text `${a\tb}` with backslash and `t`, and a tab (`str-interp-escape-around`, `-escape-n`, `-escaped-quote`, `-inner-escape`, `-inner-escaped-quote`, `-backslashes`, `-unicode-escape`).
- `$${` opens such a part as well (`str-interp-double-dollar-open`). A `$` without `{` and braces without `$` are plain text (`str-interp-dollar-only`, `-dollar-text`, `-brace-only`), as is `#` inside (`str-interp-comment`).

#### Heredocs, beyond section 3.1

- The text is raw: no escapes, quotes, comments or `${ }` rules (`hd-raw`, `hd-non-ascii`, `hd-dollar-open`). Empty lines are kept (`hd-blank-lines`). With `<<-`, an empty line counts as a line with less indentation, so nothing is taken off any line; a line that has the indentation and nothing else becomes empty (`hd-dash-blank-line`, `hd-dash-blank-line-spaces`). The indentation must be the same characters: a tab does not match two spaces (`hd-dash-mixed-indent`).
- The delimiter is made of letters and digits, digits first allowed, and non-ASCII ones (`hd-lower`, `hd-digits`, `hd-non-ascii-delimiter`, `hd-delimiter-non-ascii-digit`), and `_` (`hd-underscore`), and must be followed by the line end at once. Anything else, a space, a comment, `-` or `.` inside: `invalid characters in heredoc anchor` (`hd-space-after-open`, `hd-comment-after-delimiter`, `hd-minus-inside`, `hd-delimiter-dot`); none at all: `zero-length heredoc anchor` (`hd-no-delimiter`); the text ends after it: `heredoc not terminated` (`hd-open-eof`); `<EOT`: `heredoc expected second '<', didn't see it` (`hd-one-less`); `<<"EOT"`: refused, `literal not terminated` for this text (`hd-quoted-delimiter`).
- A closing line with anything after the delimiter, a comma or a comment included, is text (`hd-comment-after-close`, `hd-in-list-comma-same-line`). After the closing line the text goes on as usual, in an object without a comma too (`hd-in-object`).

#### Numbers

| Form | Kind and value | Cases (`num-int-...` unless given in full) |
|---|---|---|
| `0`, `-0`, `00`, `101`, `-101` | integer | `zero`, `minus-zero`, `zero-zero` |
| first digit `0` | octal: `0145` is 101, `-0145` is -101 | `minus-octal` |
| `08`, `-08` | refused: `strconv.ParseInt: parsing "08": invalid syntax` | `zero-8`, `minus-zero-8` |
| `0189` | refused: `illegal octal number` | `zero-9-digits` |
| `0x65`, `0X65`, `0xfF`, `-0x65` | hexadecimal integer; `0x`, `0xg`: `illegal hexadecimal number` | `hex-upper`, `hex-letters`, `minus-hex`, `hex-empty`, `hex-bad` |
| with `.` or an exponent: `1.5`, `.5`, `5.`, `5.e1`, `1e3`, `1E3`, `1e+3`, `1e-3`, `1.5e3`, `0101.5`, `01e2`, `09.5`, `09e1` | decimal float, a first `0` does not matter | `dot-first`, `dot-last`, `dot-last-exp`, `exp-upper`, `exp-plus`, `exp-minus`, `exp-float`, `zero-float`, `exp-zero-first`, `zero-9-float`, `zero-9-exp` |
| `1e`, `1e+` | refused: `strconv.ParseFloat: parsing "1e\n": invalid syntax` (with the character that follows) | `exp-empty`, `exp-plus-empty` |
| integer outside -2^63 to 2^63-1 | refused: `strconv.ParseInt: parsing "9223372036854775808": value out of range` | `int64-max`, `int64-min` accepted; `int64-over`, `int64-under`, `uint64-over` refused |
| `1e400` | refused: `strconv.ParseFloat: parsing "1e400": value out of range` | `float-huge`, `num-float-huge` |
| `-.5`, `--1`, `-`, `-a`, `.` alone | refused: `Unknown token: L:C SUB -` (`PERIOD .`) | `minus-dot-first`, `minus-minus`, `minus-only`, `minus-word`, `dot-only` |
| `1_000`, `0b101`, `0o145`, `101k`, `5s` | the number ends where it no longer fits; the rest is the next name (`_000`, `b101`, ...), which then lacks its `=`: `key '_000' expected start of object ('{') or assignment ('=')` | `underscore`, `binary`, `octal-o`, `suffix`, `dur-bare`, `dur-bare-first`, `glued-string` |
| `1.0.0`, `1 2` | a second number where a name belongs: `expected: IDENT \| STRING \| ASSIGN \| LBRACE got: FLOAT` (`NUMBER`) | `two-dots`, `two-numbers` |

A minus belongs to the number only when a digit follows it directly (a comment between them is refused too, `cmt-in-value-minus`).

#### Which value a key takes

A wrong kind is the decode error of section 3.1, `'<path>' expected type '<type>', got unconvertible type '<kind>'`. The kinds are named `int`, `float64`, `bool`, `string`, `[]interface {}`, `map[string]interface {}`; in a `.json` file every number is `float64`.

| Key | Takes | Refuses |
|---|---|---|
| integer | an integer; a float, cut towards zero (101.5: 101; -101.5: -101; 0.5: 0; `num-int-negative-float`, `num-int-zero-dot`). A float beyond 64 bits gives -9223372036854775808 without an error (`num-int-float-over-int`) | bool, string (`num-int-true`, `mixed-number-string-once`) |
| float (`limits.rpc_rate`) | float and integer, hexadecimal and octal too (`num-float-*`) | string |
| bool | the bare words `true` and `false` | `"true"`, `"1"`, `1`, `0`, `1.0` (decode error); `TRUE`, `True`, `yes`, `on` (`Unknown token: L:C IDENT yes`) (`bool-*`) |
| string | string, heredoc | integer, float, bool (`num-string-*`), an object (`obj-for-scalar`; an integer key: `obj-for-scalar-int`). The values of a string map such as `node_meta` are strings too: `'node_meta[a]' expected type 'string'` (`obj-int-for-map-value`, `obj-bool-for-map-value`) |
| duration (`session_ttl_min`) | a string of numbers with units: `"5s"`, `"1h2m3s"`, `"1.5h"`, `"5us"`, `"-5s"`, `"+5s"`, and `"0"` without one | a number, 0 too (`expected type 'string'`); `""`, `"5"`, `"5 s"`, `"5d"`: a later check without `failed to parse`: `1 error occurred:` and `* session_ttl_min: invalid duration: "5": time: missing unit in duration "5"` (`dur-*`) |
| object | an object; a list of one object | a scalar (`got "string"`), an empty list, a list of two (`got "slice"`), a list in a list (`obj-scalar-for-object`, `lst-object-key-empty`, `lst-object-key-nested`) |
| list of strings | a list | a scalar; an object (`'retry_join[0]' expected type 'string'`) (`lst-object-for-string-list`), an element of another kind (`lst-bool`, `lst-float`, `lst-object`) |
| list of objects | a list; one object, also as attribute (`lst-object-for-list`) | a scalar (`lst-scalar-for-object-list`) |

**A list with one element in place of its element** is accepted for a scalar, an object, a value of a string map and an element of a list: `raft_trailing_logs = [101]`, `leave_on_terminate = [true]`, `session_ttl_min = ["5s"]`, `node_meta = [{ a = ["1"] }]`, `retry_join = [["a"], ["b"]]` (gives `a`, `b`), `services = [[{ name = "a" }]]` (`lst-int-key`, `bool-list`, `dur-list`, `lst-map-key-one`, `lst-map-value-list`, `lst-nested`, `lst-nested-two`, `lst-objects-nested`). A list of none or of two is refused there (`lst-scalar-key-empty`, `lst-map-value-two`, `lst-nested-long`, `lst-nested-one-long`, `lst-nested-mixed`, `lst-nested-empty`, `lst-objects-nested-long`). For a scalar key two levels are accepted, `datacenter = [["dc2"]]`, with one element each (`lst-scalar-key-nested`, `lst-scalar-key-nested-long`); for an element of a list three brackets in all are too many (`lst-nested-three`, `lst-nested-three-long`), as are two for `ports` (`lst-object-key-nested`).

#### Values of a map without a schema

`proxy.config` of a service takes any names and values, and `DebugConfig` shows what the reader made of them (as JSON, which does not tell 5 from 5.0). Cases `opaque-*`.

- Kinds are kept: numbers, bools, strings, objects, lists of mixed kinds; case and spaces of names are kept (`opaque-kinds`, `opaque-scalars`). An empty object, as block or attribute, is `{}`, an empty list `[]`.
- **A list with one element, as the value of a name, becomes the element**: `[1]` is 1, `["x"]` is `"x"`, `[{ a = 1 }]` is `{a: 1}`, `[[1]]` is `[1]`, `[[]]` is `[]`, `[[{ a = 1 }]]` is `[{a: 1}]`. One level is taken off, and lists inside a list stay: `[[1], [2, 3]]` is unchanged (`opaque-lists`, `opaque-kinds`).
- **Repeated names** (as in section 3.1, but nothing refuses the list that comes out): lists append (`[1]` then `[2]`: `[1, 2]`; `[[1]]` then `[2]`: `[[1], 2]`; `[1]` then `[]`: one element, so 1); objects become a list, `{}` too (`{a = 1}` then `{b = 2}`: `[{a: 1}, {b: 2}]`, three likewise); list and object mix when the list comes first or both hold objects (`opaque-twice`, `opaque-dup-lists`, `opaque-dup-three`, `opaque-dup-list-object`).
- Labels: `f "g" { h = 1 }` is `{g: {h: 1}}`. When a labelled block is repeated the inner objects stay in lists of one: `m "n" { o = 1 }` and `m "p" { q = 1 }` give `[{n: [{o: 1}]}, {p: [{q: 1}]}]` (`opaque-objects`, `opaque-label-same-name`, `opaque-dup-three`).
- Two scalars, by the kind of the first:

| First, then second | Result | Cases (`opaque-dup-...`) |
|---|---|---|
| int, int in hexadecimal | 16 for `0x10` | `int-hex` |
| int, string of digits | the integer | `int-string` |
| int, heredoc of digits | refused, `unknown type *ast.LiteralType` | `int-heredoc` |
| string, int | the text of the number as written: `2` gives `"2"`, `0x10` gives `"0x10"` | `string-int`, `string-hex` |
| string, float or bool | refused, `unknown type for string *ast.LiteralType` | `string-float`, `string-bool` |
| string, heredoc; heredoc, string | the later one | `string-heredoc`, `heredoc-string` |
| float, int in hexadecimal | refused, `strconv.ParseFloat: parsing "0x10": invalid syntax` | `float-int-hex` |
| float, string | refused, `unknown type *ast.LiteralType` | `float-string` |
| bool, bool | the later one | `bool-bool` |
| scalar, list; list, scalar; object, scalar; object, list of scalars | refused, with the texts of section 3.1 | `int-list`, `list-int`, `object-int`, `object-list` |
| labelled and not labelled | refused, `At -: ...: map must have string keys` | cases `opaque-label-then-plain`, `opaque-plain-then-label`, `opaque-label-then-attr` |

The path in these messages has an index after every object: `At 9:11: root.service[0].proxy[0].config[0].s: unknown type *ast.LiteralType`.

#### Where the grammar stops, and with which message

An attribute is a name, `=` and a value; a block is a name, labels and `{ ... }`. After either, one comma may follow. A value is a string, heredoc, number, `true`, `false`, list or object. An object holds what a file holds. A list holds values; a comma is needed between two of them, and extra commas do nothing (`lst-comma-first`, `lst-comma-next-line`, `lst-one-line-no-space`, `obj-comma-next-line`, `lst-empty-newline`, `lst-objects-comma-last`, and section 3.1).

| Place | Message | Position | Cases |
|---|---|---|---|
| a name is expected, another token stands there | `expected: IDENT \| STRING \| ASSIGN \| LBRACE got: <KIND>` | the token | `extra-close`, `extra-bracket`, `obj-extra-close`, `obj-extra-close-then`, `obj-close-bracket`, `obj-value-only`, `obj-comma-only`, `obj-comma-double`, `lst-two-close`, `file-list`, `file-json-list`, `file-number`, `file-comma-only`, `file-comma-first` |
| the same, a `{` | `expected: IDENT \| STRING got: LBRACE` | the `{` | `file-braces-text-before` |
| the same, a `=` | `no object keys found!` | the `=` | `file-equals` |
| after a name or label, the end of the text or a `}` | `key '<names as written>' expected start of object ('{') or assignment ('=')` | the end or the `}` | `form-name-only`, `obj-string-only`, `file-string`, `label-no-body` |
| after `=` | `Unknown token: L:C <KIND> <text>`, the position twice | the token | `obj-equals-block`, `file-double-equals`, and section 3.1 |
| after a list element | `error parsing list, expected comma or list end, got: <KIND>` | the token | `lst-close-brace`, `lst-unclosed` (`EOF`), `lst-objects-no-comma` |
| for a list element | `unexpected token while parsing list: <KIND>` | the token | `lst-bare-word`, `lst-minus`, `lst-assign`, `lst-unclosed-comma` (`EOF`) |
| an object without its `}` | `object expected closing RBRACE got: EOF` | behind the end of the text by a few columns (below) | `obj-unclosed`, `obj-unclosed-attr` |
| a character that starts no token | `illegal char` | the character | `obj-semicolon`, `lst-semicolon`, `file-*` above |

The kinds in messages: `IDENT` (bare word), `STRING`, `HEREDOC`, `NUMBER` (integer), `FLOAT`, `BOOL`, `ASSIGN` `=`, `LBRACE`, `RBRACE`, `LBRACK`, `RBRACK`, `COMMA`, `PERIOD`, `ADD` `+`, `SUB` `-`, `EOF`.

**Position.** `At <line>:<column>: `, both from 1. The column counts characters, not bytes: `é日😀` are three (`pos-non-ascii`, against `pos-ascii`), a tab is one (`pos-tab`, `pos-tab-inside`, `pos-type-tab`), a CR is one (`pos-cr`). Lines are counted by LF, also inside comments, heredocs and `${ }` (`pos-after-comment`, `pos-after-heredoc`, `pos-after-string-newline`, `pos-crlf`, `pos-first`, `pos-second-line`). The positions of the errors that belong to a character:

- an escape: the first character that does not fit (`pos-escape`: the `q` of `\q`);
- an unclosed string: the line end or the end of the text that stops it; an unclosed heredoc or comment: the end of the text;
- a bad octal or hexadecimal number: the character after it;
- a duplicate of another kind: the second value (`pos-type-tab`);
- an object without its end: `{ dns = 8601` and a newline gives `2:2`, without the newline 4 columns behind the last character (`obj-unclosed`). *Open*: the rule.

Messages of `strconv`, decode errors and unknown names have no position.

**Which of two errors is reported.** One: the first in the text, for errors of characters and grammar (`pos-two-errors`, `pos-two-errors-kinds`, `pos-lexer-second`, `pos-glued-illegal`). These come before everything that needs the whole text: before a duplicate of mixed kinds above it (`pos-mixed-and-syntax`), an unknown name (`pos-syntax-and-unknown`, `pos-panic-escape-and-unknown`) and a wrong type (`pos-syntax-and-type`). Of two mixed duplicates the first is named (`pos-mixed-twice`). The exception is an unclosed string: when another error of a *character* follows it in the next attribute, that later one is reported (`pos-two-unclosed`: `2:16`; `pos-unclosed-and-illegal`: `2:14`; also `str-newline` and `str-nul`; reading: the closing quote opens a second string there); when a bare word or a bad list follows, the string is (`pos-unclosed-and-bare-word`, `pos-unclosed-and-list`).

**Depth.** 100 and 10,000 nested lists, blocks and objects are read: the only complaint is the unknown name (`nest-lists-100`, `nest-lists-10000`, `nest-blocks-100`, `nest-blocks-10000`, `nest-objects-100`, `nest-objects-10000`). 100,000 of each: `consul validate` was killed at a memory limit of 3 GB after 2 s (ad hoc run, no golden). *Open*: what it needs without a limit.

#### The "braces" form: text of a `.hcl` file or `-hcl` that starts with `{`

It looks like JSON: names in double quotes, `:`, commas, numbers, strings, `true`, `false`, `null`, lists, objects (`braces-objects`, `form-json-text-once`, `file-braces-json-lines`, `braces-string-non-ascii`, `braces-newline-first`, `braces-space-first`, `braces-no-newline`, `file-braces-empty`). HCL inside braces is refused (`file-braces`, `file-braces-comma`, `file-braces-lines`, `file-braces-twice`, `file-braces-text-after`, `file-braces-comma-after`, `file-braces-comment-after`, `file-braces-bad-after`, `file-braces-colon`, `file-braces-unclosed`). The rules for repeated names, one-element lists, kinds and unknown names are those of HCL, with `At -` for the position (`form-json-text`, `form-json-text-list`, `braces-scalar-dup`, `braces-mixed-dup`, `braces-object-list-one`, `braces-upper`, `braces-unknown`, `braces-empty-name`, `braces-nested-lists`). Where it differs from both:

| Text | Result | Cases |
|---|---|---|
| **a comma missing between two members** | accepted without a word; that member and **everything after it is ignored**, up to the end of the text also when it is missing in an inner object | `file-json-no-comma`, `braces-no-comma-nested` |
| a name with no `:`, `{"datacenter" "dc2"}`; no value, `{"datacenter": }` | accepted, sets nothing | `braces-no-colon`, `braces-no-value` |
| the last `}` missing | accepted, the members before it count | `braces-unclosed` |
| **anything after the closing `}`** | ignored, also a second object or characters that are otherwise refused | `file-json-text-after`, `braces-text-after-illegal`, `braces-second-object`, `braces-close-twice` |
| a comma after the last member or element; no comma between two elements of a list | accepted | `file-braces-json-lines`, `braces-comma-list-last`, `braces-no-comma-list` |
| two commas, a comma first, an object as member | `expected: STRING got: COMMA` (`LBRACE`) | `braces-comma-double`, `braces-comma-first`, `file-braces-nested` |
| **`null`** | the empty string: `datacenter cannot be empty`; for another kind a decode error with `string`; in a list `unexpected token while parsing list: NULL` | `file-json-null`, `braces-null-last`, `braces-null-int`, `braces-null-list`, `braces-null-object`, `braces-null-in-list` |
| comments | refused: `1:22: illegal char: /` (`#`) | `file-json-comment`, `braces-hash-comment` |
| numbers | `-5`, `1e3`, `101.5` as in HCL, `01.5` is accepted; `0145`: `numbers cannot start with 0`; `0x65`, `+1`: `illegal char`; the 64-bit limit is that of HCL | `braces-minus`, `braces-exp`, `braces-float`, `file-json-true`, `braces-zero-first-float`, `braces-octal`, `braces-hex`, `braces-plus`, `braces-int64-over` |
| escapes | those of HCL, `\x41` and `\a` too, and **not `\/`** | `braces-string-escapes`, `braces-string-x`, `braces-string-a`, `file-json-escape` |
| `\ud83d\ude00` | **panic**, exit code 2 | `braces-string-surrogate` |
| `${` | no effect: a `"` ends the string, an open `${` is fine, escapes inside are replaced | `file-braces-interp`, `braces-string-dollar`, `braces-string-dollar-open`, `braces-string-dollar-escape` |
| a line break in a string | `illegal char` | `braces-string-newline` |
| bare words other than `true`, `false`, `null` | `illegal char` | `braces-bare-word`, `braces-true-upper` |

Positions here are written `<line>:<column>: ` without `At`. For a character that starts nothing the message names it and points to it (`3:17: illegal char: ;`, `braces-position`, `braces-position-second`, `braces-equals`); for a bare word the message is `illegal char` alone and points to its last character (`1:12` for `{ datacenter =`). Errors of the grammar have no position (`expected: STRING got: COMMA`, `braces-unclosed-list`: `unexpected token while parsing list: EOF`).

#### JSON files

Read as strict JSON: comments, a trailing comma, a second value and text after the end are refused (`json-file-comment`, `json-comma-last`, `json-file-two`: `invalid character '{' after top-level value`, `json-file-text-after`), as is HCL text (`json-file-hcl`) and a byte order mark (`json-file-bom`: `invalid character 'ï' looking for beginning of value`). Further:

- An **empty file** (0 bytes) is accepted and sets nothing; one with white space alone is refused, `unexpected end of JSON input`; `{}` and `null` are accepted; a list is not: `json: cannot unmarshal array into Go value of type map[string]interface {}` (`json-file-empty`, `json-file-whitespace`, `json-file-object-empty`, `json-file-null`, `json-file-list`).
- Strings: the JSON escapes, surrogate pairs read as one character, a lone surrogate and a byte that is not UTF-8 become U+FFFD; `\x41` and a line break are refused (`json-string-escapes-all`, `json-string-invalid-utf8`, `json-string-bad-escape`, `json-string-newline`). CRLF is fine (`json-file-crlf`).
- Numbers are floats: 9007199254740993 becomes 9007199254740992 (exact in HCL, `num-large-int`), 9223372036854775808 for an integer key becomes -9223372036854775808 without an error (`json-num-large-int`, `json-num-int64-over`, `json-num-exp`). Kinds are as strict as in HCL (`json-bool-one`, `json-bool-string`, `json-int-string`, `json-num-string`, `json-dur-int`).
- Depth: 9,999 lists inside the top object are read, 10,000 refused: `invalid character '[' exceeded max depth` (`json-nest-lists-100`, `json-nest-lists-9999`, `json-nest-lists-10000`).

#### Two files, or two `-hcl`

The rules of section 9.4 hold for two `-hcl` fragments as for two `-config-file`, with the same results. Cases `two-*` are directories with `1.hcl` and `2.hcl`.

| Repeated in the second | Result | Cases |
|---|---|---|
| scalar | the second; `""` too (`datacenter cannot be empty`) | `two-scalar`, `two-scalar-empty-last` |
| list, `services` | appended; an empty list removes nothing | `two-list`, `two-list-empty-last`, `two-services` |
| object, map | merged key by key, the second wins | `two-ports`, `two-ports-same`, `two-meta`, `two-tls`, `two-ca-config` |
| `service { }` | both are registered, also with the same name | `two-service`, `two-service-same-name` |

Each source is checked by itself, so a wrong kind in the first is refused although the second would be good (`two-scalar-list`). The first source with an error is the only one reported. The second fragment is named `flags-1.hcl`, the first `flags-0.hcl`; a file is named by its path (`two-bad-second-syntax`, `two-bad-second-key`, `two-bad-second-type`, `two-bad-both`, `two-bad-first-syntax`).

## 4. Keys used by the reference and capture configs

Used in: `devenv/reference/server.hcl`, `client.hcl`, `fixtures/wire/capture/server.hcl`, `client.hcl`.

| Key | Type | Default | Reloadable | Notes |
|---|---|---|---|---|
| `datacenter` | string | `dc1` | not stated | DNS label (RFC 1035). Used: `unsu-ref`. |
| `data_dir` | string (path) | none; required (observed) | not stated | Must persist and support file locking. |
| `server` | bool | `false` (client mode) | not stated | Used: `true` on servers. |
| `bootstrap_expect` | int | none | not stated | Requires server mode. Used: 3 (reference), 1 (capture). Mutually exclusive with `bootstrap` (observed). |
| `bind_addr` | address or go-sockaddr template | `0.0.0.0` | not stated | Internal cluster traffic, TCP and UDP. Template must resolve to a single address. |
| `client_addr` | address or template | `127.0.0.1` | not stated | HTTP and DNS (and gRPC) interfaces. Used: `0.0.0.0`. |
| `retry_join` | list of string | none | not stated | IPv4, IPv6 or DNS names, or go-discover strings. Tried in order until one succeeds. `provider=...` (cloud auto-join): `auto-join.md`. |
| `log_level` | string | `info` | yes (docs, general page: reloadable by a config reload; paraphrase) | `trace`, `debug`, `info`, `warn`, `error`. Used: `"INFO"` upper case. Observed: `consul validate` accepts `"INFO"` and also `"bogus"`, so validate does not check the value. At agent start the value is compared without case (`DEBUG`, `Warn`) and an unknown word refuses the start (section 9.8; that message also lists `ERR`, which was not tried as input). |
| `enable_script_checks` | bool | `false` | not stated | Remote-execution risk. Used: `false`. |
| `enable_local_script_checks` | bool | not stated | not stated | Allows script checks only from config files. Used: `false`. |
| `ports.grpc` | int | `-1` (disabled); 8502 in `-dev` | not stated | Used: 8502 in `reference/client.hcl`. |
| service JSON (`service.json`) | object | | service definitions: yes | See section 6. Keys `ID`, `Name`, `Tags`, `Port`, `Meta`, `Check` are PascalCase here because the file is an HTTP API body, not a config file. |

## 5. Blocks named by spec 03 section 6

### 5.1 General, node, join, bootstrap, log

| Key | Type | Default | Reloadable | Notes |
|---|---|---|---|---|
| `node_name` | string | hostname | not stated | No whitespace or quotes. |
| `node_id` | string (36 chars) | generated, persisted | not stated | |
| `node_meta` (flag `-node-meta key:value`, repeatable) | map of strings | none | yes (docs list node metadata as reloadable; paraphrase) | Limited, below. |
| `tagged_addresses` | map of strings | none | not stated | Not limited, below. |
| `disable_host_node_id` | bool | `false` | not stated | |
| `primary_datacenter` | string | not stated | not stated | Required to enable ACLs. |
| `domain` | string | `consul.` | not stated | |
| `alt_domain` | string | unset | not stated | |
| `advertise_addr` (`_ipv4`, `_ipv6`, `_wan`, `_wan_ipv4`, `_wan_ipv6`) | address or template | bind address | not stated | |
| `advertise_reconnect_timeout` | duration | not stated | not stated | Clients only. |
| `retry_interval` | duration | `30s` | not stated | |
| `retry_max` | int | `0` (infinite) | not stated | Exit code 1 after exhausting. |
| `retry_join_wan`, `retry_interval_wan` | list, duration | none, `30s` | not stated | |
| `rejoin_after_leave` | bool | `false` | not stated | |
| `bootstrap` | bool | not stated | not stated | |
| `autopilot.cleanup_dead_servers` | bool | `true` | not stated | Applied at bootstrap only. |
| `autopilot.last_contact_threshold` | duration | `200ms` | not stated | |
| `autopilot.max_trailing_logs` | int | `250` | not stated | |
| `autopilot.min_quorum` | int | 0 | not stated | 0 is the recorded `MinQuorum` of `GET /v1/operator/autopilot/configuration` (`fixtures/api/recorded/operator-autopilot.json`, `http-api.md` section 7.4; the `DebugConfig` golden agrees) |
| `autopilot.server_stabilization_time` | duration | `10s` | not stated | |
| `encrypt` | string (base64, 32 bytes per docs; 16, 24 or 32 observed) | none | not stated | Persisted after first start; later values ignored. Where and how: section 9.6. |
| `encrypt_verify_incoming`, `encrypt_verify_outgoing` | bool | `true` | not stated | |
| `log_file`, `log_rotate_duration` (`24h`), `log_rotate_bytes`, `log_rotate_max_files` (`0`), `log_json` (`false`), `enable_syslog`, `syslog_facility` (`LOCAL0`) | mixed | as noted | no, observed for `log_file`, `log_rotate_bytes`, `log_json` | names, turning over, faults: `agent-operations.md` 12 |
| `check_output_max_size` | int | `4096` | no, observed; `discard_check_output` is | 0 and negative do not start: `agent-operations.md` 14 |
| `disable_update_check` | bool | not stated | not stated | |
| `version` | string | not stated | not stated | In every config file of the Go `api` suite, which Consul starts with (`agent.md` §13.1). |
| `peering.enabled` | bool | not stated | not stated | As `version` (`agent.md` §13.1). |
| `enable_debug` | bool | `false` | no (docs: restart required) | |
| `watches` | list of objects | none | yes (docs) | See section 6. |

**`node_meta` out of bounds stops the agent** (observed, item `w22` of `fixtures/api/server-agent/`, `logs/w22-*.txt`). The exit code is 1 and the one line below is the whole output, before any log line. A file and the flag give the same, a server and a client agent too. The texts are the REASONs of a service's `Meta` (`http-api.md` 4.3.1) after `==> node_meta invalid: `:

| `node_meta` | Accepted | Refused with |
|---|---|---|
| Pairs, of file and flag together | 64 | 65: `Node metadata cannot contain more than 64 key/value pairs` |
| Key length | 128 bytes | 129: `Couldn't load metadata pair ('<key>', 'v'): Key is too long (limit: 128 characters)` |
| Value length, in UTF-8 bytes (256 `é` accepted, 257 refused) | 512, also `""` | 513: `Couldn't load metadata pair ('k', '<value>'): Value is too long (limit: 512 characters)` |
| Key empty (`-node-meta=:v` too) | | `Couldn't load metadata pair ('', 'v'): Key cannot be blank` |
| Key characters | `a_b-C` | `a.b`, `a b`, `é`: `Couldn't load metadata pair ('a.b', 'v'): Key contains invalid characters` |
| Key prefix | `Consul-x`, `rfc1035-x` | `consul-x`, `consul-version`, `consul-network-segment`: `Couldn't load metadata pair ('consul-x', 'v'): Key prefix 'consul-' is reserved for internal use` |

- With 65 pairs and a bad key the number is named.
- So an agent never runs with more than the limits. With 64 pairs the catalog has all 64 as configured, and `consul-network-segment` and `consul-version`, which the agent adds and which do not count.
- `-node-meta=k` and `k:` give `k` an empty value; `k:a:b` gives `a:b`. A flag replaces the pair of the same key in a file, which then counts once.
- *Not recorded:* a reload with bad `node_meta`.

**`tagged_addresses`** (same item) has no limit that was found, and nothing in it is checked. Accepted and in the catalog as configured: an unknown name (`x`), a value that is no address, an empty name, an empty value, the names `a.b`, `a b` and `consul-x`, 1000 names, a name and a value of 10,000 bytes. **`lan`, `wan`, `lan_ipv4` and `wan_ipv4` are ignored without an effect on the catalog**: it shows the agent's own four, whatever was configured (`lan` = `nope` starts too). `Address` of the node stays as it was.

### 5.2 `ports` and `addresses`

| Key | Type | Default | Reloadable |
|---|---|---|---|
| `ports.dns` | int | 8600 (TCP and UDP) | not stated |
| `ports.http` | int | 8500 | not stated |
| `ports.https` | int | -1 (disabled) | not stated |
| `ports.grpc` | int | -1; 8502 in `-dev` | not stated |
| `ports.grpc_tls` | int | 8503 on servers; clients not stated | not stated |
| `ports.serf_lan` | int | 8301 | not stated |
| `ports.serf_wan` | int | 8302 | not stated |
| `ports.server` | int | 8300 (observed `ServerPort`); must be greater than zero on a server (section 9.2) | not stated |
| `ports.sidecar_min_port` / `sidecar_max_port` | int | 21000 / 21255 | not stated |
| `ports.expose_min_port` / `expose_max_port` | int | 21500 / 21755 | not stated |
| `addresses.dns`, `.http`, `.https`, `.grpc`, `.grpc_tls` | address list or template | `client_addr` | not stated |

**Observed for HTTP** (M5 task 1, `fixtures/api/server-agent/logs/f20-*.txt`; one server, 2.1.1):

| Setting | Result |
|---|---|
| `client_addr = "A B"`, `addresses.http = "A B"` | listens on both. Separated by spaces; extra spaces are ignored; a comma is not a separator (`client_addr: invalid ip address: A,B`). |
| `addresses.http = ""` | as if absent: `client_addr` |
| `client_addr = ""` | starts and listens nowhere: no HTTP, no DNS |
| `client_addr = "0.0.0.0"`, `addresses.http = "::"` or `"[::]"` | one listener on `[::]:8500`, for IPv4 too |
| `addresses.http = "::1"` | listens on `[::1]:8500` |
| `addresses.http = "[::1]"`, `client_addr = "[::1]"` | exit 1 `addresses.http: invalid ip address: [::1]`. `[::]` is accepted (above). |
| a list with one entry (`["127.0.0.1"]`), either key, in HCL | taken as that one string |
| a list with two entries or none | exit 1 `failed to parse <file>: decoding failed due to the following error(s):`, then `'addresses.http' expected type 'string', got unconvertible type '[]interface {}'` |
| `client_addr = "0.0.0.0 ::"` | exit 1 (both are the same port) |
| the same address twice | exit 1 `HTTP address A:8500 already configured for HTTP` |
| an address the host does not have | exit 1 `listen tcp 192.0.2.9:8500: bind: cannot assign requested address` |
| not an address (`x`, a path without `unix://`) | exit 1 `addresses.http: invalid ip address: x` |
| `unix:///path/http.sock`, alone or beside an address | listens on the socket, mode `srwxr-xr-x`, owner the agent's user |
| `client_addr = "{{ GetInterfaceIP \"eth0\" }}"` | the template is evaluated |
| `ports.http = -1` or `0` | HTTP off; so are `ports.https = -1` and `0` |
| `ports.http = 70000` | exit 1 `ports.http: invalid port: 70000` |
| `ports.http = 8600` | exit 1 `HTTP address 0.0.0.0:8600 already configured for DNS` |

`ports.https` without a certificate, and the `tls.https` keys: `http-api.md` 9.9.

### 5.3 `acl`

| Key | Type | Default | Reloadable |
|---|---|---|---|
| `acl.enabled` | bool | not stated | not stated |
| `acl.default_policy` | string `allow`/`deny` | `allow` | not stated |
| `acl.down_policy` | string | `extend-cache` | not stated |
| `acl.policy_ttl`, `role_ttl`, `token_ttl` | duration | 30s | not stated |
| `acl.enable_key_list_policy` | bool | `false` | not stated |
| `acl.enable_token_replication` | bool | not stated | not stated |
| `acl.enable_token_persistence` | bool | not stated | not stated |
| `acl.tokens.initial_management` | string | none | not stated (docs list ACL tokens as reloadable; paraphrase) |
| `acl.tokens.default`, `.agent`, `.agent_recovery`, `.config_file_service_registration`, `.dns`, `.replication` | string | `agent` and `dns` fall back to `default`; others none | token set: yes (docs) |
| `acl.tokens.master`, `.agent_master` | string | none | deprecated aliases (since 1.11) |

### 5.4 `tls`

`tls.defaults`, `tls.internal_rpc`, `tls.https`, `tls.grpc` each take: `ca_file`, `ca_path`, `cert_file`, `key_file` (paths), `tls_min_version` (default `TLSv1_2`), `tls_cipher_suites`, `tls_ecdh_curves`, `verify_incoming` (default `false`). `verify_outgoing` is valid in `defaults`, `https`, `internal_rpc`; `verify_server_hostname` in `defaults` and `internal_rpc`. `tls.grpc.use_auto_cert` (bool, `false`). Sub-blocks inherit `defaults`. Top-level `server_name`. Deprecated top-level `ca_file`, `cert_file`, `key_file`, `verify_incoming`, `verify_outgoing`, `verify_server_hostname`, `verify_incoming_rpc`, `verify_incoming_https`, `tls_min_version`, `tls_cipher_suites`, `tls_prefer_server_cipher_suites` map to the blocks; when both are set the block's key wins and the old one gets a warning (tried for `verify_incoming` and `verify_incoming_https`, `http-api.md` 9.9). Reloadable: only the TLS material when TLS is already enabled (section 3); per-key *open*.

### 5.5 `dns_config`

| Key | Type | Default |
|---|---|---|
| `allow_stale` | bool | `true` |
| `max_stale` | duration | `87600h` |
| `node_ttl` | duration | `0s` |
| `service_ttl` | map name to duration (`*` wildcard) | 0 for all |
| `enable_truncate` | bool | `false` (observed) |
| `only_passing` | bool | `false` |
| `recursor_strategy` | string `sequential`/`random` | `sequential` |
| `recursor_timeout` | duration | `2s` |
| `disable_compression` | bool | `false` (observed) |
| `udp_answer_limit` | int | 3 (observed); deprecated since 1.0.7 in favour of `a_record_limit` (docs). Observed: caps the answers of every type to UDP queries without EDNS or with an EDNS size up to 512, never above 8 (`dns.md` 13.1) |
| `a_record_limit` | int | no limit; caps A, AAAA, ANY and TXT (observed) answers on both UDP and TCP, shuffled first; does not apply to SRV |
| `enable_additional_node_meta_txt` | bool | `true` |
| `soa.expire` / `refresh` / `retry` / `min_ttl` | int seconds | 86400 / 3600 / 600 / 0 |
| `use_cache`, `cache_max_age` | bool, duration | `false`, `0s` (observed) |
| `prefer_namespace` | bool | `false` (Enterprise, deprecated) |
| top-level `recursors` | list | none |

*Observed*: the `DNS*` fields of `DebugConfig` of an agent that sets none of these keys (`fixtures/config/golden/server.json`). What the keys do: `dns.md` sections 11 and 13 to 20.

Reloadable: not stated for any (*open*).

### 5.6 `connect`, `ui_config`, `auto_encrypt`, `auto_config`, `telemetry`

| Key | Type | Default | Notes |
|---|---|---|---|
| `connect.enabled` | bool | `true` | Forced true by `auto_config.enabled` or `auto_encrypt.allow_tls`. |
| `connect.enable_mesh_gateway_wan_federation` | bool | `false` | |
| `connect.ca_provider` | string `consul`/`vault`/`aws-pca` | not stated | Bootstrap only. |
| `connect.ca_config.leaf_cert_ttl` | duration | `72h` | 1h to 1 year. |
| `connect.ca_config.intermediate_cert_ttl` | duration | `8760h` | At least 3x leaf. |
| `connect.ca_config.root_cert_ttl` | duration | `87600h` | |
| `connect.ca_config.private_key_type` / `private_key_bits` | string / int | `ec` / not stated | |
| `connect.ca_config.csr_max_per_second` / `csr_max_concurrent` | int | 50 / 0 | |
| `connect.ca_config.*` (provider-specific: Vault `address`, `token`, `root_pki_path`, `intermediate_pki_path`, `auth_method.*`, TLS keys; Consul `private_key`, `root_cert`; AWS `existing_arn`) | | | *open* in detail |
| `ui_config.enabled` | bool | `false` (`true` with `-dev`) | `-ui` |
| `ui_config.dir`, `.content_path` (`/ui/`) | string | built-in | |
| `ui_config.metrics_provider`, `.metrics_provider_files`, `.metrics_provider_options_json`, `.metrics_proxy.{base_url,path_allowlist,add_headers}`, `.dashboard_url_templates.service` | mixed | proxy allowlist `/api/v1/query_range`, `/api/v1/query` | |
| `auto_encrypt.allow_tls` / `.tls` | bool | `false` / `false` | `tls` conflicts with `auto_config`. |
| `auto_encrypt.dns_san`, `.ip_san` | list | `[]` | |
| `auto_config.enabled` | bool | `false` | |
| `auto_config.intro_token`, `.intro_token_file` | string | `""` | Env `CONSUL_INTRO_TOKEN` overrides. |
| `auto_config.server_addresses`, `.dns_sans`, `.ip_sans` | list | `[]` | |
| `auto_config.authorization.enabled` | bool | `false` | |
| `auto_config.authorization.static.*` | JWT-validation keys: `jwt_validation_pub_keys`, `oidc_discovery_url`, `oidc_discovery_ca_cert`, `jwks_url`, `jwks_ca_cert`, `claim_mappings`, `list_claim_mappings`, `jwt_supported_algs` (`["RS256"]`), `bound_audiences`, `bound_issuer`, `expiration_leeway`, `not_before_leeway`, `clock_skew_leeway`, `claim_assertions` | exactly one key source required |
| `telemetry.*` | `metrics_prefix` (`consul`), `prometheus_retention_time` (`0s`; >0 enables), `disable_hostname` (`false`), `enable_host_metrics` (`false`), `filter_default` (`true`), `prefix_filter` (list of `+`/`-`), `statsd_address`, `statsite_address`, `dogstatsd_addr`, `dogstatsd_tags`, `disable_per_tenancy_usage_metrics`, `circonus_*` (many), `certificate.{enabled,cache_duration,critical_threshold_days,warning_threshold_days,info_threshold_days,exclude_auto_renewable}` | prefix filter reloadable (docs) |

### 5.7 `limits` and `performance`

| Key | Type | Default |
|---|---|---|
| `limits.http_max_conns_per_client` | int | 200 (reloadable, docs); what the 201st gets: `http-api.md` 9.8 |
| `limits.http_max_request_body_size` | int bytes | 524288 (observed: `consul validate` accepts it, `DebugConfig` `HTTPMaxRequestBodySize`; effect: `http-api.md` 9.14) |
| `limits.https_handshake_timeout` | duration | 5s (docs). **Observed: no effect.** A stalled handshake ends after 10 s, also with `"2s"` (`http-api.md` 9.7). |
| `limits.rpc_handshake_timeout` | duration | 5s |
| `limits.rpc_client_timeout` | duration | 60s |
| `limits.rpc_max_conns_per_client` | int | 100 |
| `limits.rpc_rate` | number | infinite |
| `limits.rpc_max_burst` | int | 1000 |
| `limits.request_limits.mode` / `read_rate` / `write_rate` | string / int / int | `disabled` / -1 / -1 |
| `limits.kv_max_value_size`, `limits.txn_max_req_len` | int bytes | 512 KB |
| `performance.leave_drain_time` | duration | 5s |
| `performance.raft_multiplier` | int 1 to 10 (observed; docs say 0 selects the default) | behaves as 5; timings in section 9.7 |
| `performance.rpc_hold_timeout` | duration | 7s |
| `performance.grpc_keepalive_interval` / `_timeout` | duration | 30s / 20s |
| `performance.enable_xds_load_balancing` | bool | `false` |

RPC rate limits are reloadable (docs); the rest *open*.

### 5.8 `http_config`

Observed on 2.1.1 (`consul validate`, start-up and `DebugConfig`; `fixtures/api/server-agent/logs/f20-*.txt`, `f10-*.txt`). What each key does: `http-api.md` 9.12.

| Key | Type | Default | Refused |
|---|---|---|---|
| `block_endpoints` | list of strings | empty | a string |
| `allow_write_http_from` (flag `-allow-write-http-from`, repeatable) | list of CIDR | empty: every address may write | a string; an entry without a prefix length (`allow_write_http_from: invalid cidr: 192.0.2.1`) |
| `response_headers` | map of string to string | empty | numbers, bools; a list of more than one string |
| `use_cache` | bool | `true` | other types |
| `max_header_bytes` | int | 0, which means 1 MiB | other types |
| `read_timeout`, `write_timeout` | duration string | observed `15m0s` (docs: 30s) | a number; below `1s` (`http_config.read_timeout: duration '0s' cannot be less than: 1s`) |
| `read_header_timeout` | duration string | observed `10s` | the same |
| `idle_timeout` | duration string | observed `2m0s` | a number; below `10s` |

**`null` in the two lists**, in a `.json` file (item `w21`, `logs/w21-*.txt`, one server per row). "Outside" is a `PUT /v1/kv/a` from 127.0.0.1, "inside" one from an address in 10.0.0.0/8:

| `allow_write_http_from` | Result |
|---|---|
| `null`, `[]`, and `"http_config": null` or `{}` | starts; everybody may write |
| `[null]`, `["10.0.0.0/8", null]`, `[null, "10.0.0.0/8"]`, `[""]` | **does not start**, exit code 1: `1 error occurred:`, then `* allow_write_http_from: invalid cidr: ` with nothing after it |
| `["10.0.0.0/8"]` (control) | starts; outside 403 `Access is restricted`, inside 200 |

| `block_endpoints` | Result |
|---|---|
| `null`, `[]`, and `"http_config": null` or `{}` | starts; nothing blocked |
| **`[null]`, `["/v1/kv/", null]`, `[""]`** | starts; **403 `Endpoint is blocked by agent configuration` for all that was asked**: `/v1/kv/a` (`GET`, `PUT`), `/v1/status/leader`, `/v1/agent/self` |
| `["/v1/kv/"]` (control) | `/v1/kv/a` 403, `/v1/status/leader` 200 |

In a `.hcl` file every `null` is refused at the start, exit code 1, with the messages of 3.1: `At 1:39: Unknown token: 1:39 IDENT null` for the whole value (`http_config = null` too), `At 1:40: unexpected token while parsing list: IDENT` in a list.

Any other key is `invalid config key http_config.<name>`. `allow_write_http_from` at the top level is an invalid key too; the cap on request bodies is under `limits` (5.7).

In unsu the first three keys have an effect (`docs/operating.md`); the others are accepted and named in the log at the start as ignored.

## 6. `service`/`services`, `check`/`checks`, `watches`

- `service { }` registers one service; `services [ ]` several (config files only, not the HTTP API). `check { }` is one check inside a service; `checks [ ]` several. Service and check definitions are reloadable (docs). Config-file registration needs `acl.tokens.config_file_service_registration` or the definition's `token` when ACLs are on.
- Service fields (docs): `name` (required), `id` (default name), `address` (default node IP), `port`, `ports` (list of `name`/`port`/`default`), `tags`, `meta` (max 64 pairs, key 128, value 512 chars), `tagged_addresses`, `socket_path`, `enable_tag_override` (`false`), `checks`, `kind`, `proxy`, `connect` (`native` `false`, `sidecar_service`), `weights` (`passing 1`, `warning 1`), `token`, Enterprise `namespace`, `locality`. `ai` is documented as Enterprise and feature-gated.
- Check fields (docs): `id`, `name`, `ttl`, `http`, `tcp`, `grpc`, `args` (needs script checks), `interval`, `timeout` (30s script; 10s HTTP/TCP/UDP/gRPC/H2ping), `status` (default `critical`), `notes`, `service_id`. `deregister_critical_service_after`, `success_before_passing`, `failures_before_critical`, `method`, `header`, `tls_skip_verify` and the remaining fields: *open* (formal page https://developer.hashicorp.com/consul/docs/reference/service/health-check not fetched).
- `watches` (docs): list; each has `type` (`key`, `keyprefix`, `services`, `nodes`, `service`, `checks`, `event`), `args`, `handler_type` (`script`/`http`), `handler` (deprecated), `datacenter`, `token`, type fields (`key`; `prefix`; `service` plus `tag`, `passingonly`; `service` or `state`; `name`), `http_handler_config.{path,method(POST),header,timeout,tls_skip_verify}`. Reloadable (docs). **Observed (F1):** what a handler gets, when it runs and which definitions are refused: `events.md` 3.

## 7. How to reproduce the observed rows

Each file is written into a directory `<dir>` and run as `podman run --rm -v <dir>:/cfg:ro,Z docker.io/hashicorp/consul:2.1.1@sha256:a88c5e1c766c8060c70310127b045ab9073b97e7bbeb81da63906c8e23738e04 validate /cfg/<file>` (a directory path or `-config-format=hcl` is added where noted).

| File (contents) | Command tail | Result |
|---|---|---|
| `a.hcl`: `datacenter="a"`, `data_dir="/tmp/x"`, `retry_join=["x"]`, `ports { grpc = 1 }`, and a line `tags=["p"]` | `validate /cfg/a.hcl` | `invalid config key tags` |
| `b.json`: `{"datacenter":"b","retry_join":["y"],"ports":{"dns":2},"bogus_key":1}` | `validate /cfg/b.json` | `invalid config key bogus_key` |
| `bad.hcl`: `ports { dns = "x" }` | `validate /cfg/bad.hcl` | decode error for `ports.dns` |
| `e.json`: `{"server":true,"bootstrap_expect":2}` | `validate /cfg/e.json` | `data_dir cannot be empty` |
| `g/a.hcl` (a.hcl without the `tags` line), `g/b.json`: `{"datacenter":"b","ports":{"dns":2},"retry_join":["y"]}`, `g/note.txt`: `x` | `validate /cfg/g` | valid; `.txt` skipped message |
| `noext` (copy of a.hcl without `tags`) | `validate /cfg/noext`; then `validate -config-format=hcl /cfg/noext` | unknown-extension error; then valid |
| `bad2.hcl`: `datacenter = ` | `validate /cfg/bad2.hcl` | `data_dir cannot be empty` |
| `dup.hcl`: `server=true`, `bootstrap_expect=3`, `data_dir="/x"`, `bootstrap_expect=1` (one per line) | `validate /cfg/dup.hcl` | valid; warning `BootstrapExpect is set to 1` |
| sections 3.1, 3.2 | `fixtures/config/hcl1/record.sh [OUTDIR]` (one container with `--network none`; two runs, `diff -r` empty) | `fixtures/config/hcl1/golden/` |
| `s.json`: `{"data_dir":"/x","services":[{"name":"a","check":{"ttl":"10s"}}],"service":{"name":"b"}}` | `validate /cfg/s.json` | valid |
| `be.json`: `{"data_dir":"/x","server":true,"bootstrap_expect":2,"retry_join":["a"]}` | `validate /cfg/be.json` | valid; no-failure-tolerance warning |
| `bb.json`: `{"data_dir":"/x","server":true,"bootstrap":true,"bootstrap_expect":3}` | `validate /cfg/bb.json` | mutual-exclusion error |
| `cc.json`: `{"data_dir":"/x","DataCenter":"q","retry-join":["a"]}` | `validate /cfg/cc.json` | `invalid config key retry-join` only |
| `ll.json`: `{"data_dir":"/x","log_level":"INFO"}` and `llb.json` with `"bogus"` | `validate /cfg/ll.json` | both valid |

## 8. Open items

- *Closed by M5 task 1:* the type, place and effect of `http_config.*`, lists and templates in `client_addr` and `addresses.http`, the key of the body cap (5.2, 5.7, 5.8). Templates other than `GetInterfaceIP` were not run.
- Per-key reloadability beyond the docs list in section 3.
- Merge semantics across files are answered for the keys tested in section 9.4; the remaining keys are *open*.
- Whether warnings versus errors differ by unknown key (observed: errors, at the top level, in a block (section 9.8) and in `-hcl` (section 3.1)).
- Section 3.1, not tried: repeated objects under keys other than those listed; what `watches` holds is not visible, `DebugConfig` shows each entry as `{}` (the number of entries is the evidence).
- Section 3.2, not settled: whether `\xe9` in a string is kept as a byte or becomes U+FFFD; the rule for the column of an object without its `}`; whether more characters than U+E123 are reserved (five private-use ones tried); the exact Unicode classes behind "letter" and "digit" in names; what `=` followed only by a comment gives; nesting beyond 10,000 without a memory limit; the braces form with invalid UTF-8, NUL, a byte order mark or a lone CR; `-config-format` that contradicts the content; whether `DebugConfig` hides a difference between an integer and a float value in `proxy.config`.
- Enterprise-only keys, including `acl.tokens.managed_service_provider`, `autopilot.redundancy_zone_tag`, `autopilot.disable_upgrade_migration`, `autopilot.upgrade_version_tag`, `audit.*`, `locality.*`, `prefer_namespace`.
- xDS and global-registry parameter pages (not read), `config_entries`, `enable_central_service_config`, and all Enterprise-only keys. The gossip, raft, serf and encryption pages were read for the server subset (section 9); the gossip tuning keys (`gossip_lan.*`, `gossip_wan.*`) are only compared with `DebugConfig` there.
- go-sockaddr template functions and the in-house evaluator specification.

## 9. Server agent subset (M4a task 2)

Everything here is docs plus the black-box image of section 1; each row says which. Recorded by `fixtures/config/record.sh` into `fixtures/config/golden/` (section 10). "DebugConfig" is `DebugConfig` of `GET /v1/agent/self`, whose secrets are `"hidden"`; the golden files hold the raw JSON (`dev.json`, `server.json`) or chosen fields (`CASE.fields`).

### 9.1 Sources added for this section

| Source | Licence | Used for |
|---|---|---|
| https://developer.hashicorp.com/consul/docs/reference/agent/configuration-file/{raft,general,encryption,address,bootstrap,join,node,serf,gossip,dns} and https://developer.hashicorp.com/consul/commands/agent, read 2026-12-21 (v2.1.x). The pages were read through a summarising fetch tool; wording below is paraphrase throughout (no exact page text was confirmed) | public documentation | documented defaults, constraints and reloadability |
| `consul agent -h` of the pinned image (`fixtures/cli/golden/help-agent.stdout`, identical to a fresh run) | black box (CR-2) | flag names and help text |
| `consul validate` and `consul agent` runs of the pinned image in `--network none` containers, and one server on a private `--internal` network, as `fixtures/config/record.sh` | black box (CR-2) | validation texts, `DebugConfig`, files in the data directory |
| `docs/protocol/licenses.md` | project | Licence rules; no 2.x source and no 1.16.1 source was opened for this section |
| Black-box runs of 2.1.1, M4d task 1, 2026-12-23: `fixtures/server/m4d/` (`run.sh` drives them; `m4d_probe.py` on top of `rpc_probe.py` and `m4c_probe.py`; the `mimic/` program, a `kiyome-gossip` pool; output in `logs/`; `PROVENANCE`). Three podman `--internal` networks `10.89.250.0/24`, `10.89.251.0/24`, `10.89.252.0/24`, static addresses, nothing published | observed | Sections 9.9 and 9.10 |

No release notes or changelogs were read. Where docs and observation differ, both are listed (section 9.3); the observation is what the pinned image does.

### 9.2 Keys

"Observed default" is the `DebugConfig` field of a server started without the key (`golden/leave-defaults.fields`, `server.json`). "Validation" gives the exact text of `consul validate` (`golden/validate-NAME.stdout`) or of the failing start (`golden/CASE.log`).

| Key | Type | Docs default | Observed default | Validation (observed) | Reloadable |
|---|---|---|---|---|---|
| `raft_protocol` (flag `-raft-protocol`) | int | not stated; the raft page calls it equivalent to the `-raft-protocol` flag (paraphrase) | `RaftProtocol` 3 | 3 valid, also on a client; 2 and 4: `raft_protocol version N is not supported by this version of Consul` (validate `rp2`, `rp4`; start `raft-protocol-bad`); string: decode error `'raft_protocol' expected type 'int'` | not stated |
| `raft_snapshot_threshold` | int | 16384 | `RaftSnapshotThreshold` 16384 | string: decode error `expected type 'int'` | yes, `consul reload` or SIGHUP (docs) |
| `raft_snapshot_interval` | duration | `30s` | `RaftSnapshotInterval` `30s` | | yes (docs) |
| `raft_trailing_logs` | int | 10000 | `RaftTrailingLogs` **10240** | | yes (docs) |
| `raft_logstore.backend` | string `boltdb` or `wal` | `wal` | `RaftLogStoreConfig.Backend` `"default"`; a fresh server has `raft/wal/` (section 9.3), one with a `raft/raft.db` goes on with that (`agent.md` 5.6) | `raft_logstore.backend must be one of 'boltdb' or 'wal'` | not stated |
| `raft_logstore.disable_log_cache` | bool | not stated (docs: for performance tests) | `false` | | not stated |
| `raft_logstore.verification.enabled`, `.interval` | bool, duration | no default for `interval`; docs: leader only, recommend 30s to 5m | `false`, `0s`; `enabled = true` without `interval` validates | | not stated |
| `raft_logstore.boltdb.no_freelist_sync` | bool | not stated | `false` | | not stated |
| `raft_logstore.wal.segment_size_mb` | int MB | 64 | `WAL.SegmentSize` 67108864 bytes; `8` gives 8388608 (`raft-set`) | | not stated |
| `raft_logstore.<other>` | | | | `invalid config key raft_logstore.zzz` | |
| `session_ttl_min` | duration | `10s` | `SessionTTLMin` `0s` | `session_ttl_min: invalid duration: "abc": time: invalid duration "abc"`; `-5s` validates | not stated |
| `reconnect_timeout`, `reconnect_timeout_wan` | duration | 72h; docs minimum 8h | `ReconnectTimeoutLAN`, `...WAN` `0s` | `1h` validates and the agent starts (`reconnect-1h`: `1h0m0s`); `8h` and `9h` show as `8h0m0s`, `9h0m0s` | not stated |
| `bind_addr` | address | `0.0.0.0` | | several addresses: `bind_addr cannot contain multiple addresses. Use 'addresses.{dns,http,https}' instead.`; `999.1.1.1`: `bind_addr: invalid ip address: 999.1.1.1` (start `fail-bad-bind`) | not stated |
| `serf_lan`, `serf_wan` (bind addresses only, never advertised: `rpc.md` 9.20; flags `-serf-lan-bind`, `-serf-wan-bind`) | address | follows `bind_addr` | `SerfBindAddrLAN` `tcp://<bind>:8301`, `SerfBindAddrWAN` `tcp://<bind>:8302` | `serf_lan: invalid ip address: nothost.invalid` | not stated |
| `serf_lan_allowed_cidrs`, `serf_wan_allowed_cidrs` | list of CIDR | no default | `[]` | not tested | not stated |
| `advertise_addr`, `advertise_addr_wan` | address or template | the bind address; WAN: `advertise_addr` | with `bind_addr` `0.0.0.0` and one interface: that interface's address (`addr-default`: `127.0.0.1`; reference server: its 10.89.240.x address) | `0.0.0.0`: `Advertise address cannot be 0.0.0.0, :: or [::]` | not stated |
| `ports.server` (`-server-port`), `ports.serf_lan` (`-serf-lan-port`), `ports.serf_wan` (`-serf-wan-port`) | int | 8300, 8301, 8302 | `ServerPort` 8300, `SerfPortLAN` 8301, `SerfPortWAN` 8302 | `ports.server = -1`: `server-port must be greater than zero` | not stated |
| `leave_on_terminate` | bool | server `false` | `LeaveOnTerm` `false` (client: `true`, `golden/client-defaults.fields`) | string: `'leave_on_terminate' expected type 'bool'` | not stated |
| `skip_leave_on_interrupt` | bool | server `true` | `SkipLeaveOnInt` `true` (client: `false`) | | not stated |
| `performance.raft_multiplier` | int | 5 when omitted or 0 | election and heartbeat 5s (section 9.7) | 0, -1, 11: `performance.raft_multiplier cannot be N. Must be between 1 and 10`; 1 to 10 valid | not stated |
| `performance.leave_drain_time` | duration | `5s` | `LeaveDrainTime` `5s` | | not stated |
| `server_rejoin_age_max` | duration | `168h`, minimum `6h` | `ServerRejoinAgeMax` `168h0m0s` | not tested | not stated |
| `rejoin_after_leave` (flag `-rejoin`) | bool | `false` | `false`; what it does: `agent.md` 9.1 | | not stated |
| `retry_join`, `retry_interval`, `retry_max` and the `_wan` forms | list, duration, int | none, `30s`, `0` (infinite) | `RetryJoinLAN` `[]`, `30s`, 0 | `-retry-max=2` with an unreachable address: three joining attempts, then `Retry join failed: error="agent: max join LAN retry exhausted, exiting"`, exit code 1 (`fail-retry-max`) | not stated |
| `bootstrap`, `bootstrap_expect` | bool, int | none | `false`, 0 | `bootstrap_expect cannot be -1. Must be greater than or equal to zero`; on a client: `'bootstrap_expect > 0' requires 'server = true'` and `'bootstrap = true' requires 'server = true'`; both: mutually exclusive (section 3); with `-dev`: `'bootstrap_expect > 0' not allowed in dev mode` | not stated |
| `node_id` | string | generated and persisted | generated (see note) | `abc` validates (no format check by `validate`) | not stated |

Note on `node_id`: `DisableHostNodeID` is `true` in `DebugConfig` of a server (docs default `false`), so an unset ID is random, not host-derived.

| `node_name` | string | hostname | | a name with a space or a dot validates with a warning that it "will not be discoverable via DNS due to invalid characters" | not stated |
| `datacenter` | string | `dc1` | | `datacenter cannot be empty`; `a b`: `datacenter can only contain lowercase alphanumeric, - or _ characters. received: "a b"` | not stated |
| `encrypt` | base64 string | none | `EncryptKey` `"hidden"` | not base64: `encrypt has invalid key: illegal base64 data at input byte 0` (validate and start); 16 bytes validates; start with a 4-byte key: `Failed to configure keyring: Invalid key: key size must be 16, 24 or 32 bytes` | not stated |
| `disable_keyring_file` (flag `-disable-keyring-file`) | bool | `false`; installed keys lost on shutdown | `false` | | not stated |
| `tombstone_gc` | none | | | `invalid config key tombstone_gc`; also `tombstone_ttl` and `kv_tombstone_gc` | |

**Tombstone GC period.** No docs page read names a key for it, and the three names tried above are unknown keys in the pinned image. `DebugConfig` has no tombstone field either. So spec 05 section 3's `tombstone_gc` is not a Consul config key. Whether another name exists cannot be proved by trying names; the period itself is a behaviour for the task 3 facts (*open* here).

### 9.3 Docs and observation differ

| Item | Docs | Observed |
|---|---|---|
| `raft_trailing_logs` default | 10000 | `RaftTrailingLogs` 10240 |
| `raft_logstore.backend` default | `wal` | `DebugConfig` says `"default"`; the data directory of a server with no setting holds `raft/wal/` (`wal-meta.db` and a `.wal` segment) and no `raft.db` |
| `session_ttl_min` default | `10s` | `DebugConfig` `0s`; the HTTP API refuses a TTL below 10s or above 24h, `Invalid Session TTL '9000000000', must be between [10s=24h0m0s]`, and accepts `10s` and `24h` (reference cluster, `PUT /v1/session/create`; not in a golden file). With `session_ttl_min = "11s"` set, `DebugConfig` shows `11s`; the effect on the accepted range was not tested |
| `reconnect_timeout` | default 72h, at least 8h | `DebugConfig` `0s` unset; `1h` is accepted by `validate` and at start |
| `raft_multiplier` 0 | the raft page gives the default 5 when omitted or 0 (paraphrase) | an explicit 0 is refused by `validate` and at start |
| `encrypt` length | 32 bytes | 16, 24 or 32 bytes are accepted at start |
| WAN `gossip_nodes` default | 4 | `GossipWANGossipNodes` 3 on a server (`server.json`) |
| `disable_host_node_id` default | `false` | `DisableHostNodeID` `true` on a server and on the reference client (the client was read ad hoc) |

### 9.4 Merge and precedence (observed)

`golden/prec-*.fields`. Files `cfg/p1.json` (`-config-file`) and `cfg/dir/` (`-config-dir`: `a.json`, `b.json`, `c.hcl`, `d.txt`) differ in `datacenter`, `ports.server`, `retry_join` and `node_meta`.

| Rule | Evidence |
|---|---|
| Files and directories are applied in the order given on the command line; inside a directory, in file-name order; a `.txt` file is skipped with a warning. For a scalar the later value wins | `prec-dir-last`: `datacenter` `hclfile` (from `c.hcl`, after `p1.json`, `a.json`, `b.json`), `ports.server` 9301; `prec-file-last`: `filedc`, 9300 |
| Lists append in load order | `RetryJoinLAN` `[10.0.0.1, 10.0.0.2, 10.0.0.3]` with `p1.json` first, `[10.0.0.2, 10.0.0.3, 10.0.0.1]` with it last |
| Maps and nested blocks merge key by key | `NodeMeta` `{a: 1, b: 2}` from two files; `ports` keys from three sources |
| A command-line flag beats every file, whatever its position on the command line | `prec-all`, `prec-flag-before-file`: `Datacenter` `clidc`, `NodeName` `clinode` |
| A flag list is prepended to the file lists | `RetryJoinLAN` `[10.0.0.9, 10.0.0.1, ...]` |
| Flags that name a map merge with files | `-node-meta=z:1` plus `node_meta` of the file: `{a: 1, z: 1}` |
| `-hcl` beats a flag and a file, whatever the order | `prec-hcl-flag`, `prec-flag-hcl`, `prec-hcl-before-flag`: `hcldc`; `prec-hcl-file-flag`: `NodeName` `hclnode` against flag `flagnode` and file `filenode` |
| The reference compose files list `retry_join` twice | The image's wrapper script adds `-config-dir=/consul/config` (visible in `ps`), which holds `server.hcl`, and the compose command also passes `-config-file=` for the same file, so `RetryJoinLAN` has six entries on the reference servers. `fixtures/config/record.sh` runs with `--entrypoint consul` to avoid it |

The docs state only that command-line arguments take precedence over configuration files (the agent page, section 3) and that `-hcl` is appended to the configuration (paraphrases). The `-hcl` over flag rule is observation only.

### 9.5 What `-dev` sets

`golden/dev.json` (agent `consul agent -dev -node=n1 -node-id=...`, no network) against `golden/server.json` (a server with the reference `server.hcl`, `-data-dir=/tmp/d`, on an internal network at 10.89.241.11). Docs (agent page, paraphrase): dev mode is a development server mode that writes no data to disk.

Fields that differ because of `-dev`, with the server value:

| `DebugConfig` field | `-dev` | Server |
|---|---|---|
| `DevMode` | `true` | `false` |
| `ServerMode` | `true` (no `-server` flag) | `true` |
| `DataDir` | `""` (memory only) | the `-data-dir` |
| `BindAddr`, `AdvertiseAddrLAN`, `AdvertiseAddrWAN`, `ClientAddrs` | `127.0.0.1` | bind and client addresses of the config |
| `GRPCPort` | 8502 (`GRPCAddrs` `tcp://127.0.0.1:8502`) | -1 (`GRPCTLSPort` 8503 in both) |
| `UIConfig.Enabled` | `true` | `false` (`-ui` sets it, `golden/ui-flag.fields`) |
| `EnableDebug` | `true` | `false` |
| `DisableKeyringFile` | `true` | `false` |
| `DisableAnonymousSignature` | `true` | `false` |
| `Logging.LogLevel` | `DEBUG` | `INFO` (config value) |
| `ConsulRaftElectionTimeout`, `...HeartbeatTimeout`, `...LeaderLeaseTimeout` | `52ms`, `35ms`, `20ms` | 5s, 5s, 2.5s (multiplier 5) |
| `ConsulServerHealthInterval`, `ConsulCoordinateUpdatePeriod` | `10ms`, `100ms` | `2s`, `5s` |
| `GossipLANGossipInterval`, `...ProbeInterval`, `...ProbeTimeout`, `...SuspicionMult` | `100ms`, `100ms`, `100ms`, 3 | `200ms`, `1s`, `500ms`, 4 |
| `GossipWANGossipInterval`, `...ProbeInterval`, `...ProbeTimeout`, `...SuspicionMult` | `100ms`, `100ms`, `100ms`, 3 | `500ms`, `5s`, `3s`, 6 |

All other `DebugConfig` fields are equal (42 top-level `DebugConfig` keys differ between `dev.json` and `server.json`; the rest of them differ by the flags and files alone: node, datacenter, `RetryJoinLAN`, `BootstrapExpect`, the address-derived ports and listener lists, `TaggedAddresses`, `PrimaryDatacenter`). `Bootstrap` is `false` in both; the dev agent still elects itself (ad hoc run, not in a golden file: log lines `initial configuration: index=1 servers="[{Suffrage:Voter ID:<node-id> Address:127.0.0.1:8300}]"`, `entering follower state`, `heartbeat timeout reached, starting election`).

`-dev` refusals: `-bootstrap-expect=3`: `'bootstrap_expect > 0' not allowed in dev mode`; `-server=false`: `Failed to start Consul client: Config must provide a DataDir`, exit 1. `-dev -data-dir=/tmp/dd` shows `DataDir` `/tmp/dd` with `DevMode` `true` (ad hoc run, not in a golden file; whether it then writes there is *open*). `-dev` with `-datacenter=x`, `-node`, `-client`, `-bind` takes them (ad hoc).

### 9.6 `encrypt` and the keyring files

`golden/keyring.txt` (test keys made from the fixed text `unsu-test-key-not-a-secret-0000N`). `cfg/validate/enc2.json` also uses a test key (`unsu-test-key-not-a-secret-00003`); its golden is unchanged.

- First start with `-encrypt=K1` writes `<data_dir>/serf/local.keyring` (LAN) and `<data_dir>/serf/remote.keyring` (WAN). Each is a JSON array of the base64 keys, no trailing newline, mode 600; the `serf` directory is mode 700 (`local.snapshot` and `remote.snapshot` are 644).
- A later start with `-encrypt=K2`: warning `keyring doesn't include key provided with -encrypt, using keyring` once for `keyring=LAN` and once for `keyring=WAN`; the files and `consul keyring -list` still show only K1. The start banner prints `Gossip Encryption: true`.
- A later start with no `-encrypt`: the keyring is still loaded (`consul keyring -list` shows K1 for LAN and WAN) although the banner prints `Gossip Encryption: false`. Whether the node then encrypts its gossip is *open* (needs two gossiping nodes; gossip.md section 5 is the place).
- `-disable-keyring-file` with `-encrypt`: no keyring files are written; the key is in use for that run (`keyring -list` shows it; the banner says true) and gone on the next start (docs, encryption page, paraphrase: installed keys are lost on shutdown).
- `encrypt_verify_incoming` and `encrypt_verify_outgoing` default to `true` (docs, and `StaticRuntimeConfig` in `dev.json`).
- Keys never appear in `/v1/agent/self`: `EncryptKey` is `"hidden"`.

### 9.7 `performance.raft_multiplier`

`golden/mult-N.fields`, server with `bootstrap`. Observed: `ConsulRaftElectionTimeout` and `ConsulRaftHeartbeatTimeout` equal N seconds; `ConsulRaftLeaderLeaseTimeout` is N x 500ms; `ConsulServerHealthInterval` stays `2s` and `ConsulCoordinateUpdatePeriod` `5s`.

| `raft_multiplier` | Election and heartbeat timeout | Leader lease timeout |
|---|---|---|
| 1 | 1s | 500ms |
| 2 | 2s | 1s |
| 5 (unset) | 5s | 2.5s |
| 10 | 10s | 5s |

Docs: 1 is the highest-performance mode, maximum 10.

### 9.8 Start-up failures and log lines

Exit code 1 in every row (`golden/fail-*.{code,log}`, timestamps removed).

| Start | Message |
|---|---|
| `-server` without data dir | `==> data_dir cannot be empty` |
| `-bootstrap-expect=3` without `-server` | `==> 'bootstrap_expect > 0' requires 'server = true'` |
| `-bootstrap` and `-bootstrap-expect=3` | `==> 'bootstrap_expect > 0' and 'bootstrap = true' are mutually exclusive` |
| `-encrypt=bad` | `==> encrypt has invalid key: illegal base64 data at input byte 0` |
| `-encrypt` of 4 bytes | `[ERROR] agent: Error starting agent: error="Failed to configure keyring: Invalid key: key size must be 16, 24 or 32 bytes"`, then `Exit code: code=1` |
| `-bind=999.1.1.1` | `bind_addr: invalid ip address: 999.1.1.1` |
| `-raft-protocol=2` | `==> raft_protocol version 2 is not supported by this version of Consul` |

**Config files that do not load** (`fixtures/server/m4d3-nodeid/logs/config-{1,2}.txt`; `consul agent` with `-config-file`). Exit code 1, **nothing on stdout**, all on stderr, no timestamp, level or banner:

| File | stderr |
|---|---|
| HCL syntax error (`log_level = [` at the end) | `==> failed to parse /c/syntax.hcl: At 3:1: unexpected token while parsing list: EOF` |
| JSON syntax error (trailing comma) | `==> failed to parse /c/syntax.json: invalid character '}' looking for beginning of object key string` |
| unknown key, HCL or JSON | `==> failed to parse /c/unknown.hcl: 1 error occurred:` (the file's name), then a tab and `* invalid config key foo_bar`, then two empty lines |
| unknown key in a block | the same, with `* invalid config key ports.nope` |

With a good file before the bad one the message names the bad file alone. Several errors in one file: section 3.1.

**`log_level`** (`loglevel-{1,2}.txt`). `-log-level=DEBUG`, `-log-level=Warn` and `log_level = "DEBUG"` in a file start and filter by that level. `-log-level=nonsense` and `log_level = "nonsense"` exit with code 1, nothing on stdout, and on stderr the one line `==> Invalid log level: nonsense. Valid log levels are: [TRACE DEBUG INFO WARN ERR ERROR]`.

Operator-facing lines seen in the logs of the reference servers (`[WARN]`, `[INFO]`; text only, timing and addresses vary): `agent: bootstrap_expect > 0: expecting 3 servers` (WARN, also `bootstrap = true: do not enable unless necessary`); `agent: Joining cluster...: cluster=LAN`; `agent: (LAN) joining: lan_addresses=[...]`; `agent: Join cluster completed. Synced with initial agents: cluster=LAN num_agents=N`; `agent.server: Found expected number of peers, attempting bootstrap: peers="a:8300,b:8300,c:8300"`; `agent.server.raft: entering leader state`; `agent.server: cluster leadership acquired`; `agent.server: New leader elected: payload=<node>`; `agent: Consul agent running!`; and the start banner block (`Version`, `Node ID`, `Node name`, `Datacenter`, `Server: true (Bootstrap: false)`, `Client Addr`, `Cluster Addr: <ip> (LAN: 8301, WAN: 8302)`, `Gossip Encryption`, `ACL Enabled`, TLS lines). Not required for compatibility; unsu writes its own (CLI-004).

### 9.9 `leave_on_terminate` and `skip_leave_on_interrupt` on SIGTERM and SIGINT (M4d task 1, item c)

Runs `c-1` and `c-2` in `fixtures/server/m4d/logs/` (`fixtures/server/m4d/run.sh c RUN`; `--internal` network `unsu_m4d1`, `10.89.250.0/24`). Each run has four parts, each on a fresh cluster: three servers (`.11` to `.13`, `bootstrap_expect` 3) and a fourth server `s4` (`.14`, `bootstrap_expect` 3, joined to `.11`). 10 s after the cluster has a leader, `podman kill --signal TERM` or `--signal INT` is sent to `s4`. In two parts `s4` has the defaults, and `/v1/agent/self` shows `LeaveOnTerm` false and `SkipLeaveOnInt` true. In the other two it has `leave_on_terminate = true` and `skip_leave_on_interrupt = false` (given as `-hcl`), and shows `LeaveOnTerm` true and `SkipLeaveOnInt` false. Recorded: `s4`'s log lines from the signal on, its exit code, its Serf status in `/v1/agent/members` of `s1` (polled every 0.25 s for 40 s from the exit, printed when it changes), the leader's lines naming `s4`, and `list-peers` afterwards. Times below are taken between the agents' own log lines, counted from `s4`'s `Caught` line; `podman wait` adds up to 3.5 s. The two runs agree except where a range is given.

| Signal, settings | `s4`'s lines | Exit | `s4` at `s1` | Raft afterwards |
|---|---|---|---|---|
| TERM, defaults | `Caught: signal=terminated`, `Graceful shutdown disabled. Exiting`, `Requesting shutdown`, `serf: Shutdown without a Leave` for LAN and WAN, `Exit code: code=1` | **code 1**, 0.011 to 0.020 s after `Caught` | alive (1), then **failed (4)**, then left (3) | `s4` removed |
| INT, defaults | the same, with `signal=interrupt` | **code 1**, 0.009 to 0.022 s after `Caught` | the same: 1, then 4, then 3 | `s4` removed |
| TERM, leave on | `Caught: signal=terminated`, `Gracefully shutting down agent...`, `agent.server: server starting leave`, the WAN and LAN `EventMemberLeave` of itself, `Waiting to drain RPC traffic: drain_time=5s`, `Graceful exit completed`, `Exit code: code=0` | **code 0**, 12.40 and 12.61 s after `Caught` | already **left (3)** at the first poll after the exit | `s4` removed |
| INT, leave on | the same, with `signal=interrupt` | **code 0**, 13.56 and 12.92 s after `Caught` | already left (3) | `s4` removed |

- **Without a leave** (defaults, both signals): the leader logs `serf: EventMemberFailed: s4 <ip>` 5.0 to 5.5 s after `Caught` and `member failed, marking health critical`, and `s1` shows status 4. Then the leader's autopilot logs `Attempting removal of failed server node: id=... name=s4 address=...` and `serf: EventMemberLeave (forced): s4 <ip>`, followed by `deregistering member: ... reason=left`. That came 6.1 to 14.0 s after `Caught` (1.0 to 9.0 s after the failure), and from then on `s1` shows status 3. So `left` here comes from the leader's cleanup of a failed server in a cluster of four, not from `s4`. Not tried: a cluster in which removing the failed server would break quorum.
- **With a leave** (both signals): the graceful steps took the same time each time. Each step is timed from `Caught`. The LAN `EventMemberLeave` came after 4.1 to 5.2 s. The drain wait (5 s, `drain_time=5s`) began 3.2 to 3.4 s after that, and `Graceful exit completed` followed 5.05 s after the drain line. The leader logged `EventMemberLeave: s4` (not forced) and `deregistering member: ... reason=left` within 0.2 s of `s4`'s own line. `s4` never showed as failed.
- In both cases the server was gone from `list-peers` when it was read afterwards. In three of the eight parts, autopilot promoted `s4` to voter (`Promoting server`, `command=AddVoter`) 0.16 to 1.2 s after `s4`'s `Caught` line, because the promotion fell due at about that time. The outcome did not differ.
- *Reading, not observed:* a server's exit code tells a graceful leave (0) from a stop without one (1). This matches the defaults in 9.2: a server keeps its Raft membership on SIGTERM and SIGINT unless told otherwise.

### 9.10 The advertise address with several interfaces (M4d task 1, item d)

Runs `d-1` and `d-2` in `fixtures/server/m4d/logs/` (`fixtures/server/m4d/run.sh d RUN`). One server (`-server -bootstrap-expect=1`, `bind_addr = "0.0.0.0"` given as `-hcl`, no `advertise_addr`, `log_level` debug). Its container is created on one `--internal` network, the others are attached with `podman network connect` before it starts, and every address is static (`.60`). The networks are `unsu_m4d1` `10.89.250.0/24`, `unsu_m4d1b` `10.89.251.0/24` and `unsu_m4d1c` `10.89.252.0/24`, all RFC 1918. The container's entrypoint prints `ip -o addr` and `ip route` before it starts the agent, so the interfaces are recorded even when the agent exits. Both runs give the same result in every case.

| Case | Networks, in the order attached | Interfaces seen inside (`ip -o addr`) | Result |
|---|---|---|---|
| d1 | `unsu_m4d1`, `unsu_m4d1b` | `eth0` 10.89.250.60 and `eth1` 10.89.251.60. | exits at once with code 1: `==> Multiple private IPv4 addresses found. Please configure one with 'bind' and/or 'advertise'.` |
| d2 | `unsu_m4d1b`, `unsu_m4d1` | `eth0` 10.89.251.60 and `eth1` 10.89.250.60 | the same exit and the same line |
| d3 | `unsu_m4d1c`, `unsu_m4d1`, `unsu_m4d1b` | `eth0` 10.89.252.60, then 10.89.250.60 and 10.89.251.60 | the same exit and the same line |
| d4 (control) | `unsu_m4d1` only | `eth0` 10.89.250.60 | runs. `AdvertiseAddrLAN` and `AdvertiseAddrWAN` are `10.89.250.60`, `BindAddr` is `0.0.0.0`, `SerfAdvertiseAddrLAN` is `tcp://10.89.250.60:8301`, `RPCAdvertiseAddr` is `tcp://10.89.250.60:8300`, and the member `Addr` is `10.89.250.60`. The banner prints `Cluster Addr: 10.89.250.60 (LAN: 8301, WAN: 8302)` |

What this means (obs, both runs):

- With an unspecified bind and no advertise address and one private IPv4 address, 2.1.1 takes that address. With two or three it refuses (below). Other sets of addresses are in the table below.
- With two or three private IPv4 addresses it never chooses one. The order of the interfaces and the order of attachment do not matter. The agent refuses to start: the line above goes to its output, no log line follows, and it exits with code 1 before the banner.
- The refusal names `bind` and `advertise`, not `bind_addr` and `advertise_addr` (reading, not observed: these are the flag names).
- Which ranges count as private, a private beside a public address, and IPv6: below.

**One address kind per network** (`fixtures/server/m4d/run.sh e RUN`, `logs/e-{1,2}.txt`; the same server, each address on its own `--internal` network, both runs agree). "Public" IPv4 is a documentation range; `2a10:1234:7::/64` and `2a10:1234:8::/64` are global unicast ranges outside the documentation ones, on internal networks.

| Case | `bind_addr` | Addresses besides loopback and link-local | Result |
|---|---|---|---|
| e1 | `0.0.0.0` | `100.64.7.60` | advertises it |
| e2 | `0.0.0.0` | `100.64.7.60`, `10.89.250.60` | `==> Multiple private IPv4 addresses found. ...` |
| e3 | `0.0.0.0` | `100.64.7.60`, `100.64.8.60` | the same refusal |
| e4, e5 | `0.0.0.0` | `10.89.250.60`, `203.0.113.60`, either order | advertises `10.89.250.60` |
| e6 | `0.0.0.0` | `203.0.113.60` | `==> No private IPv4 address found` |
| e7 | `0.0.0.0` | `203.0.113.60`, `198.51.100.60` | the same |
| e8 | `0.0.0.0` | `100.64.7.60`, `203.0.113.60` | advertises `100.64.7.60` |
| e9 | `0.0.0.0` | a ULA (`fd5c:1b1e:7::60`) only | `==> No private IPv4 address found` |
| e10, e11 | `::` | a ULA only; `2001:db8:7::60` only | `==> No public IPv6 address found` |
| e12, e13 | `::` | two ULA; ULA and `2001:db8` | the same |
| e14 | `0.0.0.0` | `10.89.250.60`, a ULA | advertises `10.89.250.60` |
| e15 | `::` | `10.89.250.60`, a ULA | `==> No public IPv6 address found` |
| e16, e17 | `::` | one `2a10` address, alone or with a ULA | advertises it (LAN and WAN) |
| e18 | `::` | two `2a10` addresses | `==> Multiple public IPv6 addresses found. Please configure one with 'bind' and/or 'advertise'.` |

Every refusal exits with code 1. So `100.64.0.0/10` counts as private; with `0.0.0.0` only private IPv4 addresses count and a public one is ignored; with `::` only public IPv6 addresses count (ULA and `2001:db8::/32` do not), and IPv4 addresses do not stand in. Public IPv4 addresses outside the documentation ranges, and a public IPv6 address beside a private IPv4 one, were not tried.

## 10. How to reproduce section 9

`fixtures/config/record.sh [OUTDIR]` (needs podman and python3) writes, per case: `NAME.cmd` (arguments after `consul`), and `NAME.json` (whole `DebugConfig`, `dev` and `server`), `NAME.fields` (chosen fields) or `NAME.{code,log}` (a start that exits), plus `validate-NAME.{cmd,stdout,stderr,code}` for each file in `fixtures/config/cfg/validate/` and `keyring.txt`. Recorded twice from scratch (`diff -r` empty; three earlier runs, made before four cases were added, were also identical). `validate` and the agents run in `--network none` containers; only the `server` case uses the `--internal` network `unsu_cfgrec` (10.89.241.0/24), which has no route out. A `.log` file holds only the filtered lines of section 9.8.

`cfg/validate/` holds one file per case; the `-hcl` fragments are in the `.cmd` files.

Sections 3.1 and 3.2: `fixtures/config/hcl1/record.sh [OUTDIR]`.

Section 9.8, config files and `log_level`: `fixtures/server/m4d3-nodeid/run.sh config RUN` and `run.sh loglevel RUN`.

Sections 9.9 and 9.10: `fixtures/server/m4d/run.sh c RUN`, `d RUN` and `e RUN` write `logs/c-RUN.txt`, `d-RUN.txt` and `e-RUN.txt` (networks and teardown in `fixtures/server/m4d/PROVENANCE`).

## 11. Open items (server subset)

- Tombstone GC period: value and trigger (task 3). No config key found (section 9.2). *Closed by `server.md` section 7 (tombstone TTL fixed at 15 min, 30 s rounding).*
- Effects not exercised: `reconnect_timeout` on a failed member, `leave_on_terminate` and `skip_leave_on_interrupt` on SIGTERM and SIGINT, `session_ttl_min` on the accepted TTL range. *`reconnect_timeout` and `session_ttl_min` are observed in `server.md` sections 5.3 and 6.1 (runs RP, SM); `leave_on_terminate` and `skip_leave_on_interrupt` are observed in section 9.9 (runs `c-1`, `c-2`).*
- Whether the gossip keyring loaded without `-encrypt` encrypts traffic (section 9.6).
- The reference cluster logs `raft log verifier` lines (routine started on the leader, `verification checksum OK` on all servers) although `RaftLogStoreConfig.Verification.Enabled` is `false`.
- Which interface `advertise_addr` takes when `bind_addr` is `0.0.0.0` and the host has several; `addresses.*` and `client_addr` templates. *Section 9.10: with two or three private IPv4 addresses, 2.1.1 takes none and refuses to start. `100.64.0.0/10`, a public beside a private address and IPv6 are recorded there too. Still open: the templates.*
- Reloadability beyond the docs list for every key in section 9.2 marked "not stated".
- `-segment`, `-read-replica`, `-non-voting-server` are Enterprise-only per the help text and were not run.
- Unrecorded observations (ad hoc runs, no golden file):
  - Session TTL range: on the reference cluster `PUT /v1/session/create` refused TTLs of `1s`, `9s` and `25h` with `Invalid Session TTL '<ns>', must be between [10s=24h0m0s]` and accepted `10s` and `24h`.
  - `-ui`: `GET /ui/` on a server started with `-ui` answered 200.
  - `-dev -data-dir=/tmp/dd`: `DataDir` showed `/tmp/dd` with `DevMode` true; whether it writes there is untested.
  - `DisableHostNodeID` is `true` on the reference client agent.
