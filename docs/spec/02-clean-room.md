# 02 — Clean-Room Process

> ⚠️ **Not legal advice.** Counsel signed off this process for Consul on 2026-12-20 (OQ-01), as for Nomad in ronin on 2026-10-15.

## 1. Background

Consul's source has been licensed under **BUSL-1.1** since v1.17. The last MPL-2.0 release is reported as **v1.16.1**; the protocol team MUST confirm this from the `LICENSE` file of each tag before reading any of them (OQ-02). BUSL prohibits offering the software, *or derivative works*, as a competitive hosted/embedded product until the change date. unsu's baseline (2.1.x) is BUSL. unsu is Apache-2.0. It therefore MUST NOT be a derivative work of BUSL code.

Some Consul submodules kept MPL-2.0 after the change, at least the Go `api` package and the `sdk` module. Others (`proto-public`, `envoyextensions`, `troubleshoot`) need checking. The license is judged **per directory and per tag**, never per repository (OQ-02).

Wire compatibility (D-02) needs precise knowledge of message formats that the documentation does not fully describe. A **two-team clean-room** handles this, exactly as in ronin.

## 2. Roles

| Role | May access | May not access | Output |
|---|---|---|---|
| **Protocol team** ("dirty") | Public docs (product documentation and reference pages; release notes and changelogs are not public docs, project decision 2026-12-20), reference binaries, packet captures, API/DNS responses, Envoy `config_dump` output, public SDK *usage*. MPL-2.0 Consul source (only tags and directories whose `LICENSE` is MPL-2.0) and MPL/MIT/BSD/Apache dependencies (hashicorp/raft, memberlist, serf, yamux, go-msgpack, net-rpc-msgpackrpc, go-bexpr, go-discover; Envoy's `data-plane-api`) MAY be read with attribution. | Writing unsu code. | Protocol specs in `docs/protocol/` (prose, tables, captured fixtures). No code is copied. |
| **Implementation team** ("clean") | Everything in `docs/`, public docs, fixtures, ronin's `docs/` and code. | Consul source of any version or directory under BUSL. | unsu code + tests. |
| **Reviewer** | Both | — | Signs off each protocol doc for "facts not expression". |

Rules:
1. **CR-1** Every protocol doc cites its sources: doc URL, capture file, or MPL-licensed file + commit.
2. **CR-2** Fixtures (`fixtures/wire/`, `fixtures/api/`, `fixtures/dns/`, `fixtures/xds/`) are *recorded outputs* of the reference binary with non-deterministic fields normalised. They are facts, not code.
3. **CR-3** Contributors sign a DCO and declare which team they are on per epic. Nobody switches team within an epic. **Team membership is per product:** having read BUSL Nomad source does not taint unsu work and vice versa, but someone on the Consul protocol team for an epic cannot implement that epic.
4. **CR-4 (AI tooling).** LLM coding assistants may have been trained on Consul source. Mitigations:
   - prompts reference only `docs/` material;
   - CI runs the **similarity scanner** from kiyome-crates' `kiyome-xtask` (`cargo xtask similarity`, token-level winnowing) against the BUSL Consul tree. It fails on any match ≥ 30 tokens that is not in an allow-list of trivial idioms. The scanner runs in an isolated CI job that holds the Consul source. Its output is a pass/fail plus a pointer, never source text;
   - identifiers in unsu follow Rust conventions and unsu's own domain model. Wire-visible names are the exception (JSON keys, msgpack field names, DNS labels, xDS resource names, CLI flags, config keys), because they are interface facts.
5. **CR-5** Black-box test suites MAY run against unsu as long as they are not distributed with it: the Go `api` package tests (MPL-2.0, to be confirmed per OQ-02), the Terraform provider (MPL-2.0), consul-template, consul-k8s acceptance tests (license to be confirmed). Confirmed by counsel (OQ-01).
6. **CR-6** No HashiCorp logos, icons, color palettes or UI copy. The UI is designed from scratch on Tabler.
7. **CR-7 (shared code).** Crates shared with ronin (D-13) stay clean for both products: a change to a shared crate follows the clean-room rules of every product that uses it, and its protocol facts cite the protocol doc of the product they come from.

## 3. Deliverables of the protocol team (Phase 0–1)

| Doc | Contents |
|---|---|
| `protocol/http-api.md` + `fixtures/api/**` | Every `/v1` route: method, params, headers, request/response JSON (field names, casing, nullability, omitempty behaviour, zero values), status codes, error bodies (Consul often answers plain text), blocking-query and consistency-mode semantics, hash-based blocking. |
| `protocol/dns.md` + `fixtures/dns/**` | Every lookup form, record types, answer/additional sections, ordering and shuffling, TTLs, truncation, EDNS, SOA/NS records, recursor behaviour, error codes, ACL effects. |
| `protocol/rpc.md` | Connection preamble bytes for the server RPC port, multiplexing (yamux), TLS upgrade, msgpack codec settings (diff against ronin's `rpc.md`), RPC method names, request/response structs per method, streaming and gRPC-over-RPC-port paths, forwarding and datacenter routing. |
| `protocol/gossip.md` | Delta against ronin's gossip doc: the Serf tags Consul puts on LAN and WAN members, event and query names (user events, keyring, `consul exec`), coordinate exchange. |
| `protocol/grpc.md` | Public gRPC services on ports 8502/8503 (dataplane, server discovery, ACL, Connect CA, peering, streaming `Subscribe`), written as fresh `.proto` files from observation and MPL sources where allowed. |
| `protocol/xds.md` + `fixtures/xds/**` | For each proxy kind and config-entry combination: the Envoy listeners, clusters, routes, endpoints and secrets Consul emits (names, filter chains, TLS contexts, metadata), recorded via Envoy `config_dump`. Bootstrap JSON from `consul connect envoy -bootstrap`. Supported Envoy versions. |
| `protocol/connect.md` | CA behaviour, leaf certificate profile (SAN URI, key types, TTLs), SPIFFE ID formats, trust-domain rules, cross-signing, intention precedence and evaluation. |
| `protocol/schema/` | Machine-readable wire schema: a base extracted from MPL-2.0 Consul v1.16.1 `agent/structs` and an overlay of 2.1.1 changes with evidence per entry (ADR-0014). |
| `protocol/snapshot.md` | `consul snapshot save` archive layout, metadata, FSM message type IDs and payload structs, checksums. |
| `protocol/acl.md` | Rules language grammar and semantics, precedence of exact vs prefix rules, templated policies, binding rule selectors. |
| `protocol/config.md` | Agent configuration schema: every key, type, default, reloadability, deprecations, merge rules. |
| `protocol/cli.md` + `fixtures/cli/**` | Every command, flag, env var, exit code, and text/`-format=json` output format. |
