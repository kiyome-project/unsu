# Consul licence inventory (OQ-02)

Status: Phase 0 draft, 2026-12-20. Answers OQ-02 in `spec/12-decisions.md`.

## 1. Sources (CR-1)

| Source | Licence | Used for |
|---|---|---|
| `hashicorp/consul` git trees at tags v1.15.0, v1.16.0 to v1.16.7, v1.17.0, v1.17.1, v1.18.0, v1.22.7, v2.1.1 (`gh api repos/hashicorp/consul/git/trees/<tag>?recursive=1`, filtered to `LICENSE` and `go.mod` paths) | n/a (path and blob SHA listing only) | Which directories carry a `LICENSE` file, and its blob SHA |
| The six distinct `LICENSE` blobs listed in section 2 (`gh api repos/hashicorp/consul/git/blobs/<sha>`, header lines only) | as identified | Identifying the licence of each blob |

No other Consul file was opened. Rule used: the nearest `LICENSE` at or above a directory decides its licence.

## 2. LICENSE blobs

| Blob SHA (short) | SPDX | Identifying text |
|---|---|---|
| `c72625e` | MPL-2.0 | "Copyright (c) 2013 HashiCorp" + Mozilla Public License 2.0 |
| `7c5baa4` | MPL-2.0 | "Copyright (c) 2020 HashiCorp" + Mozilla Public License 2.0 |
| `4101bc4` | BUSL-1.1 | Licensed Work "Consul Version 1.16.4 or later" |
| `1f38fcd` | BUSL-1.1 | Licensed Work "Consul 1.17.0" (root at v1.17.0) |
| `e20f243` | BUSL-1.1 | Licensor HashiCorp, "Consul Version 1.17.0 or later" |
| `e518acb` | BUSL-1.1 | Licensor IBM, "Consul Version 1.17.0 or later" (root at v2.1.1) |

Root blob `032314f` at v1.17.1 was not opened. It sits between two BUSL-1.1 roots and is treated as BUSL-1.1 (assumption; only the tag listing was read).

## 3. Tag by directory

Own `LICENSE` file, else the root's. Cell: SPDX (blob SHA short). "root" = inherited from the repository root.

| Directory | v1.16.0 | v1.16.1 | v1.16.2 | v1.17.0 | v2.1.1 |
|---|---|---|---|---|---|
| `/` (root) | MPL-2.0 (`c72625e`) | MPL-2.0 (`c72625e`) | MPL-2.0 (`c72625e`) | BUSL-1.1 (`1f38fcd`) | BUSL-1.1 (`e518acb`) |
| `api/` | root: MPL-2.0 | root: MPL-2.0 | root: MPL-2.0 | MPL-2.0 (`7c5baa4`) | MPL-2.0 (`7c5baa4`) |
| `sdk/` | root: MPL-2.0 | root: MPL-2.0 | root: MPL-2.0 | MPL-2.0 (`7c5baa4`) | MPL-2.0 (`7c5baa4`) |
| `proto-public/` | root: MPL-2.0 | root: MPL-2.0 | root: MPL-2.0 | MPL-2.0 (`7c5baa4`) | MPL-2.0 (`7c5baa4`) |
| `envoyextensions/` | root: MPL-2.0 | root: MPL-2.0 | root: MPL-2.0 | root: BUSL-1.1 (`1f38fcd`) | root: BUSL-1.1 (`e518acb`) |
| `troubleshoot/` | root: MPL-2.0 | root: MPL-2.0 | root: MPL-2.0 | root: BUSL-1.1 (`1f38fcd`) | root: BUSL-1.1 (`e518acb`) |
| `agent/structs/` | root: MPL-2.0 | root: MPL-2.0 | root: MPL-2.0 | root: BUSL-1.1 (`1f38fcd`) | root: BUSL-1.1 (`e518acb`) |

None of `envoyextensions/`, `troubleshoot/`, `agent/structs/` has its own `LICENSE` at any tag checked. Each of `api/`, `sdk/`, `proto-public/`, `envoyextensions/`, `troubleshoot/` has its own `go.mod` (separate Go module), but a `go.mod` does not set the licence.

Roots of the 1.16 patch line:

| Tag | Root licence |
|---|---|
| v1.15.0, v1.16.0 to v1.16.4 | MPL-2.0 (`c72625e`) |
| v1.16.5, v1.16.6, v1.16.7 | BUSL-1.1 (`4101bc4`), backported |
| v1.17.0 | BUSL-1.1 (`1f38fcd`) |
| v1.17.1 | root `032314f` (not opened, assumed BUSL-1.1) |
| v1.18.0, v1.22.7 | BUSL-1.1 (`e20f243`) |
| v2.1.1 | BUSL-1.1 (`e518acb`) |

## 4. Conclusions

1. Last tag whose root file is MPL-2.0: **v1.16.4**. The BUSL text first shipped at v1.16.5 names "Consul Version 1.16.4 or later" as the Licensed Work, so v1.16.4 is ambiguous. Conservative choice: **v1.16.3** is the last unambiguous MPL tag.
2. **v1.16.1 is MPL-2.0 for the root and `agent/structs/`.** It is safe as the schema base (ADR-0014). The answer to "is v1.16.1 the last MPL release" is no (v1.16.2 to v1.16.4 are MPL too), and v1.16.1 stays the chosen base.
3. At **v2.1.1** only `api/`, `sdk/` and `proto-public/` are MPL-2.0. Everything else, including `agent/structs/`, `envoyextensions/` and `troubleshoot/`, is BUSL-1.1.
4. v1.16.5 and later 1.16.x tags are BUSL-1.1. Do not use them.
5. CR-5: the Go `api` package (and its tests) is MPL-2.0 at v2.1.1, so it may be used as a black-box test client.
6. Wire-visible names and re-created `.proto` files (the interface-facts half of OQ-02) are not a licence-inventory question. Policy stays as in CR-4: names as facts, provenance documented, nothing read from BUSL paths.

## 5. What the protocol team may read

| Allowed | Not allowed |
|---|---|
| Whole tree of v1.16.0 to v1.16.3 (v1.16.4 only if counsel accepts the ambiguity) | Any file of v1.16.5 or later 1.16.x |
| `api/`, `sdk/`, `proto-public/` at v1.17.0 and later, including v2.1.1 (own MPL `LICENSE`) | Root and every other directory at v1.17.0 and later, including `agent/`, `agent/structs/`, `envoyextensions/`, `troubleshoot/` |
| Public docs, the reference 2.1.1 binary as a black box, MPL/MIT/BSD/Apache dependencies | Anything whose nearest `LICENSE` is BUSL-1.1 |

Project documents: ronin's protocol documents (`docs/protocol/`, including `schema/`) at the pinned commit fc89c6f are project documents, not Consul sources, and are allowed inputs for implementation agents (ruling R7). Cite them with the commit.

Per-file check: a file inside an allowed tree is read only after confirming it is not a generated or vendored file with its own licence header.
