# ADR-0014: Domain types generated from the wire schema

- Status: Proposed (confirm with the Phase 0 codec spike, ADR-0013)
- Date: 2026-12-20
- Spec: [02-clean-room.md](../spec/02-clean-room.md), [03-architecture.md](../spec/03-architecture.md) §2, [04-compatibility.md](../spec/04-compatibility.md) (API-002, WIRE-007, SNAP-001), [12-decisions.md](../spec/12-decisions.md)
- Protocol: `docs/protocol/schema/` (to be created)

## Context

`unsu-structs` needs Consul's wire types: nodes, services, checks, KV entries, sessions, ACL objects, config entries, CA roots, intentions, prepared queries, coordinates and the RPC request/response wrappers. That is several hundred structs that must encode byte-identically to Go in msgpack and identically in JSON. Captures alone cannot give complete types: Go leaves fields out while they are zero (omitempty), so fields that happened to be zero never appear.

ronin solved the same problem for Nomad (ronin ADR-0014, accepted): a schema extracted from the last MPL source, an overlay for newer versions with evidence, Rust code generated from it, and every capture checked against it. All 167 typed Nomad samples round-trip byte-identically.

Two things differ for Consul:

- The Go `api` package is still MPL-2.0 in current releases (to be confirmed for 2.1.1 by OQ-02). It shows the JSON shapes of 2.1.1 directly, which makes the overlay cheaper than ronin's.
- Some Consul types are carried as protobuf (the gRPC services, peering), not as msgpack.

## Decision

Adopt ronin's approach and its tools from `kiyome-crates` (ADR-0006): the extractor, `structs-gen` and `schema-check` are product-neutral; only the schema files are Consul-specific.

1. **Schema documents are the source.** The protocol team keeps machine-readable facts in `docs/protocol/schema/`:
   - a base extracted with `go/ast` from MPL-2.0 Consul v1.16.1, `agent/structs` and the packages it embeds (the last MPL release, checked per tag and directory, OQ-02; the extractor refuses other licences);
   - an overlay of 2.1.1 changes. Each entry has evidence from captures, recordings, public docs, or the MPL `api` package of 2.1.1.
2. **Code is generated from the schema.** `cargo xtask structs-gen` generates the Rust types; CI fails on a stale file (`--check`).
3. **Every capture is checked.** `cargo xtask schema-check` validates every captured msgpack object and recorded JSON response against the schema. CI fails on unexplained differences.
4. **Go semantics are explicit in the types**, as in ronin: nil versus empty (`Option<Vec>`, `Option<IndexMap>`), Go map order (`IndexMap`), omitempty (`GoZero`), format-specific fields (generated `Serialize` impls), different msgpack and JSON forms of `time.Time`, `time.Duration`, `[]byte` and `net.IP`, and opaque fields until evidence shows their type.
5. **Out of scope of the schema:**
   - Protobuf types come from the fresh `.proto` files of `protocol/grpc.md` (prost).
   - Config-entry decoding from HCL/JSON input (snake_case and CamelCase keys, defaults per kind) is hand-written next to the generated types, because it is behaviour, not a wire shape.

## Spike (Phase 0, with ADR-0013)

- Extract the v1.16.1 base for the types reachable from the captured RPC methods and snapshot records.
- Write the 2.1.1 overlay from the captures and the `api` package.
- Every captured msgpack sample decodes into the generated types and re-encodes byte-identically; `schema-check` is clean on all captures and API recordings.

## Consequences

- Changing a type means changing the schema (with evidence), then regenerating; hand edits to `generated.rs` fail CI.
- Behaviour goes in hand-written code next to the generated types, not in the generator.
- A baseline bump (2.1.x, 2.2) is a new overlay file plus captures.
- `generated.rs` is exempt from line coverage (COV-6 register); its gate is the corpus round trip plus the generator's tests in `kiyome-crates`.
- Gaps in the shared generator for Consul (e.g. new Go types such as `time.Duration` as a JSON string) are fixed in `kiyome-crates`, not worked around in unsu (ARC-8).

## Alternatives considered

- **Hand-written types from the schema:** more flexibility per type, but several hundred types of manual transcription with drift risk; the schema and checks would be needed anyway.
- **Types from captures only (no MPL source):** fields that are always zero in captures would stay unknown, and completeness would depend on how many scenarios get recorded.
- **Types from the MPL `api` package only:** it mirrors the HTTP API, not the RPC and snapshot structs, and leaves out server-internal fields.
