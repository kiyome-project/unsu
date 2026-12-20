# ADR-0014: Domain types generated from the wire schema

- Status: Accepted (Phase 0 spike with ADR-0013, 2026-12-20)
- Date: 2026-12-20
- Spec: [02-clean-room.md](../spec/02-clean-room.md), [03-architecture.md](../spec/03-architecture.md) §2, [04-compatibility.md](../spec/04-compatibility.md) (API-002, WIRE-007, SNAP-001), [12-decisions.md](../spec/12-decisions.md)
- Protocol: `docs/protocol/schema/`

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

## Evidence

- **Schema:** `consul-1.16.1.toml` base plus the `consul-2.1.1.toml` overlay, configured in `xtask.toml` `[schema]`: 105 types. `cargo xtask structs-gen` writes `crates/unsu-structs/src/generated.rs`: 78 structs, 27 type aliases, 4 552 lines. Build of `unsu-structs` alone (dependencies cached, 14 cores, dev image): 2.5 to 5.7 s dev, 10.2 s release.
- **`schema-check` is clean** on every msgpack sample: 43 RPC bodies, 42 snapshot records; `samples.toml` maps each label (24 RPC labels, 11 snapshot record types). It names 3 external types the schema leaves undefined (`api.KVOp`, `types.CheckID`, `types.NodeID`; strings per `schema/README.md` §3); the generator keeps them as lossless opaque values.
- **Round trip, byte-identical** (`crates/unsu-structs/tests/corpus.rs`, Consul codec option of ADR-0013): every RPC body and snapshot record, the 2 snapshot-connection headers and the `state.bin` header, 88 objects. 28 schema types are roots of a sample: 34 RPC bodies, all 42 records and the 2 connection headers decode into them; 6 scalar replies decode as `bool`/`String`; 3 are `"-"` (Go `struct{}`, the empty map), counted and asserted by name, and round-trip as generic values. The `state.bin` header (`{LastIndex}`, snapshot.md §4) is not in the schema (Consul's snapshot writer defines it, not `agent/structs`); the test types it locally.
- **Go map order:** 0 cases compared order-insensitively (`IndexMap`, ADR-0013).
- **`time.Time`:** the generated `GoTime` fields follow snapshot.md §6 (15-byte raw string, zero time `01`, 12 zero bytes, `ff ff`), checked on `CARoot`.
- **Not covered:** the 156 HTTP API recordings are all `"-"` in `samples.toml` (`[json]`). The extractor records no `json` tags (`schema/README.md` §4), so the JSON shapes are open; `schema-check` is clean on the API recordings only because none is typed. 25 of the 72 base struct types are never reached with a value (`schema/README.md` §6).

## Consequences

- Changing a type means changing the schema (with evidence), then regenerating; hand edits to `generated.rs` fail CI (`cargo xtask structs-gen --check` and `schema-check` run in the `lint` job).
- JSON typing of the API recordings waits for JSON facts: `json`-tag support in the kiyome-crates extractor, or overlay entries per field. Until then each new recording must be added to `samples.toml` (`schema-check` fails on an unmapped one).
- Behaviour goes in hand-written code next to the generated types, not in the generator.
- A baseline bump (2.1.x, 2.2) is a new overlay file plus captures.
- `generated.rs` is exempt from line coverage (COV-6 register); its gate is the corpus round trip plus the generator's tests in `kiyome-crates`.
- Gaps in the shared generator for Consul (e.g. new Go types such as `time.Duration` as a JSON string) are fixed in `kiyome-crates`, not worked around in unsu (ARC-8).

## Alternatives considered

- **Hand-written types from the schema:** more flexibility per type, but several hundred types of manual transcription with drift risk; the schema and checks would be needed anyway.
- **Types from captures only (no MPL source):** fields that are always zero in captures would stay unknown, and completeness would depend on how many scenarios get recorded.
- **Types from the MPL `api` package only:** it mirrors the HTTP API, not the RPC and snapshot structs, and leaves out server-internal fields.
