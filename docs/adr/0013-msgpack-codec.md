# ADR-0013: msgpack codec

- Status: Accepted (Phase 0 spike, 2026-12-20)
- Date: 2026-12-20
- Spec: [04-compatibility.md](../spec/04-compatibility.md) (WIRE-001/002/004/007, SNAP-001), [12-decisions.md](../spec/12-decisions.md)

## Context

Consul RPC bodies, Raft log entries and snapshot records are msgpack written by HashiCorp's go-msgpack, like Nomad's. ronin wrote an in-house serde codec with go-msgpack's rules (old-spec raw strings, integer width by signedness, struct fields in sorted order, order-preserving Go maps) and rejected `rmp-serde`/`rmpv`, which are not byte-compatible (ronin ADR-0013).

## Decision

Use the shared codec (ADR-0006). Consul-specific encoder settings, if any differ from Nomad's, are documented in `docs/protocol/rpc.md` and added to the shared codec as options, not as a fork.

## Spike (Phase 0)

- Record a Consul 2.1.1 agent and server through a TCP proxy (register, health, KV, sessions, ACL, leaf signing, config entries) and `snapshot save`.
- Decode every message and re-encode it byte-identically (modulo Go map order).
- List the encoder settings that differ from Nomad's.

## Evidence

Measured on the recorded Consul 2.1.1 corpus `fixtures/wire/rpc/consul-2.1.1/` (`docs/protocol/rpc.md`, `snapshot.md`) with kiyome-crates v0.1.5; test: `crates/unsu-structs/tests/corpus.rs`.

- **Decoded 100 %:** all 43 RPC bodies of `conns/000` (22 requests, 21 responses), all 42 snapshot records, the 2 snapshot-connection headers of `conns/001` (`SnapshotRequest`, `SnapshotResponse`) and the `state.bin` header (snapshot.md §4): 88 objects. The 43 RPC request/response headers are read only as generic values by the testkit reader (it returns bodies only) and are neither typed nor round-trip-checked in unsu, so "88 objects" does not cover them.
- **Re-encoded byte-identically, 88 of 88**, with `kiyome_codec::Options::consul()`. 85 go through the generated types (ADR-0014) or the scalar replies (`bool` ×4, `string` ×2); the 3 Go `struct{}` replies (`Catalog.Register` ×2, `Catalog.Deregister` ×1, the empty map `0x80`) go through the generic `Value`.
- **One encoder setting differs from Nomad's:** non-negative signed integers take unsigned forms (rpc.md §4). It is the shared codec's option `Options::consul()` (`positive_signed_as_unsigned`), not a fork; the default stays ronin's signed-by-type rule. With the default options 12 of the 87 corpus objects and connection headers differ: `Port` 8080 is `d1 1f 90` instead of `cd 1f 90`, `CARoot.PrivateKeyBits` 256 likewise, and the durations `MaxStaleDuration` 2 s, `LockDelay` 15 s, `MaxQueryTime` 60 s and a 200 ms autopilot duration take `d2`/`d3` instead of `ce`/`cf`.
- **Go map order: 0 exceptions.** Maps decode into `IndexMap`, which keeps Go's write order, so the 4 unsorted Go maps rpc.md §4 counts (three `TaggedAddresses`, the `Services` reply) round-trip byte-identically. No sample is compared order-insensitively.
- **`time.Time`:** the 4 binary times of the snapshot (`CARoot.NotBefore`, `NotAfter`, `RotatedOutAt` = zero time `af 01` + 12 zero bytes + `ff ff`, `FederationState.UpdatedAt`) round-trip; a dedicated test checks the zero time and `NotBefore` against snapshot.md §6.
- Not covered by the capture (rpc.md §7): negative integers, floats, raw32 strings, nil values inside maps, error replies.

## Consequences

- `unsu-structs` fields declare signedness exactly as in Go; Consul encoding always uses `Options::consul()` (`to_vec_with`, `Serializer::with_options`). A plain `kiyome_codec::to_vec` is Nomad's encoding and wrong for Consul.
- The generated `reencode_msgpack` dispatcher of kiyome-crates v0.1.5 calls `to_vec` with the default options, so unsu does not use it; the corpus test dispatches itself. Letting the dispatcher take `Options` is a kiyome-crates follow-up.
- The fixture recorder (`cargo xtask fixtures`) is shared with ronin.
- Shapes absent from the capture (negative integers, floats, error replies) need a richer capture before the codec is trusted on them.

## Alternatives considered

- `rmp-serde`/`rmpv`: not byte-compatible (ronin ADR-0013).
- A separate codec for Consul: duplicates the hardest-tested code (ARC-8).
