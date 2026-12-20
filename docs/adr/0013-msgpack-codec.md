# ADR-0013: msgpack codec

- Status: Spike (Consul captures)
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

## Consequences

- `unsu-structs` fields declare signedness exactly as on the wire.
- The fixture recorder (`cargo xtask fixtures`) is shared with ronin.

## Alternatives considered

- `rmp-serde`/`rmpv`: not byte-compatible (ronin ADR-0013).
- A separate codec for Consul: duplicates the hardest-tested code (ARC-8).
