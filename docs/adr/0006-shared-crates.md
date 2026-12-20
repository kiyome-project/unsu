# ADR-0006: Code shared with ronin

- Status: Accepted (OQ-05, 2026-12-20)
- Date: 2026-12-20
- Spec: [03-architecture.md](../spec/03-architecture.md) §2.1 (ARC-8), [12-decisions.md](../spec/12-decisions.md)

## Context

Consul and Nomad share most of their foundations: go-msgpack on the wire, net/rpc over yamux, memberlist and Serf, a Raft cluster with an MVCC state store and watch sets, go-bexpr filters, the same blocking-query model, HCL configuration. ronin has already built and gated parts of this (`ronin-core`, `ronin-codec`, `ronin-raft`, `ronin-state`), plus `xtask`, the dev image and the fixture recorder. Copying them into unsu would double the maintenance and let the two drift apart.

## Decision

Protocol-neutral code is shared, not forked (D-13): core (clock, RNG, IDs, supervisor), codec, gossip, RPC framing, raft, the state-store engine, the bexpr filter, the test kit, `xtask` and the dev image.

Mechanism: a separate shared repository, `kiyome-project/kiyome-crates`, with product-neutral crate names (`kiyome-core`, `kiyome-codec`, …). Both products pin a version; a change runs both products' suites before it is released. The dev image (`ghcr.io/kiyome-project/kiyome-dev`), the `./dev` wrapper and `xtask` live there too (OQ-12).

## Consequences

- ronin's crates move to `kiyome-crates` and are renamed; ronin keeps passing all its gates after the move (Phase 0).
- unsu does not start crates that duplicate the shared list.
- Shared code follows the clean-room rules of every product that uses it (CR-7); protocol facts cite the product's protocol doc.
- Shared crates keep ronin's coverage thresholds.

## Alternatives considered

- Monorepo with both products: simplest for atomic changes, but couples release cycles, CI time and repository visibility.
- Git dependencies on ronin's crates: no extraction work, but `ronin-*` names in unsu and every unsu need becomes a ronin change.
- Copy: no coupling, but two diverging copies of the hardest code.
