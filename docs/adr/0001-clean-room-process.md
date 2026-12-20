# ADR-0001: Clean-room two-team process for Consul

- Status: Accepted (counsel sign-off 2026-12-20, OQ-01)
- Date: 2026-12-20
- Spec: [02-clean-room.md](../spec/02-clean-room.md), [12-decisions.md](../spec/12-decisions.md)

## Context

Consul ≥ 1.17 is licensed under BUSL-1.1. unsu is Apache-2.0 and must not be a derivative work, yet it needs wire-, API-, DNS- and xDS-level compatibility (D-02). ronin solved the same problem for Nomad with a two-team process that counsel signed off on 2026-10-15 (ronin ADR-0001). That sign-off covers Nomad only.

Unlike Nomad, Consul kept some submodules under MPL-2.0 after the license change (at least the Go `api` package and `sdk`), so the license must be judged per directory and per tag.

## Decision

Adopt ronin's process unchanged: a protocol team documents observable behaviour and records fixtures, and an implementation team writes code only from `docs/`. The similarity scanner (`cargo xtask similarity`) runs in an isolated CI job against the BUSL Consul tree. Additions for Consul:

- The protocol team inventories the license of every directory in the tags it wants to read (OQ-02) before reading any of them.
- Team membership is per product and epic (CR-3). Code shared with ronin follows the rules of every product that uses it (CR-7).

## Consequences

- Implementation of an area cannot start before its protocol document exists.
- Counsel signed off the process for Consul on 2026-12-20 (OQ-01), so Phase 1 is not blocked by it. The license inventory (OQ-02) still comes before the protocol team reads any Consul source.
- AI assistants are treated as possibly contaminated; prompts reference only `docs/`.
- MPL directories (e.g. the `api` package) can be read by the protocol team with attribution, which makes the HTTP API inventory cheaper than for Nomad.

## Alternatives considered

- Port from MPL-2.0 Consul 1.16.x: older feature set (no 1.17+ features, no 2.x changes), still needs a clean room for everything after it.
- Rely on ronin's sign-off: it names Nomad; the risk assessment differs per product.
