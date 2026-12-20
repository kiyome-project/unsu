# ADR-0008: Coverage gates and tooling

- Status: Proposed
- Date: 2026-12-20
- Spec: [08-testing.md](../spec/08-testing.md) §3, [12-decisions.md](../spec/12-decisions.md)

## Context

All code must be tested with measured coverage (D-09). ronin has the gates and tooling in place (ronin ADR-0008).

## Decision

Adopt ronin's gates and tooling unchanged through the shared `xtask` (ADR-0006): cargo-llvm-cov with branch coverage on a pinned nightly; `cargo xtask coverage-gate` with per-crate thresholds from `coverage.toml` (90/80, 95/90 for critical crates) and no drops of more than 0.1 pp against `coverage-baseline.json`; exemptions registered by `cargo xtask exemptions`; cargo-mutants nightly on critical crates.

Critical crates for unsu: `unsu-fsm`, `unsu-state`, `unsu-acl`, `unsu-connect`, `unsu-discochain`, the `unsu-xds` generator and the `unsu-dns` answer builder (COV-3).

## Consequences

- Coverage from E2E and system runs is merged into the gate (COV-7).
- Skeleton crates pass as 'no code' until they contain code.

## Alternatives considered

- Workspace-wide threshold: lets small crates hide behind large ones.
