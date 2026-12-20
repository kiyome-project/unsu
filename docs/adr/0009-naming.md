# ADR-0009: Binary name unsu with CONSUL_* compatibility

- Status: Accepted (adopts ronin ADR-0009, 2026-12-20)
- Date: 2026-12-20
- Spec: [README.md](../spec/README.md) (D-07), [04-compatibility.md](../spec/04-compatibility.md) §3, [12-decisions.md](../spec/12-decisions.md)

## Context

Using the Consul name would raise trademark issues (D-07). Tools and scripts rely on Consul's environment variables, flags and config keys. The project name follows the kiyome naming: unsu (雲手, "cloud hands"), a karate kata.

## Decision

The binary is `unsu`, with no `consul` alias. `CONSUL_*` environment variables, flags and config keys are honoured. Wire-visible identifiers that contain "consul" stay as they are, because tools depend on them: the `.consul` DNS domain, `consul.*` metric names, the `<cluster-id>.consul` trust domain, `server.<dc>.consul` certificate names, and the `consul` CA provider name.

## Consequences

- Scripts call `unsu` instead of `consul`; everything else is unchanged.
- `consul connect envoy` users switch to `unsu connect envoy`; the generated bootstrap is the same.
- Kubernetes images and Helm values that hard-code the `consul` command need an override or a user-provided symlink.

## Evidence

- ronin ADR: `docs/adr/0009-naming.md` (ronin's name changed by its ADR-0015; the CONSUL_*/NOMAD_* compatibility rule stands); Status became Accepted on ronin main in `c6018de` (docs(adr): add ADRs 0001-0011).
- The binary crate is `crates/unsu`; `unsu version` prints `unsu v<version>` and `Compatible with Consul <compat version>` (`crates/unsu/src/main.rs`).
- `CONSUL_*` compatibility is a Phase 1 requirement: D-07 ([README.md](../spec/README.md)) and CLI-002 ([04-compatibility.md](../spec/04-compatibility.md)).

## Alternatives considered

- Ship a `consul` symlink.
- Ship as `consul`.
