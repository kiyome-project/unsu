# ADR-0003: redb for Raft log and agent local state

- Status: Proposed
- Date: 2026-12-20
- Spec: [03-architecture.md](../spec/03-architecture.md) §5, [12-decisions.md](../spec/12-decisions.md)

## Context

openraft needs a durable log store; the agent needs crash-safe local state (services, checks, check status, persisted ACL tokens, proxy registrations). ronin compared redb 4.x and fjall 3.x and accepted redb (ronin ADR-0003).

## Decision

Use redb 4.x for both: the Raft log through the shared raft crate, and the agent local state in `unsu-agent`, schema-versioned, with a configurable fsync policy.

## Consequences

- One embedded engine, shared with ronin.
- Consul's KV write rate per server is higher than Nomad's typical write rate; NFR-2 (`bench/writes`) confirms the choice before Phase 1 exit.
- Go Consul data dirs are not readable (NG-3).

## Alternatives considered

- fjall 3.x: better for write-heavy logs, second engine to maintain.
- Files per service/check as Consul does: no transactions, harder crash safety (AGT-003).
