# ADR-0003: redb for Raft log and agent local state

- Status: Accepted (adopts ronin ADR-0003, 2026-12-20)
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

## Evidence

- ronin ADR: `docs/adr/0003-redb-storage.md`; Status became Accepted on ronin main in `0f41253` (docs(adr): accept ADR-0003 (redb) with spike evidence).
- kiyome-crates tag `v0.1.5`: crate `kiyome-raft` on openraft 0.9.25 and redb 4.4.0 (`Cargo.toml` workspace dependencies); tests `replicates_to_all_nodes`, `isolated_leader_cannot_commit_and_majority_continues`, `crashed_nodes_recover_from_disk`, `lagging_node_catches_up_via_snapshot` (`crates/kiyome-raft/tests/cluster.rs`, turmoil) and `redb_log_store_passes_openraft_suite` (`tests/storage_suite.rs`); bench `log_append` (redb vs fjall, `benches/log_append.rs`).
- The `bench/writes` check against Consul's write rate (NFR-2) stays a Phase 1 exit item, as the Consequences say.

## Alternatives considered

- fjall 3.x: better for write-heavy logs, second engine to maintain.
- Files per service/check as Consul does: no transactions, harder crash safety (AGT-003).
