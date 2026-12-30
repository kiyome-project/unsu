# ADR-0002: openraft for consensus

- Status: Accepted (adopts ronin ADR-0002, 2026-12-20)
- Date: 2026-12-20
- Spec: [05-server.md](../spec/05-server.md) (RFT-001…007), [12-decisions.md](../spec/12-decisions.md)

## Context

unsu needs Raft. Consul uses hashicorp/raft, like Nomad. Reimplementing it wire-compatibly would allow mixed Go/Rust server groups but is large and risky. ronin chose openraft 0.9.x and built the integration (redb log store, stream transport, turmoil tests) in its Phase 0 spike (ronin ADR-0002, accepted).

## Decision

Use openraft 0.9.x through the raft crate shared with ronin (ADR-0006). Raft traffic is unsu-internal over an unsu stream type on the server RPC port.

## Consequences

- Go and Rust servers cannot share a Raft group (NG-2); servers migrate via snapshot restore (SNAP-001/002).
- Agents, WAN federation and peering stay wire-compatible (WIRE-001…003).
- A Go server that tries to join is rejected with a clear error (WIRE-005).
- openraft upgrades happen together with ronin, each with its own ADR and the chaos suite.
- openraft 0.9.26 has no leadership transfer (M4c-Q139), so unsu has its own for `TransferLeader` (`rpc.md` §9.14; M8-Q7, Q20): the leader asks the target, with the unsu call `Unsu.Elect` on port 8300, to call an election with `Trigger::elect`. A voter refuses its vote for `election_timeout_max` after it last heard its leader. With up to three voters the target does not need those votes: a leader's own lease counts from its election and is not renewed, so it votes for the target, and the two are a majority. With more voters the leader pauses its heartbeats first and asks when the leases have ended. Client writes and consistent reads are held meanwhile, for at most 5 s after the target was asked. An upgrade of openraft must keep both rules, or bring a transfer of its own; the test `voters_refuse_a_vote_only_while_their_lease_runs` and those of `crates/unsu-server/tests/transfer.rs` show them.
- `heartbeat_interval` is also the deadline of each `AppendEntries` (M4d-Q69): `performance.raft_multiplier` × 100 ms, for a frame of up to 4 MiB. At the default of 5 the link between two servers needs about 70 Mbit/s (calculated: 4 MiB in 500 ms); below that a large entry is sent again without end.

## Evidence

- ronin ADR: `docs/adr/0002-openraft.md`; Status became Accepted on ronin main in `c6018de` (docs(adr): add ADRs 0001-0011).
- kiyome-crates tag `v0.1.5`: crate `kiyome-raft` on openraft 0.9.25 and redb 4.4.0 (`Cargo.toml` workspace dependencies); tests `replicates_to_all_nodes`, `isolated_leader_cannot_commit_and_majority_continues`, `crashed_nodes_recover_from_disk`, `lagging_node_catches_up_via_snapshot` (`crates/kiyome-raft/tests/cluster.rs`, turmoil) and `redb_log_store_passes_openraft_suite` (`tests/storage_suite.rs`); bench `log_append` (redb vs fjall, `benches/log_append.rs`).
- unsu stream type: ADR-0015 assigns byte `0x55` (unsu openraft stream) on the server RPC port, inside `0x03` when TLS is on; Consul's `0x01` Raft is closed with a WIRE-005 reason ([0015-rpc-port-multiplexing.md](0015-rpc-port-multiplexing.md)).

## Alternatives considered

- Own hashicorp/raft-compatible implementation: would allow a rolling server migration, but the effort is that of a second product.
- A separate openraft integration for unsu: duplicates tested code (ARC-8).
