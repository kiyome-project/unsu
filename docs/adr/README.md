# Architecture decision records

MADR format. Index and status: [spec 12](../spec/12-decisions.md). ADRs that adopt a ronin decision cite the ronin ADR and record only what differs for Consul.

| ADR | Title | Status |
|---|---|---|
| [0001](0001-clean-room-process.md) | Clean-room two-team process for Consul | Accepted (counsel sign-off 2026-12-20, OQ-01) |
| [0002](0002-openraft.md) | openraft for consensus | Accepted (adopts ronin ADR-0002, 2026-12-20) |
| [0003](0003-redb-storage.md) | redb for Raft log and agent local state | Accepted (adopts ronin ADR-0003, 2026-12-20) |
| [0004](0004-gossip.md) | Serf/memberlist: the shared implementation | Accepted (LAN pool, plaintext and encrypted); WAN pool, keyring and coordinates still to prove |
| [0005](0005-server-rendered-ui.md) | Server-rendered UI with askama, htmx 4 and Tabler | Accepted (adopts ronin ADR-0005, 2026-12-20) |
| [0006](0006-shared-crates.md) | Code shared with ronin | Accepted (OQ-05, 2026-12-20) |
| [0007](0007-envoy-xds.md) | Envoy API types and the ADS server | Accepted (2026-12-20) |
| [0008](0008-coverage-gates.md) | Coverage gates and tooling | Accepted (adopts ronin ADR-0008, 2026-12-20) |
| [0009](0009-naming.md) | Binary name unsu with CONSUL_* compatibility | Accepted (adopts ronin ADR-0009, 2026-12-20) |
| [0010](0010-dns-server.md) | DNS server on hickory-proto | Accepted (2026-12-20, spike result) |
| [0011](0011-transparent-proxy-redirect.md) | Transparent-proxy traffic redirection | Proposed (decide in Phase 4) |
| [0012](0012-podman-dev-container.md) | Podman dev container is the required toolchain | Accepted (adopts ronin ADR-0011, 2026-12-20) |
| [0013](0013-msgpack-codec.md) | msgpack codec | Accepted (Phase 0 spike, 2026-12-20) |
| [0014](0014-domain-model-generation.md) | Domain types generated from the wire schema | Accepted (Phase 0 spike with ADR-0013, 2026-12-20) |
| [0015](0015-rpc-port-multiplexing.md) | Server RPC port multiplexing | Accepted (2026-12-20, spike result) |
