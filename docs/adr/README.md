# Architecture decision records

MADR format. Index and status: [spec 12](../spec/12-decisions.md). ADRs that adopt a ronin decision cite the ronin ADR and record only what differs for Consul.

| ADR | Title | Status |
|---|---|---|
| [0001](0001-clean-room-process.md) | Clean-room two-team process for Consul | Accepted |
| [0002](0002-openraft.md) | openraft for consensus | Proposed |
| [0003](0003-redb-storage.md) | redb for Raft log and agent local state | Proposed |
| [0004](0004-gossip.md) | Serf/memberlist: the shared implementation | Accepted (LAN pool proven; WAN, keyring, coordinates pending) |
| [0005](0005-server-rendered-ui.md) | Server-rendered UI with askama, htmx 4 and Tabler | Proposed |
| [0006](0006-shared-crates.md) | Code shared with ronin | Accepted |
| [0007](0007-envoy-xds.md) | Envoy API types and the ADS server | Accepted |
| [0008](0008-coverage-gates.md) | Coverage gates and tooling | Proposed |
| [0009](0009-naming.md) | Binary name unsu with CONSUL_* compatibility | Proposed |
| [0010](0010-dns-server.md) | DNS server on hickory-proto | Accepted |
| [0011](0011-transparent-proxy-redirect.md) | Transparent-proxy traffic redirection | Proposed (Phase 4) |
| [0012](0012-podman-dev-container.md) | Podman dev container is the required toolchain | Proposed |
| [0013](0013-msgpack-codec.md) | msgpack codec | Accepted |
| [0014](0014-domain-model-generation.md) | Domain types generated from the wire schema | Accepted |
| [0015](0015-rpc-port-multiplexing.md) | Server RPC port multiplexing | Accepted (Phase 0 spike, Raft byte 0x55) |
