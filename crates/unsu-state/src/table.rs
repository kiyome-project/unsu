//! Table names and their Raft indexes.

/// A table of the state store.
///
/// Every table carries the Raft index of its last change: blocking reads
/// report it (`X-Consul-Index`) and snapshots store it as a type-16 index
/// record under the table's [`name`](Table::name) (`snapshot.md` §6, §8.2).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Table {
    /// Nodes.
    Nodes,
    /// Service instances.
    Services,
    /// Health checks.
    Checks,
    /// KV entries.
    Kvs,
    /// KV tombstones.
    Tombstones,
    /// Sessions.
    Sessions,
    /// Network coordinates.
    Coordinates,
    /// Prepared queries.
    PreparedQueries,
    /// System metadata.
    SystemMetadata,
    /// Node inserts and updates, not deletes: the node part of what a
    /// service read reports. Not a Consul table, so not in [`Table::ALL`]
    /// and without an index record.
    // ruling: a service read (`catalog/service/:name`, `health/service/:name`) reports
    // max(NodeRegistrations, Services, Checks), not max(Nodes, Services, Checks) as http-api.md
    // §3.4.2 summarises — index-tables row 2 (a bare node add moved it) and row 17 (deleting a
    // node without services did not) fit no other table set.
    NodeRegistrations,
}

impl Table {
    /// Every table, in declaration order.
    pub const ALL: [Self; 9] = [
        Self::Nodes,
        Self::Services,
        Self::Checks,
        Self::Kvs,
        Self::Tombstones,
        Self::Sessions,
        Self::Coordinates,
        Self::PreparedQueries,
        Self::SystemMetadata,
    ];

    /// The table's key in snapshot index records (observed in the Phase 1
    /// snapshot, `fixtures/snapshot/consul-2.1.1`).
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Nodes => "nodes",
            Self::Services => "services",
            Self::Checks => "checks",
            Self::Kvs => "kvs",
            Self::Tombstones => "tombstones",
            Self::Sessions => "sessions",
            Self::Coordinates => "coordinates",
            Self::PreparedQueries => "prepared-queries",
            Self::SystemMetadata => "system-metadata",
            Self::NodeRegistrations => "node-registrations",
        }
    }

    /// The table with this index-record key, if unsu models it.
    #[must_use]
    pub fn from_name(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|t| t.name() == name)
    }
}
