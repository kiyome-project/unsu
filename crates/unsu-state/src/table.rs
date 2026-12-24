//! Table names and their Raft indexes.

use crate::catalog::{fold, node_key};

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
}

impl kiyome_state::Tables for Table {
    type Key = crate::watch::WatchKey;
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
        }
    }

    /// The table with this index-record key, if unsu models it.
    #[must_use]
    pub fn from_name(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|t| t.name() == name)
    }
}

/// A named index entry: a type-16 index record that is not a table's,
/// kept per node or per service name or for one service kind
/// (`snapshot.md` §6, §8.2). [`name`](IndexKey::name) is the record's key.
///
/// What moves them (`catalog.rs`):
/// - `Node(n)`: any write of the node `n`, its services or its checks; it
///   goes with the node;
/// - `Service(s)`: a write of an instance of `s`, of a check bound to one,
///   of a node check or a node update on a node with one; it goes with the
///   last instance, which sets `ServiceLastExtinction`;
/// - `ServiceKind`: node inserts and updates and service writes and
///   deletes, not node deletes;
/// - `KindServiceNames`: the first instance of a service name and the
///   removal of its last.
// ruling: `Node(n)` moves on writes of the node's services and checks too — `http-api.md` §4.3
// says `catalog/node/:node` answers "an index of the node's entries"; the snapshot's
// `peer.~:node.*` values (node ModifyIndex) do not contradict it.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum IndexKey {
    /// `peer.~:node.<name>`, by the node's [`node_key`]; [`index_records`](crate::index_records)
    /// gives the record the node's spelling.
    Node(String),
    /// `peer.~:service.<name>`, by the folded name ([`service`](Self::service));
    /// [`index_records`](crate::index_records) gives the record a spelling that is in use.
    Service(String),
    /// `peer.~:service_kind.typical`
    ServiceKind,
    /// `peer.~:service_last_extinction`
    ServiceLastExtinction,
    /// `kind_service_names.typical`
    // ruling: it moves when a service name gains its first instance or loses its last — in the
    // Phase 1 wire snapshot it is 36 (`api-1`, a new name) while `services` is 37 (`api-2`, the
    // same name again); in the other two it equals the last new name (22) or extinction (30).
    KindServiceNames,
}

const NODE: &str = "peer.~:node.";
const SERVICE: &str = "peer.~:service.";
const SERVICE_KIND: &str = "peer.~:service_kind.typical";
const SERVICE_LAST_EXTINCTION: &str = "peer.~:service_last_extinction";
const KIND_SERVICE_NAMES: &str = "kind_service_names.typical";

impl IndexKey {
    /// The entry of the service `name`, in any spelling.
    #[must_use]
    pub fn service(name: &str) -> Self {
        Self::Service(fold(name))
    }

    /// The entry's key in snapshot index records.
    #[must_use]
    pub fn name(&self) -> String {
        match self {
            Self::Node(n) => format!("{NODE}{n}"),
            Self::Service(s) => format!("{SERVICE}{s}"),
            Self::ServiceKind => SERVICE_KIND.to_owned(),
            Self::ServiceLastExtinction => SERVICE_LAST_EXTINCTION.to_owned(),
            Self::KindServiceNames => KIND_SERVICE_NAMES.to_owned(),
        }
    }

    /// The entry with this index-record key, if unsu models it.
    #[must_use]
    pub fn from_name(name: &str) -> Option<Self> {
        match name {
            SERVICE_KIND => Some(Self::ServiceKind),
            SERVICE_LAST_EXTINCTION => Some(Self::ServiceLastExtinction),
            KIND_SERVICE_NAMES => Some(Self::KindServiceNames),
            _ => name
                .strip_prefix(NODE)
                .map(|n| Self::Node(node_key(n)))
                .or_else(|| name.strip_prefix(SERVICE).map(Self::service)),
        }
    }
}
