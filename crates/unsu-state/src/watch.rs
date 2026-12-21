//! Watch keys for blocking reads (STS-3, `http-api.md` §3.4.2).
//!
//! A read watches the keys of what it read, or a whole [`Table`](crate::Table)
//! when that is simpler; a write touches the keys and tables it changed. Keys
//! share hash buckets, so a wake can be spurious: it costs one re-run.
//!
//! What the catalog writes touch:
//! - a node write or delete: `Node(name)` and table `Nodes`;
//! - a service write or delete: `ServiceName(name)` (old and new name),
//!   `NodeServices(node)` and table `Services`; a delete also table `Checks`;
//! - a check write or delete: `NodeChecks(node)`, `ServiceChecks(service
//!   name)` and table `Checks`.

/// Something a read wants to hear about when it changes.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum WatchKey {
    /// A node, by name.
    Node(String),
    /// The instances of a service, by service name.
    ServiceName(String),
    /// The services of a node, by node name.
    NodeServices(String),
    /// The checks of a node, by node name.
    NodeChecks(String),
    /// The checks of a service, by service name.
    ServiceChecks(String),
    /// A KV key.
    KvKey(String),
    /// A session, by ID.
    Session(String),
    /// A prepared query, by ID.
    Query(String),
}
