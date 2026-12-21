//! Watch keys for blocking reads (STS-3, `http-api.md` §3.4.2).
//!
//! A read watches the keys of what it read, or a whole [`Table`](crate::Table)
//! when that is simpler; a write touches the keys and tables it changed. Keys
//! share hash buckets, so a wake can be spurious: it costs one re-run.
//!
//! What the catalog writes touch:
//! - a node write or delete: `Node(name)` and table `Nodes`;
//! - a service write or delete: `ServiceName(name)` (old and new name),
//!   `NodeServices(node)` and table `Services`; a delete also table
//!   `Checks`, a rename also `ServiceChecks` of the old and the new name;
//! - a check write or delete: `NodeChecks(node)`, `ServiceChecks(name)` of
//!   its service as it is now (none for a node check) and table `Checks`;
//! - a KV write or delete: `KvKey(key)` of each key and table `Kvs`; a
//!   delete also table `Tombstones`, as does a reap (only);
//! - a session create or invalidation: `Session(id)` and table `Sessions`;
//!   the keys it frees as a KV write.
//!
//! What each read watches, so that every move of the index it reports comes
//! with a touch it hears:
//! - `catalog/nodes`: table `Nodes`. Its reported index (`Nodes`, `Services`)
//!   also moves on service writes without a wake, as recorded (run W3).
//! - `catalog/services`: table `Services`.
//! - `catalog/service/:name` and `health/service/:name`:
//!   `ServiceName(name)`, `ServiceChecks(name)`, and `Node(n)` and
//!   `NodeChecks(n)` for each node in its result (a node check moves the
//!   name's entry and touches only `NodeChecks(n)`); with an empty result
//!   also tables `Nodes` and `Services` (the name reports the service-kind
//!   and extinction entries then,
//!   [`Data::service_index`](crate::Data::service_index)).
//! - `catalog/node/:n`, `catalog/node-services/:n`: `Node(n)`,
//!   `NodeServices(n)` and `NodeChecks(n)` (the node's entry moves on all
//!   three).
//! - `health/state/:s`, `health/node/:n`, `health/checks/:s`: table `Checks`.
//! - `kv/:key` of an existing key: `KvKey(key)`; of a missing key, and every
//!   prefix read (`?recurse`, `?keys`): table `Kvs` (a missing key or empty
//!   prefix reports the table's index; for a prefix with entries a write
//!   elsewhere is a spurious wake: the re-run finds the same index, as W2
//!   saw no answer).
//! - `session/list`, `info/:id`, `node/:n`: table `Sessions` (they report
//!   its index).
//!
//! The HTTP blocking loop blocks with
//! [`Reader::watch`](kiyome_state::Reader::watch) on the index of the
//! snapshot it read, never on the client's `?index=`.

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
