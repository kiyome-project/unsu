//! Tables and indexes (`docs/spec/03-architecture.md` §2, §4): unsu's state on
//! the shared MVCC engine `kiyome-state`.
//!
//! - [`Data`] holds the tables as persistent maps with their secondary
//!   indexes; read it through a [`Snapshot`] (STS-1, STS-2).
//! - [`Write`] applies one Raft entry with Consul's write semantics, sets
//!   `CreateIndex`/`ModifyIndex`, and marks the [`Table`]s and [`WatchKey`]s
//!   it changed (STS-3). Dropping it discards the entry.
//! - A read reports the index of the tables it reads
//!   ([`TableIndexFor::table_index_for`]) or of a named [`IndexKey`] entry
//!   ([`Data::service_index`]), as `http-api.md` §3.4.2 records per route;
//!   KV reads report theirs through [`KvRead`].
//! - A [`Restore`] rebuilds the state from snapshot records off the store
//!   and installs it; [`register_record`] and [`index_records`] give
//!   the records a save writes.
//! - [`changes`] and [`index_changes`] name what a write changes in those records.
//!
//! Stored objects are the `unsu-structs` wire types, kept as `Arc`s and
//! replaced whole on write.

mod autopilot;
mod catalog;
mod changes;
mod coordinate;
mod data;
mod error;
mod gates;
mod go_regex;
mod kv;
mod metadata;
mod query;
mod restore;
mod session;
mod table;
mod txn;
mod watch;

pub use catalog::{check_node_id, fold, folds_equal, node_key};
pub use changes::{Changes, NodeChange, Object, changes};
pub use data::{Data, Reader, Snapshot, Store, TableIndexFor, Write, write};
pub use error::{INSERTING_NODE, StateError};
pub use gates::{FEATURE_GATES_STATE, FeatureGates};
pub use go_regex::go_regex;
pub use kv::KvRead;
pub use query::{EXPANSION_GROWTH_MAX, expand_query};
pub use restore::{
    Restore, check_copy_bytes, index_changes, index_records, node_copy_bytes, node_record,
    register_copy_bytes, register_record, service_copy_bytes,
};
pub use table::{IndexKey, Table};
pub use txn::read_txn;
pub use watch::WatchKey;
