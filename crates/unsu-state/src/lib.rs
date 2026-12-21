//! Tables and indexes (`docs/spec/03-architecture.md` §2, §4): unsu's state on
//! the shared MVCC engine `kiyome-state`.
//!
//! - [`Data`] holds the tables as persistent maps with their secondary
//!   indexes; read it through a [`Snapshot`] (STS-1, STS-2).
//! - [`Write`] applies one Raft entry with Consul's write semantics, sets
//!   `CreateIndex`/`ModifyIndex`, and marks the [`Table`]s and [`WatchKey`]s
//!   it changed (STS-3). Dropping it discards the entry.
//! - [`TableIndexFor::table_index_for`] is the index a read over some tables
//!   reports (`http-api.md` §3.4.2).
//!
//! Stored objects are the `unsu-structs` wire types, kept as `Arc`s and
//! replaced whole on write.

mod catalog;
mod data;
mod error;
mod table;
mod watch;

pub use data::{Data, Reader, Snapshot, Store, TableIndexFor, Write, write};
pub use error::StateError;
pub use table::Table;
pub use watch::WatchKey;
