//! The tables, the store types and the write transaction.

use std::sync::Arc;

use imbl::{OrdMap, OrdSet};
use unsu_structs::{HealthCheck, Node, NodeService};

use crate::table::{IndexKey, Table};
use crate::watch::WatchKey;

/// A `(node, ID)` key: services by service ID, checks by check ID.
pub(crate) type Key = (String, String);

/// A secondary index: `(group, primary key)` pairs, ordered by group then key.
pub(crate) type Index = OrdSet<(String, Key)>;

/// unsu's tables at one Raft index.
///
/// Every table is a persistent map, so a clone is cheap and shares structure
/// with the original. Read it through a [`Snapshot`] (it derefs to `Data`).
#[derive(Debug, Clone, Default)]
pub struct Data {
    /// Nodes by name.
    pub(crate) nodes: OrdMap<String, Arc<Node>>,
    /// Services by `(node, service ID)`; by node is a range of this map.
    pub(crate) services: OrdMap<Key, Arc<NodeService>>,
    /// Service keys by service name.
    pub(crate) services_by_name: Index,
    /// Checks by `(node, check ID)`; by node is a range of this map.
    pub(crate) checks: OrdMap<Key, Arc<HealthCheck>>,
    /// `(node, service ID, check ID)` of every check (service ID empty for a
    /// node check).
    pub(crate) checks_by_service: OrdSet<(String, String, String)>,
    /// Check keys by status.
    pub(crate) checks_by_status: Index,
    /// Named index entries unsu models.
    pub(crate) index_entries: OrdMap<IndexKey, u64>,
    /// Index records unsu does not model, by key, kept for the next
    /// snapshot (filled by a restore).
    pub(crate) other_index: OrdMap<String, u64>,
}

impl Data {
    /// The index of a named entry (0 if it has none).
    #[must_use]
    pub fn index_entry(&self, key: &IndexKey) -> u64 {
        self.index_entries.get(key).copied().unwrap_or(0)
    }

    /// Every named entry with its index, in key order.
    pub fn index_entries(&self) -> impl Iterator<Item = (&IndexKey, u64)> {
        self.index_entries.iter().map(|(k, i)| (k, *i))
    }

    /// Index records unsu does not model, by key.
    pub fn other_index_entries(&self) -> impl Iterator<Item = (&str, u64)> {
        self.other_index.iter().map(|(k, i)| (k.as_str(), *i))
    }
}

/// unsu's state store: one writer, any number of readers.
pub type Store = kiyome_state::Store<Data, Table>;
/// A consistent view of the state at one Raft index.
pub type Snapshot = kiyome_state::Snapshot<Data, Table>;
/// A cloneable read handle on a [`Store`].
pub type Reader = kiyome_state::Reader<Data, Table>;

/// The index a read over some tables reports (`http-api.md` §3.4.2): the
/// highest of their indexes. Implemented for the state a [`Snapshot`]
/// derefs to; import the trait to call it on one.
pub trait TableIndexFor {
    /// The highest index of `tables` (0 if none was written).
    fn table_index_for(&self, tables: &[Table]) -> u64;
}

impl TableIndexFor for kiyome_state::State<Data, Table> {
    fn table_index_for(&self, tables: &[Table]) -> u64 {
        tables
            .iter()
            .map(|&t| self.table_index(t))
            .max()
            .unwrap_or(0)
    }
}

/// One Raft entry's writes. Nothing is visible until [`commit`](Self::commit);
/// dropping a `Write` discards it and wakes nobody.
pub struct Write<'a> {
    txn: kiyome_state::Txn<'a, Data, Table>,
}

/// Opens a write for the Raft entry at `index`.
///
/// # Errors
/// [`kiyome_state::Error::IndexNotAfter`] if `index` is not after the store's.
pub fn write(store: &mut Store, index: u64) -> Result<Write<'_>, kiyome_state::Error> {
    Ok(Write {
        txn: store.txn(index)?,
    })
}

impl Write<'_> {
    /// The Raft index this write is at.
    #[must_use]
    pub fn index(&self) -> u64 {
        self.txn.index()
    }

    /// Publishes the writes, wakes the watches on what changed and returns
    /// the new state.
    #[allow(
        clippy::must_use_candidate,
        reason = "the writer commits for the side effect; the snapshot is a convenience"
    )]
    pub fn commit(self) -> Snapshot {
        self.txn.commit()
    }

    /// The data including this write's changes so far.
    pub(crate) fn data(&self) -> &Data {
        self.txn.state()
    }

    pub(crate) fn data_mut(&mut self) -> &mut Data {
        self.txn.data_mut()
    }

    /// Moves the named entry `key` to this write's index.
    pub(crate) fn set_entry(&mut self, key: IndexKey) {
        let index = self.index();
        self.data_mut().index_entries.insert(key, index);
    }

    /// Moves `table`'s index and each key's to this write's index.
    pub(crate) fn touch(&mut self, table: Table, keys: &[WatchKey]) {
        self.txn.touch(table);
        for key in keys {
            self.txn.touch_key(key);
        }
    }
}
