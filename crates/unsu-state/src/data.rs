//! The tables, the store types and the write transaction.

use std::collections::BTreeSet;
use std::sync::Arc;

use imbl::{OrdMap, OrdSet, Vector};
use unsu_structs::{
    AutopilotConfig, Coordinate, DirEntry, HealthCheck, Node, NodeService, PreparedQuery, Session,
    SystemMetadataEntry,
};

use crate::table::{IndexKey, Table};
use crate::watch::WatchKey;

/// A `(node, ID)` key: services by service ID, checks by check ID, both folded.
pub(crate) type Key = (String, String);

/// A secondary index: `(group, primary key)` pairs, ordered by group then key.
pub(crate) type Index = OrdSet<(String, Key)>;

/// unsu's tables at one Raft index.
///
/// Every table is a persistent map, so a clone is cheap and shares structure
/// with the original. Read it through a [`Snapshot`] (it derefs to `Data`).
///
/// Two `Data` are equal when their replicated state is: the lock delays,
/// which are local to a replica, are left out.
#[derive(Debug, Clone, Default)]
pub struct Data {
    /// Nodes by [`node_key`](crate::node_key), as every key made of a node name below.
    pub(crate) nodes: OrdMap<String, Arc<Node>>,
    /// Node keys by node `ID` without regard to its case (nodes with an ID only; no two share
    /// one).
    pub(crate) nodes_by_id: OrdMap<String, String>,
    /// Services by `(node, service ID)`; by node is a range of this map.
    pub(crate) services: OrdMap<Key, Arc<NodeService>>,
    /// Service keys by folded service name.
    pub(crate) services_by_name: Index,
    /// Checks by `(node, check ID)`; by node is a range of this map.
    pub(crate) checks: OrdMap<Key, Arc<HealthCheck>>,
    /// `(node, service ID, check ID)` of every check, all folded (service ID
    /// empty for a node check).
    pub(crate) checks_by_service: OrdSet<(String, String, String)>,
    /// Check keys by status.
    pub(crate) checks_by_status: Index,
    /// KV entries by key.
    pub(crate) kvs: OrdMap<String, Arc<DirEntry>>,
    /// `(session ID, key)` of every held lock.
    pub(crate) kvs_by_session: OrdSet<(String, String)>,
    /// KV tombstones by key: `Key` and `ModifyIndex` (the delete's) only.
    pub(crate) tombstones: OrdMap<String, Arc<DirEntry>>,
    /// Lock-delay deadlines by key, in Unix nanoseconds of the clock the
    /// invalidating write was given ([`Write::set_now`]).
    // ruling: lock delays are local state, not replicated and not in snapshots
    // (`snapshot.md` §5 has no record type for them): the leader checks one
    // before it proposes an acquire, so a follower's clock never decides an apply.
    pub(crate) lock_delays: OrdMap<String, u64>,
    /// Sessions by ID.
    pub(crate) sessions: OrdMap<String, Arc<Session>>,
    /// `(node, session ID)` of every session.
    pub(crate) sessions_by_node: OrdSet<(String, String)>,
    /// `(hash of node and check, session ID)` for every check that a session names, by
    /// [`check_hash`](crate::session::check_hash). A name can be long and is in the session
    /// already; the ID is shared by the entries of a session.
    // ruling: M5-Q66
    pub(crate) sessions_by_check: OrdSet<(u64, Arc<str>)>,
    /// Coordinates by `(node, segment)`; by node is a range of this map.
    pub(crate) coordinates: OrdMap<Key, Arc<Coordinate>>,
    /// Prepared queries by ID.
    pub(crate) queries: OrdMap<String, Arc<PreparedQuery>>,
    /// `(name in lower case, query ID)` of every query with a name, and of a template without one.
    pub(crate) queries_by_name: OrdSet<(String, String)>,
    /// `(session ID, query ID)` of every query bound to a session.
    pub(crate) queries_by_session: OrdSet<(String, String)>,
    /// System metadata by key.
    pub(crate) metadata: OrdMap<String, Arc<SystemMetadataEntry>>,
    /// The autopilot configuration, once written.
    pub(crate) autopilot: Option<Arc<AutopilotConfig>>,
    /// Named index entries unsu models.
    pub(crate) index_entries: OrdMap<IndexKey, u64>,
    /// Index records unsu does not model, by key, kept for the next
    /// snapshot (filled by a restore).
    pub(crate) other_index: OrdMap<String, u64>,
    /// Snapshot records of types unsu does not model, `(type, msgpack
    /// value)` in the order restored, written back unchanged on save
    /// (FSM-3, ruling R12).
    pub(crate) opaque: Vector<(u8, Arc<[u8]>)>,
}

impl PartialEq for Data {
    fn eq(&self, other: &Self) -> bool {
        // Destructured so that a new field cannot be left out by accident.
        let Self {
            nodes,
            nodes_by_id,
            services,
            services_by_name,
            checks,
            checks_by_service,
            checks_by_status,
            kvs,
            kvs_by_session,
            tombstones,
            lock_delays: _,
            sessions,
            sessions_by_node,
            sessions_by_check,
            coordinates,
            queries,
            queries_by_name,
            queries_by_session,
            metadata,
            autopilot,
            index_entries,
            other_index,
            opaque,
        } = self;
        *nodes == other.nodes
            && *nodes_by_id == other.nodes_by_id
            && *services == other.services
            && *services_by_name == other.services_by_name
            && *checks == other.checks
            && *checks_by_service == other.checks_by_service
            && *checks_by_status == other.checks_by_status
            && *kvs == other.kvs
            && *kvs_by_session == other.kvs_by_session
            && *tombstones == other.tombstones
            && *sessions == other.sessions
            && *sessions_by_node == other.sessions_by_node
            && *sessions_by_check == other.sessions_by_check
            && *coordinates == other.coordinates
            && *queries == other.queries
            && *queries_by_name == other.queries_by_name
            && *queries_by_session == other.queries_by_session
            && *metadata == other.metadata
            && *autopilot == other.autopilot
            && *index_entries == other.index_entries
            && *other_index == other.other_index
            && *opaque == other.opaque
    }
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

    /// Snapshot records of types unsu does not model, `(type, msgpack
    /// value)`, in the order they were restored.
    pub fn opaque_records(&self) -> impl Iterator<Item = (u8, &[u8])> {
        self.opaque.iter().map(|(k, raw)| (*k, &**raw))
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

/// The most bytes that the checks of one [`Write`] take from their services, which have them
/// already: the names and tags, and [`TAG_ITSELF`] for each tag. Replicated semantics: servers
/// that count differently answer the same entry differently.
// ruling: M5-Q63
pub(crate) const CHECK_COPIES_MAX: usize = 64 << 20;

/// The size of a `String` without its text on a 64-bit server; a number, so that every server
/// counts alike.
pub(crate) const TAG_ITSELF: usize = 24;

/// One Raft entry's writes. Nothing is visible until [`commit`](Self::commit);
/// dropping a `Write` discards it and wakes nobody.
pub struct Write<'a> {
    txn: kiyome_state::Txn<'a, Data, Table>,
    /// Wall-clock time in Unix nanoseconds, for lock delays (0 if not set).
    now: u64,
    /// The bytes counted against [`CHECK_COPIES_MAX`] so far, those of a refused check too.
    pub(crate) check_copies: usize,
    /// The nodes, by [`node_key`](crate::node_key), whose services' entries are at this write's
    /// index.
    // ruling: M5-Q65
    pub(crate) moved_nodes: BTreeSet<String>,
    /// Whether the lock delays that are over are gone.
    pub(crate) pruned: bool,
    /// See [`set_unanswered`](Self::set_unanswered).
    pub(crate) unanswered: bool,
}

/// Opens a write for the Raft entry at `index`.
///
/// # Errors
/// [`kiyome_state::Error::IndexNotAfter`] if `index` is not after the store's.
pub fn write(store: &mut Store, index: u64) -> Result<Write<'_>, kiyome_state::Error> {
    Ok(Write::of(store.txn(index)?))
}

impl<'a> Write<'a> {
    pub(crate) fn of(txn: kiyome_state::Txn<'a, Data, Table>) -> Self {
        Self {
            txn,
            now: 0,
            check_copies: 0,
            moved_nodes: BTreeSet::new(),
            pruned: false,
            unanswered: false,
        }
    }

    /// The Raft index this write is at.
    #[must_use]
    pub fn index(&self) -> u64 {
        self.txn.index()
    }

    /// Sets the wall-clock time (Unix nanoseconds) at which a session
    /// invalidated by this write starts the lock delay of its keys
    /// ([`Data::kv_lock_delayed`]). Without it the delays end at
    /// `LockDelay` after the epoch, so they never block.
    pub fn set_now(&mut self, unix_nanos: u64) {
        self.now = unix_nanos;
    }

    /// Says that nobody reads the answer of a [transaction](Self::txn): it counts its results and
    /// its errors and does the same to the state, but has no results and no texts of errors.
    pub fn set_unanswered(&mut self) {
        self.unanswered = true;
    }

    /// The time given to [`set_now`](Self::set_now).
    pub(crate) fn now(&self) -> u64 {
        self.now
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

    /// The state including this write's changes so far; its index is still the one before.
    #[must_use]
    pub fn state(&self) -> &kiyome_state::State<Data, Table> {
        self.txn.state()
    }

    /// The data including this write's changes so far.
    pub(crate) fn data(&self) -> &Data {
        self.txn.state()
    }

    pub(crate) fn data_mut(&mut self) -> &mut Data {
        self.txn.data_mut()
    }

    /// Moves the named entry `key` to this write's index, and wakes the reads of a service with its
    /// entry: each change to what they answer comes by here.
    pub(crate) fn set_entry(&mut self, key: IndexKey) {
        let index = self.index();
        if let IndexKey::Service(name) = &key {
            self.txn.touch_key(&WatchKey::ServiceName(name.clone()));
        }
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

#[cfg(test)]
mod tests {
    use super::*;

    // req: FSM-3
    #[test]
    fn equality_compares_every_field_but_lock_delays() {
        let base = Data::default();
        let changes: [fn(&mut Data); 22] = [
            |d| _ = d.nodes.insert(String::new(), Arc::default()),
            |d| _ = d.nodes_by_id.insert(String::new(), String::new()),
            |d| _ = d.services.insert(Key::default(), Arc::default()),
            |d| _ = d.services_by_name.insert((String::new(), Key::default())),
            |d| _ = d.checks.insert(Key::default(), Arc::default()),
            |d| _ = d.checks_by_service.insert(Default::default()),
            |d| _ = d.checks_by_status.insert((String::new(), Key::default())),
            |d| _ = d.kvs.insert(String::new(), Arc::default()),
            |d| _ = d.kvs_by_session.insert(Key::default()),
            |d| _ = d.tombstones.insert(String::new(), Arc::default()),
            |d| _ = d.sessions.insert(String::new(), Arc::default()),
            |d| _ = d.sessions_by_node.insert(Key::default()),
            |d| _ = d.sessions_by_check.insert((0, Arc::from(""))),
            |d| _ = d.coordinates.insert(Key::default(), Arc::default()),
            |d| _ = d.queries.insert(String::new(), Arc::default()),
            |d| _ = d.queries_by_name.insert(Key::default()),
            |d| _ = d.queries_by_session.insert(Key::default()),
            |d| _ = d.metadata.insert(String::new(), Arc::default()),
            |d| d.autopilot = Some(Arc::default()),
            |d| _ = d.index_entries.insert(IndexKey::ServiceKind, 1),
            |d| _ = d.other_index.insert(String::new(), 1),
            |d| d.opaque.push_back((13, Arc::from(&[0x80_u8][..]))),
        ];
        for (i, change) in changes.iter().enumerate() {
            let mut d = base.clone();
            change(&mut d);
            assert_ne!(d, base, "change {i}");
        }
        let mut d = base.clone();
        d.lock_delays.insert(String::new(), 1);
        assert_eq!(d, base);
    }
}
