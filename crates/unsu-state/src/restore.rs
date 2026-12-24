//! The state as snapshot records (FSM-3; `snapshot.md` §5, §6): a
//! [`Restore`] rebuilds it from records, and [`register_record`] and
//! [`index_records`] give the records a save writes that are not stored
//! objects as they are. The record types and their order are `unsu-fsm`'s.

use std::collections::BTreeSet;
use std::sync::Arc;

use imbl::ordmap::DiffItem;
use unsu_structs::{
    AutopilotConfig, Coordinate, DirEntry, HealthCheck, IndexEntry, Node, NodeService,
    PreparedQuery, RegisterRequest, Session, SystemMetadataEntry,
};

use crate::catalog::{exact_key, fold, fold_len, folds_equal, key, node_key};
use crate::changes::{Changes, Object};
use crate::data::{Data, Snapshot, Store};
use crate::error::StateError;
use crate::table::{IndexKey, Table};

type State = kiyome_state::State<Data, Table>;
/// An index record's name and where its value comes from.
type Mirror = (&'static str, fn(&State) -> u64);

/// Index records that the 2.1.1 snapshots show equal to another index, and where each one's
/// value comes from: a save derives them, a restore drops them.
// ruling: in all three 2.1.1 snapshots `peer.~:nodes`, `peer.~:services` and `peer.~:checks`
// equal the `nodes`, `services` and `checks` records, and `service_kind.typical` equals
// `peer.~:service_kind.typical` (Phase 1: 54, 22, 22, 54; Phase 0: all 30; Phase 1 wire: 37, 37,
// 36, 37), so they are derived on save and never go stale after a write.
const MIRRORS: [Mirror; 4] = [
    ("peer.~:checks", |s| s.table_index(Table::Checks)),
    ("peer.~:nodes", |s| s.table_index(Table::Nodes)),
    ("peer.~:services", |s| s.table_index(Table::Services)),
    ("service_kind.typical", |s| {
        s.index_entry(&IndexKey::ServiceKind)
    }),
];

/// A state rebuilt from snapshot records, off the store: nothing is visible
/// until [`install`](Self::install), so a restore that fails half way leaves
/// the store as it was.
///
/// Every object is stored as the record has it, `CreateIndex` and
/// `ModifyIndex` included, and joins the secondary indexes a write would
/// put it in. Lock delays start empty: they are local to a replica.
///
/// A record for an object an earlier record stored (the same node, service,
/// check, key, session, query, ...) replaces it: the last one wins. Records
/// are not checked against each other, but for two nodes with one ID, or with
/// names that differ only in case, and for two services or two checks of a
/// node whose IDs do, which are refused: a check names its record's node
/// (which the record itself creates), and a session's node or a lock's session
/// that no record stores is kept as the snapshot has it.
// ruling: duplicates are last-wins for every type, nodes included, so one rule holds — the docs
// record no Go behaviour for duplicate records. References are not validated, as a restore
// installs a state the leader already accepted; a dangling lock stays held until its key is
// written or deleted.
#[derive(Debug, Clone, Default)]
pub struct Restore {
    data: Data,
    tables: Vec<(Table, u64)>,
}

impl Restore {
    /// An empty state.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// A Register record (§6): the node, and its `Service`, `Check` and
    /// `Checks` if set. A service without an ID takes its name, as on a
    /// write; a check belongs to the record's node, whose name it keeps in
    /// its own spelling (`snapshot.md` §6.1), so that this state equals that
    /// of a server that applied the writes (ruling M4d-Q90).
    ///
    /// # Errors
    /// [`StateError::NodeIdTwice`] if another node holds the record's ID, and
    /// [`StateError::NodeNameTwice`] if an earlier record spells the node's
    /// name otherwise: servers must agree on which node an ID or a name means.
    /// [`StateError::IdTwice`] alike for a service or check ID on the node.
    // ruling: M4d-Q78: stored as the archive has it, so a service `Meta` is not held to the
    // limits of a write (`http-api.md` §4.3.1).
    pub fn register(&mut self, req: RegisterRequest) -> Result<(), StateError> {
        let (k, id) = (node_key(&req.node), fold(&req.id));
        // ruling: M4d-Q109
        if let Some(old) = self.data.nodes.get(&k).filter(|n| n.node != req.node) {
            return Err(StateError::NodeNameTwice {
                first: old.node.clone(),
                second: req.node,
            });
        }
        if let Some(other) = self.data.other_holder(&id, &k) {
            return Err(StateError::NodeIdTwice {
                first: other.node.clone(),
                second: req.node,
                id: req.id,
            });
        }
        let node = Node {
            id: req.id,
            node: req.node.clone(),
            address: req.address,
            datacenter: req.datacenter,
            tagged_addresses: req.tagged_addresses,
            meta: req.node_meta,
            locality: req.locality,
            peer_name: req.peer_name,
            create_index: req.create_index,
            modify_index: req.modify_index,
            ..Node::default()
        };
        // Every record of a node carries the node; like every repeated record, the last wins.
        self.data.put_node(k, id, Arc::new(node));
        if let Some(mut s) = req.service {
            if s.id.is_empty() {
                s.id.clone_from(&s.service);
            }
            let k = key(&req.node, &s.id);
            // ruling: M4d-Q111
            if let Some(old) = self.data.services.get(&k).filter(|o| o.id != s.id) {
                return Err(StateError::IdTwice {
                    kind: "service",
                    node: req.node,
                    first: old.id.clone(),
                    second: s.id,
                });
            }
            self.data.put_service(k, Arc::new(*s));
        }
        let checks = req.check.map(|c| *c).into_iter();
        for c in checks.chain(req.checks.into_iter().flatten()) {
            let k = key(&req.node, &c.check_id);
            // ruling: M4d-Q111
            let old = self.data.checks.get(&k);
            if let Some(old) = old.filter(|o| o.check_id != c.check_id) {
                return Err(StateError::IdTwice {
                    kind: "check",
                    node: req.node,
                    first: old.check_id.clone(),
                    second: c.check_id,
                });
            }
            let node = if folds_equal(&c.node, &req.node) {
                c.node
            } else {
                req.node.clone()
            };
            self.data.put_check(k, Arc::new(HealthCheck { node, ..c }));
        }
        Ok(())
    }

    /// A coordinate record: each coordinate under its node and segment.
    pub fn coordinates(&mut self, batch: Vec<Coordinate>) {
        for c in batch {
            let k = exact_key(&c.node, &c.segment);
            self.data.coordinates.insert(k, Arc::new(c));
        }
    }

    /// A session record.
    pub fn session(&mut self, session: Session) {
        self.data.put_session(Arc::new(session));
    }

    /// A KV record, with its lock.
    pub fn kv(&mut self, entry: DirEntry) {
        self.data.put_kv(Arc::new(entry));
    }

    /// A tombstone record.
    pub fn tombstone(&mut self, entry: DirEntry) {
        self.data
            .tombstones
            .insert(entry.key.clone(), Arc::new(entry));
    }

    /// A prepared query record.
    pub fn prepared_query(&mut self, query: PreparedQuery) {
        self.data.put_query(Arc::new(query));
    }

    /// The autopilot record.
    pub fn autopilot(&mut self, config: AutopilotConfig) {
        self.data.autopilot = Some(Arc::new(config));
    }

    /// A system metadata record.
    pub fn system_metadata(&mut self, entry: SystemMetadataEntry) {
        self.data
            .metadata
            .insert(entry.key.clone(), Arc::new(entry));
    }

    /// An index record: a table's index, a named entry
    /// ([`IndexKey::from_name`]), a mirror the save derives (dropped), or
    /// else an index unsu does not model, kept for the next save.
    pub fn index(&mut self, entry: IndexEntry) {
        let IndexEntry { key, value } = entry;
        if let Some(t) = Table::from_name(&key) {
            self.tables.push((t, value));
        } else if let Some(k) = IndexKey::from_name(&key) {
            // ruling: M4d-Q111: the higher value of two spellings of a service name. An index that
            // only moves up never hides a change from a blocking query; the lower one could.
            let old = self.data.index_entries.get(&k).copied();
            let value = match k {
                IndexKey::Service(_) => value.max(old.unwrap_or(0)),
                _ => value,
            };
            self.data.index_entries.insert(k, value);
        } else if !MIRRORS.iter().any(|(m, _)| *m == key) {
            self.data.other_index.insert(key, value);
        }
    }

    /// A record of a type unsu does not model, kept as it is.
    pub fn opaque(&mut self, kind: u8, raw: &[u8]) {
        self.data.opaque.push_back((kind, raw.into()));
    }

    /// Replaces the store's state with this one at Raft `index` and wakes
    /// every watch. The index may be lower than the store's (BQ-2).
    ///
    /// # Errors
    /// [`kiyome_state::Error::ZeroIndex`] for index 0; the store is then
    /// unchanged.
    pub fn install(self, store: &mut Store, index: u64) -> Result<Snapshot, kiyome_state::Error> {
        store.install(index, self.data, self.tables)
    }
}

impl Data {
    /// The Register records of a snapshot (§6, §8.3): per node, by name, one
    /// for the node, then one per service and one per check, by ID. Each
    /// carries the node's fields and indexes.
    pub fn register_records(&self) -> impl Iterator<Item = RegisterRequest> + '_ {
        self.nodes.values().flat_map(move |n| {
            let services = self.node_services(&n.node);
            let checks = self.node_checks(&n.node);
            std::iter::once(node_record(n))
                .chain(services.map(|s| register_record(n, Some(s), None)))
                .chain(checks.map(|c| register_record(n, None, Some(c))))
        })
    }
}

fn len(s: &str) -> u64 {
    u64::try_from(s.len()).unwrap_or(u64::MAX)
}

/// The length of the key made of `s`, which can be longer or shorter than `s`.
fn folded(s: &str) -> u64 {
    u64::try_from(fold_len(s)).unwrap_or(u64::MAX)
}

/// The bytes of strings [`Restore::register`] copies for `req` beyond the record's own
/// ([`node_copy_bytes`], [`service_copy_bytes`], [`check_copy_bytes`]). A record's checks all
/// copy its node's key, so a long name with many checks costs their product (ruling M4d-Q76).
/// Saturating: past `u64` it is over every budget.
///
/// A repeated record that changes a name, service ID, status or node ID also copies the old value
/// as a temporary key, which is not counted: each was counted with its own record, so the copies
/// stay under twice the count.
///
/// Replicated semantics: every server decides by this count, and those it calls, whether a
/// `Restore` entry applies (rulings M4d-Q75, Q80). Servers that count differently answer the same
/// entry differently, so a change needs a migration plan for mixed-version clusters, as a
/// log-format change does (M4c-Q11), also when the in-memory indexes change.
#[must_use]
pub fn register_copy_bytes(req: &RegisterRequest) -> u64 {
    // Once: a long name with many checks would cost its length for each.
    let key = node_key(&req.node);
    let services = req.service.iter().map(|s| service_copy_bytes(&key, s));
    let checks = req.check.iter().map(|c| &**c);
    let checks = checks
        .chain(req.checks.iter().flatten())
        .map(|c| check_copy_bytes(&req.node, &key, c));
    services
        .chain(checks)
        .fold(node_copy_bytes(&req.node, &req.id), u64::saturating_add)
}

/// The copies of a Register record's node name and ID for the node itself: `Node.node` and its
/// [`node_key`], and for an ID that is not empty the ID index's lower-cased ID and key. A key can
/// be longer or shorter than the name. Replicated semantics, as [`register_copy_bytes`].
#[must_use]
pub fn node_copy_bytes(node: &str, id: &str) -> u64 {
    let key = folded(node);
    let names = len(node).saturating_add(key);
    if id.is_empty() {
        names
    } else {
        names.saturating_add(key).saturating_add(folded(id))
    }
}

/// The copies `put_service` makes for a node with the [`node_key`] `node`: the key twice (one in
/// the name index) and the folded name; an empty service ID takes the name first. Replicated
/// semantics, as [`register_copy_bytes`].
#[must_use]
pub fn service_copy_bytes(node: &str, s: &NodeService) -> u64 {
    let name = folded(&s.service);
    let (id, filled) = if s.id.is_empty() {
        (name, len(&s.service))
    } else {
        (folded(&s.id), 0)
    };
    len(node)
        .saturating_add(id)
        .saturating_mul(2)
        .saturating_add(name)
        .saturating_add(filled)
}

/// The copies of a check in a record of the node `node`, whose [`node_key`] is `key`:
/// `HealthCheck.node` unless the check has that name itself, in any spelling, then in `put_check`
/// the key twice (one in the status index), the status, and the service index's node, service ID
/// and check ID, folded. Replicated semantics, as [`register_copy_bytes`].
#[must_use]
pub fn check_copy_bytes(node: &str, key: &str, c: &HealthCheck) -> u64 {
    let name = if folds_equal(&c.node, node) {
        0
    } else {
        len(node)
    };
    len(key)
        .saturating_mul(3)
        .saturating_add(name)
        .saturating_add(folded(&c.check_id).saturating_mul(3))
        .saturating_add(folded(&c.service_id))
        .saturating_add(len(&c.status))
}

/// The node-only Register record of `n` (§6): its node fields, with no `Service` or `Check`.
/// [`register_record`] repeats it in each of the node's service and check records.
#[must_use]
pub fn node_record(n: &Node) -> RegisterRequest {
    RegisterRequest {
        id: n.id.clone(),
        node: n.node.clone(),
        address: n.address.clone(),
        datacenter: n.datacenter.clone(),
        tagged_addresses: n.tagged_addresses.clone(),
        node_meta: n.meta.clone(),
        locality: n.locality.clone(),
        peer_name: n.peer_name.clone(),
        create_index: n.create_index,
        modify_index: n.modify_index,
        ..RegisterRequest::default()
    }
}

/// The Register record of `service` or `check` on `node` (§6).
#[must_use]
pub fn register_record(
    node: &Node,
    service: Option<&NodeService>,
    check: Option<&HealthCheck>,
) -> RegisterRequest {
    RegisterRequest {
        service: service.cloned().map(Box::new),
        check: check.cloned().map(Box::new),
        ..node_record(node)
    }
}

/// The records of every table index, and the mirrors of a table or entry that was written.
fn table_records(state: &State) -> impl Iterator<Item = (String, u64)> {
    let mirrors = MIRRORS
        .iter()
        .map(|(name, of)| ((*name).to_owned(), of(state)))
        .filter(|(_, i)| *i > 0);
    state
        .table_indexes()
        .map(|(t, i)| (t.name().to_owned(), i))
        .chain(mirrors)
}

/// The name of the record of the entry `key`: a node's with its name as the node spells it
/// (§6.1), a service's as the first instance spells it.
// ruling: M4d-Q111: no archive with two spellings of a service name is recorded. The name comes
// from the instances alone, so a server that installed this state saves the same archive.
fn record_name(state: &State, key: &IndexKey) -> String {
    let spelled = match key {
        IndexKey::Node(n) => state.node(n).map(|n| IndexKey::Node(n.node.clone())),
        IndexKey::Service(s) => {
            let first = state.service_nodes(s).next();
            first.map(|(_, s)| IndexKey::Service(s.service.clone()))
        }
        _ => None,
    };
    spelled.as_ref().unwrap_or(key).name()
}

/// The index records of a snapshot of `state`, sorted by name (§6), a node's
/// and a service's by its key but with its name as it is spelled:
/// every table index, every named entry, the derived mirrors of a table or
/// entry that was written, and the index records unsu keeps without
/// modelling.
#[must_use]
pub fn index_records(state: &State) -> Vec<IndexEntry> {
    let mut out: Vec<(String, u64)> = table_records(state)
        .chain(state.index_entries().map(|(k, i)| (k.name(), i)))
        .chain(state.other_index_entries().map(|(k, i)| (k.to_owned(), i)))
        .collect();
    out.sort();
    out.into_iter()
        .map(|(name, value)| {
            let entry = IndexKey::from_name(&name);
            let key = entry.map_or(name, |k| record_name(state, &k));
            IndexEntry { key, value }
        })
        .collect()
}

/// The records of [`index_records`] that differ between two states whose objects differ by
/// `changes`, as they were before and as they are after, in no order: the few of the tables and
/// mirrors whole, and the named entries that moved or that can be spelled otherwise.
// The cost grows with the services on the node: an update of the node or of a node check moves the
// entry of each, as the write itself does (ruling M4d-Q99).
#[must_use]
pub fn index_changes(
    before: &State,
    after: &State,
    changes: &Changes<'_>,
) -> (Vec<IndexEntry>, Vec<IndexEntry>) {
    let moved = before.index_entries.diff(&after.index_entries);
    let moved = moved.map(|item| match item {
        DiffItem::Add(k, _) | DiffItem::Remove(k, _) | DiffItem::Update { new: (k, _), .. } => {
            k.clone()
        }
    });
    // An entry whose index an archive had set to that of this write does not move, but its node
    // or service can still come in another spelling, which can be longer or shorter.
    let objects = changes.removed.iter().chain(&changes.added);
    let spelled = objects.filter_map(|o| match o {
        Object::Node(n) => Some(IndexKey::Node(node_key(&n.node))),
        Object::Service { service, .. } => Some(IndexKey::service(&service.service)),
        _ => None,
    });
    let keys: BTreeSet<IndexKey> = moved.chain(spelled).collect();
    let of = |state: &State| {
        let entries = keys.iter().filter_map(|k| {
            let value = *state.index_entries.get(k)?;
            Some((record_name(state, k), value))
        });
        table_records(state)
            .chain(entries)
            .map(|(key, value)| IndexEntry { key, value })
            .collect()
    };
    (of(before), of(after))
}

#[cfg(test)]
mod tests {
    use unsu_structs::Locality;

    use super::*;

    const NODE: &str = "peer.~:node.";
    const SERVICE: &str = "peer.~:service.";

    // req: FSM-3, SNAP-001
    #[test]
    fn node_record_carries_every_node_field() {
        let map = |k: &str, v: &str| Some([(k.to_owned(), v.to_owned())].into());
        let node = Node {
            id: "id".into(),
            node: "name".into(),
            address: "192.0.2.1".into(),
            datacenter: "dc7".into(),
            tagged_addresses: map("lan", "192.0.2.2"),
            meta: map("rack", "r1"),
            locality: Some(Box::new(Locality {
                region: "region".into(),
                zone: "zone".into(),
            })),
            peer_name: "peer".into(),
            create_index: 5,
            modify_index: 6,
            ..Node::default()
        };
        // Each by its name: a field that is lost or swapped is seen as itself.
        let carries = |r: &RegisterRequest| {
            assert_eq!(r.id, "id");
            assert_eq!(r.node, "name");
            assert_eq!(r.address, "192.0.2.1");
            assert_eq!(r.datacenter, "dc7");
            assert_eq!(r.tagged_addresses, map("lan", "192.0.2.2"));
            assert_eq!(r.node_meta, map("rack", "r1"));
            assert_eq!(r.locality, node.locality);
            assert_eq!(r.peer_name, "peer");
            assert_eq!((r.create_index, r.modify_index), (5, 6));
        };
        let record = node_record(&node);
        carries(&record);
        assert_eq!(record.service, None);
        assert_eq!(record.check, None);
        assert_eq!(record.checks, None);

        let service = NodeService {
            id: "web".into(),
            ..NodeService::default()
        };
        let check = HealthCheck {
            node: "name".into(),
            check_id: "c".into(),
            ..HealthCheck::default()
        };
        let mut restore = Restore::new();
        let both = register_record(&node, Some(&service), Some(&check));
        restore.register(both).unwrap();
        // And back: the node that a restore makes of the record is the same.
        let data = restore.data;
        assert_eq!(data.node("name").map(|n| &**n), Some(&node));
        let records: Vec<_> = data.register_records().collect();
        assert_eq!(records.len(), 3);
        records.iter().for_each(carries);
        assert_eq!(records[0], record);
        assert_eq!(records[1].service.as_deref(), Some(&service));
        assert_eq!(records[2].check.as_deref(), Some(&check));
    }

    // req: SNAP-001, FSM-3
    #[test]
    fn index_changes_are_the_index_records_that_differ() {
        // Entries at 10, the index of the write below: they do not move, but are spelled anew.
        let register = |node: &str, service: &str| RegisterRequest {
            node: node.into(),
            address: "192.0.2.1".into(),
            service: Some(Box::new(NodeService {
                id: "s".into(),
                service: service.into(),
                ..NodeService::default()
            })),
            ..RegisterRequest::default()
        };
        let mut restore = Restore::new();
        for (node, service) in [("k2", "kv"), ("n2", "web")] {
            restore.register(register(node, service)).unwrap();
            for name in [format!("{NODE}{node}"), format!("{SERVICE}{service}")] {
                let entry = IndexEntry {
                    key: name,
                    value: 10,
                };
                restore.index(entry);
            }
        }
        let mut store = Store::new();
        let before = restore.install(&mut store, 9).unwrap();
        let mut w = crate::write(&mut store, 10).unwrap();
        w.ensure_registration(&register("\u{212a}2", "\u{212a}v"))
            .unwrap();
        w.ensure_registration(&register("n3", "db")).unwrap();
        let after = w.state();
        let changes = crate::changes(&before, after);
        let (old, new) = index_changes(&before, after, &changes);
        let names = |records: &[IndexEntry]| -> Vec<String> {
            let named = records.iter().filter(|e| {
                [NODE, SERVICE]
                    .iter()
                    .any(|prefix| e.key.starts_with(prefix))
            });
            named.map(|e| e.key.clone()).collect()
        };
        assert_eq!(names(&old), ["peer.~:node.k2", "peer.~:service.kv"]);
        assert_eq!(
            names(&new),
            [
                "peer.~:node.\u{212a}2",
                "peer.~:node.n3",
                "peer.~:service.db",
                "peer.~:service.\u{212a}v"
            ]
        );
        // What is not listed is the same in both.
        let rest = |state: &State, listed: &[IndexEntry]| -> Vec<IndexEntry> {
            let mut all = index_records(state);
            all.retain(|e| !listed.contains(e));
            all
        };
        assert_eq!(rest(&before, &old), rest(after, &new));
        assert_eq!(rest(&before, &old).len(), 2, "n2 and web");
    }
}
