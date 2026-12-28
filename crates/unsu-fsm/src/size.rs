//! The size a state saves as: counted in full, or from what a write changes (ruling M4d-Q99).

use kiyome_snapshot::StateBin;
use serde::Serialize;
use unsu_state::{
    Changes, Data, Object, Table, check_copy_bytes, index_changes, node_copy_bytes, node_key,
    node_record, service_copy_bytes,
};
use unsu_structs::{HealthCheck, IndexEntry, Node, NodeService};

use crate::apply::MessageType as M;
use crate::snapshot::{
    RestoreLimits, Sink, SnapshotError, encode, put_object, records, restore_units,
};

/// The state a snapshot derefs to.
pub(crate) type State = kiyome_state::State<Data, Table>;

/// The size of the `state.bin` a save writes: its records' restore units ([`restore_units`])
/// and its bytes, header included (ruling M4d-Q75).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct SavedSize {
    /// The sum of the records' [`restore_units`].
    pub units: u64,
    /// The length of `state.bin`.
    pub bytes: u64,
    /// The bytes of strings a restore of it copies beyond the records' own, which
    /// [`prepare_restore`](crate::prepare_restore) holds to the byte limit too
    /// (`unsu_state::register_copy_bytes`; rulings M4d-Q76, Q80).
    pub copies: u64,
}

pub(crate) fn len(raw: &[u8]) -> u64 {
    u64::try_from(raw.len()).unwrap_or(u64::MAX)
}

impl SavedSize {
    /// The size of one record of type `kind` holding `raw`, without copies.
    fn record(kind: u8, raw: &[u8]) -> Result<Self, SnapshotError> {
        Ok(Self {
            units: restore_units(kind, raw)?,
            // The type byte, then the value.
            bytes: len(raw).saturating_add(1),
            copies: 0,
        })
    }

    // ruling: M4d-Q75: saturating, so a sum past u64 stays over every limit.
    fn plus(self, o: Self) -> Self {
        Self {
            units: self.units.saturating_add(o.units),
            bytes: self.bytes.saturating_add(o.bytes),
            copies: self.copies.saturating_add(o.copies),
        }
    }

    /// Whether [`prepare_restore`](crate::prepare_restore) under `limits` would refuse the
    /// saved state.
    pub(crate) fn over(&self, limits: RestoreLimits) -> bool {
        self.units > limits.max_elements || self.bytes.max(self.copies) > limits.archive.state_bin
    }

    /// Whether this is more than `o` in any dimension.
    pub(crate) fn exceeds(&self, o: Self) -> bool {
        self.units > o.units || self.bytes > o.bytes || self.copies > o.copies
    }
}

/// What a node's Register records have in common.
struct NodeSize {
    /// The node's own record.
    record: SavedSize,
    /// What the record of a service or check has beside that object's own size.
    shared: SavedSize,
    /// The node's [`node_key`].
    key: String,
}

impl NodeSize {
    fn new(node: &Node) -> Result<Self, SnapshotError> {
        let kind = M::Register.id();
        let mut record = SavedSize::record(kind, &encode(&node_record(node))?)?;
        // Every record carries the node name and ID, so each copies them for the node again.
        record.copies = node_copy_bytes(&node.node, &node.id);
        let nil = SavedSize::record(kind, &encode(&None::<()>)?)?;
        Ok(Self {
            record,
            shared: SavedSize {
                units: record.units.saturating_sub(nil.units),
                bytes: record.bytes.saturating_sub(nil.bytes),
                ..record
            },
            key: node_key(&node.node),
        })
    }

    /// The size of the record of `object`, which is on the node: the node's record with its
    /// `nil` `Service` or `Check` replaced by the object (§6).
    fn with<T: Serialize>(&self, object: &T, copies: u64) -> Result<SavedSize, SnapshotError> {
        let size = SavedSize::record(M::Register.id(), &encode(object)?)?;
        Ok(self.shared.plus(SavedSize { copies, ..size }))
    }
}

/// A [`Sink`] that counts the records without writing them, which repeat each node's fields
/// once per service and check: a node is encoded once for all that follow it.
#[derive(Default)]
struct Count<'a> {
    size: SavedSize,
    /// The node of the last Register record.
    node: Option<(&'a Node, NodeSize)>,
}

impl<'a> Sink<'a> for Count<'a> {
    fn raw(&mut self, kind: u8, raw: &[u8]) -> Result<(), SnapshotError> {
        self.size = self.size.plus(SavedSize::record(kind, raw)?);
        Ok(())
    }

    fn register(
        &mut self,
        node: &'a Node,
        service: Option<&NodeService>,
        check: Option<&HealthCheck>,
    ) -> Result<(), SnapshotError> {
        let last = self.node.take().filter(|(n, _)| std::ptr::eq(*n, node));
        let of = match last {
            Some((_, size)) => size,
            None => NodeSize::new(node)?,
        };
        let size = match (service, check) {
            (Some(s), _) => of.with(s, service_copy_bytes(&of.key, s))?,
            (_, Some(c)) => of.with(c, check_copy_bytes(&node.node, &of.key, c))?,
            _ => of.record,
        };
        self.size = self.size.plus(size);
        self.node = Some((node, of));
        Ok(())
    }
}

/// The size of the record of `o`.
fn object_size(o: &Object<'_>) -> Result<SavedSize, SnapshotError> {
    let mut count = Count::default();
    put_object(o, &mut count)?;
    Ok(count.size)
}

/// The size of the `state.bin` [`save_snapshot`](crate::save_snapshot) writes for `state` with
/// `LastIndex` `last_index`, computed in one pass over the stored objects without writing it
/// (ruling M4d-Q75).
///
/// Replicated semantics: every server decides by this size whether a `Restore` entry applies, so
/// anything that changes it (a newly modelled field or index record, another encoding) needs a
/// migration plan for mixed-version clusters, as a log-format change does (M4c-Q11).
///
/// # Errors
/// [`SnapshotError::Encode`] if an object does not encode.
pub fn saved_size(state: &State, last_index: u64) -> Result<SavedSize, SnapshotError> {
    let mut count = Count::default();
    count.size.bytes = header_len(last_index)?;
    records(state, &mut count)?;
    Ok(count.size)
}

/// The length of the `state.bin` header with `LastIndex` `last_index`.
pub(crate) fn header_len(last_index: u64) -> Result<u64, SnapshotError> {
    let mut header = Vec::new();
    StateBin::write_header(&mut header, last_index).map_err(SnapshotError::Encode)?;
    Ok(len(&header))
}

/// The size of `after`, which one entry made of `before`, whose size is `size`, by `changes`: both
/// as [`saved_size`] counts them with the longest header. Only what the entry changed is encoded.
///
/// # Errors
/// [`SnapshotError::Encode`] if a changed object does not encode.
pub(crate) fn size_after(
    size: SavedSize,
    before: &State,
    after: &State,
    changes: &Changes<'_>,
) -> Result<SavedSize, SnapshotError> {
    let (old, new) = index_changes(before, after, changes);
    let mut sum = [size.units, size.bytes, size.copies].map(i128::from);
    let mut add = |size: SavedSize, times: i128| {
        for (sum, n) in sum.iter_mut().zip([size.units, size.bytes, size.copies]) {
            *sum += i128::from(n) * times;
        }
    };
    add(changed(&changes.removed, &old)?, -1);
    add(changed(&changes.added, &new)?, 1);
    for n in &changes.nodes {
        // Each unchanged service and check repeats the node.
        let times = i128::from(n.unchanged);
        add(object_size(&Object::Node(n.old))?, -times);
        add(object_size(&Object::Node(n.new))?, times);
    }
    if let [Ok(units), Ok(bytes), Ok(copies)] = sum.map(u64::try_from) {
        return Ok(SavedSize {
            units,
            bytes,
            copies,
        });
    }
    // ruling: M4d-Q99: a bug; a server that counts right has the size of the full count.
    tracing::error!(size = ?sum, "tracked state size is out of range, counting it anew"); // unsu text
    saved_size(after, u64::MAX)
}

/// The size of the records of `objects` and of the index records `index`.
fn changed(objects: &[Object<'_>], index: &[IndexEntry]) -> Result<SavedSize, SnapshotError> {
    let mut count = Count::default();
    for o in objects {
        put_object(o, &mut count)?;
    }
    for e in index {
        count.put(M::Index, e)?;
    }
    Ok(count.size)
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)] // test-only

    use std::sync::Arc;
    use std::sync::atomic::{AtomicU32, Ordering};

    use kiyome_snapshot::Limits;
    use tracing::span;
    use unsu_structs::go::Bytes;
    use unsu_structs::{DirEntry, KVSRequest};

    use super::*;
    use crate::apply::Fsm;

    /// Counts the ERROR lines, and the others.
    #[derive(Default)]
    struct Errors(AtomicU32, AtomicU32);

    impl tracing::Subscriber for Errors {
        fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, _: &span::Attributes<'_>) -> span::Id {
            span::Id::from_u64(1)
        }
        fn record(&self, _: &span::Id, _: &span::Record<'_>) {}
        fn record_follows_from(&self, _: &span::Id, _: &span::Id) {}
        fn event(&self, event: &tracing::Event<'_>) {
            let error = *event.metadata().level() == tracing::Level::ERROR;
            let lines = if error { &self.0 } else { &self.1 };
            lines.fetch_add(1, Ordering::Relaxed);
        }
        fn enter(&self, _: &span::Id) {}
        fn exit(&self, _: &span::Id) {}
    }

    // req: SNAP-001, ARC-6
    #[test]
    fn a_size_below_zero_is_logged_and_counted_anew() {
        // ruling: M4d-Q99.
        let mut fsm = Fsm::new();
        let kv = |fsm: &mut Fsm, index, op: &str| {
            let req = KVSRequest {
                op: op.into(),
                dir_ent: DirEntry {
                    key: "k".into(),
                    // The delete leaves a tombstone, which is smaller by this.
                    value: Some(Bytes(vec![0; 100])),
                    ..DirEntry::default()
                },
                ..KVSRequest::default()
            };
            let entry = [vec![M::Kvs.id()], encode(&req).unwrap()].concat();
            fsm.apply(index, 0, &entry).unwrap();
            saved_size(&fsm.snapshot(), u64::MAX).unwrap()
        };
        let errors = Arc::new(Errors::default());
        tracing::subscriber::with_default(Arc::clone(&errors), || {
            kv(&mut fsm, 1, "set");
            assert_eq!(errors.0.load(Ordering::Relaxed), 0);
            // Smaller than the entry that goes.
            fsm.size = SavedSize::default();
            let counted = kv(&mut fsm, 2, "delete");
            assert_eq!(fsm.saved_size(), counted);
        });
        assert_eq!(errors.0.load(Ordering::Relaxed), 1);
    }

    // req: SNAP-001, ARC-6
    #[test]
    fn a_full_state_is_logged_once_until_it_has_room() {
        // ruling: M4d-Q100: a write limit of 6000 bytes, and 7/8 of it for the INFO line.
        let limits = RestoreLimits {
            archive: Limits {
                state_bin: 8000,
                small_member: 0,
            },
            max_elements: 1 << 20,
            decoded_bytes: u64::MAX,
            max_structs: usize::MAX,
            max_depth: usize::MAX,
        };
        let mut fsm = Fsm::new().with_state_limits(limits);
        let lines = Arc::new(Errors::default());
        let mut index = 0;
        // Sets `key` so that the state would have `bytes` bytes; the ERROR and INFO lines so far.
        let mut set = |bytes: u64| {
            index += 1;
            let empty = |len| KVSRequest {
                op: "set".into(),
                dir_ent: DirEntry {
                    key: "k".into(),
                    value: Some(Bytes(vec![0; len])),
                    ..DirEntry::default()
                },
                ..KVSRequest::default()
            };
            let mut probe = Fsm::new();
            let put = |fsm: &mut Fsm, len| {
                let entry = [vec![M::Kvs.id()], encode(&empty(len)).unwrap()].concat();
                fsm.apply(index, 0, &entry).unwrap()
            };
            put(&mut probe, 1000);
            // `CreateIndex` and `ModifyIndex` take a byte each here, as in `fsm`.
            let len = usize::try_from(bytes + 1000 - probe.size.bytes).unwrap();
            let refused = matches!(put(&mut fsm, len), crate::Applied::Error(_));
            assert!(refused || fsm.size.bytes == bytes, "{:?}", fsm.size);
            let count = |n: &AtomicU32| n.load(Ordering::Relaxed);
            (refused, count(&lines.0), count(&lines.1))
        };
        tracing::subscriber::with_default(Arc::clone(&lines), || {
            assert_eq!(set(6000), (false, 0, 0));
            assert_eq!(set(6001), (true, 1, 0));
            assert_eq!(set(6500), (true, 1, 0));
            // Accepted, and near the limit.
            assert_eq!(set(5251), (false, 1, 0));
            assert_eq!(set(6001), (true, 1, 0));
            assert_eq!(set(5250), (false, 1, 1));
            assert_eq!(set(5000), (false, 1, 1));
            assert_eq!(set(6001), (true, 2, 1));
        });
    }
}
