//! Consul snapshots: saving the state as an archive and restoring one
//! (FSM-3, SNAP-001, SNAP-002; `docs/protocol/snapshot.md` §4 to §6).
//!
//! `state.bin` is the header `{LastIndex}` and then `[type][msgpack value]`
//! records. Restore reads the archive twice and holds one record at a time
//! (ruling M5-Q76): it decodes every record into a [`Restore`] off the store
//! and installs it only when all of them decoded, so a failed restore leaves
//! the store, its index and its watches as they were. Records of types unsu
//! does not model are kept as they are and written back on save (ruling
//! R12). Values are encoded with `Options::consul()`, under which each
//! modelled record of a Go snapshot re-encodes byte for byte, except a
//! Register record that repeats its node with the node's maps in another
//! Go map order (`rpc.md` §4): unsu keeps one node, the last record's.

use std::io::{self, Read, Write};

use MessageType as M;
use kiyome_codec::{Budget, Options};
use kiyome_snapshot::{
    ArchiveError, Limits, RecordReader, SnapshotMeta, StateBin, StateBinError,
    read_archive_streamed, write_archive_with,
};
use serde::de::{DeserializeOwned, IgnoredAny};
use serde::ser::SerializeStruct as _;
use serde::{Serialize, Serializer};
use unsu_state::{
    Object, Restore, Snapshot, StateError, Store, index_records, register_copy_bytes,
};
use unsu_structs::{
    Coordinate, Coordinates, DirEntry, HealthCheck, Node, NodeService, PreparedQuery,
    RegisterRequest, Session, SystemMetadataEntry,
};

use crate::apply::{Fsm, MessageType};
use crate::size::{SavedSize, State, header_len, len, saved_size};

/// Opaque record types by their place in the persist order (§5): before the
/// catalog (virtual IPs), after sessions (ACLs), after autopilot (legacy
/// intentions, CA, config entries, federation states), and after the index
/// records (peering, resources). Chunking state (29) comes last.
// ruling: these are the IDs §5 lists as persisted that unsu does not model. A listed ID the
// v1.16.1 writer never persists (1, 4, 8, 10, 11, 18, ...) has no restore handler in Consul, so
// it fails the restore as an unknown one does (spec 05 FSM-3: "as Go Consul's does").
const BEFORE_CATALOG: [u8; 2] = [32, 33];
const AFTER_SESSIONS: [u8; 5] = [17, 19, 23, 25, 27];
const AFTER_AUTOPILOT: [u8; 6] = [12, 13, 14, 15, 22, 30];
const AFTER_INDEX: [u8; 4] = [35, 38, 40, 42];
const CHUNKING: u8 = 29;

/// The chunking state with no chunk in flight, as every 2.1.1 snapshot has
/// it: `{ChunkMap: {}}`. Consul always writes one, so a save writes it when
/// no other was restored, and a restore does not keep it.
const EMPTY_CHUNKING_STATE: &[u8] = b"\x81\xa8ChunkMap\x80";

/// The system metadata entry 2.1.1 writes ahead of the CA records (§5).
const FEATURE_GATES_STATE: &str = "feature-gates-state";

/// The limits a restored archive must stay within.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RestoreLimits {
    /// Size limits of the archive's members, checked before they are read.
    pub archive: Limits,
    /// Decode units all of `state.bin`'s records may cost together: one per
    /// record, plus its elements under the rules of
    /// `kiyome_codec::Options::max_elements`. Checked by a pass
    /// that keeps nothing, before any record is decoded.
    pub max_elements: u64,
    /// Bytes of memory that a restore may take: its records once decoded, as
    /// `kiyome_codec::Options::max_bytes` counts them, what the store's maps take for each
    /// object, and the largest record (ruling M5-Q91). For user restores alone: a state that the
    /// cluster took in small writes can count as more than its `state.bin`, and [`check_save`]
    /// does not look at it.
    pub decoded_bytes: u64,
    /// Structs inside each other in one record, as `kiyome_codec::Options::max_struct_depth`
    /// counts them.
    pub max_structs: usize,
    /// Lists, maps and structs inside each other in one record, as
    /// `kiyome_codec::Options::max_depth` counts them.
    pub max_depth: usize,
}

/// The limits [`Fsm::restore`] applies unless [`Fsm::with_restore_limits`]
/// sets others: 1 GiB for `state.bin`, 1 MiB for `meta.json` and
/// `SHA256SUMS`, 2^26 decode units, and 1 GiB decoded. A restore is a trust boundary, so a
/// larger member is refused unread, and a larger state undecoded.
// ruling: 1 GiB is unsu's default, not Consul's (no limit is recorded); the Phase 1 snapshot's
// state.bin is 22 KB. The server config (M4) can override it through `with_restore_limits`.
// ruling: M5-Q91: the bytes bound the memory, the units the work.
pub const DEFAULT_RESTORE_LIMITS: RestoreLimits = RestoreLimits {
    archive: Limits {
        state_bin: 1 << 30,
        small_member: 1 << 20,
    },
    max_elements: 1 << 26,
    decoded_bytes: 1 << 30,
    max_structs: usize::MAX,
    max_depth: usize::MAX,
};

/// The size a state must not exceed, so that a snapshot of it can be built and restored on every
/// server (ruling M4d-Q100): 16 GiB of `state.bin`, and of name copies, and 2^28 units.
///
/// Replicated semantics: every server decides by it whether a write applies, so it changes only
/// with a log-format change (M4c-Q11).
pub const STATE_CEILING: RestoreLimits = RestoreLimits {
    archive: Limits {
        state_bin: 16 << 30,
        small_member: 1 << 20,
    },
    max_elements: 1 << 28,
    decoded_bytes: u64::MAX,
    max_structs: usize::MAX,
    max_depth: usize::MAX,
};

/// `part` of `of` of the size in `limits`.
fn share(limits: RestoreLimits, part: u64, of: u64) -> RestoreLimits {
    RestoreLimits {
        archive: Limits {
            state_bin: limits.archive.state_bin / of * part,
            ..limits.archive
        },
        max_elements: limits.max_elements / of * part,
        ..limits
    }
}

/// The size up to which any write applies, 3/4 of `ceiling`: the rest is kept for deletes, which
/// leave tombstones, and for the upkeep of what is there (ruling M4d-Q100).
pub(crate) fn write_limit(ceiling: RestoreLimits) -> RestoreLimits {
    share(ceiling, 3, 4)
}

/// The size at which a server says that it takes writes again: 7/8 of the write limit, so that
/// writes around the limit do not log in pairs (ruling M4d-Q100).
pub(crate) fn relief(ceiling: RestoreLimits) -> RestoreLimits {
    share(write_limit(ceiling), 7, 8)
}

/// No limit: for the node's own snapshots and installs from its leader,
/// which are not user restores (ruling M4c-Q51).
pub const NO_RESTORE_LIMITS: RestoreLimits = RestoreLimits {
    archive: Limits {
        state_bin: u64::MAX,
        small_member: u64::MAX,
    },
    max_elements: u64::MAX,
    decoded_bytes: u64::MAX,
    max_structs: usize::MAX,
    max_depth: usize::MAX,
};

/// The first record type of Consul Enterprise (§5.1).
const ENTERPRISE: u8 = 64;

/// A snapshot that cannot be saved or restored. After a failed restore the
/// store is unchanged.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum SnapshotError {
    /// The archive is not valid, or writing it failed.
    #[error(transparent)]
    Archive(#[from] ArchiveError),
    /// `state.bin` has no `{LastIndex}` header or a cut record.
    #[error(transparent)]
    StateBin(#[from] StateBinError),
    /// A record type the snapshot format does not persist (§5.1).
    #[error("unrecognized snapshot record type {0}")]
    UnknownRecord(u8),
    /// A record type of 64 or more: Consul Enterprise's (§5.1).
    #[error("snapshot record type {0} is an Enterprise record that unsu cannot restore")]
    Enterprise(u8),
    /// A record that does not decode as its type.
    #[error("snapshot record type {kind}: {source}")]
    Decode {
        /// The record type.
        kind: u8,
        /// The codec's error.
        source: kiyome_codec::Error,
    },
    /// A stored object that does not encode.
    #[error("encoding a snapshot record: {0}")]
    Encode(kiyome_codec::Error),
    /// The `state.bin` header's `LastIndex` is above `meta.json`'s `Index`.
    // ruling: `snapshot.md` §4 says they are equal, but the Phase 1 wire capture has LastIndex 49
    // under Index 50, so a lower header is accepted; the docs record no behaviour for a higher
    // one, which unsu rejects: the FSM cannot have applied past the snapshot's Raft index.
    #[error("state.bin LastIndex {header} is above meta.json Index {meta}")]
    IndexMismatch {
        /// `LastIndex` of the `state.bin` header.
        header: u64,
        /// `Index` of `meta.json`.
        meta: u64,
    },
    /// The records cost more decode units (one per record plus its
    /// elements) than
    /// [`RestoreLimits::max_elements`] (ruling M4c-Q9).
    // unsu text: names the config key (ruling M4c-Q10).
    #[error("snapshot needs more than {limit} decoded elements (limits.restore_max_elements)")]
    Budget {
        /// The budget.
        limit: u64,
    },
    /// `state.bin`, or the whole decompressed archive, is larger than
    /// [`Limits::state_bin`] allows.
    // unsu text: names the config key (ruling M4c-Q10).
    #[error(
        "snapshot {member} is larger than the limit of {limit} bytes (limits.restore_max_bytes)"
    )]
    TooLarge {
        /// `state.bin` or `archive`.
        member: &'static str,
        /// The limit it exceeded.
        limit: u64,
    },
    /// A restore whose records copy more bytes of strings (a node's name into each of its
    /// checks and services, and their indexes) than its byte budget (ruling M4d-Q76).
    // unsu text: names the config key, as `TooLarge` does.
    #[error(
        "snapshot restore copies more than {limit} bytes of names into its records \
         (limits.restore_max_bytes)"
    )]
    CopiesTooLarge {
        /// The budget, [`Limits::state_bin`].
        limit: u64,
    },
    /// A restore whose records decode to more than [`RestoreLimits::decoded_bytes`] (ruling
    /// M5-Q91).
    // unsu text: names the config key, as `TooLarge` does.
    #[error("snapshot decodes to more than {limit} bytes (limits.restore_max_bytes)")]
    DecodedTooLarge {
        /// The budget.
        limit: u64,
    },
    /// A state whose `state.bin` would be over a save's limits (ruling M4d-Q75).
    // unsu text
    #[error(
        "snapshot state.bin would be {bytes} bytes and {units} elements, copying {copies} bytes \
         of names when restored, over the save limit of {max_bytes} bytes and {max_elements} \
         elements"
    )]
    SaveTooLarge {
        /// The saved records' restore units.
        units: u64,
        /// The `state.bin` length.
        bytes: u64,
        /// The bytes of names a restore of it copies ([`SavedSize::copies`]).
        copies: u64,
        /// The units limit.
        max_elements: u64,
        /// The limit of the bytes, and of the copies.
        max_bytes: u64,
    },
    /// A restore whose state would save as more units or bytes than the limits
    /// [`PreparedRestore::check_saved`] was given (ruling M4d-Q75).
    // unsu text
    #[error(
        "restored state would save as {units} elements and {bytes} bytes of state.bin, copying \
         {copies} bytes of names when restored, over the restore ceiling of {max_elements} \
         elements and {max_bytes} bytes"
    )]
    SavesTooLarge {
        /// The saved records' restore units.
        units: u64,
        /// The saved `state.bin` length.
        bytes: u64,
        /// The bytes of names a restore of it copies ([`SavedSize::copies`]).
        copies: u64,
        /// The units limit.
        max_elements: u64,
        /// The limit of the bytes, and of the copies.
        max_bytes: u64,
    },
    /// Records that cannot be one state: two nodes with one ID, or with names that
    /// differ only in case (ruling M4d-Q109).
    #[error(transparent)]
    State(#[from] StateError),
    /// The restored state cannot be installed (index 0).
    #[error(transparent)]
    Install(#[from] kiyome_state::Error),
}

impl SnapshotError {
    /// Whether an archive that was read whole before can give this only when it was damaged since
    /// (ruling M8-Q5). A limit or a refused type is the same on every server with one version of
    /// unsu.
    #[must_use]
    pub fn is_damage(&self) -> bool {
        match self {
            Self::Archive(_)
            | Self::StateBin(_)
            | Self::Decode { .. }
            | Self::IndexMismatch { .. } => true,
            Self::UnknownRecord(_)
            | Self::Enterprise(_)
            | Self::Encode(_)
            | Self::Budget { .. }
            | Self::TooLarge { .. }
            | Self::CopiesTooLarge { .. }
            | Self::DecodedTooLarge { .. }
            | Self::SaveTooLarge { .. }
            | Self::SavesTooLarge { .. }
            | Self::State(_)
            | Self::Install(_) => false,
        }
    }
}

/// The bytes of memory that the records of a restore may take, and how many are left
/// (ruling M5-Q91).
struct Decoded {
    limits: RestoreLimits,
    left: Budget,
    /// The length of the largest record so far.
    largest: u64,
}

impl Decoded {
    fn new(limits: RestoreLimits) -> Self {
        Self {
            limits,
            left: byte_budget(limits.decoded_bytes, limits),
            largest: 0,
        }
    }

    /// Charges the reader's buffer, which grows to twice the largest record and stays.
    fn record(&mut self, raw: &[u8]) -> Result<(), SnapshotError> {
        let more = len(raw).saturating_sub(self.largest);
        self.largest = self.largest.saturating_add(more);
        self.charge(more.saturating_mul(2))
    }

    /// The value of the record `raw`.
    fn value<T: DeserializeOwned>(&mut self, kind: u8, raw: &[u8]) -> Result<T, SnapshotError> {
        let limit = self.limits.decoded_bytes;
        let error = |source| match source {
            kiyome_codec::Error::ByteBudget { .. } => SnapshotError::DecodedTooLarge { limit },
            source => SnapshotError::Decode { kind, source },
        };
        let (value, used) =
            kiyome_codec::from_slice_partial_budget(raw, &mut self.left).map_err(error)?;
        // A list with more elements than its struct has fields.
        match raw.len() - used {
            0 => Ok(value),
            n => Err(error(kiyome_codec::Error::TrailingBytes(n))),
        }
    }

    fn charge(&mut self, bytes: u64) -> Result<(), SnapshotError> {
        let left = (self.left.remaining_bytes().checked_sub(bytes)).ok_or(
            SnapshotError::DecodedTooLarge {
                limit: self.limits.decoded_bytes,
            },
        )?;
        self.left = byte_budget(left, self.limits);
        Ok(())
    }

    /// Charges the store's maps for `objects`, and the strings that they copy.
    fn stored(&mut self, objects: usize, copied: &[&str]) -> Result<(), SnapshotError> {
        let copied = (copied.iter()).fold(0, |sum: u64, s| sum.saturating_add(len(s.as_bytes())));
        self.charge(times(objects, OBJECT_BYTES).saturating_add(copied))
    }

    /// Charges the store's maps for the `listed` elements of a record's list, and each `T` once
    /// more: the list is held until all of them are stored.
    fn listed<T>(&mut self, listed: usize) -> Result<(), SnapshotError> {
        let each = OBJECT_BYTES.saturating_add(times(size_of::<T>(), 1));
        self.charge(times(listed, each))
    }
}

fn times(n: usize, bytes: u64) -> u64 {
    u64::try_from(n).unwrap_or(u64::MAX).saturating_mul(bytes)
}

/// What the store takes for an object beside its decoded bytes: its places in the maps, the
/// counts of its `Arc`, and what the allocator adds. Measured with short names, 120 (a node) to
/// 320 bytes (a session).
const OBJECT_BYTES: u64 = 300;

/// What a record that is kept as it is takes beside its own bytes: its place in the list, and the
/// two counts of its `Arc`.
const OPAQUE_BYTES: u64 = 40;

/// A budget of `bytes`, and of the nesting of `limits`: the elements are counted by then.
fn byte_budget(bytes: u64, limits: RestoreLimits) -> Budget {
    let mut options = Options::default();
    options.max_bytes = Some(bytes);
    options.max_struct_depth = Some(limits.max_structs);
    options.max_depth = Some(limits.max_depth);
    Budget::with_options(options)
}

/// The bytes of strings a restore may copy beyond its records' own, and how many are left
/// (ruling M4d-Q76).
struct Copies {
    limit: u64,
    used: u64,
}

/// Files one record into `r`, within `decoded`; a Register record's copies are charged to
/// `copies` first.
fn restore_record(
    r: &mut Restore,
    kind: u8,
    raw: &[u8],
    copies: &mut Copies,
    decoded: &mut Decoded,
) -> Result<(), SnapshotError> {
    if kind >= ENTERPRISE {
        return Err(SnapshotError::Enterprise(kind));
    }
    match MessageType::from_id(kind) {
        Some(M::Register) => {
            let req: RegisterRequest = decoded.value(kind, raw)?;
            // ruling: M4d-Q76: refused before the copies are made.
            let names = register_copy_bytes(&req);
            copies.used = copies.used.saturating_add(names);
            if copies.used > copies.limit {
                return Err(SnapshotError::CopiesTooLarge {
                    limit: copies.limit,
                });
            }
            let listed = req.checks.as_ref().map_or(0, Vec::len);
            decoded.listed::<HealthCheck>(listed)?;
            // A record with a service or a check only repeats its node.
            let alone = usize::from(req.service.is_some()) + usize::from(req.check.is_some());
            decoded.stored(alone.max(1), &[])?;
            decoded.charge(names)?;
            r.register(req)?;
        }
        Some(M::Kvs) => {
            let entry: DirEntry = decoded.value(kind, raw)?;
            // By key, and for a lock by session.
            decoded.stored(1, &[&entry.key, &entry.key, &entry.session])?;
            r.kv(entry);
        }
        Some(M::Session) => {
            let session: Session = decoded.value(kind, raw)?;
            // By ID, by node, and by each check, which share one more copy of the ID.
            let checks = [
                session.checks.as_ref().map_or(0, Vec::len),
                session.node_checks.as_ref().map_or(0, Vec::len),
                session.service_checks.as_ref().map_or(0, Vec::len),
            ];
            let id = &*session.id;
            decoded.stored(
                1 + checks.iter().sum::<usize>(),
                &[id, id, id, &session.node],
            )?;
            r.session(session);
        }
        Some(M::Tombstone) => {
            let entry: DirEntry = decoded.value(kind, raw)?;
            decoded.stored(1, &[&entry.key])?;
            r.tombstone(entry);
        }
        Some(M::CoordinateBatchUpdate) => {
            let batch = decoded.value::<Coordinates>(kind, raw)?.unwrap_or_default();
            decoded.listed::<Coordinate>(batch.len())?;
            for c in &batch {
                decoded.stored(0, &[&c.node, &c.segment])?;
            }
            r.coordinates(batch);
        }
        Some(M::PreparedQuery) => {
            let query: PreparedQuery = decoded.value(kind, raw)?;
            // By ID, by name, and by session.
            let id = &*query.id;
            decoded.stored(1, &[id, id, id, &query.name, &query.session])?;
            r.prepared_query(query);
        }
        Some(M::Autopilot) => r.autopilot(decoded.value(kind, raw)?),
        Some(M::SystemMetadata) => {
            let entry: SystemMetadataEntry = decoded.value(kind, raw)?;
            decoded.stored(1, &[&entry.key])?;
            r.system_metadata(entry);
        }
        Some(M::Index) => {
            let entry = decoded.value(kind, raw)?;
            decoded.stored(1, &[])?;
            r.index(entry);
        }
        // The save writes it when there is none.
        _ if kind == CHUNKING && raw == EMPTY_CHUNKING_STATE => {}
        _ if [
            &BEFORE_CATALOG[..],
            &AFTER_SESSIONS,
            &AFTER_AUTOPILOT,
            &AFTER_INDEX,
            &[CHUNKING],
        ]
        .iter()
        .any(|group| group.contains(&kind)) =>
        {
            decoded.charge(len(raw).saturating_add(OPAQUE_BYTES))?;
            r.opaque(kind, raw);
        }
        _ => return Err(SnapshotError::UnknownRecord(kind)),
    }
    Ok(())
}

/// Charges the record `raw` of type `kind` to `budget`, a part of `limit`: 1, plus its
/// elements under the rules of `kiyome_codec::Options::max_elements`. Allocates nothing.
fn charge(kind: u8, raw: &[u8], budget: &mut Budget, limit: u64) -> Result<(), SnapshotError> {
    // ruling: M4c-Q9 (amended): each record costs one unit besides its elements, so records of
    // scalars (an opaque `nil`) are counted too.
    let Some(left) = budget.remaining().checked_sub(1) else {
        return Err(SnapshotError::Budget { limit });
    };
    *budget = Budget::new(left);
    kiyome_codec::from_slice_partial_budget::<IgnoredAny>(raw, budget).map_err(|source| {
        match source {
            kiyome_codec::Error::Budget { .. } => SnapshotError::Budget { limit },
            source => SnapshotError::Decode { kind, source },
        }
    })?;
    Ok(())
}

/// One record's cost under the restore element budget ([`RestoreLimits::max_elements`]): 1,
/// plus its elements (ruling M4c-Q9). `kind` is the record type, `raw` its msgpack value.
///
/// # Errors
/// [`SnapshotError::Decode`] if `raw` is not a msgpack value.
pub fn restore_units(kind: u8, raw: &[u8]) -> Result<u64, SnapshotError> {
    let mut budget = Budget::new(u64::MAX);
    charge(kind, raw, &mut budget, u64::MAX)?;
    Ok(u64::MAX - budget.remaining())
}

pub(crate) fn encode<T: Serialize>(value: &T) -> Result<Vec<u8>, SnapshotError> {
    kiyome_codec::to_vec_with(value, Options::consul()).map_err(SnapshotError::Encode)
}

/// Where a save's records go: a `state.bin` ([`Bin`]), or the count of its size
/// ([`saved_size`]). `'a` is the state's.
pub(crate) trait Sink<'a> {
    /// One record of type `kind` holding the msgpack value `raw`.
    fn raw(&mut self, kind: u8, raw: &[u8]) -> Result<(), SnapshotError>;

    /// The Register record of `node`, or of `service` or `check` on it, which repeats the node's
    /// fields (§6, §8.3).
    fn register(
        &mut self,
        node: &'a Node,
        service: Option<&NodeService>,
        check: Option<&HealthCheck>,
    ) -> Result<(), SnapshotError>;

    /// One record of `kind` holding `value`.
    fn put<T: Serialize>(&mut self, kind: MessageType, value: &T) -> Result<(), SnapshotError> {
        self.raw(kind.id(), &encode(value)?)
    }
}

/// A [`Sink`] that writes `state.bin` record by record (ruling M4d-Q101).
struct Bin<'w> {
    out: &'w mut dyn Write,
    /// The record being written, so that each is one write.
    record: Vec<u8>,
}

/// [`unsu_state::register_record`] without the copy of its parts, which can take gigabytes for one
/// service: they would be freed on a thread whose memory no other one uses again (ruling M5-Q95).
struct Registered<'a> {
    node: &'a Node,
    service: Option<&'a NodeService>,
    check: Option<&'a HealthCheck>,
}

impl Serialize for Registered<'_> {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        let n = self.node;
        let mut st = s.serialize_struct("RegisterRequest", 15)?;
        st.serialize_field("Address", &n.address)?;
        st.serialize_field("Check", &self.check)?;
        st.serialize_field("Checks", &None::<()>)?;
        st.serialize_field("CreateIndex", &n.create_index)?;
        st.serialize_field("Datacenter", &n.datacenter)?;
        st.serialize_field("ID", &n.id)?;
        st.serialize_field("Locality", &n.locality)?;
        st.serialize_field("ModifyIndex", &n.modify_index)?;
        st.serialize_field("Node", &n.node)?;
        st.serialize_field("NodeMeta", &n.meta)?;
        st.serialize_field("PeerName", &n.peer_name)?;
        st.serialize_field("Service", &self.service)?;
        st.serialize_field("SkipNodeUpdate", &false)?;
        st.serialize_field("TaggedAddresses", &n.tagged_addresses)?;
        st.serialize_field("Token", "")?;
        st.end()
    }
}

impl<'a> Sink<'a> for Bin<'_> {
    fn raw(&mut self, kind: u8, raw: &[u8]) -> Result<(), SnapshotError> {
        self.record.clear();
        StateBin::write_record(&mut self.record, kind, raw);
        Ok(self.out.write_all(&self.record).map_err(ArchiveError::Io)?)
    }

    fn register(
        &mut self,
        node: &'a Node,
        service: Option<&NodeService>,
        check: Option<&HealthCheck>,
    ) -> Result<(), SnapshotError> {
        self.put(
            M::Register,
            &Registered {
                node,
                service,
                check,
            },
        )
    }
}

/// Sends the record of `o` to `sink`.
pub(crate) fn put_object<'a, S: Sink<'a>>(
    o: &Object<'a>,
    sink: &mut S,
) -> Result<(), SnapshotError> {
    match *o {
        Object::Node(node) => sink.register(node, None, None),
        Object::Service { node, service } => sink.register(node, Some(service), None),
        Object::Check { node, check } => sink.register(node, None, Some(check)),
        Object::Coordinate(c) => sink.put(M::CoordinateBatchUpdate, &[c]),
        Object::Session(s) => sink.put(M::Session, s),
        Object::Kv(e) => sink.put(M::Kvs, e),
        Object::Tombstone(t) => sink.put(M::Tombstone, t),
        Object::Query(q) => sink.put(M::PreparedQuery, q),
        Object::Autopilot(a) => sink.put(M::Autopilot, a),
        Object::Metadata(e) => sink.put(M::SystemMetadata, e),
    }
}

/// Sends the records of `state` to `sink`, in the order of [`Fsm::save`].
pub(crate) fn records<'a, S: Sink<'a>>(
    state: &'a State,
    sink: &mut S,
) -> Result<(), SnapshotError> {
    let opaque = |sink: &mut S, kinds: &[u8]| -> Result<(), SnapshotError> {
        for &kind in kinds {
            for (_, raw) in state.opaque_records().filter(|(k, _)| *k == kind) {
                sink.raw(kind, raw)?;
            }
        }
        Ok(())
    };
    opaque(sink, &BEFORE_CATALOG)?;
    for node in state.nodes() {
        put_object(&Object::Node(node), sink)?;
        for service in state.node_services(&node.node) {
            put_object(&Object::Service { node, service }, sink)?;
        }
        for check in state.node_checks(&node.node) {
            put_object(&Object::Check { node, check }, sink)?;
        }
    }
    for c in state.coordinates() {
        put_object(&Object::Coordinate(c), sink)?;
    }
    for s in state.sessions() {
        put_object(&Object::Session(s), sink)?;
    }
    opaque(sink, &AFTER_SESSIONS)?;
    for e in state.kv_entries() {
        put_object(&Object::Kv(e), sink)?;
    }
    for t in state.tombstones() {
        put_object(&Object::Tombstone(t), sink)?;
    }
    for q in state.prepared_queries() {
        put_object(&Object::Query(q), sink)?;
    }
    if let Some(a) = state.autopilot_config() {
        put_object(&Object::Autopilot(a), sink)?;
    }
    let (early, metadata): (Vec<_>, Vec<_>) = state
        .system_metadata_entries()
        .partition(|e| e.key == FEATURE_GATES_STATE);
    for e in early {
        put_object(&Object::Metadata(e), sink)?;
    }
    opaque(sink, &AFTER_AUTOPILOT)?;
    for e in metadata {
        put_object(&Object::Metadata(e), sink)?;
    }
    for e in index_records(state) {
        sink.put(M::Index, &e)?;
    }
    opaque(sink, &AFTER_INDEX)?;
    if state.opaque_records().any(|(k, _)| k == CHUNKING) {
        opaque(sink, &[CHUNKING])
    } else {
        sink.raw(CHUNKING, EMPTY_CHUNKING_STATE)
    }
}

/// [`saved_size`] of `snap` with `LastIndex` `last_index`, refused when it is over `limits`:
/// more units than `max_elements`, or more bytes or name copies than `archive.state_bin`. An
/// accepted state also passes [`prepare_restore`] under `limits`, but for their `decoded_bytes`
/// (rulings M4d-Q75, Q77, Q80).
///
/// # Errors
/// [`SnapshotError::SaveTooLarge`] over `limits`; [`SnapshotError::Encode`] if an object does
/// not encode.
pub fn check_save(
    snap: &Snapshot,
    last_index: u64,
    limits: RestoreLimits,
) -> Result<SavedSize, SnapshotError> {
    check_counted(saved_size(snap, u64::MAX)?, last_index, limits)
}

/// [`check_save`] of a state whose [`saved_size`] with the longest header is `size`.
///
/// # Errors
/// [`SnapshotError::SaveTooLarge`] over `limits`.
pub fn check_counted(
    size: SavedSize,
    last_index: u64,
    limits: RestoreLimits,
) -> Result<SavedSize, SnapshotError> {
    let shorter = header_len(u64::MAX)?.saturating_sub(header_len(last_index)?);
    let size = SavedSize {
        bytes: size.bytes.saturating_sub(shorter),
        ..size
    };
    if size.over(limits) {
        return Err(SnapshotError::SaveTooLarge {
            units: size.units,
            bytes: size.bytes,
            copies: size.copies,
            max_elements: limits.max_elements,
            max_bytes: limits.archive.state_bin,
        });
    }
    Ok(size)
}

/// Writes `snap` as a snapshot archive to `out`; [`Fsm::save`] with the point-in-time state
/// given, so a caller can take the [`Snapshot`] on the apply path and write it elsewhere.
/// A state over `limits` ([`check_save`]) is refused before anything is written (ruling
/// M4d-Q75). `state.bin` goes into the archive record by record and is never held whole (ruling
/// M4d-Q101).
///
/// # Errors
/// As [`Fsm::save`], and [`SnapshotError::SaveTooLarge`] over `limits`. After an error `out` holds
/// a partial archive that must be thrown away.
pub fn save_snapshot<W: Write>(
    snap: &Snapshot,
    out: W,
    meta: &SnapshotMeta,
    mtime: u64,
    limits: RestoreLimits,
) -> Result<W, SnapshotError> {
    let size = check_save(snap, meta.index, limits)?;
    write_sized(snap, out, meta, mtime, size.bytes)
}

/// [`save_snapshot`] of a state whose `state.bin` was counted as `bytes` long. The archive names
/// that length before the records are written, so another one fails the save
/// ([`ArchiveError::Size`]): the count is wrong then.
fn write_sized<W: Write>(
    snap: &Snapshot,
    out: W,
    meta: &SnapshotMeta,
    mtime: u64,
    bytes: u64,
) -> Result<W, SnapshotError> {
    let mut header = Vec::new();
    StateBin::write_header(&mut header, meta.index).map_err(SnapshotError::Encode)?;
    // The archive's writer takes only I/O errors, so another one is kept here.
    let mut failed = None;
    let written = write_archive_with(out, meta, bytes, mtime, |out| {
        out.write_all(&header)?;
        let record = Vec::new();
        records(snap, &mut Bin { out, record }).map_err(|e| match e {
            SnapshotError::Archive(ArchiveError::Io(e)) => e,
            e => {
                let text = e.to_string();
                failed = Some(e);
                io::Error::other(text)
            }
        })
    });
    match failed {
        Some(e) => Err(e),
        None => Ok(written?),
    }
}

impl Fsm {
    /// Writes the current state as a snapshot archive to `out` and returns
    /// `out`. `meta` is the Raft metadata (its `Size` is filled in and its
    /// `Index` is the header's `LastIndex`); `mtime` is the tar entries'
    /// time in Unix seconds.
    ///
    /// Records follow the persist order of `snapshot.md` §5: Register records
    /// per node (node, services, checks), coordinates, sessions, KV,
    /// tombstones, queries, autopilot (if set), system metadata, index
    /// records by name, and chunking state last. Opaque records are written
    /// grouped by type, each type at its slot of that order: within a type
    /// they keep the order they were restored in, but records of different
    /// types that were interleaved in the restored file are regrouped.
    ///
    /// No size limit ([`NO_RESTORE_LIMITS`]): the server saves through [`save_snapshot`] with
    /// the apply ceiling.
    ///
    /// # Errors
    /// [`SnapshotError::Archive`] if writing fails, [`SnapshotError::Encode`]
    /// if an object does not encode.
    // ruling: the save reproduces the one 2.1.1 order exception (§5): `feature-gates-state` goes
    // after autopilot and before the CA records, the other system metadata after the federation
    // states; so a restored Go snapshot saves back byte-identical. Restore takes any order.
    pub fn save<W: Write>(
        &self,
        out: W,
        meta: &SnapshotMeta,
        mtime: u64,
    ) -> Result<W, SnapshotError> {
        save_snapshot(&self.snapshot(), out, meta, mtime, NO_RESTORE_LIMITS)
    }

    /// Replaces the state with a snapshot archive's, at the archive's
    /// `meta.json` index, and returns that metadata. The index may move
    /// backwards; every watch wakes (BQ-2).
    ///
    /// The archive must stay within the restore limits
    /// ([`DEFAULT_RESTORE_LIMITS`], or [`Fsm::with_restore_limits`]): its
    /// members within their sizes, and all its records together within the
    /// element budget, which a first pass checks before any record is
    /// decoded, and within the byte budget while they are. Records are applied
    /// in file order through a [`Restore`]: a
    /// duplicate record replaces the earlier one (last wins), two nodes with
    /// one ID are refused, and references between records are not checked.
    ///
    /// # Errors
    /// [`SnapshotError`] for an invalid or too large archive, records over
    /// the element budget ([`SnapshotError::Budget`]) or the byte budget
    /// ([`SnapshotError::DecodedTooLarge`]), a record type
    /// that is not persisted (§5.1), a record that does not decode, two
    /// nodes with one ID ([`SnapshotError::State`]), or index 0. The store
    /// is then unchanged.
    pub fn restore(&mut self, archive: &[u8]) -> Result<SnapshotMeta, SnapshotError> {
        self.restore_within(archive, self.restore_limits)
    }

    /// [`restore`](Self::restore) under `limits` instead of this machine's
    /// own; [`NO_RESTORE_LIMITS`] for a snapshot that is not a user restore
    /// (ruling M4c-Q51).
    ///
    /// # Errors
    /// As [`restore`](Self::restore).
    pub fn restore_within(
        &mut self,
        archive: &[u8],
        limits: RestoreLimits,
    ) -> Result<SnapshotMeta, SnapshotError> {
        let prepared = prepare_restore(|| Ok(archive), limits)?;
        let meta = prepared.meta.clone();
        self.install_restore(prepared, meta.index)?;
        Ok(meta)
    }

    /// Replaces the state with `prepared`'s at store index `index`; the
    /// tables take the archive's indexes (ruling M4c-Q36). Every watch
    /// wakes (BQ-2).
    ///
    /// # Errors
    /// [`SnapshotError::Install`] for index 0; the store is then unchanged.
    pub fn install_restore(
        &mut self,
        prepared: PreparedRestore,
        index: u64,
    ) -> Result<(), SnapshotError> {
        prepared.restore.install(&mut self.store, index)?;
        self.size = prepared.size;
        Ok(())
    }
}

/// An archive decoded off the store by [`prepare_restore`], for
/// [`Fsm::install_restore`].
#[derive(Debug)]
pub struct PreparedRestore {
    restore: Restore,
    meta: SnapshotMeta,
    /// What the state saves as, with the longest header.
    size: SavedSize,
}

impl PreparedRestore {
    /// The archive's `meta.json`.
    #[must_use]
    pub fn meta(&self) -> &SnapshotMeta {
        &self.meta
    }

    /// The size the restored state saves as ([`saved_size`], with the longest header), which
    /// must stay within `limits` as in [`check_save`]. A node's
    /// fields are repeated in each of its service and check records, so the saved state can
    /// be many times the archive (ruling M4d-Q75). The same state gives the same answer on
    /// every server.
    ///
    /// # Errors
    /// [`SnapshotError::SavesTooLarge`] over `limits`.
    pub fn check_saved(&self, limits: RestoreLimits) -> Result<SavedSize, SnapshotError> {
        let size = self.size;
        if size.over(limits) {
            return Err(SnapshotError::SavesTooLarge {
                units: size.units,
                bytes: size.bytes,
                copies: size.copies,
                max_elements: limits.max_elements,
                max_bytes: limits.archive.state_bin,
            });
        }
        Ok(size)
    }
}

/// One pass over the archive that `open` gives: its metadata, and what `state` made of `state.bin`,
/// which counts only as the archive held.
fn read_state<R: Read, T>(
    open: impl Fn() -> io::Result<R>,
    limits: Limits,
    state: impl FnOnce(RecordReader<&mut dyn Read>) -> T,
) -> Result<(SnapshotMeta, T), SnapshotError> {
    let input = open().map_err(ArchiveError::Io)?;
    let read = read_archive_streamed(input, limits, |bin| {
        Ok::<_, ArchiveError>(state(RecordReader::new(bin)))
    });
    read.map_err(|e| match e {
        // Both follow `limits.restore_max_bytes`; the small members have no key.
        ArchiveError::TooLarge {
            member: member @ ("state.bin" | "archive"),
            limit,
        } => SnapshotError::TooLarge { member, limit },
        e => SnapshotError::Archive(e),
    })
}

/// Reads, checks and decodes an archive as [`Fsm::restore_within`] does,
/// without installing it, and counts what its state saves as. `open` gives the archive from its
/// start. It is called twice, so that `state.bin` is never held whole: the first pass checks the
/// archive, the header and the element budget and keeps nothing, the second decodes record by
/// record (ruling M5-Q76).
///
/// # Errors
/// As [`Fsm::restore`], but for index 0, which only the install refuses;
/// [`ArchiveError::Io`] when `open` fails.
pub fn prepare_restore<R: Read>(
    open: impl Fn() -> io::Result<R>,
    limits: RestoreLimits,
) -> Result<PreparedRestore, SnapshotError> {
    // ruling: M4c-Q9; this pass allocates nothing but the reader's buffer, so a state too large to
    // decode is refused before any record is.
    let (meta, (last_index, charged)) = read_state(&open, limits.archive, |mut records| {
        let last_index = StateBin::read_header(&mut records);
        (last_index, charge_all(records, limits.max_elements))
    })?;
    let last_index = last_index?;
    if last_index > meta.index {
        return Err(SnapshotError::IndexMismatch {
            header: last_index,
            meta: meta.index,
        });
    }
    charged?;
    let (meta, restore) = read_state(&open, limits.archive, |records| {
        restore_all(records, limits)
    })?;
    let restore = restore?;
    // `Data` is persistent maps, so the clone is cheap; the scratch store is dropped.
    let state = restore
        .clone()
        .install(&mut Store::new(), meta.index.max(1))?;
    Ok(PreparedRestore {
        size: saved_size(&state, u64::MAX)?,
        restore,
        meta,
    })
}

/// Charges every record to a budget of `limit` ([`charge`]).
fn charge_all<R: Read>(mut records: RecordReader<R>, limit: u64) -> Result<(), SnapshotError> {
    let mut budget = Budget::new(limit);
    while let Some(rec) = records.next() {
        let rec = rec?;
        charge(rec.kind, rec.raw, &mut budget, limit)?;
    }
    Ok(())
}

/// The state in `records`, which begin with the header.
fn restore_all<R: Read>(
    mut records: RecordReader<R>,
    limits: RestoreLimits,
) -> Result<Restore, SnapshotError> {
    StateBin::read_header(&mut records)?;
    let mut restore = Restore::new();
    // ruling: M4d-Q76: the copies share the byte budget of `state.bin`.
    let mut copies = Copies {
        limit: limits.archive.state_bin,
        used: 0,
    };
    let mut decoded = Decoded::new(limits);
    while let Some(rec) = records.next() {
        let rec = rec?;
        decoded.record(rec.raw)?;
        restore_record(&mut restore, rec.kind, rec.raw, &mut copies, &mut decoded)?;
    }
    Ok(restore)
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)] // test-only

    use unsu_state::{Table, register_record};
    use unsu_structs::Locality;

    use super::*;

    /// The Phase 1 wire capture, whose `meta.json` `Index` is 50 (`snapshot.md` §8).
    const PHASE1: &[u8] = include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../fixtures/wire/rpc/consul-2.1.1-phase1/snapshot.snap"
    ));

    // req: FSM-3, SNAP-001
    #[test]
    fn a_save_of_another_size_than_counted_fails() {
        // ruling: M4d-Q101.
        let mut fsm = Fsm::new();
        let meta = fsm.restore(PHASE1).unwrap();
        let snap = fsm.snapshot();
        let bytes = saved_size(&snap, meta.index).unwrap().bytes;
        write_sized(&snap, Vec::new(), &meta, 0, bytes).unwrap();
        for wrong in [bytes - 1, bytes + 1] {
            let e = write_sized(&snap, Vec::new(), &meta, 0, wrong).unwrap_err();
            assert!(
                matches!(&e, SnapshotError::Archive(ArchiveError::Size { meta, .. }) if *meta == wrong),
                "{e}"
            );
        }
    }

    // req: FSM-3, SNAP-001
    #[test]
    fn a_borrowed_register_record_has_the_bytes_of_the_owned_one() {
        let archives: [&[u8]; 4] = [
            PHASE1,
            include_bytes!("../../../fixtures/snapshot/consul-2.1.1/snapshot.snap"),
            include_bytes!("../../../fixtures/wire/rpc/consul-2.1.1/snapshot.snap"),
            include_bytes!("../tests/saved/every-kind.snap"),
        ];
        let same = |node: &Node, service: Option<&NodeService>, check: Option<&HealthCheck>| {
            let owned = register_record(node, service, check);
            let borrowed = Registered {
                node,
                service,
                check,
            };
            assert_eq!(encode(&borrowed).unwrap(), encode(&owned).unwrap());
        };
        let (mut services, mut checks) = (0, 0);
        for archive in archives {
            let mut fsm = Fsm::new();
            fsm.restore(archive).unwrap();
            let snap = fsm.snapshot();
            for node in snap.nodes() {
                // As it is, empty, and with every field its own value.
                let full = Node {
                    id: "id".into(),
                    node: "name".into(),
                    address: "192.0.2.1".into(),
                    datacenter: "dc7".into(),
                    tagged_addresses: Some([("lan".into(), "192.0.2.2".into())].into()),
                    meta: Some([("rack".into(), "r1".into())].into()),
                    locality: Some(Box::new(Locality {
                        region: "region".into(),
                        zone: "zone".into(),
                    })),
                    peer_name: "peer".into(),
                    create_index: 5,
                    modify_index: 6,
                    // Each field is named, so that a new one has to be thought of here.
                    partition: "part".into(),
                };
                for n in [node, &Node::default(), &full] {
                    same(n, None, None);
                    for s in snap.node_services(&node.node) {
                        same(n, Some(s), None);
                        services += 1;
                    }
                    for c in snap.node_checks(&node.node) {
                        same(n, None, Some(c));
                        checks += 1;
                    }
                    same(
                        n,
                        Some(&NodeService::default()),
                        Some(&HealthCheck::default()),
                    );
                }
            }
        }
        assert!(services > 0 && checks > 0);
    }

    // req: FSM-2, RFT-004
    #[test]
    fn what_does_not_read_is_damage_and_a_refusal_is_not() {
        // ruling: M8-Q5
        use SnapshotError as E;
        let codec = || kiyome_codec::Error::ByteBudget { limit: 1 };
        let damage = [
            E::Archive(ArchiveError::Missing("state.bin")),
            E::StateBin(StateBinError::Header(codec())),
            E::Decode {
                kind: 0,
                source: codec(),
            },
            E::IndexMismatch { header: 2, meta: 1 },
        ];
        let (units, bytes, copies, max_elements, max_bytes) = (1, 1, 1, 1, 1);
        let refusals = [
            E::UnknownRecord(63),
            E::Enterprise(64),
            E::Encode(codec()),
            E::Budget { limit: 1 },
            E::TooLarge {
                member: "archive",
                limit: 1,
            },
            E::CopiesTooLarge { limit: 1 },
            E::DecodedTooLarge { limit: 1 },
            E::SaveTooLarge {
                units,
                bytes,
                copies,
                max_elements,
                max_bytes,
            },
            E::SavesTooLarge {
                units,
                bytes,
                copies,
                max_elements,
                max_bytes,
            },
            E::State(StateError::MissingNode),
            E::Install(kiyome_state::Error::ZeroIndex),
        ];
        for e in damage {
            assert!(e.is_damage(), "{e:?}");
        }
        for e in refusals {
            assert!(!e.is_damage(), "{e:?}");
        }
    }

    // req: FSM-2, RFT-004
    #[test]
    fn a_changed_byte_is_damage_or_changes_nothing() {
        // ruling: M8-Q5: such a server must not answer what looks like a refusal for all, nor take
        // a third state.
        let mut good = Fsm::new();
        good.restore(PHASE1).unwrap();
        let (mut same, mut damaged) = (0, 0);
        for at in (0..PHASE1.len()).step_by(5) {
            let mut bytes = PHASE1.to_vec();
            bytes[at] ^= 0x10;
            let mut fsm = Fsm::new();
            match fsm.restore(&bytes) {
                // Such as the time in the gzip header, or what follows the end of the tar.
                Ok(_) => {
                    assert_eq!(**fsm.snapshot(), **good.snapshot(), "byte {at}");
                    same += 1;
                }
                Err(e) => {
                    assert!(e.is_damage(), "byte {at}: {e}");
                    damaged += 1;
                }
            }
        }
        assert!(damaged > 50 * same, "{damaged} {same}");
    }

    // req: RFT-003, SNAP-001
    #[test]
    fn prepared_restore_installs_at_the_given_index() {
        let prepared = prepare_restore(|| Ok(PHASE1), NO_RESTORE_LIMITS).unwrap();
        assert_eq!(prepared.meta().index, 50);
        let mut fsm = Fsm::new();
        fsm.install_restore(prepared, 400).unwrap();
        let snap = fsm.snapshot();
        assert_eq!(snap.index(), 400);
        // ruling: M4c-Q36: the tables keep the archive's indexes.
        let kvs = snap.table_index(Table::Kvs);
        assert!(kvs > 0 && kvs <= 50, "{kvs}");

        let mut fsm = Fsm::new();
        assert_eq!(fsm.restore(PHASE1).unwrap().index, 50);
        assert_eq!(fsm.snapshot().index(), 50);
        assert_eq!(fsm.snapshot().table_index(Table::Kvs), kvs);
    }
}
