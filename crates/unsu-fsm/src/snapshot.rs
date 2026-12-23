//! Consul snapshots: saving the state as an archive and restoring one
//! (FSM-3, SNAP-001, SNAP-002; `docs/protocol/snapshot.md` §4 to §6).
//!
//! `state.bin` is the header `{LastIndex}` and then `[type][msgpack value]`
//! records. Restore decodes every record into a [`Restore`] off the store
//! and installs it only when all of them decoded, so a failed restore leaves
//! the store, its index and its watches as they were. Records of types unsu
//! does not model are kept as they are and written back on save (ruling
//! R12). Values are encoded with `Options::consul()`, under which each
//! modelled record of a Go snapshot re-encodes byte for byte, except a
//! Register record that repeats its node with the node's maps in another
//! Go map order (`rpc.md` §4): unsu keeps one node, the last record's.

use std::io::{Read, Write};

use MessageType as M;
use kiyome_codec::{Budget, Options};
use kiyome_snapshot::{ArchiveError, Limits, SnapshotMeta, StateBin, StateBinError};
use serde::Serialize;
use serde::de::{DeserializeOwned, IgnoredAny};
use unsu_state::{KvRead, Restore, Snapshot, index_records};
use unsu_structs::{Coordinates, IndexEntry};

use crate::apply::{Fsm, MessageType};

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
    /// that allocates nothing, before any record is decoded.
    pub max_elements: u64,
}

/// The limits [`Fsm::restore`] applies unless [`Fsm::with_restore_limits`]
/// sets others: 1 GiB for `state.bin`, 1 MiB for `meta.json` and
/// `SHA256SUMS`, and 2^22 decode units. A restore is a trust boundary, so a
/// larger member is refused unread, and a larger state undecoded.
// ruling: 1 GiB is unsu's default, not Consul's (no limit is recorded); the Phase 1 snapshot's
// state.bin is 22 KB. The server config (M4) can override it through `with_restore_limits`.
// ruling: M4c-Q9, an absolute budget of 2^22 units, not a multiple of the input length.
pub const DEFAULT_RESTORE_LIMITS: RestoreLimits = RestoreLimits {
    archive: Limits {
        state_bin: 1 << 30,
        small_member: 1 << 20,
    },
    max_elements: 1 << 22,
};

/// No limit: for the node's own snapshots and installs from its leader,
/// which are not user restores (ruling M4c-Q51).
pub const NO_RESTORE_LIMITS: RestoreLimits = RestoreLimits {
    archive: Limits {
        state_bin: u64::MAX,
        small_member: u64::MAX,
    },
    max_elements: u64::MAX,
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
    /// The restored state cannot be installed (index 0).
    #[error(transparent)]
    Install(#[from] kiyome_state::Error),
}

fn decode<T: DeserializeOwned>(kind: u8, raw: &[u8]) -> Result<T, SnapshotError> {
    kiyome_codec::from_slice(raw).map_err(|source| SnapshotError::Decode { kind, source })
}

/// Files one record into `r`.
fn restore_record(r: &mut Restore, kind: u8, raw: &[u8]) -> Result<(), SnapshotError> {
    if kind >= ENTERPRISE {
        return Err(SnapshotError::Enterprise(kind));
    }
    match MessageType::from_id(kind) {
        Some(M::Register) => r.register(decode(kind, raw)?),
        Some(M::Kvs) => r.kv(decode(kind, raw)?),
        Some(M::Session) => r.session(decode(kind, raw)?),
        Some(M::Tombstone) => r.tombstone(decode(kind, raw)?),
        Some(M::CoordinateBatchUpdate) => {
            r.coordinates(decode::<Coordinates>(kind, raw)?.unwrap_or_default());
        }
        Some(M::PreparedQuery) => r.prepared_query(decode(kind, raw)?),
        Some(M::Autopilot) => r.autopilot(decode(kind, raw)?),
        Some(M::SystemMetadata) => r.system_metadata(decode(kind, raw)?),
        Some(M::Index) => r.index(decode(kind, raw)?),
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

/// Appends one record of `kind` holding `value`.
fn put<T: Serialize>(bin: &mut Vec<u8>, kind: MessageType, value: &T) -> Result<(), SnapshotError> {
    let raw = kiyome_codec::to_vec_with(value, Options::consul()).map_err(SnapshotError::Encode)?;
    StateBin::write_record(bin, kind.id(), &raw);
    Ok(())
}

/// Writes `snap` as a snapshot archive to `out`; [`Fsm::save`] with the point-in-time state
/// given, so a caller can take the [`Snapshot`] on the apply path and write it elsewhere.
///
/// # Errors
/// As [`Fsm::save`].
pub fn save_snapshot<W: Write>(
    snap: &Snapshot,
    out: W,
    meta: &SnapshotMeta,
    mtime: u64,
) -> Result<W, SnapshotError> {
    let mut bin = Vec::new();
    StateBin::write_header(&mut bin, meta.index).map_err(SnapshotError::Encode)?;
    let opaque = |bin: &mut Vec<u8>, kinds: &[u8]| {
        for &kind in kinds {
            for (_, raw) in snap.opaque_records().filter(|(k, _)| *k == kind) {
                StateBin::write_record(bin, kind, raw);
            }
        }
    };
    opaque(&mut bin, &BEFORE_CATALOG);
    for r in snap.register_records() {
        put(&mut bin, M::Register, &r)?;
    }
    for c in snap.coordinates() {
        put(&mut bin, M::CoordinateBatchUpdate, &[&**c])?;
    }
    for s in snap.sessions() {
        put(&mut bin, M::Session, &**s)?;
    }
    opaque(&mut bin, &AFTER_SESSIONS);
    for e in snap.kv_list("").0 {
        put(&mut bin, M::Kvs, &*e)?;
    }
    for t in snap.tombstones() {
        put(&mut bin, M::Tombstone, &**t)?;
    }
    for q in snap.prepared_queries() {
        put(&mut bin, M::PreparedQuery, &**q)?;
    }
    if let Some(a) = snap.autopilot_config() {
        put(&mut bin, M::Autopilot, &**a)?;
    }
    let (early, metadata): (Vec<_>, Vec<_>) = snap
        .system_metadata_entries()
        .partition(|e| e.key == FEATURE_GATES_STATE);
    for e in early {
        put(&mut bin, M::SystemMetadata, &**e)?;
    }
    opaque(&mut bin, &AFTER_AUTOPILOT);
    for e in metadata {
        put(&mut bin, M::SystemMetadata, &**e)?;
    }
    for e in index_records(snap) {
        put::<IndexEntry>(&mut bin, M::Index, &e)?;
    }
    opaque(&mut bin, &AFTER_INDEX);
    if snap.opaque_records().any(|(k, _)| k == CHUNKING) {
        opaque(&mut bin, &[CHUNKING]);
    } else {
        StateBin::write_record(&mut bin, CHUNKING, EMPTY_CHUNKING_STATE);
    }
    Ok(kiyome_snapshot::write_archive(out, meta, &bin, mtime)?)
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
        save_snapshot(&self.snapshot(), out, meta, mtime)
    }

    /// Replaces the state with a snapshot archive's, at the archive's
    /// `meta.json` index, and returns that metadata. The index may move
    /// backwards; every watch wakes (BQ-2).
    ///
    /// The archive must stay within the restore limits
    /// ([`DEFAULT_RESTORE_LIMITS`], or [`Fsm::with_restore_limits`]): its
    /// members within their sizes, and all its records together within the
    /// element budget, which a first pass checks before any record is
    /// decoded. Records are applied in file order through a [`Restore`]: a
    /// duplicate record replaces the earlier one (last wins), and references
    /// between records are not checked.
    ///
    /// # Errors
    /// [`SnapshotError`] for an invalid or too large archive, records over
    /// the element budget ([`SnapshotError::Budget`]), a record type
    /// that is not persisted (§5.1), a record that does not decode, or
    /// index 0. The store is then unchanged.
    pub fn restore<R: Read>(&mut self, input: R) -> Result<SnapshotMeta, SnapshotError> {
        self.restore_within(input, self.restore_limits)
    }

    /// [`restore`](Self::restore) under `limits` instead of this machine's
    /// own; [`NO_RESTORE_LIMITS`] for a snapshot that is not a user restore
    /// (ruling M4c-Q51).
    ///
    /// # Errors
    /// As [`restore`](Self::restore).
    pub fn restore_within<R: Read>(
        &mut self,
        input: R,
        limits: RestoreLimits,
    ) -> Result<SnapshotMeta, SnapshotError> {
        let prepared = prepare_restore(input, limits)?;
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
        Ok(())
    }
}

/// An archive decoded off the store by [`prepare_restore`], for
/// [`Fsm::install_restore`].
#[derive(Debug)]
pub struct PreparedRestore {
    restore: Restore,
    meta: SnapshotMeta,
}

impl PreparedRestore {
    /// The archive's `meta.json`.
    #[must_use]
    pub fn meta(&self) -> &SnapshotMeta {
        &self.meta
    }
}

/// Reads, checks and decodes an archive as [`Fsm::restore_within`] does,
/// without installing it.
///
/// # Errors
/// As [`Fsm::restore`], but for index 0, which only the install refuses.
pub fn prepare_restore<R: Read>(
    input: R,
    limits: RestoreLimits,
) -> Result<PreparedRestore, SnapshotError> {
    let archive =
        kiyome_snapshot::read_archive_with_limits(input, limits.archive).map_err(|e| match e {
            // Both follow `limits.restore_max_bytes`; the small members have no key.
            ArchiveError::TooLarge {
                member: member @ ("state.bin" | "archive"),
                limit,
            } => SnapshotError::TooLarge { member, limit },
            e => SnapshotError::Archive(e),
        })?;
    let (last_index, records) = StateBin::parse(&archive.state_bin)?;
    if last_index > archive.meta.index {
        return Err(SnapshotError::IndexMismatch {
            header: last_index,
            meta: archive.meta.index,
        });
    }
    // ruling: M4c-Q9; this pass allocates nothing, so a state too large to decode is refused
    // before any record is.
    let mut budget = Budget::new(limits.max_elements);
    for rec in records.clone() {
        let rec = rec?;
        charge(rec.kind, rec.raw, &mut budget, limits.max_elements)?;
    }
    let mut restore = Restore::new();
    for rec in records {
        let rec = rec?;
        restore_record(&mut restore, rec.kind, rec.raw)?;
    }
    Ok(PreparedRestore {
        restore,
        meta: archive.meta,
    })
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)] // test-only

    use unsu_state::Table;

    use super::*;

    /// The Phase 1 wire capture, whose `meta.json` `Index` is 50 (`snapshot.md` §8).
    const PHASE1: &[u8] = include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../fixtures/wire/rpc/consul-2.1.1-phase1/snapshot.snap"
    ));

    // req: RFT-003, SNAP-001
    #[test]
    fn prepared_restore_installs_at_the_given_index() {
        let prepared = prepare_restore(PHASE1, NO_RESTORE_LIMITS).unwrap();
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
