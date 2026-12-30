//! The Raft state machine over `unsu-fsm` (spec 05 §1; RFT-003).
//!
//! openraft is reached only through `kiyome_raft::openraft`. The log is
//! unsu-internal (ADR-0002); snapshots are Consul archives (SNAP-001).

mod entry;
mod machine;
mod snapshot_buf;

pub use entry::LogEntry;
pub use machine::{Awaited, ConsulArchive, HaltCell, Machine, MachineError, SnapshotWriter};
pub(crate) use machine::{has_pair, logged, not_gzip, sync_dir};
pub use snapshot_buf::SnapshotBuf;

#[cfg(test)]
pub(crate) use machine::tests::{
    set_apply_elements, set_install_delay, set_restore_delay, set_sync_dir_fails,
};

use kiyome_raft::openraft::BasicNode;
use kiyome_snapshot::Limits;
use serde::{Deserialize, Serialize};
use unsu_config::{RESTORE_MAX_BYTES_CEILING, RESTORE_MAX_ELEMENTS_CEILING};
use unsu_fsm::{Applied, DEFAULT_RESTORE_LIMITS, RestoreLimits, STATE_CEILING};

/// What a committed entry answers: the apply's answer and the store index it applied at
/// (ruling M4c-Q64). An entry that takes no store index (an [`Applied::Error`], a blank or
/// membership entry) answers the store index at the time.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Committed {
    /// What applying the entry answered.
    pub applied: Applied,
    /// The store index after the apply.
    pub index: u64,
}

kiyome_raft::openraft::declare_raft_types!(
    /// The Raft types of unsu's log. Node IDs are server UUIDs.
    pub TypeConfig:
        D = LogEntry,
        R = Committed,
        NodeId = u128,
        Node = BasicNode,
        SnapshotData = SnapshotBuf,
);

/// The largest Raft frame unsu sends: one crosses a 1 Gbit/s link well
/// inside the 100 ms heartbeat of `raft_multiplier` 1, which openraft also
/// uses as each `AppendEntries` deadline (rulings M4c-Q13, M4d-Q69).
// ruling: M4c-Q29
pub const UNSU_RAFT_FRAME: u32 = 4 << 20;

/// The largest Consul entry that is proposed: one entry with its envelope
/// and the `AppendEntries` header always fits one frame.
// ruling: M4c-Q18, M4c-Q29
pub const MAX_ENTRY: usize = (4 << 20) - (64 << 10);

/// The largest `LogEntry::RestorePart` (ruling M4c-Q91).
pub const RESTORE_PART: usize = MAX_ENTRY;

/// The longest user archive that `RestorePart` entries stage, the same on every server (ruling
/// M4c-Q115). Replicated semantics: servers that disagree on it answer the same entry
/// differently, so it changes only with a log-format change (M4c-Q11).
pub const RESTORE_ARCHIVE_CEILING: u64 = 4 << 30;

/// The limits a `Restore` entry is decoded under, the same on every server so that servers
/// whose `limits` differ cannot diverge (ruling M4c-Q115). Replicated semantics, like
/// [`RESTORE_ARCHIVE_CEILING`]: it changes only with a log-format change (M4c-Q11).
pub const APPLY_RESTORE_LIMITS: RestoreLimits = RestoreLimits {
    archive: Limits {
        state_bin: RESTORE_MAX_BYTES_CEILING,
        small_member: DEFAULT_RESTORE_LIMITS.archive.small_member,
    },
    max_elements: RESTORE_MAX_ELEMENTS_CEILING,
    // ruling: M5-Q91: twice what a proposer's own limit can be, which decides. The count goes by
    // the size of Rust types, so another build of unsu may count an entry otherwise: only the
    // distance keeps servers from answering it differently.
    decoded_bytes: RESTORE_MAX_BYTES_CEILING,
    max_structs: usize::MAX,
    max_depth: usize::MAX,
};

// ruling: M4d-Q100: the state machine refuses what would outgrow a restore.
const _: () = assert!(
    STATE_CEILING.archive.state_bin == APPLY_RESTORE_LIMITS.archive.state_bin
        && STATE_CEILING.max_elements == APPLY_RESTORE_LIMITS.max_elements
);

/// The bytes all incoming Raft frames of one listener may hold together: 16 frames of
/// [`UNSU_RAFT_FRAME`], apart from the `0x04` sessions' budget. The memory peak is up to
/// about 3× the permits: kiyome-raft's read buffer grows by doubling (a frame of 2 MiB + 1
/// holds 4 MiB), and the decoded entries come on top.
// ruling: M4c-Q48 (amended)
pub const RAFT_BUDGET: usize = 16 * (UNSU_RAFT_FRAME as usize);
