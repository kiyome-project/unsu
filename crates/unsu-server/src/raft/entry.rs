//! The Raft log entry (ruling M4c-Q11).

use serde::{Deserialize, Serialize};
use unsu_rpc::GROUP_LEN;

/// What unsu's Raft log carries. The log store encodes it with postcard, so
/// new variants are only appended.
// ruling: M4c-Q11
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum LogEntry {
    /// A Consul-format Raft entry for `Fsm::apply`, with the wall time the
    /// leader stamped on it (Unix nanoseconds, for lock delays).
    Fsm {
        /// The leader's wall time when it proposed the entry.
        now_unix_nanos: u64,
        /// The type byte, then the msgpack body.
        entry: Vec<u8>,
    },
    /// Bytes of a user restore's archive at `offset`, at most `RESTORE_PART` of them (ruling
    /// M4c-Q91).
    RestorePart {
        /// The restore, from the proposer's `IdGen`.
        id: u128,
        /// Where the bytes go in the archive.
        offset: u64,
        /// The bytes.
        bytes: Vec<u8>,
    },
    /// Replaces the state with the archive staged for `id`, `len` bytes long (ruling M4c-Q91).
    Restore {
        /// The restore.
        id: u128,
        /// The archive's length.
        len: u64,
    },
    /// Names the Raft group: the first one applied counts (ruling M4d-Q95).
    Group {
        /// The group ID.
        id: [u8; GROUP_LEN],
    },
}
