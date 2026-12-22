//! The Raft log entry (ruling M4c-Q11).

use serde::{Deserialize, Serialize};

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
}
