//! Raft log apply and snapshots; see `docs/spec/03-architecture.md` section 2.

mod apply;
mod snapshot;

pub use apply::{Applied, ApplyError, Fsm, IGNORE_UNKNOWN_FLAG, MessageType};
pub use snapshot::{DEFAULT_RESTORE_LIMITS, RestoreLimits, SnapshotError, save_snapshot};
