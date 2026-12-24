//! Raft log apply and snapshots; see `docs/spec/03-architecture.md` section 2.
//!
//! # Accepted risks
//!
//! - **Restore memory** (rulings M4c-Q9, M4c-Q51). The element pre-pass allocates nothing,
//!   but an archive within the budget still decodes: at the default (2^22 units) a hostile
//!   archive of default structs can allocate a few GiB before the store swaps. Phase 1 has no
//!   ACLs (M4-Q11), so anyone who reaches port 8300 can start a user restore (M4c-2's `0x05`).
//!   The operator lowers `limits.restore_max_elements`; network ACLs are the defence.
//! - **Gzip bomb** (ruling M4c-Q9). `state.bin` is inflated whole before the pre-pass, so a
//!   gzip stream of about 1 MiB can occupy up to `limits.restore_max_bytes` (1 GiB by default)
//!   in memory. The whole decompressed stream is capped at that plus the small members.
//! - **Limits are the caller's.** [`Fsm::restore`] applies its own limits;
//!   [`Fsm::restore_within`] with [`NO_RESTORE_LIMITS`] applies none, which `unsu-server` uses
//!   for the node's own snapshots and its leader's (ruling M4c-Q51).
//! - **Writes have a limit too** (rulings M4d-Q79, Q100). [`Fsm::apply`] answers [`STATE_FULL`] to a
//!   write that grows the state past 3/4 of [`STATE_CEILING`] ([`Fsm::with_state_limits`]).

mod apply;
mod size;
mod snapshot;

pub use apply::{Applied, ApplyError, Fsm, IGNORE_UNKNOWN_FLAG, MessageType, STATE_FULL};
pub use size::{SavedSize, saved_size};
pub use snapshot::{
    DEFAULT_RESTORE_LIMITS, NO_RESTORE_LIMITS, PreparedRestore, RestoreLimits, STATE_CEILING,
    SnapshotError, check_counted, check_save, prepare_restore, restore_units, save_snapshot,
};
