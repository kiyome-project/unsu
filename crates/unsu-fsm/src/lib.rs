//! Raft log apply and snapshots; see `docs/spec/03-architecture.md` section 2.
//!
//! # Accepted risks
//!
//! - **Restore memory** (rulings M4c-Q51, M5-Q91). A user's restore may take
//!   `limits.restore_max_bytes` (1 GiB by default): its decoded records, a fixed charge for each
//!   object in the store's maps, and the largest record. What the allocator adds to each short
//!   string is not counted, so millions of tags of one letter took 2.2 times the limit, the most
//!   that was measured for one decode. Phase 1 has no ACLs (M4-Q11), so anyone who reaches port 8300 can start a
//!   user restore (M4c-2's `0x05`). The operator lowers `limits.restore_max_bytes`; network ACLs
//!   are the defence.
//! - **Restore time** (ruling M5-Q91). The first pass reads up to `limits.restore_max_elements`
//!   (2^26 by default) and keeps nothing. The slowest archive measured, 0.9 GiB in as many short
//!   strings, took 5.1 s for it on a thread of its own, on every server and once more for the
//!   check.
//! - **Gzip bomb** (rulings M4c-Q9, M5-Q76). `state.bin` is inflated as it is read, twice, and one
//!   record is held at a time. A gzip stream of about 1 MiB can still cost the time to inflate
//!   `limits.restore_max_bytes` (1 GiB by default), and with one record of that size twice that
//!   memory. The whole decompressed stream is capped at that plus the small members.
//! - **Limits are the caller's.** [`Fsm::restore`] applies its own limits;
//!   [`Fsm::restore_within`] with [`NO_RESTORE_LIMITS`] applies none, which `unsu-server` uses
//!   for the node's own snapshots and its leader's (ruling M4c-Q51).
//! - **Writes have a limit too** (rulings M4d-Q79, Q100). [`Fsm::apply`] answers [`STATE_FULL`] to a
//!   write that grows the state past 3/4 of [`STATE_CEILING`] ([`Fsm::with_state_limits`]).

mod apply;
mod size;
mod snapshot;

pub use apply::{
    Applied, ApplyError, Fsm, IGNORE_UNKNOWN_FLAG, LOG_VERSION, MessageType, STATE_FULL,
};
pub use size::{SavedSize, saved_size};
pub use snapshot::{
    DEFAULT_RESTORE_LIMITS, NO_RESTORE_LIMITS, PreparedRestore, RestoreLimits, STATE_CEILING,
    SnapshotError, check_counted, check_save, prepare_restore, restore_units, save_snapshot,
};
