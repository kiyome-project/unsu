//! Raft log apply and snapshots; see `docs/spec/03-architecture.md` section 2.

mod apply;

pub use apply::{Applied, ApplyError, Fsm, IGNORE_UNKNOWN_FLAG, MessageType};
