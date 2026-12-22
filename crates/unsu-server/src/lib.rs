//! Server leader loops and endpoints; see `docs/spec/03-architecture.md` section 2.
//!
//! - [`Server`]: the Raft node over the state machine, the RPC port and the propose lane.
//! - [`raft`]: the state machine, the log entry and the frame limits.

mod listen;
mod propose;
pub mod raft;
mod server;

pub use propose::ProposeError;
pub use server::{Bootstrap, Server, ServerOptions, StartError};
