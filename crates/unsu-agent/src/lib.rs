//! The agent: its way to the servers, its local state and anti-entropy; see
//! `docs/spec/03-architecture.md` section 2.

mod client;
mod dial;
mod node;
mod servers;
mod upstream;

pub use client::{Client, NO_ADDRESSES};
pub use node::{ClientNode, ClientOptions};
pub use servers::{Choice, Group, choose};
pub use upstream::Upstream;
