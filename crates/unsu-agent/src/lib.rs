//! The agent: its way to the servers, its local state and anti-entropy; see
//! `docs/spec/03-architecture.md` section 2.

mod upstream;

pub use upstream::Upstream;
