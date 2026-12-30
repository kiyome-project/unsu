//! Checks; see `docs/spec/03-architecture.md` section 2. Pure state machines: the caller has the
//! clock and runs what a check needs (ruling M9-Q15).

mod state;
mod ttl;

pub use state::{State, Status, Update};
pub use ttl::{Event, Ttl};
