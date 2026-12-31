//! Checks; see `docs/spec/03-architecture.md` section 2. What a check is: its [`Plan`], the pure
//! machines of its state ([`Ttl`], [`Counter`], [`Critical`]), and what runs it ([`Runs`]). When a
//! check runs and whose it is, the caller knows, who has the clock (ruling M9-Q15).

mod count;
mod plan;
mod run;
mod state;
mod ttl;

pub use count::{Counter, Critical};
pub use plan::{OUTPUT_MAX, Plan, Probe, Tls};
pub use run::Runs;
#[cfg(any(test, feature = "test"))]
pub use run::{Answer, End, Fixed, Ran};
pub use state::{State, Status, Update};
pub use ttl::{Event, Ttl};
