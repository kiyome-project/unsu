//! Checks; see `docs/spec/03-architecture.md` section 2. What a check is: its [`Plan`], the pure
//! machines of its state ([`Ttl`], [`Counter`], [`Critical`]), and what runs it ([`Runs`]). When a
//! check runs and whose it is, the caller knows, who has the clock (ruling M9-Q15).

pub mod alias;
mod count;
mod docker;
mod grpc;
mod h2ping;
mod http;
mod net;
mod out;
mod plan;
mod program;
mod run;
mod script;
mod state;
mod tcp;
mod tls;
mod ttl;
mod udp;

pub use count::{Counter, Critical};
pub use net::{DialError, Dialed, Net, SOCKETS, Stream, System, Tcp};
pub use plan::{OUTPUT_MAX, Plan, Probe, Tls};
pub use program::{Program, Start};
#[cfg(any(test, feature = "test"))]
pub use run::{Answer, End, Fixed, Ran};
pub use run::{Place, Places, Runner, Runs};
pub use state::{State, Status, Update};
pub use tls::{Connector, TlsFiles};
pub use ttl::{Event, Ttl};
