//! TCP checks (`checks.md` §5.1).

use tokio::time::Instant;

use crate::net::open;
use crate::tls::Connector;
use crate::{Net, State, Status, Tls};

/// Connects, says nothing, and closes.
pub(crate) async fn run(
    net: &dyn Net,
    tls: &Connector,
    addr: &str,
    how: Option<&Tls>,
    deadline: Instant,
) -> State {
    let kind = if how.is_some() { "TCP+TLS" } else { "TCP" };
    match open(net, tls, addr, how, None, deadline).await {
        Ok(_) => State {
            status: Status::Passing,
            output: format!("{kind} connect {addr}: Success"),
        },
        Err(not) => State {
            status: Status::Critical,
            output: not.why,
        },
    }
}
