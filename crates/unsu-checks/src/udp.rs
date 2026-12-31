//! UDP checks (`checks.md` §5.2; ruling M11-Q1).

use tokio::time::{Instant, timeout_at};

use crate::net::{lost, said, split};
use crate::{Net, State, Status};

/// Sends an empty datagram; any answer is good.
pub(crate) async fn run(net: &dyn Net, addr: &str, deadline: Instant) -> State {
    match ask(net, addr, deadline).await {
        Ok(()) => State {
            status: Status::Passing,
            output: format!("UDP connect {addr}: Success"),
        },
        Err(output) => State {
            status: Status::Critical,
            output,
        },
    }
}

async fn ask(net: &dyn Net, addr: &str, deadline: Instant) -> Result<(), String> {
    let (host, port) = split(addr).map_err(|e| format!("dial udp: {e}"))?;
    let socket = timeout_at(deadline, net.udp(host, port)).await;
    let socket = socket.map_err(|_| format!("dial udp {addr}: i/o timeout"))?;
    let (socket, peer) = socket.map_err(|e| said("udp", &e))?;
    let sent = socket.send(&[]).await;
    sent.map_err(|e| lost("udp", peer, &e))?;
    // What is in it does not count, so what does not fit may go.
    let answer = timeout_at(deadline, socket.recv(&mut [0])).await;
    let answer = answer.map_err(|_| format!("read udp {peer}: i/o timeout"))?;
    answer.map(drop).map_err(|e| lost("udp", peer, &e))
}
