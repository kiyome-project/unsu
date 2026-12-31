//! What the unit tests and the tests of the binary share.

use std::net::{TcpListener, UdpSocket};

/// Loopback ports, no two the same, that were free for TCP and UDP a moment ago. Another process can
/// take one before it is used: whoever starts an agent on them tries again on `Address already in use`.
pub fn ports<const N: usize>() -> [u16; N] {
    // Held until all are drawn, or the system may give one twice, which the config refuses.
    let held = [(); N].map(|()| {
        loop {
            let tcp = TcpListener::bind("127.0.0.1:0").unwrap();
            let port = tcp.local_addr().unwrap().port();
            if let Ok(udp) = UdpSocket::bind(("127.0.0.1", port)) {
                return (port, tcp, udp);
            }
        }
    });
    held.map(|(port, ..)| port)
}
