//! What the unit tests and the tests of the binary share.

use std::net::{TcpListener, UdpSocket};

/// A loopback port that was free for TCP and UDP a moment ago. Another process can take it before
/// it is used: whoever starts an agent on it tries again on `Address already in use`.
pub fn port() -> u16 {
    loop {
        let tcp = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = tcp.local_addr().unwrap().port();
        if UdpSocket::bind(("127.0.0.1", port)).is_ok() {
            return port;
        }
    }
}
