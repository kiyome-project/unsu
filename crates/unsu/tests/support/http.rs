//! A client of the HTTP API that asks once per connection.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::time::Duration;

/// Asks for `path` over `io`.
pub fn ask(io: &mut impl Write, path: &str) {
    let host = "Host: localhost\r\nConnection: close\r\n";
    write!(io, "GET {path} HTTP/1.1\r\n{host}\r\n").unwrap();
}

/// The answer on `io`, to its end: the status line, the header and the body.
pub fn answer(io: &mut impl Read) -> String {
    let mut all = String::new();
    io.read_to_string(&mut all).unwrap();
    all
}

/// The answer of the API at `addr`.
pub fn get(addr: &str, path: &str) -> String {
    let mut io = TcpStream::connect(addr).unwrap();
    io.set_read_timeout(Some(Duration::from_secs(60))).unwrap();
    ask(&mut io, path);
    answer(&mut io)
}
