//! A server on loopback that answers by script and counts what it got.
#![allow(dead_code)] // each test crate uses a different part

use std::io::{ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::thread;

use rustls::{ServerConfig, ServerConnection, StreamOwned};

/// A request as it came.
#[derive(Clone, Debug)]
pub struct Seen {
    /// `GET /v1/kv/k`, without the version.
    pub line: String,
    /// The header lines, in small letters up to the colon.
    pub head: String,
    pub body: Vec<u8>,
    /// Which connection it came on, from 0.
    pub connection: usize,
}

impl Seen {
    pub fn header(&self, name: &str) -> Option<&str> {
        let mut lines = self.head.lines().filter_map(|l| l.split_once(": "));
        lines.find(|(n, _)| *n == name).map(|(_, v)| v)
    }
}

/// What to do with a request.
pub enum Act {
    /// Write this and wait for the next request.
    Keep(Vec<u8>),
    /// Write this and close the connection.
    Close(Vec<u8>),
    /// Say nothing and keep the connection.
    Hold,
}

pub struct Server {
    pub addr: SocketAddr,
    seen: Arc<Mutex<Vec<Seen>>>,
}

impl Server {
    /// `act` gets each request and its number, from 0.
    pub fn start(act: impl Fn(&Seen, usize) -> Act + Send + Sync + 'static) -> Self {
        Self::on(None, act)
    }

    /// The same behind TLS.
    pub fn tls(
        config: Arc<ServerConfig>,
        act: impl Fn(&Seen, usize) -> Act + Send + Sync + 'static,
    ) -> Self {
        Self::on(Some(config), act)
    }

    fn on(
        tls: Option<Arc<ServerConfig>>,
        act: impl Fn(&Seen, usize) -> Act + Send + Sync + 'static,
    ) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("a port");
        let addr = listener.local_addr().expect("its address");
        let seen = Arc::<Mutex<Vec<Seen>>>::default();
        let (all, act) = (Arc::clone(&seen), Arc::new(act));
        thread::spawn(move || {
            for (connection, stream) in listener.incoming().enumerate() {
                let stream = stream.expect("a connection");
                let (seen, act, tls) = (Arc::clone(&all), Arc::clone(&act), tls.clone());
                thread::spawn(move || match tls {
                    None => serve(stream, connection, &seen, &*act),
                    Some(config) => {
                        let tls = ServerConnection::new(config).expect("TLS");
                        serve(StreamOwned::new(tls, stream), connection, &seen, &*act);
                    }
                });
            }
        });
        Self { addr, seen }
    }

    /// Always this.
    pub fn answering(answer: Vec<u8>) -> Self {
        Self::start(move |_, _| Act::Keep(answer.clone()))
    }

    pub fn seen(&self) -> Vec<Seen> {
        self.seen.lock().expect("no panic").clone()
    }

    pub fn lines(&self) -> Vec<String> {
        self.seen().into_iter().map(|s| s.line).collect()
    }
}

/// The next request; `None` at the end, or if TLS fails.
pub fn request(from: &mut impl Read, connection: usize) -> Option<Seen> {
    let (mut head, mut byte) = (Vec::new(), [0]);
    while !head.ends_with(b"\r\n\r\n") {
        if from.read(&mut byte).ok()? == 0 {
            return None;
        }
        head.push(byte[0]);
    }
    let text = String::from_utf8(head).expect("a header in UTF-8");
    let (first, rest) = text.split_once("\r\n").expect("a request line");
    let lines = rest.lines().filter_map(|l| l.split_once(':'));
    let lines = lines.map(|(name, value)| format!("{}: {}", name.to_lowercase(), value.trim()));
    let head = lines.collect::<Vec<_>>().join("\n");
    let line = first
        .strip_suffix(" HTTP/1.1")
        .expect("HTTP/1.1")
        .to_owned();
    let mut seen = Seen {
        line,
        head,
        body: Vec::new(),
        connection,
    };
    let length = seen
        .header("content-length")
        .map(|v| v.parse().expect("a length"));
    seen.body = vec![0; length.unwrap_or(0)];
    from.read_exact(&mut seen.body).ok()?;
    Some(seen)
}

fn serve(
    mut stream: impl Read + Write,
    connection: usize,
    all: &Mutex<Vec<Seen>>,
    act: &dyn Fn(&Seen, usize) -> Act,
) {
    while let Some(seen) = request(&mut stream, connection) {
        let number = {
            let mut all = all.lock().expect("no panic");
            all.push(seen.clone());
            all.len() - 1
        };
        let (bytes, last) = match act(&seen, number) {
            Act::Keep(bytes) => (bytes, false),
            Act::Close(bytes) => (bytes, true),
            Act::Hold => loop {
                thread::park();
            },
        };
        let _ = stream.write_all(&bytes);
        let _ = stream.flush();
        if last {
            return;
        }
    }
}

/// An answer with its length.
pub fn answer(status: u16, headers: &str, body: &[u8]) -> Vec<u8> {
    let mut all = format!(
        "HTTP/1.1 {status} X\r\n{headers}Content-Length: {}\r\n\r\n",
        body.len()
    )
    .into_bytes();
    all.extend_from_slice(body);
    all
}

pub fn ok(body: &str) -> Vec<u8> {
    answer(200, "X-Consul-Index: 7\r\n", body.as_bytes())
}

/// A proxy that tunnels every `CONNECT` to `target`, or refuses it with `status`. Gives its address
/// and the requests it got.
pub fn tunnel(target: SocketAddr, status: u16) -> (SocketAddr, Arc<Mutex<Vec<Seen>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("a port");
    let addr = listener.local_addr().expect("its address");
    let seen = Arc::<Mutex<Vec<Seen>>>::default();
    let all = Arc::clone(&seen);
    thread::spawn(move || {
        for (connection, stream) in listener.incoming().enumerate() {
            let mut stream = stream.expect("a connection");
            let seen = request(&mut stream, connection).expect("a request");
            all.lock().expect("no panic").push(seen);
            let _ = write!(stream, "HTTP/1.1 {status} X\r\n\r\n");
            if status != 200 {
                continue;
            }
            let server = TcpStream::connect(target).expect("the target");
            for (mut from, mut to) in [
                (
                    stream.try_clone().expect("a copy"),
                    server.try_clone().expect("a copy"),
                ),
                (server, stream),
            ] {
                thread::spawn(move || {
                    if let Err(e) = std::io::copy(&mut from, &mut to) {
                        assert_ne!(e.kind(), ErrorKind::InvalidInput);
                    }
                    let _ = to.shutdown(std::net::Shutdown::Write);
                });
            }
        }
    });
    (addr, seen)
}
