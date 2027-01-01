//! What checks of every type are pointed at, on this host: each target answers at once, all the time.

use std::collections::BTreeMap;
use std::io::{BufRead as _, BufReader, Read as _, Write as _};
use std::net::{IpAddr, SocketAddr, TcpListener, TcpStream, UdpSocket};
use std::sync::{Arc, Mutex};

use serde_json::{Value, json};

/// How often each target was asked.
#[derive(Clone, Default)]
struct Asked(Arc<Mutex<BTreeMap<&'static str, u64>>>);

impl Asked {
    fn note(&self, what: &'static str) {
        *self.0.lock().unwrap().entry(what).or_default() += 1;
    }
}

pub struct Targets {
    asked: Asked,
    web: SocketAddr,
    tcp: SocketAddr,
    udp: SocketAddr,
    h2: SocketAddr,
    /// It serves HTTP/2 as long as this lives.
    _runtime: tokio::runtime::Runtime,
}

/// A connection with HTTP/1.1, or the API of Docker (its public reference) with a container in which each
/// command ends with 0.
fn web(mut stream: TcpStream, asked: &Asked) -> Option<()> {
    let mut lines = BufReader::new(stream.try_clone().ok()?);
    let mut first = String::new();
    lines.read_line(&mut first).ok()?;
    let mut length = 0;
    loop {
        let mut line = String::new();
        lines.read_line(&mut line).ok()?;
        if line == "\r\n" {
            break;
        }
        let (name, value) = line.split_once(':')?;
        if name.eq_ignore_ascii_case("content-length") {
            length = value.trim().parse().ok()?;
        }
    }
    lines.read_exact(&mut vec![0; length]).ok()?;
    let path = first.split(' ').nth(1)?;
    let (status, body) = match path.rsplit('/').next()? {
        "exec" => ("201 Created", r#"{"Id":"e"}"#),
        "start" => {
            asked.note("docker");
            ("200 OK", "")
        }
        "json" => ("200 OK", r#"{"Running":false,"ExitCode":0}"#),
        _ => {
            asked.note("http");
            ("200 OK", "up")
        }
    };
    let length = body.len();
    write!(
        stream,
        "HTTP/1.1 {status}\r\nContent-Length: {length}\r\nConnection: close\r\n\r\n{body}"
    )
    .ok()
}

/// A connection with HTTP/2: a request is one for the health of gRPC, and one without a request a PING.
async fn http2(stream: tokio::net::TcpStream, asked: Asked) -> Option<()> {
    let mut conn = h2::server::handshake(stream).await.ok()?;
    let mut pings = true;
    while let Some(Ok((_, mut respond))) = conn.accept().await {
        pings = false;
        asked.note("grpc");
        let mut body = respond.send_response(http::Response::new(()), false).ok()?;
        // SERVING, in the frame of a message
        let serving: &[u8] = &[0, 0, 0, 0, 2, 8, 1];
        body.send_data(serving.into(), false).ok()?;
        let mut trailers = http::HeaderMap::new();
        trailers.insert("grpc-status", 0.into());
        body.send_trailers(trailers).ok()?;
    }
    if pings {
        asked.note("h2ping");
    }
    Some(())
}

impl Targets {
    /// On ports of `host`, an address of loopback.
    pub fn start(host: IpAddr) -> Self {
        let asked = Asked::default();
        let listen = || {
            let listener = TcpListener::bind((host, 0)).unwrap();
            let addr = listener.local_addr().unwrap();
            (listener, addr)
        };

        let (listener, web_addr) = listen();
        let of = asked.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let of = of.clone();
                std::thread::spawn(move || web(stream.unwrap(), &of));
            }
        });

        let (listener, tcp) = listen();
        let of = asked.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                drop(stream);
                of.note("tcp");
            }
        });

        let socket = UdpSocket::bind((host, 0)).unwrap();
        let udp = socket.local_addr().unwrap();
        let of = asked.clone();
        std::thread::spawn(move || {
            let mut buf = [0; 64];
            while let Ok((n, from)) = socket.recv_from(&mut buf) {
                of.note("udp");
                let _ = socket.send_to(&buf[..n], from);
            }
        });

        let (listener, h2) = listen();
        listener.set_nonblocking(true).unwrap();
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let of = asked.clone();
        runtime.spawn(async move {
            let listener = tokio::net::TcpListener::from_std(listener).unwrap();
            while let Ok((stream, _)) = listener.accept().await {
                tokio::spawn(http2(stream, of.clone()));
            }
        });
        Self {
            asked,
            web: web_addr,
            tcp,
            udp,
            h2,
            _runtime: runtime,
        }
    }

    /// For `DOCKER_HOST`.
    pub fn docker_host(&self) -> String {
        format!("tcp://{}", self.web)
    }

    /// How often each was asked up to now.
    pub fn asked(&self) -> BTreeMap<&'static str, u64> {
        self.asked.0.lock().unwrap().clone()
    }

    /// A check of each type that asks a target, each second, by its ID.
    pub fn checks(&self) -> Vec<Value> {
        let (web, h2) = (self.web, self.h2);
        vec![
            json!({"CheckID": "http", "HTTP": format!("http://{web}/up")}),
            json!({"CheckID": "tcp", "TCP": self.tcp.to_string()}),
            json!({"CheckID": "udp", "UDP": self.udp.to_string()}),
            json!({"CheckID": "grpc", "GRPC": h2.to_string()}),
            json!({"CheckID": "h2ping", "H2PING": h2.to_string(), "H2PingUseTLS": false}),
            json!({"CheckID": "docker", "DockerContainerID": "c", "Args": ["true"]}),
        ]
        .into_iter()
        .map(|mut check| {
            check["Name"] = check["CheckID"].clone();
            check["Interval"] = "1s".into();
            // The machine can be slow: that is no fault of the target.
            check["Timeout"] = "30s".into();
            check
        })
        .collect()
    }
}
