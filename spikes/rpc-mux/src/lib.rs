//! Spike: first-byte multiplexer on the server RPC port (ADR-0015).
//!
//! Facts: `docs/protocol/rpc.md` §1, §2, §6 and §8 (§8.4 for TLS). No Consul source was read.

pub mod frames;
pub mod pki;

use std::fmt;
use std::future::poll_fn;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::service::TowerToHyperService;
use kiyome_codec::Value;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio_util::compat::TokioAsyncReadCompatExt;

use crate::frames::{Frames, Proto, Tap, snapshot};

/// Consul Raft (rpc.md §1).
pub const RPC_RAFT: u8 = 0x01;
/// TLS upgrade; another type byte follows inside TLS.
pub const RPC_TLS: u8 = 0x03;
/// yamux session with msgpack-RPC streams.
pub const RPC_MULTIPLEX_V2: u8 = 0x04;
/// One snapshot save or restore.
pub const RPC_SNAPSHOT: u8 = 0x05;
/// TLS without client verification (not served by the spike).
pub const RPC_TLS_INSECURE: u8 = 0x07;
/// Internal gRPC, HTTP/2 with prior knowledge.
pub const RPC_GRPC: u8 = 0x08;
/// Raft forwarding.
pub const RPC_RAFT_FORWARDING: u8 = 0x09;
/// First byte of a TLS handshake record (a ClientHello): native TLS (rpc.md §8.4).
pub const TLS_HANDSHAKE: u8 = 0x16;
/// unsu's openraft stream (ADR-0015): above Consul's 0–9, outside the TLS record types 0x14–0x17.
pub const UNSU_RAFT: u8 = 0x55;

/// ALPN names the spike serves or names in its refusal (rpc.md §8.4).
pub const ALPN: [&str; 5] = [
    "consul/rpc-multi",
    "consul/rpc-snapshot",
    "consul/rpc-grpc",
    "consul/raft",
    "consul/raft-forwarding",
];

/// Listener settings.
pub struct Config {
    /// Server TLS (mutual TLS); `None` means TLS is not configured.
    pub tls: Option<Arc<rustls::ServerConfig>>,
    /// Refuse plain type bytes (rpc.md §8.1).
    pub verify_incoming: bool,
    /// Deadline for the type byte, TLS handshakes and the inner byte (rpc.md §8.1, default 5 s).
    pub handshake_timeout: Duration,
}

/// How the connection reached its handler.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Via {
    /// A type byte on the raw connection.
    Plain,
    /// `0x03`, TLS, then an inner type byte.
    Upgrade,
    /// Native TLS; the ALPN name stands for the type byte.
    Native,
}

/// The handler a connection was routed to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    /// `0x04` / `consul/rpc-multi`.
    Rpc,
    /// `0x05` / `consul/rpc-snapshot`.
    Snapshot,
    /// `0x08` / `consul/rpc-grpc`.
    Grpc,
    /// [`UNSU_RAFT`].
    Raft,
}

/// Why a connection was closed without being served.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Closed {
    /// EOF before the type byte.
    Empty,
    /// No type byte (or no finished handshake) within the deadline.
    Timeout(Duration),
    /// Consul Raft or Raft forwarding: Go servers cannot join (WIRE-005).
    GoRaft(String),
    /// A byte that is no connection type here.
    Unknown(u8),
    /// A plain type byte while `verify_incoming` is set.
    NonTls(u8),
    /// A TLS byte while TLS is not configured.
    NoTls(u8),
    /// `0x03`, `0x07` or a `ClientHello` inside TLS.
    TlsInTls(u8),
    /// The TLS handshake failed.
    Handshake(String),
    /// Native TLS without an ALPN name.
    NoAlpn,
    /// Native TLS with a negotiated name that has no handler.
    UnknownAlpn(String),
    /// The handler failed.
    Handler(String),
}

impl fmt::Display for Closed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Empty => write!(f, "connection closed before the type byte"),
            Self::Timeout(t) => write!(f, "no type byte or TLS handshake within {t:?}"),
            Self::GoRaft(what) => write!(
                f,
                "Raft from a Consul (Go) server ({what}): unsu servers run openraft on type byte \
                 {UNSU_RAFT:#04x} and cannot share a Raft group with Go servers (WIRE-005)"
            ),
            Self::Unknown(b) => write!(f, "unrecognized RPC byte {b:#04x}{}", unknown_note(*b)),
            Self::NonTls(b) => write!(
                f,
                "non-TLS connection (type byte {b:#04x}) refused: verify_incoming is set"
            ),
            Self::NoTls(b) => write!(
                f,
                "TLS connection (byte {b:#04x}) but TLS is not configured"
            ),
            Self::TlsInTls(b) => write!(f, "TLS-in-TLS refused (inner byte {b:#04x})"),
            Self::Handshake(e) => write!(f, "TLS handshake failed: {e}"),
            Self::NoAlpn => write!(f, "native TLS without an ALPN protocol name"),
            Self::UnknownAlpn(name) => write!(f, "native TLS with unserved ALPN name {name:?}"),
            Self::Handler(e) => write!(f, "handler error: {e}"),
        }
    }
}

fn unknown_note(b: u8) -> &'static str {
    match b {
        0x00 => " (plain msgpack-RPC, not served by the spike)",
        0x02 => " (muxado, no longer supported)",
        0x06 => " (gossip is a stream type, not a connection type)",
        RPC_TLS_INSECURE => " (TLS without client verification, not served by the spike)",
        _ => "",
    }
}

/// What a handler saw.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Served {
    /// yamux session: frames read and the msgpack values of every stream.
    Rpc {
        /// yamux frames as the session read them.
        frames: Frames,
        /// Streams the client opened.
        streams: usize,
        /// Request headers (maps with `ServiceMethod`): the method names.
        methods: Vec<String>,
        /// Request bodies.
        bodies: usize,
    },
    /// Snapshot connection: the request header.
    Snapshot {
        /// Keys of the request map, in wire order.
        keys: Vec<String>,
        /// `Op` (0 save, 1 restore).
        op: Option<u64>,
        /// Header length on the wire.
        len: usize,
    },
    /// HTTP/2 frames and gRPC messages tonic read.
    Grpc {
        /// HTTP/2 frames as the server read them.
        frames: Frames,
    },
    /// The openraft stub: bytes received.
    Raft {
        /// Bytes after the type byte.
        bytes: u64,
    },
}

/// One connection's result: the route as far as it got, then served or closed.
#[derive(Debug)]
pub struct Report {
    /// The dialling peer.
    pub peer: SocketAddr,
    /// Set once the first byte was seen.
    pub via: Option<Via>,
    /// Set once a handler was chosen.
    pub kind: Option<Kind>,
    /// Accept to handler start (or to the close): the dispatch time.
    pub routed_after: Duration,
    /// The outcome.
    pub result: Result<Served, Closed>,
}

/// A boxed connection (TCP or TLS).
pub trait Io: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Io for T {}
/// A boxed connection.
pub type BoxIo = Box<dyn Io>;

/// Accepts connections; each one is served on its own task, logged, and its [`Report`] sent.
///
/// # Errors
/// Fails if `accept` fails.
pub async fn serve(
    listener: TcpListener,
    cfg: Arc<Config>,
    reports: mpsc::UnboundedSender<Report>,
) -> std::io::Result<()> {
    loop {
        let (tcp, peer) = listener.accept().await?;
        let (cfg, reports) = (Arc::clone(&cfg), reports.clone());
        tokio::spawn(async move {
            let report = serve_conn(tcp, peer, &cfg).await;
            match &report.result {
                Ok(_) => eprintln!(
                    "rpc-mux: {peer}: served {:?} via {:?}",
                    report.kind, report.via
                ),
                Err(reason) => eprintln!("rpc-mux: {peer}: closed: {reason}"),
            }
            let _ = reports.send(report);
        });
    }
}

/// Routes one connection and runs its handler.
pub async fn serve_conn(tcp: TcpStream, peer: SocketAddr, cfg: &Config) -> Report {
    let mut via = None;
    let deadline = cfg.handshake_timeout;
    let start = Instant::now();
    let routed = tokio::time::timeout(deadline, route(tcp, cfg, &mut via))
        .await
        .unwrap_or(Err(Closed::Timeout(deadline)));
    let routed_after = start.elapsed();
    let (kind, result) = match routed {
        Ok((kind, io)) => (Some(kind), handle(kind, io).await),
        Err(closed) => (None, Err(closed)),
    };
    Report {
        peer,
        via,
        kind,
        routed_after,
        result,
    }
}

fn io_err(e: impl fmt::Display) -> Closed {
    Closed::Handler(e.to_string())
}

async fn route(
    mut tcp: TcpStream,
    cfg: &Config,
    via: &mut Option<Via>,
) -> Result<(Kind, BoxIo), Closed> {
    let mut first = [0u8];
    if tcp.peek(&mut first).await.map_err(io_err)? == 0 {
        return Err(Closed::Empty);
    }
    if first[0] == TLS_HANDSHAKE {
        // Not consumed: the byte is the start of the ClientHello.
        *via = Some(Via::Native);
        let tls = accept(cfg, tcp, TLS_HANDSHAKE).await?;
        let kind = match tls.get_ref().1.alpn_protocol() {
            None => return Err(Closed::NoAlpn),
            Some(b"consul/rpc-multi") => Kind::Rpc,
            Some(b"consul/rpc-snapshot") => Kind::Snapshot,
            Some(b"consul/rpc-grpc") => Kind::Grpc,
            Some(name @ (b"consul/raft" | b"consul/raft-forwarding")) => {
                return Err(Closed::GoRaft(String::from_utf8_lossy(name).into_owned()));
            }
            // Unreachable while ALPN lists only the names above (rustls negotiates nothing else).
            Some(name) => {
                return Err(Closed::UnknownAlpn(
                    String::from_utf8_lossy(name).into_owned(),
                ));
            }
        };
        return Ok((kind, Box::new(tls)));
    }
    tcp.read_exact(&mut first).await.map_err(io_err)?;
    if first[0] == RPC_TLS {
        *via = Some(Via::Upgrade);
        let mut tls = accept(cfg, tcp, RPC_TLS).await?;
        if tls.read(&mut first).await.map_err(io_err)? == 0 {
            return Err(Closed::Empty);
        }
        return Ok((kind_of(first[0], true)?, Box::new(tls)));
    }
    *via = Some(Via::Plain);
    if cfg.verify_incoming && first[0] != RPC_TLS_INSECURE {
        return Err(Closed::NonTls(first[0]));
    }
    Ok((kind_of(first[0], false)?, Box::new(tcp)))
}

async fn accept(
    cfg: &Config,
    tcp: TcpStream,
    byte: u8,
) -> Result<tokio_rustls::server::TlsStream<TcpStream>, Closed> {
    let tls = cfg.tls.as_ref().ok_or(Closed::NoTls(byte))?;
    tokio_rustls::TlsAcceptor::from(Arc::clone(tls))
        .accept(tcp)
        .await
        .map_err(|e| Closed::Handshake(e.to_string()))
}

fn kind_of(b: u8, in_tls: bool) -> Result<Kind, Closed> {
    match b {
        RPC_MULTIPLEX_V2 => Ok(Kind::Rpc),
        RPC_SNAPSHOT => Ok(Kind::Snapshot),
        RPC_GRPC => Ok(Kind::Grpc),
        UNSU_RAFT => Ok(Kind::Raft),
        RPC_RAFT | RPC_RAFT_FORWARDING => Err(Closed::GoRaft(format!("type byte {b:#04x}"))),
        RPC_TLS | RPC_TLS_INSECURE | TLS_HANDSHAKE if in_tls => Err(Closed::TlsInTls(b)),
        _ => Err(Closed::Unknown(b)),
    }
}

async fn handle(kind: Kind, mut io: BoxIo) -> Result<Served, Closed> {
    match kind {
        Kind::Rpc => rpc(io).await,
        Kind::Snapshot => snapshot_request(io).await,
        Kind::Grpc => {
            let (tap, frames) = Tap::new(io, Proto::Http2 { preface: true });
            let (_reporter, health) = tonic_health::server::health_reporter();
            let routes = tonic::service::Routes::new(health);
            hyper::server::conn::http2::Builder::new(TokioExecutor::new())
                .serve_connection(TokioIo::new(tap), TowerToHyperService::new(routes))
                .await
                .map_err(io_err)?;
            Ok(Served::Grpc {
                frames: snapshot(&frames),
            })
        }
        // shortcut: openraft stub that drains the stream; the real transport comes with the raft crate.
        Kind::Raft => Ok(Served::Raft {
            bytes: tokio::io::copy(&mut io, &mut tokio::io::sink())
                .await
                .map_err(io_err)?,
        }),
    }
}

async fn rpc(io: BoxIo) -> Result<Served, Closed> {
    let (tap, frames) = Tap::new(io, Proto::Yamux);
    let mut conn =
        yamux::Connection::new(tap.compat(), yamux::Config::default(), yamux::Mode::Server);
    let mut streams = JoinSet::new();
    // Polling the connection also feeds the streams; it ends when the client closes.
    while let Some(stream) = poll_fn(|cx| conn.poll_next_inbound(cx)).await {
        let mut stream = stream.map_err(io_err)?;
        streams.spawn(async move {
            let mut data = Vec::new();
            futures::AsyncReadExt::read_to_end(&mut stream, &mut data)
                .await
                .map(|_| data)
        });
    }
    let (mut methods, mut bodies, mut count) = (Vec::new(), 0, 0);
    while let Some(joined) = streams.join_next().await {
        count += 1;
        let data = joined.map_err(io_err)?.map_err(io_err)?;
        // shortcut: decodes a stream once it ends; a server answers each request as it arrives.
        let mut rest = data.as_slice();
        while !rest.is_empty() {
            let (value, used) = kiyome_codec::from_slice_partial::<Value>(rest)
                .map_err(|e| Closed::Handler(format!("msgpack: {e}")))?;
            rest = &rest[used..];
            match value.get("ServiceMethod").and_then(Value::as_str) {
                Some(m) => methods.push(m.to_owned()),
                None => bodies += 1,
            }
        }
    }
    Ok(Served::Rpc {
        frames: snapshot(&frames),
        streams: count,
        methods,
        bodies,
    })
}

async fn snapshot_request(mut io: BoxIo) -> Result<Served, Closed> {
    let mut buf = Vec::new();
    loop {
        if let Ok((value, len)) = kiyome_codec::from_slice_partial::<Value>(&buf) {
            let keys = match &value {
                Value::Map(m) => m
                    .iter()
                    .filter_map(|(k, _)| k.as_str().map(str::to_owned))
                    .collect(),
                _ => Vec::new(),
            };
            // shortcut: stub; a server would now answer the header and stream or restore the archive.
            return Ok(Served::Snapshot {
                keys,
                op: value.get("Op").and_then(Value::as_u64),
                len,
            });
        }
        let mut chunk = [0u8; 512];
        let n = io.read(&mut chunk).await.map_err(io_err)?;
        if n == 0 || buf.len() > 1 << 20 {
            return Err(Closed::Handler("snapshot request header incomplete".into()));
        }
        buf.extend_from_slice(&chunk[..n]);
    }
}
