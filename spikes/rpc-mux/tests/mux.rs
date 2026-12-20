//! The mux spike against the recorded captures (rpc.md §8.5, M3 `conns/`), a live
//! tonic client, both TLS forms and the failure cases of the M6 Review Focus.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use hyper_util::rt::TokioIo;
use rustls::ClientConfig;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tonic::transport::{Endpoint, Uri};
use tonic_health::pb::health_check_response::ServingStatus;
use tonic_health::pb::{HealthCheckRequest, health_client::HealthClient};
use unsu_spike_rpc_mux::frames::{Frames, Proto};
use unsu_spike_rpc_mux::pki::{Pki, server_name};
use unsu_spike_rpc_mux::{ALPN, BoxIo, Closed, Config, Kind, Report, Served, Via, serve};

const WAIT: Duration = Duration::from_secs(10);

fn fixture(rel: &str) -> Vec<u8> {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/wire");
    std::fs::read(root.join(rel)).unwrap_or_else(|e| panic!("{rel}: {e}"))
}

struct Harness {
    addr: SocketAddr,
    reports: mpsc::UnboundedReceiver<Report>,
    baseline: usize,
}

impl Harness {
    async fn start(cfg: Config) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, reports) = mpsc::unbounded_channel();
        tokio::spawn(serve(listener, Arc::new(cfg), tx));
        tokio::task::yield_now().await;
        Self {
            addr,
            reports,
            baseline: alive(),
        }
    }

    /// The next report; then every per-connection task must be gone.
    async fn report(&mut self) -> Report {
        let report = tokio::time::timeout(WAIT, self.reports.recv())
            .await
            .expect("no report: the connection hangs")
            .expect("listener gone");
        let start = Instant::now();
        while alive() > self.baseline {
            assert!(
                start.elapsed() < WAIT,
                "{} tasks leaked after {report:?}",
                alive() - self.baseline
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        report
    }
}

fn alive() -> usize {
    tokio::runtime::Handle::current()
        .metrics()
        .num_alive_tasks()
}

fn plain_cfg() -> Config {
    Config {
        tls: None,
        verify_incoming: false,
        handshake_timeout: Duration::from_millis(300),
    }
}

fn tls_cfg(pki: &Pki) -> Config {
    Config {
        tls: Some(pki.server_config(&ALPN)),
        ..plain_cfg()
    }
}

/// Writes everything, half-closes, reads until the server closes. Client-side errors are
/// ignored (a refused connection may be reset); a hang fails the test.
async fn drive(mut io: BoxIo, bytes: &[u8]) -> Vec<u8> {
    let mut answer = Vec::new();
    tokio::time::timeout(WAIT, async {
        let _ = io.write_all(bytes).await;
        let _ = io.shutdown().await;
        let _ = io.read_to_end(&mut answer).await;
    })
    .await
    .expect("client hangs: server did not close");
    answer
}

async fn plain(addr: SocketAddr) -> BoxIo {
    Box::new(TcpStream::connect(addr).await.unwrap())
}

/// TCP, optional prefix byte, TLS handshake, optional inner byte.
async fn tls(
    addr: SocketAddr,
    prefix: Option<u8>,
    client: Arc<ClientConfig>,
    inner: Option<u8>,
) -> std::io::Result<BoxIo> {
    let mut tcp = TcpStream::connect(addr).await?;
    if let Some(b) = prefix {
        tcp.write_all(&[b]).await?;
    }
    let mut tls = tokio_rustls::TlsConnector::from(client)
        .connect(server_name(), tcp)
        .await?;
    if let Some(b) = inner {
        tls.write_all(&[b]).await?;
    }
    Ok(Box::new(tls))
}

fn served(report: Report, via: Via, kind: Kind) -> Served {
    assert_eq!(
        (report.via, report.kind),
        (Some(via), Some(kind)),
        "{report:?}"
    );
    report.result.unwrap_or_else(|e| panic!("closed: {e}"))
}

fn closed(report: &Report) -> &Closed {
    report
        .result
        .as_ref()
        .expect_err("served, expected a close")
}

fn types(pairs: &[(u8, usize)]) -> BTreeMap<u8, usize> {
    pairs.iter().copied().collect()
}

// HTTP/2 frame types.
const DATA: u8 = 0;
const HEADERS: u8 = 1;
const SETTINGS: u8 = 4;
const PING: u8 = 6;
const GOAWAY: u8 = 7;
const WINDOW_UPDATE: u8 = 8;

#[tokio::test]
async fn replays_m3_connections() {
    let mut h = Harness::start(plain_cfg()).await;
    let (c2s, s2c) = (
        fixture("rpc/consul-2.1.1/conns/000.c2s"),
        fixture("rpc/consul-2.1.1/conns/000.s2c"),
    );
    drive(plain(h.addr).await, &c2s).await;
    let Served::Rpc {
        frames,
        streams,
        methods,
        bodies,
    } = served(h.report().await, Via::Plain, Kind::Rpc)
    else {
        panic!("not rpc")
    };
    assert_eq!(
        frames,
        Frames::of(Proto::Yamux, &c2s[1..]),
        "the session read every frame"
    );
    assert_eq!((frames.syn, frames.trailing(), streams), (2, 0, 2));
    // rpc.md §2: 22 requests on streams 1 and 3; the 43 bodies of M5 are 22 requests + 21 responses.
    assert_eq!((methods.len(), bodies), (22, 22));
    let all = kiyome_testkit::wire::consul_connection(&c2s, &s2c, "000")
        .unwrap()
        .into_rpc()
        .unwrap();
    let responses = all
        .iter()
        .filter(|m| m.label.ends_with(" response"))
        .count();
    assert_eq!((all.len(), bodies + responses), (43, 43));
    let s2c_frames = Frames::of(Proto::Yamux, &s2c);
    assert_eq!((s2c_frames.ack, s2c_frames.trailing()), (2, 0));
    println!(
        "conns/000: {} yamux frames c2s through the mux, {} s2c offline; 22 requests, 43 bodies",
        frames.frames, s2c_frames.frames
    );

    let snap = fixture("rpc/consul-2.1.1/conns/001.c2s");
    assert_eq!(snap.len(), 45);
    drive(plain(h.addr).await, &snap).await;
    let snapshot = served(h.report().await, Via::Plain, Kind::Snapshot);
    assert_eq!(
        snapshot,
        Served::Snapshot {
            keys: ["AllowStale", "Datacenter", "Op", "Token"]
                .map(String::from)
                .to_vec(),
            op: Some(0),
            len: 44,
        }
    );
}

struct Expect {
    conn: &'static str,
    /// c2s frames by type, then s2c.
    c2s: &'static [(u8, usize)],
    s2c: &'static [(u8, usize)],
    /// yamux SYN / ACK, or gRPC messages c2s / s2c.
    pair: (usize, usize),
    streams: &'static [u32],
    /// msgpack-RPC calls (rpc.md §8.3 gives 6 and 17); 0 for gRPC.
    calls: usize,
}

const YAMUX: &[Expect] = &[
    Expect {
        conn: "plain/client-to-server-2/001",
        c2s: &[(0, 10), (1, 1)],
        s2c: &[(0, 9), (1, 1)],
        pair: (1, 1),
        streams: &[1],
        calls: 10,
    },
    Expect {
        conn: "plain/server-1-to-server-2/002",
        c2s: &[(0, 6), (1, 1)],
        s2c: &[(0, 6), (1, 1)],
        pair: (1, 1),
        streams: &[1],
        calls: 6,
    },
    Expect {
        conn: "plain/server-2-to-server-1/000",
        c2s: &[(0, 17), (1, 3)],
        s2c: &[(0, 16), (1, 3)],
        pair: (3, 3),
        streams: &[1, 3, 5],
        calls: 17,
    },
];

const GRPC: &[Expect] = &[
    Expect {
        conn: "plain/client-to-server-2/000",
        c2s: &[
            (SETTINGS, 2),
            (WINDOW_UPDATE, 2),
            (PING, 3),
            (HEADERS, 1),
            (DATA, 1),
            (GOAWAY, 1),
        ],
        s2c: &[
            (SETTINGS, 2),
            (WINDOW_UPDATE, 1),
            (PING, 3),
            (HEADERS, 1),
            (DATA, 3),
        ],
        pair: (1, 3),
        streams: &[1],
        calls: 0,
    },
    Expect {
        conn: "plain/server-2-to-server-1/001",
        c2s: &[
            (SETTINGS, 2),
            (WINDOW_UPDATE, 1),
            (PING, 2),
            (HEADERS, 1),
            (DATA, 1),
        ],
        s2c: &[
            (SETTINGS, 2),
            (WINDOW_UPDATE, 1),
            (PING, 2),
            (HEADERS, 2),
            (DATA, 1),
        ],
        pair: (1, 1),
        streams: &[1],
        calls: 0,
    },
];

#[tokio::test]
async fn replays_rpc_port_captures() {
    let mut h = Harness::start(plain_cfg()).await;
    let base = "rpc-port/consul-2.1.1/";
    let (mut yamux, mut http2, mut grpc) = ((0, 0), (0, 0), (0, 0));

    for e in YAMUX {
        let (c2s, s2c) = (
            fixture(&format!("{base}{}.c2s", e.conn)),
            fixture(&format!("{base}{}.s2c", e.conn)),
        );
        assert_eq!(c2s[0], 0x04);
        drive(plain(h.addr).await, &c2s).await;
        let Served::Rpc {
            frames,
            methods,
            bodies,
            ..
        } = served(h.report().await, Via::Plain, Kind::Rpc)
        else {
            panic!("not rpc")
        };
        let back = Frames::of(Proto::Yamux, &s2c);
        assert_eq!(frames, Frames::of(Proto::Yamux, &c2s[1..]), "{}", e.conn);
        assert_eq!(
            (frames.by_type.clone(), back.by_type.clone()),
            (types(e.c2s), types(e.s2c)),
            "{}",
            e.conn
        );
        assert_eq!((frames.syn, back.ack), e.pair, "{}", e.conn);
        assert_eq!(
            frames.streams.iter().copied().collect::<Vec<_>>(),
            e.streams,
            "{}",
            e.conn
        );
        assert_eq!((frames.trailing(), back.trailing()), (0, 0), "{}", e.conn);
        assert_eq!(
            (methods.len(), bodies),
            (e.calls, e.calls),
            "{}: calls, bodies",
            e.conn
        );
        println!("{}: {} calls: {methods:?}", e.conn, methods.len());
        yamux = (yamux.0 + frames.frames, yamux.1 + back.frames);
    }

    for e in GRPC {
        let (c2s, s2c) = (
            fixture(&format!("{base}{}.c2s", e.conn)),
            fixture(&format!("{base}{}.s2c", e.conn)),
        );
        assert_eq!(c2s[0], 0x08);
        drive(plain(h.addr).await, &c2s).await;
        let Served::Grpc { frames } = served(h.report().await, Via::Plain, Kind::Grpc) else {
            panic!("not grpc")
        };
        let back = Frames::of(Proto::Http2 { preface: false }, &s2c);
        assert!(frames.preface_ok, "{}", e.conn);
        assert_eq!(
            frames,
            Frames::of(Proto::Http2 { preface: true }, &c2s[1..]),
            "{}",
            e.conn
        );
        assert_eq!(
            (frames.by_type.clone(), back.by_type.clone()),
            (types(e.c2s), types(e.s2c)),
            "{}",
            e.conn
        );
        assert_eq!((frames.grpc, back.grpc), e.pair, "{}", e.conn);
        assert_eq!((frames.trailing(), back.trailing()), (0, 0), "{}", e.conn);
        http2 = (http2.0 + frames.frames, http2.1 + back.frames);
        grpc = (grpc.0 + frames.grpc, grpc.1 + back.grpc);
    }

    for conn in [
        "plain/server-1-to-server-2/000",
        "plain/server-1-to-server-2/001",
    ] {
        let c2s = fixture(&format!("{base}{conn}.c2s"));
        assert_eq!(c2s[..2], [0x01, 0x00]);
        drive(plain(h.addr).await, &c2s).await;
        let r = h.report().await;
        assert_eq!((r.via, r.kind), (Some(Via::Plain), None));
        assert!(matches!(closed(&r), Closed::GoRaft(_)), "{r:?}");
    }

    // rpc.md §8.5 totals.
    assert_eq!(yamux, (38, 36));
    assert_eq!(http2, (17, 18));
    assert_eq!(grpc, (2, 4));
    println!(
        "rpc-port plain: yamux {} frames, HTTP/2 {} frames, gRPC {} messages; 2 Raft closed",
        yamux.0 + yamux.1,
        http2.0 + http2.1,
        grpc.0 + grpc.1
    );
}

#[tokio::test]
async fn replays_rpc_port_tls_captures() {
    let pki = Pki::new();
    let mut h = Harness::start(tls_cfg(&pki)).await;
    let mut records = (0, 0);
    for (conn, app) in [("000", (14, 13)), ("001", (26, 25))] {
        let base = format!("rpc-port/consul-2.1.1/tls/client-to-server/{conn}");
        let (c2s, s2c) = (
            fixture(&format!("{base}.c2s")),
            fixture(&format!("{base}.s2c")),
        );
        let (fwd, back) = (
            Frames::of(Proto::Tls, &c2s[1..]),
            Frames::of(Proto::Tls, &s2c),
        );
        assert_eq!(c2s[..2], [0x03, 0x16]);
        assert_eq!(
            fwd.by_type,
            types(&[(0x16, 1), (0x14, 1), (0x17, app.0)]),
            "{conn}"
        );
        assert_eq!(
            back.by_type,
            types(&[(0x16, 1), (0x14, 1), (0x17, app.1)]),
            "{conn}"
        );
        assert_eq!((fwd.trailing(), back.trailing()), (0, 0));
        records = (records.0 + fwd.frames, records.1 + back.frames);
        // Routed to the 0x03 upgrade; the handshake (keys of the recorded run) cannot finish here.
        drive(plain(h.addr).await, &c2s).await;
        let r = h.report().await;
        assert_eq!((r.via, r.kind), (Some(Via::Upgrade), None));
        assert!(matches!(closed(&r), Closed::Handshake(_)), "{r:?}");
    }
    println!(
        "rpc-port tls: {} TLS records c2s, {} s2c",
        records.0, records.1
    );
}

#[tokio::test]
async fn m3_session_inside_both_tls_forms() {
    let pki = Pki::new();
    let mut h = Harness::start(tls_cfg(&pki)).await;
    let c2s = fixture("rpc/consul-2.1.1/conns/000.c2s");
    let want = Frames::of(Proto::Yamux, &c2s[1..]);
    for (prefix, alpn, inner, via) in [
        (Some(0x03), vec![], Some(0x04), Via::Upgrade),
        (None, vec!["consul/rpc-multi"], None, Via::Native),
    ] {
        let io = tls(h.addr, prefix, pki.client_config(&pki, &alpn), inner)
            .await
            .unwrap();
        drive(io, &c2s[1..]).await;
        let Served::Rpc {
            frames,
            methods,
            bodies,
            ..
        } = served(h.report().await, via, Kind::Rpc)
        else {
            panic!("not rpc")
        };
        assert_eq!(
            (frames, methods.len(), bodies),
            (want.clone(), 22, 22),
            "{via:?}"
        );
    }
    let snap = fixture("rpc/consul-2.1.1/conns/001.c2s");
    let native = tls(
        h.addr,
        None,
        pki.client_config(&pki, &["consul/rpc-snapshot"]),
        None,
    )
    .await
    .unwrap();
    drive(native, &snap[1..]).await;
    assert!(matches!(
        served(h.report().await, Via::Native, Kind::Snapshot),
        Served::Snapshot { op: Some(0), .. }
    ));
}

async fn health_check(io: BoxIo) -> ServingStatus {
    let slot = Arc::new(std::sync::Mutex::new(Some(io)));
    let channel = Endpoint::from_static("http://rpc-mux.invalid")
        .connect_with_connector(tower::service_fn(move |_: Uri| {
            let io = slot.lock().unwrap().take();
            async move {
                io.map(TokioIo::new)
                    .ok_or_else(|| std::io::Error::other("one connection only"))
            }
        }))
        .await
        .unwrap();
    let reply = HealthClient::new(channel)
        .check(HealthCheckRequest {
            service: String::new(),
        })
        .await
        .unwrap();
    reply.into_inner().status()
}

async fn with_prefix(addr: SocketAddr, byte: u8) -> BoxIo {
    let mut tcp = TcpStream::connect(addr).await.unwrap();
    tcp.write_all(&[byte]).await.unwrap();
    Box::new(tcp)
}

#[tokio::test]
async fn tonic_client_through_0x08_and_both_tls_forms() {
    let pki = Pki::new();
    let mut h = Harness::start(tls_cfg(&pki)).await;
    for via in [Via::Plain, Via::Upgrade, Via::Native] {
        let io = match via {
            Via::Plain => with_prefix(h.addr, 0x08).await,
            Via::Upgrade => tls(h.addr, Some(0x03), pki.client_config(&pki, &[]), Some(0x08))
                .await
                .unwrap(),
            Via::Native => tls(
                h.addr,
                None,
                pki.client_config(&pki, &["consul/rpc-grpc"]),
                None,
            )
            .await
            .unwrap(),
        };
        assert_eq!(health_check(io).await, ServingStatus::Serving, "{via:?}");
        let Served::Grpc { frames } = served(h.report().await, via, Kind::Grpc) else {
            panic!("not grpc")
        };
        assert!(frames.preface_ok && frames.grpc == 1, "{via:?}: {frames:?}");
    }
}

#[tokio::test]
async fn unsu_raft_byte_reaches_the_stub() {
    let pki = Pki::new();
    let mut h = Harness::start(tls_cfg(&pki)).await;
    drive(plain(h.addr).await, &[0x55, 1, 2, 3]).await;
    assert_eq!(
        served(h.report().await, Via::Plain, Kind::Raft),
        Served::Raft { bytes: 3 }
    );
    let io = tls(h.addr, Some(0x03), pki.client_config(&pki, &[]), Some(0x55))
        .await
        .unwrap();
    drive(io, &[1, 2]).await;
    assert_eq!(
        served(h.report().await, Via::Upgrade, Kind::Raft),
        Served::Raft { bytes: 2 }
    );
}

#[tokio::test]
async fn plain_failures_close_with_a_reason() {
    let mut h = Harness::start(plain_cfg()).await;
    let cases: [(&[u8], Closed); 9] = [
        (&[0x01, 0x00, 0x82], Closed::GoRaft("type byte 0x01".into())),
        (&[0x09], Closed::GoRaft("type byte 0x09".into())),
        (&[0x02, 0, 0], Closed::Unknown(0x02)),
        (&[0x00], Closed::Unknown(0x00)),
        (&[0x06], Closed::Unknown(0x06)),
        (&[0x0a], Closed::Unknown(0x0a)),
        (&[0xff], Closed::Unknown(0xff)),
        (&[], Closed::Empty),
        (&[0x16, 3, 1], Closed::NoTls(0x16)),
    ];
    for (bytes, want) in cases {
        drive(plain(h.addr).await, bytes).await;
        let r = h.report().await;
        assert_eq!((closed(&r), r.kind), (&want, None), "{bytes:02x?}");
        println!("{bytes:02x?}: {want}");
    }
    // Idle: connected, nothing sent, not half-closed.
    let idle = TcpStream::connect(h.addr).await.unwrap();
    let r = h.report().await;
    assert_eq!(closed(&r), &Closed::Timeout(Duration::from_millis(300)));
    drop(idle);

    let mut strict = Harness::start(Config {
        verify_incoming: true,
        ..plain_cfg()
    })
    .await;
    drive(plain(strict.addr).await, &[0x04]).await;
    assert_eq!(closed(&strict.report().await), &Closed::NonTls(0x04));
}

#[tokio::test]
async fn tls_failures_close_with_a_reason() {
    let pki = Pki::new();
    let stranger = Pki::new();
    let mut h = Harness::start(tls_cfg(&pki)).await;

    // Untrusted client certificate, both forms. TLS 1.3: the client may finish first; the server refuses.
    for (prefix, alpn) in [(Some(0x03), vec![]), (None, vec!["consul/rpc-multi"])] {
        if let Ok(io) = tls(
            h.addr,
            prefix,
            pki.client_config(&stranger, &alpn),
            prefix.is_some().then_some(0x04),
        )
        .await
        {
            drive(io, b"").await;
        }
        let r = h.report().await;
        assert!(matches!(closed(&r), Closed::Handshake(_)), "{r:?}");
        println!("untrusted client cert ({prefix:?}): {}", closed(&r));
    }

    // Native TLS: no ALPN, an unknown name, Consul Raft.
    let io = tls(h.addr, None, pki.client_config(&pki, &[]), None)
        .await
        .unwrap();
    drive(io, b"").await;
    assert_eq!(closed(&h.report().await), &Closed::NoAlpn);

    assert!(
        tls(h.addr, None, pki.client_config(&pki, &["foo/bar"]), None)
            .await
            .is_err()
    );
    let r = h.report().await;
    assert!(
        matches!(closed(&r), Closed::Handshake(e) if e.contains("known protocol")),
        "{r:?}"
    );
    println!("ALPN foo/bar: {}", closed(&r));

    let io = tls(
        h.addr,
        None,
        pki.client_config(&pki, &["consul/raft"]),
        None,
    )
    .await
    .unwrap();
    drive(io, b"").await;
    assert_eq!(
        closed(&h.report().await),
        &Closed::GoRaft("consul/raft".into())
    );

    // 0x03: TLS-in-TLS, Go Raft inside TLS, no inner byte before the deadline.
    for (inner, want) in [
        (0x03, Closed::TlsInTls(0x03)),
        (0x01, Closed::GoRaft("type byte 0x01".into())),
    ] {
        let io = tls(
            h.addr,
            Some(0x03),
            pki.client_config(&pki, &[]),
            Some(inner),
        )
        .await
        .unwrap();
        drive(io, b"").await;
        assert_eq!(closed(&h.report().await), &want);
    }
    let idle = tls(h.addr, Some(0x03), pki.client_config(&pki, &[]), None)
        .await
        .unwrap();
    let r = h.report().await;
    assert_eq!(
        (r.via, closed(&r)),
        (
            Some(Via::Upgrade),
            &Closed::Timeout(Duration::from_millis(300))
        )
    );
    drop(idle);

    // A handshake that never starts: 0x03 and silence.
    let _silent = with_prefix(h.addr, 0x03).await;
    assert!(matches!(closed(&h.report().await), Closed::Timeout(_)));
}
