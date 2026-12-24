//! Consul's dispatch table and the unsu Raft stream on the server RPC port (ADR-0015,
//! `rpc.md` §1, §8.1, §8.3, §8.4), on turmoil.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only crate

mod support;

use std::io;
use std::sync::Arc;

use kiyome_raft::network::MAX_FRAME;
use kiyome_rpc::{Closed, Conn, Handler, Preamble, TokioNet, TurmoilNet, dial, serve};
use proptest::prelude::*;
use rustls::AlertDescription;
use rustls::pki_types::ServerName;
use support::{
    CLIENT_NAME, LONG, Pki, SERVER_NAME, Server, Setup, addr, client_tls, connect, connector,
    exchange, sim, stub, vote,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_util::sync::CancellationToken;
use unsu_rpc::{
    FORWARDED_SNAPSHOT_BYTE, GO_RAFT_REASON_0X01, GO_RAFT_REASON_0X09,
    GO_RAFT_REASON_ALPN_FORWARDING, GO_RAFT_REASON_ALPN_RAFT, GROUP_LEN, Group, RAFT_BYTE,
    RaftConnector, Route, authorize_server_conn, dispatch_table,
};

/// Dials native TLS (`rpc.md` §8.4) offering `alpn`; returns what the server sent until it
/// closed, or the handshake error.
async fn native(pki: &Pki, alpn: &str) -> io::Result<Vec<u8>> {
    let tls = client_tls(pki.client(SERVER_NAME, &[alpn]), false);
    let p = Preamble {
        tls: Some(tls),
        byte: 0,
    };
    let io = dial(&TurmoilNet, &addr(), &p, LONG).await?;
    Ok(until_closed(io).await)
}

/// `0x03`, TLS, then `inner` (`rpc.md` §8.4); returns what the server sent until it closed.
async fn upgraded(pki: &Pki, inner: u8) -> Vec<u8> {
    let tls = client_tls(pki.client(SERVER_NAME, &[]), true);
    let p = Preamble {
        tls: Some(tls),
        byte: inner,
    };
    let io = dial(&TurmoilNet, &addr(), &p, LONG).await.unwrap();
    until_closed(io).await
}

/// Half-closes (a served session then ends), and reads until the server closes.
async fn until_closed(mut io: kiyome_rpc::BoxIo) -> Vec<u8> {
    let _ = io.shutdown().await;
    let mut out = Vec::new();
    // A TLS close without close_notify is an error; it is still the close.
    let _ = io.read_to_end(&mut out).await;
    out
}

fn refused(r: &kiyome_rpc::Report<Route>) -> &'static str {
    assert_eq!(r.route, None, "{r:?}");
    match r.closed {
        Some(Closed::Refused(reason)) => reason,
        _ => panic!("not refused: {r:?}"),
    }
}

// req: WIRE-005
// ADR-0015: Go Raft bytes and ALPN names close with the WIRE-005 reason; nothing is sent back.
#[test]
fn go_raft_byte_is_closed_with_the_wire005_reason() {
    let pki = Arc::new(Pki::new());
    let mut sim = sim();
    let server = Server::start(
        &mut sim,
        Setup {
            cfg: pki.listener(false),
            ..Setup::new(stub())
        },
    );
    let s = server.clone();
    sim.client("agent", async move {
        // rpc.md §1: 0x01 RPCRaft, 0x09 RPCRaftForwarding.
        assert_eq!(exchange(&[0x01]).await, b"");
        assert_eq!(exchange(&[0x09]).await, b"");
        // rpc.md §8.4: the Go Raft dialler with TLS writes 0x03, then 0x01 inside TLS.
        assert_eq!(upgraded(&pki, 0x01).await, b"");
        assert_eq!(upgraded(&pki, 0x09).await, b"");
        assert_eq!(native(&pki, "consul/raft").await.unwrap(), b"");
        assert_eq!(native(&pki, "consul/raft-forwarding").await.unwrap(), b"");
        let reasons: Vec<_> = s.wait_reports(6).await.iter().map(refused).collect();
        assert_eq!(
            reasons,
            [
                GO_RAFT_REASON_0X01,
                GO_RAFT_REASON_0X09,
                GO_RAFT_REASON_0X01,
                GO_RAFT_REASON_0X09,
                GO_RAFT_REASON_ALPN_RAFT,
                GO_RAFT_REASON_ALPN_FORWARDING,
            ]
        );
        for r in reasons {
            assert!(r.contains("0x55") && r.contains("WIRE-005"), "{r}");
        }
        assert_eq!(
            GO_RAFT_REASON_0X01,
            "Raft from a Consul (Go) server (type byte 0x01): unsu servers run openraft on \
             type byte 0x55 and cannot share a Raft group with Go servers (WIRE-005)"
        );
        assert!(GO_RAFT_REASON_ALPN_FORWARDING.contains("(ALPN consul/raft-forwarding)"));
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-006
// rpc.md §8.1, ruling M4c-Q22: with verify_incoming a plain 0x55 is refused; inside 0x03 it is
// Raft.
#[test]
fn unsu_raft_runs_inside_tls_when_verify_incoming() {
    let pki = Arc::new(Pki::new());
    let mut sim = sim();
    let server = Server::start(
        &mut sim,
        Setup {
            cfg: pki.listener(true),
            raft: true,
            ..Setup::new(stub())
        },
    );
    let s = server.clone();
    sim.client("peer", async move {
        assert_eq!(exchange(&[RAFT_BYTE]).await, b"");
        let r = s.wait_reports(1).await;
        assert_eq!(r[0].closed, Some(Closed::PlainRefused(RAFT_BYTE)));
        let client = pki.client(SERVER_NAME, &[]);
        vote(connector(Some(client)), &addr()).await.unwrap();
        let r = s.wait_reports(2).await;
        assert_eq!((r[1].route, &r[1].closed), (Some(Route::Raft), &None));
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-006
// rpc.md §8.3: with verify_server_hostname the Raft peer's certificate must be valid for
// server.<dc>.<domain>.
#[test]
fn raft_inside_tls_requires_a_server_certificate() {
    let pki = Arc::new(Pki::new());
    let mut sim = sim();
    let server = Server::start(
        &mut sim,
        Setup {
            cfg: pki.listener(true),
            raft: true,
            verify_server_hostname: true,
            ..Setup::new(stub())
        },
    );
    let s = server.clone();
    sim.client("peer", async move {
        let agent = pki.client(CLIENT_NAME, &[]);
        assert!(vote(connector(Some(agent)), &addr()).await.is_err());
        let peer = pki.client(SERVER_NAME, &[]);
        vote(connector(Some(peer)), &addr()).await.unwrap();
        s.wait_raft(2).await;
        let raft = s.raft.lock().unwrap();
        let (agent_tls, agent) = &raft[0];
        assert_eq!(
            agent.as_ref().unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
        let (peer_tls, peer) = &raft[1];
        assert!(peer.is_ok(), "{peer:?}");
        let name = ServerName::try_from(SERVER_NAME).unwrap();
        assert!(authorize_server_conn(agent_tls.as_ref(), &name, true).is_err());
        assert_eq!(
            authorize_server_conn(peer_tls.as_ref(), &name, true),
            Ok(())
        );
        // Without verify_server_hostname both are accepted, and so is a plain connection.
        assert_eq!(
            authorize_server_conn(agent_tls.as_ref(), &name, false),
            Ok(())
        );
        assert_eq!(
            authorize_server_conn(peer_tls.as_ref(), &name, false),
            Ok(())
        );
        assert_eq!(authorize_server_conn(None, &name, false), Ok(()));
        assert!(authorize_server_conn(None, &name, true).is_err());
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-006
// kiyome-raft's frame limit: the length is checked before any payload is read.
#[test]
fn raft_frame_over_max_frame_is_refused() {
    let mut sim = sim();
    let server = Server::start(
        &mut sim,
        Setup {
            raft: true,
            ..Setup::new(stub())
        },
    );
    let s = server.clone();
    sim.client("peer", async move {
        let mut c = connect().await;
        c.write_all(&[RAFT_BYTE]).await.unwrap();
        c.write_all(&[0; GROUP_LEN]).await.unwrap();
        c.write_all(&(MAX_FRAME + 1).to_be_bytes()).await.unwrap();
        // No payload follows: the server closes on the length alone.
        let mut out = Vec::new();
        let _ = c.read_to_end(&mut out).await;
        assert_eq!(out, b"");
        s.wait_raft(1).await;
        let raft = s.raft.lock().unwrap();
        let err = raft[0].1.as_ref().unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData, "{err}");
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-005, RFT-004
// ADR-0015, ruling M4d-Q94: the unsu Raft dialler writes 0x55, its group ID (zeros while it knows
// none), then the frame; inside TLS too.
#[test]
fn connector_sends_the_id_behind_the_type_byte() {
    let pki = Arc::new(Pki::new());
    let mut sim = sim();
    let server = Server::start(
        &mut sim,
        Setup {
            cfg: pki.listener(false),
            raft: true,
            ..Setup::new(stub())
        },
    );
    let s = server.clone();
    sim.client("peer", async move {
        let known = Group::default();
        assert!(known.set([7; GROUP_LEN]));
        let tls = Some(pki.client(SERVER_NAME, &[]));
        let mut later = connector(None);
        for (tls, group) in [
            (None, known.clone()),
            (None, Group::default()),
            (tls, known),
        ] {
            let connector = RaftConnector {
                group,
                ..connector(tls)
            };
            // The frame behind the ID is answered.
            assert!(vote(connector, &addr()).await.unwrap().vote_granted);
        }
        // An ID that is taken later is on the next connection.
        later.group = Group::default();
        vote(later.clone(), &addr()).await.unwrap();
        assert!(later.group.set([9; GROUP_LEN]));
        vote(later, &addr()).await.unwrap();
        s.wait_raft(5).await;
        let sent = [[7; GROUP_LEN], [0; 16], [7; 16], [0; 16], [9; 16]];
        assert_eq!(*s.groups.lock().unwrap(), sent);
        let reports = s.wait_reports(5).await;
        for r in reports {
            assert_eq!((r.route, &r.closed), (Some(Route::Raft), &None), "{r:?}");
        }
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-006
// ADR-0015: 0x07 is closed until auto-encrypt is built, and the gossip ALPN names are not
// offered.
#[test]
fn auto_encrypt_and_gossip_alpn_are_closed() {
    let pki = Arc::new(Pki::new());
    let mut sim = sim();
    let server = Server::start(
        &mut sim,
        Setup {
            cfg: pki.listener(true),
            ..Setup::new(stub())
        },
    );
    let s = server.clone();
    sim.client("agent", async move {
        // 0x07 is allowed plain under verify_incoming (rpc.md §8.1) and still refused.
        assert_eq!(exchange(&[0x07]).await, b"");
        assert_eq!(
            refused(&s.wait_reports(1).await[0]),
            "auto-encrypt is not built"
        );
        Ok(())
    });
    sim.run().unwrap();
    gossip_alpn_fails_with_alert_120();
}

/// Serves connections without doing anything; the reports are what the tests read.
#[derive(Clone)]
struct Idle;

impl Handler<Route> for Idle {
    async fn handle(&self, _conn: Conn<Route>) {}
}

/// An ALPN name the server does not offer fails the handshake with alert 120 (as `h2` and
/// `foo/bar` on Consul, `rpc.md` §8.4). ADR-0015 leaves `consul/rpc-gossip` out until WAN
/// federation, so unsu differs from Consul here: Consul negotiates it, then discards the
/// connection. On tokio's loopback: turmoil's stream has no vectored write, and tokio-rustls then
/// drops the alert behind the `ServerHello` (kiyome-rpc `tests/tls.rs`).
#[tokio::main(flavor = "current_thread")]
async fn gossip_alpn_fails_with_alert_120() {
    let pki = Pki::new();
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let at = l.local_addr().unwrap().to_string();
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let stop = CancellationToken::new();
    let task = tokio::spawn(serve(
        TokioNet,
        l,
        Arc::new(dispatch_table()),
        pki.listener(true),
        Idle,
        move |r| {
            let _ = tx.send(r);
        },
        stop.clone(),
    ));
    let p = Preamble {
        tls: Some(client_tls(
            pki.client(SERVER_NAME, &["consul/rpc-gossip"]),
            false,
        )),
        byte: 0,
    };
    let e = dial(&TokioNet, &at, &p, LONG).await.err().unwrap();
    let got = e.get_ref().and_then(|e| e.downcast_ref::<rustls::Error>());
    let want = rustls::Error::AlertReceived(AlertDescription::NoApplicationProtocol);
    assert_eq!(got, Some(&want), "{e}");
    assert_eq!(u8::from(AlertDescription::NoApplicationProtocol), 120);
    let r = rx.recv().await.unwrap();
    assert!(matches!(r.closed, Some(Closed::Handshake(_))), "{r:?}");
    stop.cancel();
    task.await.unwrap();
}

// req: WIRE-006
// The snapshot stream is served (Task 26), and so is internal gRPC (ruling M4c-Q138).
#[test]
fn snapshot_and_grpc_are_served() {
    let pki = Arc::new(Pki::new());
    let mut sim = sim();
    let server = Server::start(
        &mut sim,
        Setup {
            cfg: pki.listener(false),
            ..Setup::new(stub())
        },
    );
    let s = server.clone();
    sim.client("agent", async move {
        // rpc.md §1: 0x05 RPCSnapshot, 0x08 RPCGRPC; §8.4: their ALPN names.
        exchange(&[0x05]).await;
        upgraded(&pki, 0x05).await;
        native(&pki, "consul/rpc-snapshot").await.unwrap();
        assert_eq!(exchange(&[0x08]).await, b"");
        assert_eq!(upgraded(&pki, 0x08).await, b"");
        assert_eq!(native(&pki, "consul/rpc-grpc").await.unwrap(), b"");
        // ADR-0015: a save or restore from another unsu server has no ALPN name.
        exchange(&[FORWARDED_SNAPSHOT_BYTE]).await;
        upgraded(&pki, FORWARDED_SNAPSHOT_BYTE).await;
        let r = s.wait_reports(8).await;
        let mut routes = [Route::Snapshot, Route::Grpc].map(|x| [x; 3]).concat();
        routes.extend([Route::ForwardedSnapshot; 2]);
        for (r, route) in r.iter().zip(routes) {
            assert_eq!((r.route, &r.closed), (Some(route), &None), "{r:?}");
        }
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-006
// ADR-0015: 0x04 plain, inside 0x03, and native TLS consul/rpc-multi are msgpack-RPC; inner
// 0x03, 0x07 and 0x16 are TLS-in-TLS.
#[test]
fn rpc_routes_and_tls_in_tls() {
    let pki = Arc::new(Pki::new());
    let mut sim = sim();
    let server = Server::start(
        &mut sim,
        Setup {
            cfg: pki.listener(false),
            ..Setup::new(stub())
        },
    );
    let s = server.clone();
    sim.client("agent", async move {
        exchange(&[0x04]).await;
        upgraded(&pki, 0x04).await;
        native(&pki, "consul/rpc-multi").await.unwrap();
        for inner in [0x03, 0x07, 0x16] {
            upgraded(&pki, inner).await;
        }
        let r = s.wait_reports(6).await;
        for r in &r[..3] {
            assert_eq!((r.route, &r.closed), (Some(Route::Rpc), &None), "{r:?}");
        }
        let closed: Vec<_> = r[3..].iter().map(|r| r.closed.clone()).collect();
        assert_eq!(
            closed,
            [0x03, 0x07, 0x16].map(|b| Some(Closed::TlsInTls(b)))
        );
        Ok(())
    });
    sim.run().unwrap();
}

/// A connection's bytes: an arbitrary first byte and tail, or `0x04` with a yamux stream that
/// carries arbitrary msgpack-RPC bytes (`rpc.md` §2).
fn connection() -> impl Strategy<Value = Vec<u8>> {
    let raw = (any::<u8>(), proptest::collection::vec(any::<u8>(), 0..64))
        .prop_map(|(b, rest)| [vec![b], rest].concat());
    let stream = proptest::collection::vec(any::<u8>(), 0..256).prop_map(|payload| {
        let len = u32::try_from(payload.len()).unwrap();
        // Window update with SYN on stream 1, then one data frame.
        let syn = [0, 1, 0, 1, 0, 0, 0, 1, 0, 0, 0, 0];
        let mut data = vec![0, 0, 0, 0, 0, 0, 0, 1];
        data.extend_from_slice(&len.to_be_bytes());
        [vec![0x04], syn.to_vec(), data, payload].concat()
    });
    let call =
        (".{0,24}", proptest::collection::vec(any::<u8>(), 0..64)).prop_map(|(method, body)| {
            let payload = support::request(1, &method, &body);
            let len = u32::try_from(payload.len()).unwrap();
            let syn = [0, 1, 0, 1, 0, 0, 0, 1, 0, 0, 0, 0];
            let mut data = vec![0, 0, 0, 0, 0, 0, 0, 1];
            data.extend_from_slice(&len.to_be_bytes());
            [vec![0x04], syn.to_vec(), data, payload].concat()
        });
    prop_oneof![raw, stream, call]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    // req: ARC-6
    #[test]
    fn arbitrary_first_bytes_and_streams_never_panic(bytes in connection()) {
        let mut sim = sim();
        let server = Server::start(&mut sim, Setup::new(stub()));
        let s = server.clone();
        sim.client("agent", async move {
            exchange(&bytes).await;
            s.wait_reports(1).await;
            Ok(())
        });
        // A panic on the server host fails the run.
        sim.run().unwrap();
        let panicked = server
            .streams
            .lock()
            .unwrap()
            .iter()
            .any(|r| matches!(r.closed, Some(kiyome_rpc::StreamClosed::Panicked(_))));
        prop_assert!(!panicked);
    }
}
