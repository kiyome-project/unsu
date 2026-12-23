//! Replay of recorded Consul 2.1.1 server-port traffic through `dispatch_table()` and the RPC
//! layer (`rpc.md` §2, §8.5, §9.2; ADR-0015), on turmoil.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only crate

mod support;

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::net::SocketAddr;
use std::path::Path;

use kiyome_codec::Value;
use kiyome_rpc::{Closed, Reply, Router};
use support::{LONG, Pki, Server, Setup, connect, exchange, sim, stub};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use unsu_rpc::{GO_RAFT_REASON_0X01, Method, Route, decode_request};

fn data(path: &str) -> Vec<u8> {
    std::fs::read(
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/data")
            .join(path),
    )
    .unwrap()
}

/// One yamux frame (`rpc.md` §2): `(type, flags, stream id, payload)`; stops at an incomplete
/// frame.
fn frames(mut buf: &[u8]) -> Vec<(u8, u16, u32, Vec<u8>)> {
    let mut out = Vec::new();
    while let Some(h) = buf.get(..12) {
        let flags = u16::from_be_bytes([h[2], h[3]]);
        let id = u32::from_be_bytes([h[4], h[5], h[6], h[7]]);
        let len = u32::from_be_bytes([h[8], h[9], h[10], h[11]]) as usize;
        let payload = if h[1] == 0 {
            match buf.get(12..12 + len) {
                Some(p) => p.to_vec(),
                None => break,
            }
        } else {
            Vec::new()
        };
        buf = &buf[12 + payload.len()..];
        out.push((h[1], flags, id, payload));
    }
    out
}

/// yamux flags ACK and FIN (`rpc.md` §2).
const ACK: u16 = 2;
const FIN: u16 = 4;

/// Per stream: the msgpack values of its data frames, in order, and whether a FIN came.
fn streams(buf: &[u8]) -> BTreeMap<u32, (Vec<Value>, bool)> {
    let mut bytes: BTreeMap<u32, (Vec<u8>, bool)> = BTreeMap::new();
    for (kind, flags, id, payload) in frames(buf) {
        if id == 0 {
            continue;
        }
        let s = bytes.entry(id).or_default();
        if kind == 0 {
            s.0.extend(payload);
        }
        s.1 |= flags & FIN != 0;
    }
    bytes
        .into_iter()
        .map(|(id, (mut rest, fin))| {
            let mut values = Vec::new();
            // A value cut off at the end is not decoded yet.
            while let Ok((v, used)) = kiyome_codec::from_slice_partial::<Value>(rest.as_slice()) {
                values.push(v);
                rest.drain(..used);
            }
            (id, (values, fin))
        })
        .collect()
}

/// Per stream: the raw bytes of each msgpack value of its data frames, in order; a value cut
/// off at the end is left out.
fn raw_values(buf: &[u8]) -> BTreeMap<u32, Vec<Vec<u8>>> {
    let mut bytes: BTreeMap<u32, Vec<u8>> = BTreeMap::new();
    for (kind, _, id, payload) in frames(buf) {
        if id != 0 && kind == 0 {
            bytes.entry(id).or_default().extend(payload);
        }
    }
    bytes
        .into_iter()
        .map(|(id, mut rest)| {
            let mut values = Vec::new();
            while let Ok((_, used)) = kiyome_codec::from_slice_partial::<Value>(rest.as_slice()) {
                values.push(rest.drain(..used).collect());
            }
            (id, values)
        })
        .collect()
}

/// `(Seq, ServiceMethod)` of a header value.
fn seq_method(v: &Value) -> (u64, String) {
    (
        v.get("Seq").and_then(Value::as_u64).unwrap_or_default(),
        v.get("ServiceMethod")
            .and_then(Value::as_str)
            .unwrap()
            .to_owned(),
    )
}

/// `(SYN window updates, data frames, stream ids)` of a client's yamux bytes (no type byte);
/// every frame is one of the two (`rpc.md` §2).
fn yamux_counts(c2s: &[u8]) -> Counts {
    let f = frames(c2s);
    let used: usize = f.iter().map(|(_, _, _, p)| 12 + p.len()).sum();
    assert_eq!(used, c2s.len(), "ends on a frame boundary");
    let syn = f
        .iter()
        .filter(|(k, fl, ..)| *k == 1 && fl & 1 != 0)
        .count();
    let data = f.iter().filter(|(k, ..)| *k == 0).count();
    assert_eq!(syn + data, f.len());
    let mut ids: Vec<u32> = f.iter().map(|f| f.2).collect();
    ids.sort_unstable();
    ids.dedup();
    (syn, data, ids)
}

type Counts = (usize, usize, Vec<u32>);

/// A `0x04` row of rpc.md §8.5: the c2s counts and the s2c window updates with ACK.
type Session = (Counts, usize);

#[derive(Debug, Clone, Copy)]
enum Want {
    Served(Route),
    Refused(&'static str),
    TlsHandshake,
}

/// Answers every call with the empty map.
#[derive(Clone)]
struct AllOk;

impl Router for AllOk {
    fn call(
        &self,
        _method: String,
        _body: Vec<u8>,
        _peer: SocketAddr,
    ) -> impl Future<Output = Reply> + Send {
        std::future::ready(Ok(vec![0x80]))
    }
}

// req: WIRE-005
// req: WIRE-006
// req: WIRE-007
// rpc.md §8.5: the 9 recorded connections, routed by dispatch_table().
#[test]
fn replays_rpc_port_captures() {
    use Want::{Refused, Served, TlsHandshake};
    let go_raft = Refused(GO_RAFT_REASON_0X01);
    // rpc.md §8.5, in capture order: the type byte, the outcome, the c2s yamux counts and the
    // s2c window updates with ACK.
    let conns: [(&str, u8, Want, Option<Session>); 9] = [
        (
            "plain/client-to-server-2/000",
            0x08,
            Served(Route::Grpc),
            None,
        ),
        (
            "plain/client-to-server-2/001",
            0x04,
            Served(Route::Rpc),
            Some(((1, 10, vec![1]), 1)),
        ),
        ("plain/server-1-to-server-2/000", 0x01, go_raft, None),
        ("plain/server-1-to-server-2/001", 0x01, go_raft, None),
        (
            "plain/server-1-to-server-2/002",
            0x04,
            Served(Route::Rpc),
            Some(((1, 6, vec![1]), 1)),
        ),
        (
            "plain/server-2-to-server-1/000",
            0x04,
            Served(Route::Rpc),
            Some(((3, 17, vec![1, 3, 5]), 3)),
        ),
        (
            "plain/server-2-to-server-1/001",
            0x08,
            Served(Route::Grpc),
            None,
        ),
        ("tls/client-to-server/000", 0x03, TlsHandshake, None),
        ("tls/client-to-server/001", 0x03, TlsHandshake, None),
    ];
    let pki = Pki::new();
    let mut sim = sim();
    // TLS from a throwaway CA: the recorded keys are gone, so no handshake can finish.
    let server = Server::start(
        &mut sim,
        Setup {
            cfg: pki.listener(false),
            ..Setup::new(stub())
        },
    );
    let s = server.clone();
    sim.client("agent", async move {
        let (mut syn, mut data_frames) = (0, 0);
        for (i, (name, byte, want, counts)) in conns.into_iter().enumerate() {
            let c2s = data(&format!("rpc-port/{name}.c2s"));
            assert_eq!(c2s[0], byte, "{name}");
            let before = (
                s.sessions.lock().unwrap().len(),
                s.streams.lock().unwrap().len(),
            );
            let s2c = match &counts {
                Some(_) => {
                    let want = answers(&c2s[1..]);
                    replay(&c2s, |got| {
                        want.iter().all(|(id, w)| {
                            got.get(id).is_some_and(|(values, fin)| {
                                values.len() == 2 * w.len() && *fin == w.contains(&false)
                            })
                        })
                    })
                    .await
                }
                None => exchange(&c2s).await,
            };
            let r = s.wait_reports(i + 1).await.pop().unwrap();
            match want {
                Served(route) => assert_eq!((r.route, &r.closed), (Some(route), &None), "{name}"),
                Refused(reason) => {
                    assert_eq!(r.route, None, "{name}");
                    assert_eq!(r.closed, Some(Closed::Refused(reason)), "{name}");
                }
                TlsHandshake => {
                    assert_eq!(r.route, None, "{name}");
                    assert!(
                        matches!(r.closed, Some(Closed::Handshake(_))),
                        "{name}: {r:?}"
                    );
                }
            }
            let Some((counts, acks)) = counts else {
                assert_eq!(s.sessions.lock().unwrap().len(), before.0, "{name}");
                continue;
            };
            let got = served(name, &c2s, &s2c, (&counts, acks), &s, before);
            syn += got.0;
            data_frames += got.1;
        }
        // rpc.md §8.5 totals: 38 yamux frames client to server.
        assert_eq!(syn + data_frames, 38);
        Ok(())
    });
    sim.run().unwrap();
    replays_m3_session();
}

/// Per stream of a client's yamux bytes (no type byte), whether each request it is answered is
/// served (`true`) or refused by the RPC layer (`false`): a refused method ends the stream
/// (`rpc.md` §9.2, ruling M4c-Q20), so nothing after it is answered.
fn answers(c2s: &[u8]) -> BTreeMap<u32, Vec<bool>> {
    streams(c2s)
        .into_iter()
        .map(|(id, (values, _))| {
            let mut out = Vec::new();
            // rpc.md §2: a request is its header, then its body.
            for pair in values.chunks(2) {
                let ok = unsu_rpc::parse_method(&seq_method(&pair[0]).1).is_ok();
                out.push(ok);
                if !ok {
                    break;
                }
            }
            (id, out)
        })
        .collect()
}

/// Checks a served `0x04` replay from the server's side: the session read every recorded frame
/// and ended cleanly, and `s2c` holds one ACK per stream (rpc.md §8.5) and one reply per
/// answered request. `before` is the count of sessions and stream reports before it. Returns
/// the c2s counts.
fn served(
    name: &str,
    c2s: &[u8],
    s2c: &[u8],
    (counts, acks): (&Counts, usize),
    s: &Server,
    before: (usize, usize),
) -> Counts {
    // What the server read: every recorded frame, and the session ended cleanly.
    let sessions = s.sessions.lock().unwrap();
    assert_eq!(sessions.len(), before.0 + 1, "{name}");
    let (read, result) = &sessions[before.0];
    assert_eq!(result, &Ok(()), "{name}");
    assert_eq!(read[..], c2s[1..], "{name}");
    let got = yamux_counts(read);
    assert_eq!(&got, counts, "{name}");
    // What it sent. rpc.md §8.5 records one ACK per stream; yamux 0.14.1 sets it on its
    // first frame of the stream, the first reply, where Consul sends a window update (§2). Per
    // stream: the stub's `{}` with an empty `Error` for each request whose method unsu serves,
    // up to the first it does not, which gets `rpc: can't find ...` (M4c-Q20) and then an empty
    // FIN frame; before them one ping (type 2, SYN, stream 0) of yamux's own.
    let want = answers(&c2s[1..]);
    let f = frames(s2c);
    let mut acked: Vec<u32> = f
        .iter()
        .filter(|(_, fl, ..)| fl & ACK != 0)
        .map(|f| f.2)
        .collect();
    acked.sort_unstable();
    assert_eq!(acked.len(), acks, "{name}");
    assert_eq!(acked, counts.2, "{name}");
    let pings = f.iter().filter(|(k, ..)| *k == 2).count();
    assert_eq!(pings, 1, "{name}");
    assert!(f.iter().all(|(k, ..)| *k == 0 || *k == 2), "{name}");
    let ended = |w: &Vec<bool>| w.contains(&false);
    let frames_sent: usize = want.values().map(|w| w.len() + usize::from(ended(w))).sum();
    assert_eq!(f.len(), 1 + frames_sent, "{name}");
    let requests = streams(&c2s[1..]);
    let replies = streams(s2c);
    assert_eq!(
        replies.keys().copied().collect::<Vec<_>>(),
        counts.2,
        "{name}"
    );
    for (id, (values, fin)) in &replies {
        let w = &want[id];
        assert_eq!(*fin, ended(w), "{name} stream {id}");
        assert_eq!(values.len(), 2 * w.len(), "{name} stream {id}: {values:?}");
        for ((reply, request), ok) in values.chunks(2).zip(requests[id].0.chunks(2)).zip(w) {
            assert_eq!(seq_method(&reply[0]), seq_method(&request[0]), "{name}");
            let error = reply[0].get("Error").and_then(Value::as_str).unwrap();
            if *ok {
                assert_eq!(error, "", "{name} stream {id}");
            } else {
                assert!(error.starts_with("rpc: can't find "), "{name}: {error}");
            }
            assert_eq!(kiyome_codec::to_vec(&reply[1]).unwrap(), [0x80]);
        }
    }
    // The server's own stream reports, complete, without a wait (re-review M3). In kiyome-rpc
    // v0.9.0 (832d71a), `serve_session` joins every stream task and reports it through `ended`
    // before it returns (`server.rs:571-574`, the report at `:603`); `Serving::handle` pushes
    // the session's result after that return (`support/mod.rs`), and the listener reports the
    // connection, which the caller waited for, only after `handle` returns
    // (`listener.rs:302-315`). One report per stream a refused method ended, saying so; a
    // served stream is cut off by the session's end, which `ended` does not report (review m7).
    let reports: Vec<_> = s.streams.lock().unwrap()[before.1..]
        .iter()
        .map(|r| r.closed.as_ref().map(ToString::to_string))
        .collect();
    let refused = want.values().filter(|w| ended(w)).count();
    assert_eq!(reports.len(), refused, "{name}: {reports:?}");
    for e in &reports {
        assert!(
            e.as_ref()
                .is_some_and(|e| e.starts_with("ended by the error reply: rpc: can't find ")),
            "{name}: {e:?}"
        );
    }
    got
}

/// Sends a `0x04` recording and reads until `done` holds for the server's streams, then
/// half-closes (ending the session) and reads to the end. Returns the server's yamux bytes.
async fn replay(c2s: &[u8], done: impl Fn(&BTreeMap<u32, (Vec<Value>, bool)>) -> bool) -> Vec<u8> {
    let mut s = connect().await;
    s.write_all(c2s).await.unwrap();
    // Keep the connection open until the replies are in: a client close ends the session.
    let mut got = Vec::new();
    let mut buf = [0u8; 8192];
    tokio::time::timeout(LONG, async {
        while !done(&streams(&got)) {
            let n = s.read(&mut buf).await.unwrap();
            assert!(n > 0, "server closed early");
            got.extend_from_slice(&buf[..n]);
        }
    })
    .await
    .unwrap();
    s.shutdown().await.unwrap();
    let _ = s.read_to_end(&mut got).await;
    got
}

/// rpc.md §2, §9.2, ruling M4c-Q20: the M3 session through `RpcRouter` answers each stream's
/// calls up to its first one of a service unsu does not serve, `can't find service`, then ends
/// the stream; a router that answers all gets all 22.
fn replays_m3_session() {
    let c2s = data("m3/000.c2s");
    let requests = streams(&c2s[1..]);
    // rpc.md §2: 22 requests (header and body each) on streams 1 and 3.
    let headers: BTreeMap<u32, Vec<(u64, String)>> = requests
        .iter()
        .map(|(id, (values, _))| (*id, values.iter().step_by(2).map(seq_method).collect()))
        .collect();
    assert_eq!(headers.keys().copied().collect::<Vec<_>>(), [1, 3]);
    assert_eq!(headers.values().map(Vec::len).sum::<usize>(), 22);

    let mut sim = sim();
    let server = Server::start(&mut sim, Setup::new(stub()));
    let (want, sent) = (headers.clone(), c2s.clone());
    sim.client("agent", async move {
        // Per stream: the calls answered before its first refused one (M4c-2b-1 serves
        // `Operator.FeatureGateGet`), and whether one is refused, which ends the stream.
        let expected: BTreeMap<u32, (usize, bool)> = want
            .iter()
            .map(|(id, calls)| {
                let ok = |(_, sm): &&(u64, String)| unsu_rpc::parse_method(sm).is_ok();
                let answered = calls.iter().take_while(ok).count();
                (*id, (answered, answered < calls.len()))
            })
            .collect();
        let got = replay(&sent, |s| {
            expected.iter().all(|(id, (answered, refused))| {
                s.get(id).is_some_and(|(v, fin)| {
                    v.len() == 2 * (answered + usize::from(*refused)) && (*fin || !refused)
                })
            })
        })
        .await;
        for (id, (values, fin)) in streams(&got) {
            let (answered, refused) = expected[&id];
            assert_eq!(fin, refused, "stream {id}");
            // Each reply: a header and the stub's empty map.
            let replies = answered + usize::from(refused);
            assert_eq!(values.len(), 2 * replies, "stream {id}: {values:?}");
            for (k, pair) in values.chunks(2).enumerate() {
                let (seq, sm) = want[&id][k].clone();
                assert_eq!(seq_method(&pair[0]), (seq, sm.clone()));
                let error = pair[0].get("Error").and_then(Value::as_str).unwrap();
                let text = if k < answered {
                    String::new()
                } else {
                    format!("rpc: can't find service {sm}")
                };
                assert_eq!(error, text);
                assert_eq!(kiyome_codec::to_vec(&pair[1]).unwrap(), [0x80]);
            }
        }
        Ok(())
    });
    sim.run().unwrap();
    assert_eq!(
        *server.sessions.lock().unwrap(),
        [(c2s[1..].to_vec(), Ok(()))]
    );

    let mut sim = support::sim();
    let server = Server::start(&mut sim, Setup::new(AllOk));
    let sent = c2s.clone();
    sim.client("agent", async move {
        let count = |s: &BTreeMap<u32, (Vec<Value>, bool)>| {
            s.values().map(|(v, _)| v.len() / 2).sum::<usize>()
        };
        let got = replay(&sent, |s| count(s) == 22).await;
        let got: BTreeMap<u32, Vec<(u64, String)>> = streams(&got)
            .into_iter()
            .map(|(id, (values, _))| (id, values.iter().step_by(2).map(seq_method).collect()))
            .collect();
        // In request order on each stream, each with its request's Seq.
        assert_eq!(got, headers);
        Ok(())
    });
    sim.run().unwrap();
    // The server read the whole recording, and the session ended cleanly.
    assert_eq!(
        *server.sessions.lock().unwrap(),
        [(c2s[1..].to_vec(), Ok(()))]
    );
}

// req: WIRE-004
// rpc.md §2, §5.1: every recorded request of a method unsu serves decodes to its typed request
// (Task 15 M4); grows with `Method::ALL`.
#[test]
fn capture_bodies_decode_typed() {
    let c2s = std::fs::read(
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../fixtures/wire/rpc/consul-2.1.1-phase1/conns/000.c2s"),
    )
    .unwrap();
    // rpc.md §1: the msgpack-RPC yamux session byte.
    assert_eq!(c2s[0], 0x04);
    let served = |sm: &str| Method::ALL.into_iter().find(|m| m.name() == sm);
    let (mut held, mut decoded) = (BTreeSet::new(), BTreeSet::new());
    for values in raw_values(&c2s[1..]).values() {
        // rpc.md §2: a request is its header, then its body.
        for pair in values.chunks(2) {
            let (_, sm) = seq_method(&kiyome_codec::from_slice(&pair[0]).unwrap());
            let Some(m) = served(&sm) else { continue };
            held.insert(m.name());
            let Some(body) = pair.get(1) else { continue };
            let request = decode_request(m, body).unwrap_or_else(|e| panic!("{sm}: {}", e.text));
            assert_eq!(request.method(), m, "{sm}");
            decoded.insert(m.name());
        }
    }
    assert_ne!(held.len(), 0);
    assert_eq!(decoded, held);
}
