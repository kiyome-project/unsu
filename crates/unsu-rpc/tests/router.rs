//! The RPC layer: method parsing, body decoding, session limits and `Status` replies
//! (`rpc.md` §3.1, §9.2, §9.3), on tokio's paused clock.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only crate

mod support;

use std::sync::Arc;
use std::time::Duration;

use kiyome_rpc::EMPTY_MAP;
use support::{Calls, LEADER, TICK, peers, reply, session, stub};
use tokio::sync::Semaphore;
use tokio::time::Instant;
use unsu_rpc::{
    LISTENER_BUDGET, Method, decode_body, parse_method, session_config, status_leader_reply,
    status_peers_reply,
};
use unsu_structs::DCSpecificRequest;

fn cfg() -> kiyome_rpc::SessionConfig {
    session_config(Arc::new(Semaphore::new(LISTENER_BUDGET)))
}

/// A stream of a session served by `RpcRouter` over the stub, under `session_config(..)`.
async fn stream() -> (support::Client, Calls) {
    let client = session(stub(), cfg());
    let s = client.stream().await;
    (client, s)
}

/// A request header `{Seq: seq, ServiceMethod: <n bytes as raw16>}`: n + 23 bytes (rpc.md §9.2).
fn header16(seq: u8, n: u16) -> Vec<u8> {
    let mut head = [
        &[0x82, 0xa3][..],
        b"Seq",
        &[seq, 0xad],
        b"ServiceMethod",
        &[0xda],
    ]
    .concat();
    head.extend_from_slice(&n.to_be_bytes());
    head.resize(head.len() + usize::from(n), b'x');
    assert_eq!(head.len(), usize::from(n) + 23);
    head
}

// req: WIRE-004
// req: ARC-6
// rpc.md §9.2: headers up to 512 bytes are read, 513 get no reply; a body must follow its header
// within 5 s.
#[tokio::test(start_paused = true)]
async fn session_config_applies_the_section_9_2_limits() {
    let c = cfg();
    assert_eq!(c.max_value, 4 << 20);
    assert_eq!(c.max_streams, 1024);
    assert_eq!(LISTENER_BUDGET, 256 << 20);
    assert!(c.budget.is_some());

    let client = session(stub(), cfg());
    let mut s = client.stream().await;
    s.send_raw(&[header16(1, 489), vec![0x80]].concat()).await;
    let method = "x".repeat(489);
    let want = reply(
        1,
        &method,
        &format!("rpc: service/method request ill-formed: {method}"),
    );
    assert_eq!(s.recv().await, (want, EMPTY_MAP.to_vec()));
    s.fin().await;

    let mut over = client.stream().await;
    over.send_raw(&[header16(2, 490), vec![0x80]].concat())
        .await;
    over.fin().await;

    // A header without its body.
    let mut slow = client.stream().await;
    slow.send_raw(&support::request(3, "Status.Leader", &[]))
        .await;
    let start = Instant::now();
    let got = slow.recv().await;
    let took = start.elapsed();
    let after = Duration::from_secs(5);
    assert!(took + TICK >= after && took <= after + TICK, "{took:?}");
    assert_eq!(
        got,
        (
            reply(3, "Status.Leader", "i/o deadline reached"),
            EMPTY_MAP.to_vec()
        )
    );
    slow.fin().await;
}

// req: WIRE-007
// rpc.md §9.2 kind 1, ruling M4c-Q20: the exact text, then the stream ends.
#[tokio::test(start_paused = true)]
async fn rpc_layer_errors_match_section_9_2() {
    let cases = [
        ("Foo.Bar", "rpc: can't find service Foo.Bar"),
        ("Status.Nope", "rpc: can't find method Status.Nope"),
        (
            "StatusLeader",
            "rpc: service/method request ill-formed: StatusLeader",
        ),
        ("", "rpc: service/method request ill-formed: "),
        ("Status.", "rpc: can't find method Status."),
        (".Leader", "rpc: can't find service .Leader"),
        ("Status.Leader.X", "rpc: can't find service Status.Leader.X"),
        ("status.leader", "rpc: can't find service status.leader"),
    ];
    for (seq, (sm, text)) in (1..).zip(cases) {
        let (_client, mut s) = stream().await;
        assert_eq!(
            s.call(seq, sm, &[0x80]).await,
            (reply(seq, sm, text), EMPTY_MAP.to_vec()),
            "{sm:?}"
        );
        s.fin().await;
        let e = parse_method(sm).unwrap_err();
        assert!(e.end_stream, "{sm:?}");
    }
    assert_eq!(parse_method("Status.Leader"), Ok(Method::StatusLeader));
    assert_eq!(parse_method("Status.Peers"), Ok(Method::StatusPeers));
}

// req: WIRE-007
// rpc.md §9.2: a body that does not decode is answered `codec.decoder: ...`, then the stream
// ends; only the prefix is reliable.
#[tokio::test(start_paused = true)]
async fn body_errors_have_the_decoder_prefix() {
    // A string body, an integer body (5).
    for body in [vec![0xa1, b'x'], vec![0x05]] {
        let (_client, mut s) = stream().await;
        let (head, rest) = s.call(7, "Status.Leader", &body).await;
        assert!(head.error.starts_with("codec.decoder: "), "{head:?}");
        assert_eq!(rest, EMPTY_MAP);
        s.fin().await;
    }
}

// req: WIRE-007
// rpc.md §9.2: a nil body is an empty request, answered normally.
#[tokio::test(start_paused = true)]
async fn nil_body_is_an_empty_request() {
    let (_client, mut s) = stream().await;
    assert_eq!(
        s.call(1, "Status.Leader", &[0xc0]).await,
        (
            reply(1, "Status.Leader", ""),
            status_leader_reply(Some(LEADER))
        )
    );
    // The stream carries the next call.
    assert_eq!(
        s.call(2, "Status.Peers", &[0x80]).await.0,
        reply(2, "Status.Peers", "")
    );
    let req: DCSpecificRequest = decode_body(&[0xc0]).unwrap();
    assert_eq!(req, DCSpecificRequest::default());
}

/// A `DCSpecificRequest` body whose `NodeMetaFilters` map holds `n` entries.
fn filters(n: u32) -> Vec<u8> {
    let mut body = vec![0x81, 0xaf];
    body.extend_from_slice(b"NodeMetaFilters");
    body.push(0xdf);
    body.extend_from_slice(&n.to_be_bytes());
    for i in 0..n {
        let k = format!("k{i}");
        body.push(0xa0 | u8::try_from(k.len()).unwrap());
        body.extend_from_slice(k.as_bytes());
        body.push(0xa0);
    }
    body
}

// req: ARC-6
// ruling M4c-Q21: a body is decoded under an absolute budget of 65 536 units.
#[tokio::test(start_paused = true)]
async fn body_over_the_element_budget_is_a_decode_error() {
    const BUDGET: &str = "codec.decoder: input exceeds the decode budget of 65536 units";
    let body = filters(70_000);
    assert!(body.len() < 4 << 20);
    let (_client, mut s) = stream().await;
    let (head, rest) = s.call(1, "Status.Leader", &body).await;
    assert_eq!(head.error, BUDGET);
    assert_eq!(rest, EMPTY_MAP);
    s.fin().await;
    // One unit per map entered and per entry: the struct map, its one entry and the filter map
    // are 3, so 65 533 filters cost exactly 65 536 units and decode; one more does not.
    let ok: DCSpecificRequest = decode_body(&filters(65_533)).unwrap();
    assert_eq!(ok.node_meta_filters.unwrap().len(), 65_533);
    let over = decode_body::<DCSpecificRequest>(&filters(65_534)).unwrap_err();
    assert_eq!(over.text, BUDGET);
    assert!(over.end_stream);
}

// req: WIRE-007
// rpc.md §9.3, ruling M4c-Q27: no leader is the empty string; peers keep the order given.
#[tokio::test(start_paused = true)]
async fn status_replies_match_section_9_3() {
    assert_eq!(status_leader_reply(None), [0xa0]);
    let leader: String = kiyome_codec::from_slice(&status_leader_reply(Some(LEADER))).unwrap();
    assert_eq!(leader, LEADER);
    let got: Vec<String> = kiyome_codec::from_slice(&status_peers_reply(&peers())).unwrap();
    assert_eq!(got, peers());
    assert_eq!(status_peers_reply(&[]), [0x90]);
    // Through the router: the reply is the endpoint's body, the Error empty.
    let (_client, mut s) = stream().await;
    let (head, body) = s.call(1, "Status.Peers", &[0x80]).await;
    assert_eq!(head, reply(1, "Status.Peers", ""));
    assert_eq!(body, status_peers_reply(&peers()));
}
