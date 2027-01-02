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
use support::{Calls, LEADER, Stub, TARGET, TICK, peers, reply, session, stub};
use tokio::sync::Semaphore;
use tokio::time::Instant;
use unsu_rpc::{
    BODY_MAX_ELEMENTS, Class, Elect, Keyring, LISTENER_BUDGET, Method, RELEASE_BODY_MAX,
    ReadOptions, Request, RpcRouter, Target, decode_body, decode_request, encode_reply,
    parse_method, session_config, status_leader_reply, status_peers_reply,
};
use unsu_structs::{DCSpecificRequest, KeyRequest, PreparedQueryExecuteRequest};

/// `limits.rpc_client_timeout` by default (config.md §5.7).
const CLIENT_TIMEOUT: Duration = Duration::from_secs(60);

fn cfg() -> kiyome_rpc::SessionConfig {
    session_config(Arc::new(Semaphore::new(LISTENER_BUDGET)), CLIENT_TIMEOUT)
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
    // ruling: M4d-Q7: a reply's write is bounded by the client timeout.
    assert_eq!(c.write_deadline, Some(CLIENT_TIMEOUT));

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

// req: WIRE-004, WIRE-007
// ruling: M4d-Q118: a call from another server names whom it is for.
#[tokio::test(start_paused = true)]
async fn a_forwarded_call_is_for_its_target_only() {
    let (_client, mut s) = stream().await;
    let mine = format!("Status.Leader@{TARGET}");
    let (_, body) = s.call(1, &mine, &[0x80]).await;
    assert_eq!(body, status_leader_reply(Some(LEADER)));
    // Another's, before the body is looked at, and the stream goes on.
    let another = Target { node: 1, ..TARGET };
    for (seq, sent) in [(2, &[0x80][..]), (3, &[0x05])] {
        let sm = format!("Status.Leader@{another}");
        assert_eq!(
            s.call(seq, &sm, sent).await,
            (reply(seq, &sm, "No cluster leader"), EMPTY_MAP.to_vec())
        );
    }
    // ruling: M8-Q7
    let mine = format!("{}@{TARGET}", Method::UnsuElect.name());
    let elect = Request::UnsuElect(Elect {
        leader: [7; 16],
        term: 300,
        now: true,
    });
    let sent = elect.encode().unwrap();
    assert_eq!(decode_request(Method::UnsuElect, &sent), Ok(elect));
    let (head, _) = s.call(4, &mine, &sent).await;
    assert_eq!(head, reply(4, &mine, ""));
    // The longest name fits the header's 512 bytes with it.
    let longest = Method::ALL.map(|m| m.name().len()).into_iter().max();
    assert!(longest.unwrap() + 1 + TARGET.to_string().len() < 128);
}

// req: WIRE-004
#[test]
fn a_target_is_64_hex_digits_and_32_bytes() {
    let t = Target {
        group: *b"0123456789abcdef",
        node: 0x1f,
    };
    let text = "303132333435363738396162636465660000000000000000000000000000001f";
    assert_eq!(
        (t.to_string().as_str(), Target::parse(text)),
        (text, Some(t))
    );
    let mut bytes = b"0123456789abcdef".to_vec();
    bytes.extend_from_slice(&0x1f_u128.to_be_bytes());
    assert_eq!(t.to_bytes()[..], bytes);
    assert_eq!(Target::from_bytes(t.to_bytes()), t);
    let upper = text.to_uppercase();
    let signed = format!("+{}", &text[1..]);
    let long = format!("{text}0");
    // The cut in the middle is inside a character.
    let wide = format!("{}\u{e9}{}", &text[..31], &text[33..]);
    for bad in ["", &text[1..], &long, &upper, &signed, &wide] {
        assert_eq!(Target::parse(bad), None, "{bad}");
    }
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
        ("KVS.Nope", "rpc: can't find method KVS.Nope"),
        ("Session.Nope", "rpc: can't find method Session.Nope"),
        ("Txn.Nope", "rpc: can't find method Txn.Nope"),
        // rpc.md §9.5 names both; ruling M4c-Q20: a method unsu does not serve.
        (
            "Catalog.GatewayServices",
            "rpc: can't find method Catalog.GatewayServices",
        ),
        (
            "Internal.NodeDump",
            "rpc: can't find method Internal.NodeDump",
        ),
        (
            "PreparedQuery.Nope",
            "rpc: can't find method PreparedQuery.Nope",
        ),
    ];
    // ruling: M4d-Q118: no suffix of a forwarded call, or not of a method unsu serves.
    let other = Target { node: 1, ..TARGET }.to_string();
    let names = [
        "Status.Leader@".to_owned(),
        "Status.Leader@1".to_owned(),
        format!("Status.Leader@{}", other.to_uppercase()),
        format!("Status.Leader@{other}@"),
        format!("Status.Nope@{other}"),
    ];
    let texts = names.map(|sm| (sm.clone(), format!("rpc: can't find method {sm}")));
    let ill = format!("StatusLeader@{other}");
    let more = [
        (
            format!("Foo.Bar@{other}"),
            format!("rpc: can't find service Foo.Bar@{other}"),
        ),
        // ruling: M8-Q7: only a call for this server finds it.
        (
            "Unsu.Elect".to_owned(),
            "rpc: can't find service Unsu.Elect".to_owned(),
        ),
        (
            format!("Unsu.Elect@{other}"),
            format!("rpc: can't find service Unsu.Elect@{other}"),
        ),
        (
            ill.clone(),
            format!("rpc: service/method request ill-formed: {ill}"),
        ),
    ];
    let cases = cases.map(|(sm, text)| (sm.to_owned(), text.to_owned()));
    let cases = cases.into_iter().chain(texts).chain(more);
    for (seq, (sm, text)) in (1..).zip(cases) {
        let (sm, text) = (sm.as_str(), text.as_str());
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
    // rpc.md §9.19, ruling M4d-Q52: served since M4d-2.
    assert_eq!(
        parse_method("Status.RaftStats"),
        Ok(Method::StatusRaftStats)
    );
}

// req: WIRE-007
// rpc.md §9.2: a body that does not decode is answered `codec.decoder: ...`, then the stream
// ends; only the prefix is reliable.
#[tokio::test(start_paused = true)]
async fn body_errors_have_the_decoder_prefix() {
    // A string body, an integer body (5); a `KVS.Get` with `Key: 5`.
    let key5 = [&[0x81, 0xa3][..], b"Key", &[0x05]].concat();
    for (sm, body) in [
        ("Status.Leader", vec![0xa1, b'x']),
        ("Status.Leader", vec![0x05]),
        ("KVS.Get", key5),
    ] {
        let (_client, mut s) = stream().await;
        let (head, rest) = s.call(7, sm, &body).await;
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

// req: WIRE-004
// rpc.md §5.1: the 41 methods unsu serves, and `Status.RaftStats` (§9.19, M4d-2),
// each parsed back from its name.
#[test]
fn every_method_name_parses_back() {
    let names = Method::ALL.map(Method::name);
    assert_eq!(
        names,
        [
            "Status.Leader",
            "Status.Peers",
            "Catalog.Register",
            "Catalog.Deregister",
            "Catalog.ListDatacenters",
            "Catalog.ListNodes",
            "Catalog.ListServices",
            "Catalog.ServiceNodes",
            "Catalog.NodeServices",
            "Catalog.NodeServiceList",
            "Health.NodeChecks",
            "Health.ServiceChecks",
            "Health.ServiceNodes",
            "Health.ChecksInState",
            "KVS.Apply",
            "KVS.Get",
            "KVS.List",
            "KVS.ListKeys",
            "Session.Apply",
            "Session.Renew",
            "Session.Get",
            "Session.List",
            "Session.NodeSessions",
            "Txn.Apply",
            "Txn.Read",
            "Coordinate.Update",
            "Coordinate.ListDatacenters",
            "Coordinate.ListNodes",
            "Coordinate.Node",
            "PreparedQuery.Apply",
            "PreparedQuery.List",
            "PreparedQuery.Get",
            "PreparedQuery.Execute",
            "PreparedQuery.Explain",
            "Operator.RaftGetConfiguration",
            "Operator.RaftRemovePeerByID",
            "Operator.RaftRemovePeerByAddress",
            "Operator.AutopilotGetConfiguration",
            "Operator.AutopilotSetConfiguration",
            "Operator.ServerHealth",
            "Operator.AutopilotState",
            "Operator.FeatureGateGet",
            "Operator.FeatureGateSet",
            "Operator.Usage",
            "Internal.KeyringOperation",
            "Internal.EventFire",
            "Status.RaftStats",
        ]
    );
    for m in Method::ALL {
        assert_eq!(parse_method(m.name()), Ok(m));
    }
}

// req: WIRE-004
// rpc.md §9.4: writes are forwarded, reads may be stale; ruling M4c-Q67: `Session.Renew` is a
// write; rulings M4c-Q96, Q131: `Coordinate.ListDatacenters` and `Catalog.ListDatacenters` are
// answered by any server.
#[test]
fn method_classes_follow_section_9_4() {
    use Method::*;
    let want = [
        (StatusLeader, Class::Status),
        (StatusPeers, Class::Status),
        (CatalogRegister, Class::Write),
        (CatalogDeregister, Class::Write),
        (CatalogListDatacenters, Class::Status),
        (CatalogListNodes, Class::Read),
        (CatalogListServices, Class::Read),
        (CatalogServiceNodes, Class::Read),
        (CatalogNodeServices, Class::Read),
        (CatalogNodeServiceList, Class::Read),
        (HealthNodeChecks, Class::Read),
        (HealthServiceChecks, Class::Read),
        (HealthServiceNodes, Class::Read),
        (HealthChecksInState, Class::Read),
        (KvsApply, Class::Write),
        (KvsGet, Class::Read),
        (KvsList, Class::Read),
        (KvsListKeys, Class::Read),
        (SessionApply, Class::Write),
        (SessionRenew, Class::Write),
        (SessionGet, Class::Read),
        (SessionList, Class::Read),
        (SessionNodeSessions, Class::Read),
        (TxnApply, Class::Write),
        (TxnRead, Class::Read),
        (CoordinateUpdate, Class::Write),
        (CoordinateListDatacenters, Class::Status),
        (CoordinateListNodes, Class::Read),
        (CoordinateNode, Class::Read),
        (PreparedQueryApply, Class::Write),
        (PreparedQueryList, Class::Read),
        (PreparedQueryGet, Class::Read),
        (PreparedQueryExecute, Class::Read),
        (PreparedQueryExplain, Class::Read),
        (OperatorRaftGetConfiguration, Class::Read),
        (OperatorRaftRemovePeerById, Class::Write),
        (OperatorRaftRemovePeerByAddress, Class::Write),
        (OperatorAutopilotGetConfiguration, Class::Read),
        (OperatorAutopilotSetConfiguration, Class::Write),
        (OperatorServerHealth, Class::Read),
        (OperatorAutopilotState, Class::Read),
        (OperatorFeatureGateGet, Class::Read),
        (OperatorFeatureGateSet, Class::Write),
        (OperatorUsage, Class::Read),
        (InternalKeyringOperation, Class::Status),
        // events.md §2.5: any server answers.
        (InternalEventFire, Class::Status),
        // ruling: M4d-Q52: answered by any server, never forwarded.
        (StatusRaftStats, Class::Status),
    ];
    assert_eq!(want.map(|(m, _)| m), Method::ALL);
    for (m, class) in want {
        assert_eq!(m.class(), class, "{m:?}");
    }
}

/// A stream served by `RpcRouter` over a stub whose records the caller keeps.
async fn recorded() -> (support::Client, Calls, Stub) {
    let stub = Stub::default();
    let client = session(RpcRouter(stub.clone()), cfg());
    let s = client.stream().await;
    (client, s, stub)
}

// req: WIRE-004
// req: ARC-6
// ruling M4c-Q55: the body is decoded once into the method's request struct (rpc.md §5.1), and
// the raw bytes come along for forwarding.
#[tokio::test(start_paused = true)]
async fn requests_reach_the_endpoint_typed() {
    // {Key: "a/b", MinQueryIndex: 7, AllowStale: true}
    let body = [
        &[0x83, 0xa3][..],
        b"Key",
        &[0xa3],
        b"a/b",
        &[0xad],
        b"MinQueryIndex",
        &[0x07, 0xaa],
        b"AllowStale",
        &[0xc3],
    ]
    .concat();
    let (_client, mut s, stub) = recorded().await;
    assert_eq!(s.call(1, "KVS.Get", &body).await.0, reply(1, "KVS.Get", ""));
    let seen = stub.0.lock().unwrap();
    let [(request, raw, _)] = &seen[..] else {
        panic!("{seen:?}")
    };
    let Request::KvsGet(get) = request else {
        panic!("{request:?}")
    };
    assert_eq!(get.key, "a/b");
    assert_eq!(request.method(), Method::KvsGet);
    assert_eq!(
        request.read_options(),
        Some(ReadOptions {
            min_query_index: 7,
            max_query_time: 0,
            allow_stale: true,
            require_consistent: false,
        })
    );
    assert_eq!(request.datacenter(), "");
    assert_eq!(*raw, body);
}

// req: WIRE-004, RFT-005
// rpc.md §9.19, ruling M4d-Q52: any body under the budget is accepted and ignored, so the call
// is never refused for another datacenter, and it carries no read options.
#[test]
fn raft_stats_ignores_its_body() {
    let other = [&[0x81, 0xaa][..], b"Datacenter", &[0xa5], b"other"].concat();
    for body in [
        &[0xc0][..],
        &[0x80],
        &other,
        &[0xa3, b'a', b'b', b'c'],
        &[0x92, 0x01, 0xc3],
    ] {
        let request = decode_request(Method::StatusRaftStats, body).unwrap();
        assert_eq!(request, Request::StatusRaftStats, "{body:x?}");
        assert_eq!(request.method(), Method::StatusRaftStats);
        assert_eq!(request.datacenter(), "");
        assert_eq!(request.read_options(), None);
    }
    // rpc.md §9.2: a body that does not decode still ends the stream.
    let e = decode_request(Method::StatusRaftStats, &[0x81]).unwrap_err();
    assert!(e.end_stream, "{e:?}");
    // ruling: M4c-Q21: the body budget holds.
    let mut wide = vec![0xdd];
    wide.extend(u32::try_from(BODY_MAX_ELEMENTS + 1).unwrap().to_be_bytes());
    wide.resize(
        wide.len() + usize::try_from(BODY_MAX_ELEMENTS).unwrap() + 1,
        0xc0,
    );
    assert!(decode_request(Method::StatusRaftStats, &wide).is_err());
}

// req: WIRE-004, PQ-001
// ruling: M4c-Q134: `Execute` and `Explain` answer `Index` 1, so their `MinQueryIndex` is
// ignored; the other options act as for any read.
#[test]
fn execute_and_explain_never_block() {
    let r = Box::new(PreparedQueryExecuteRequest {
        min_query_index: 5,
        max_query_time: 3_000_000_000,
        allow_stale: true,
        ..PreparedQueryExecuteRequest::default()
    });
    for request in [
        Request::PreparedQueryExecute(r.clone()),
        Request::PreparedQueryExplain(r),
    ] {
        assert_eq!(
            request.read_options(),
            Some(ReadOptions {
                min_query_index: 0,
                max_query_time: 3_000_000_000,
                allow_stale: true,
                require_consistent: false,
            })
        );
    }
}

// req: WIRE-004, RFT-005
// rulings: M4c-Q108, Q137: the autopilot replies are reads computed on each call, never
// blocking; `AllowStale` and `RequireConsistent` act as for any read.
#[test]
fn autopilot_reads_never_block() {
    let r = Box::new(DCSpecificRequest {
        min_query_index: 5,
        max_query_time: 3_000_000_000,
        allow_stale: true,
        require_consistent: true,
        ..DCSpecificRequest::default()
    });
    for request in [
        Request::OperatorServerHealth(r.clone()),
        Request::OperatorAutopilotState(r),
    ] {
        assert_eq!(
            request.read_options(),
            Some(ReadOptions {
                min_query_index: 0,
                max_query_time: 0,
                allow_stale: true,
                require_consistent: true,
            })
        );
    }
}

/// A `KVS.Get` body of exactly `len` bytes, padded in its key.
fn body_of(len: usize) -> Vec<u8> {
    (len.saturating_sub(512)..len)
        .map(|k| {
            kiyome_codec::to_vec(&KeyRequest {
                key: "k".repeat(k),
                ..KeyRequest::default()
            })
            .unwrap()
        })
        .find(|b| b.len() == len)
        .unwrap()
}

// req: ARC-6
// ruling M4c-Q88, Q111: a body of at most 4 KiB reaches the endpoint released; a larger one
// keeps its charge for the call.
#[tokio::test(start_paused = true)]
async fn small_bodies_reach_the_endpoint_released() {
    assert_eq!(RELEASE_BODY_MAX, 4 << 10);
    let (_client, mut s, stub) = recorded().await;
    for (seq, len) in [(1, RELEASE_BODY_MAX), (2, RELEASE_BODY_MAX + 1)] {
        assert_eq!(
            s.call(seq, "KVS.Get", &body_of(len)).await.0,
            reply(seq, "KVS.Get", "")
        );
    }
    let charged: Vec<_> = stub.0.lock().unwrap().iter().map(|r| r.2).collect();
    assert_eq!(charged, [0, RELEASE_BODY_MAX + 1]);
}

// req: WIRE-004
// rpc.md §9.2, ruling M4c-Q21: a nil body is each method's empty request.
#[tokio::test(start_paused = true)]
async fn nil_body_is_the_default_request() {
    let want = [
        Request::StatusLeader(Box::default()),
        Request::StatusPeers(Box::default()),
        Request::CatalogRegister(Box::default()),
        Request::CatalogDeregister(Box::default()),
        Request::CatalogListDatacenters(Box::default()),
        Request::CatalogListNodes(Box::default()),
        Request::CatalogListServices(Box::default()),
        Request::CatalogServiceNodes(Box::default()),
        Request::CatalogNodeServices(Box::default()),
        Request::CatalogNodeServiceList(Box::default()),
        Request::HealthNodeChecks(Box::default()),
        Request::HealthServiceChecks(Box::default()),
        Request::HealthServiceNodes(Box::default()),
        Request::HealthChecksInState(Box::default()),
        Request::KvsApply(Box::default()),
        Request::KvsGet(Box::default()),
        Request::KvsList(Box::default()),
        Request::KvsListKeys(Box::default()),
        Request::SessionApply(Box::default()),
        Request::SessionRenew(Box::default()),
        Request::SessionGet(Box::default()),
        Request::SessionList(Box::default()),
        Request::SessionNodeSessions(Box::default()),
        Request::TxnApply(Box::default()),
        Request::TxnRead(Box::default()),
        Request::CoordinateUpdate(Box::default()),
        Request::CoordinateListDatacenters(Box::default()),
        Request::CoordinateListNodes(Box::default()),
        Request::CoordinateNode(Box::default()),
        Request::PreparedQueryApply(Box::default()),
        Request::PreparedQueryList(Box::default()),
        Request::PreparedQueryGet(Box::default()),
        Request::PreparedQueryExecute(Box::default()),
        Request::PreparedQueryExplain(Box::default()),
        Request::OperatorRaftGetConfiguration(Box::default()),
        Request::OperatorRaftRemovePeerById(Box::default()),
        Request::OperatorRaftRemovePeerByAddress(Box::default()),
        Request::OperatorAutopilotGetConfiguration(Box::default()),
        Request::OperatorAutopilotSetConfiguration(Box::default()),
        Request::OperatorServerHealth(Box::default()),
        Request::OperatorAutopilotState(Box::default()),
        Request::OperatorFeatureGateGet(Box::default()),
        Request::OperatorFeatureGateSet(Box::default()),
        Request::OperatorUsage(Box::default()),
        Request::InternalKeyringOperation(Keyring::default()),
        Request::InternalEventFire(Box::default()),
        Request::StatusRaftStats,
    ];
    let (_client, mut s, stub) = recorded().await;
    for (seq, m) in (1..).zip(Method::ALL) {
        assert_eq!(
            s.call(seq, m.name(), &[0xc0]).await.0,
            reply(seq, m.name(), "")
        );
    }
    let seen = stub.0.lock().unwrap();
    assert_eq!(seen.len(), want.len());
    for ((request, raw, _), (want, m)) in seen.iter().zip(want.iter().zip(Method::ALL)) {
        assert_eq!(request, want);
        assert_eq!(request.method(), m);
        assert_eq!(raw, &[0xc0]);
        // rpc.md §9.4: only reads carry options the server acts on.
        assert_eq!(
            request.read_options().is_some(),
            m.class() == Class::Read,
            "{m:?}"
        );
    }
    let get: KeyRequest = decode_body(&[0xc0]).unwrap();
    assert_eq!(get, KeyRequest::default());
}

/// A value whose encoding fails.
struct Unencodable;

impl serde::Serialize for Unencodable {
    fn serialize<S: serde::Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
        Err(serde::ser::Error::custom("refused"))
    }
}

// req: WIRE-004
// rpc.md §4: replies are encoded with Consul's options; a failure names the method.
#[test]
fn encode_reply_names_the_method_on_failure() {
    assert_eq!(encode_reply(Method::KvsApply, &true), Ok(vec![0xc3]));
    let e = encode_reply(Method::TxnApply, &Unencodable).unwrap_err();
    assert!(e.text.contains("Txn.Apply"), "{e:?}");
    assert!(!e.end_stream);
}

// req: SEC-004
#[test]
fn a_keyring_request_shows_no_key() {
    let mut keyring = Keyring::default();
    keyring.0.key = "unsu-test-key".to_owned();
    keyring.0.token = "unsu-test-token".to_owned();
    let request = Request::InternalKeyringOperation(keyring);
    assert!(!format!("{request:?} {request:#?}").contains("unsu-test"));
}
