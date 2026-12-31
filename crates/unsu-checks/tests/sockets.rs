//! TCP, UDP, gRPC and H2PING checks against the recording (`checks.md` §4, §5): UDP over loopback, the others
//! over a network in memory.
#![allow(clippy::unwrap_used, clippy::indexing_slicing)] // test-only crate

mod common;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::{
    Fake, Output, Pki, Port, Row, S, Serve, Step, T, answer, frame, plan, recorded, run, runner,
    runner_with, send, without,
};
use h2::server;
use http::{HeaderMap, Response};

use serde_json::json;

use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::UdpSocket;
use tokio::time::{Instant, sleep};
use unsu_checks::{Runner, Status, System, TlsFiles};

const MS: Duration = Duration::from_millis(1);

/// The rows with one of these keys.
fn rows(log: &str, after: &str, keys: &[&str]) -> Vec<Row> {
    let mut rows = recorded(log, after);
    let has = |r: &Row, k: &str| r.definition.get(k).is_some();
    // Of two kinds in one definition the first of HTTP, TCP, UDP and gRPC counts.
    rows.retain(|r| keys.iter().any(|k| has(r, k)) && !has(r, "HTTP"));
    rows
}

fn c1_rows(keys: &[&str]) -> Vec<Row> {
    rows("c1-1.txt", "a sleep of 100 ms late by up to 9 ms", keys)
}

/// A request of gRPC.
#[derive(Clone)]
struct Call {
    uri: String,
    headers: HeaderMap,
    body: Vec<u8>,
    tls: Option<String>,
}

type Calls = Arc<Mutex<Vec<Call>>>;

/// The health service of `target.py`: a server of HTTP/2 that answers by the name of the service.
fn health(calls: &Calls) -> Arc<Serve> {
    let calls = Arc::clone(calls);
    Arc::new(move |stream, tls| {
        let calls = Arc::clone(&calls);
        Box::pin(async move {
            // Who says nothing more than hello, or another protocol, is no error here.
            let Ok(mut conn) = server::handshake(stream).await else {
                return;
            };
            while let Some(Ok((request, mut respond))) = conn.accept().await {
                let (head, mut body) = request.into_parts();
                // `conn` has to go on while the body comes.
                let read = async { body.data().await.unwrap().unwrap() };
                let body = tokio::select! {
                    body = read => body,
                    _ = conn.accept() => return,
                };
                let call = Call {
                    uri: head.uri.to_string(),
                    headers: head.headers,
                    body: body.to_vec(),
                    tls: tls.clone(),
                };
                calls.lock().unwrap().push(call);
                // Behind the frame, the field and the length
                let name = String::from_utf8_lossy(body.get(7..).unwrap_or_default()).into_owned();
                let (wait, number, code, text) = match &*name {
                    "" | "g-1" | "grpc" | "grpc-name" | "grpc-skip" => (0, 1, 0, ""),
                    "g-late-1" => (1, 1, 0, ""),
                    "g-late-3" => (3, 1, 0, ""),
                    "g-silent" => (600, 1, 0, ""),
                    "g-0" => (0, 0, 0, ""),
                    "g-2" => (0, 2, 0, ""),
                    "g-3" => (0, 3, 0, ""),
                    "g-7" => (0, 7, 0, ""),
                    "g-ok-empty" => (0, 0, 0, "none"),
                    "g-12" => (0, 0, 12, "unimplemented here"),
                    "g-14" => (0, 0, 14, "away"),
                    "g-5" => (0, 0, 5, "not here"),
                    "g-99" => (0, 0, 99, "%C3%A4%"),
                    "g-404" => (0, 0, 404, ""),
                    "g-long" => (0, 0, 4096, ""),
                    "g-closes" => return,
                    _ => (0, 0, 5, "unknown service"),
                };
                tokio::spawn(async move {
                    // `None`: the client has left.
                    sleep(wait * S).await;
                    let trailers = |code: u16, text: &str| {
                        let mut all = HeaderMap::new();
                        all.insert("grpc-status", code.into());
                        all.insert("grpc-message", text.parse().unwrap());
                        all
                    };
                    let mut head = Response::new(());
                    if code == 404 {
                        *head.status_mut() = http::StatusCode::NOT_FOUND;
                        respond.send_response(head, true).ok()?;
                        return None;
                    }
                    if code == 4096 {
                        let mut body = respond.send_response(head, false).ok()?;
                        body.send_data(vec![0; 60_000].into(), false).ok()?;
                        body.send_data(vec![0; 60_000].into(), true).ok()?;
                        return None;
                    }
                    if !text.is_empty() {
                        *head.headers_mut() = trailers(code, text);
                        respond.send_response(head, true).ok()?;
                        return None;
                    }
                    let mut body = respond.send_response(head, false).ok()?;
                    let message = if number == 0 { vec![] } else { vec![8, number] };
                    let length = u8::try_from(message.len()).unwrap();
                    let framed = [vec![0, 0, 0, 0, length], message].concat();
                    body.send_data(framed.into(), false).ok()?;
                    body.send_trailers(trailers(0, "")).ok()
                });
            }
        })
    })
}

/// A server that sends its SETTINGS and then `steps`, and reads all that comes.
fn raw(steps: Vec<Step>) -> Port {
    let hello = Step::Send(frame(4, 0, 0, &[]));
    Port::Does([vec![hello], steps].concat())
}

/// The ports of `target.py`.
fn target(pki: &Pki, calls: &Calls) -> Arc<Fake> {
    let (h2, plain) = (pki.server(&["h2"]), pki.server(&[]));
    let health = health(calls);
    Fake::new(
        move |port| {
            let served = || Port::Served(Arc::clone(&health));
            let does = |step| (Port::Does(vec![step]), None);
            match port {
                8001 => (Port::Http, None),
                8003 => does(Step::Wait(600 * S)),
                8004 => does(Step::Close),
                8005 => does(Step::Reset),
                8006 => (Port::Does(vec![send("220 hello\r\n"), Step::Wait(S)]), None),
                8010 => (served(), None),
                8011 => (served(), Some(Arc::clone(&h2))),
                8012 => (raw(vec![Step::Wait(600 * S)]), None),
                8013 => (served(), Some(Arc::clone(&plain))),
                0 | 8009 => (Port::Refuses, None),
                _ => (Port::Drops, None),
            }
        },
        |_, _| vec![answer("404 Not Found", "", "")],
    )
}

/// Each row says what one of its recorded runs did, and the text of a row in `otherwise`, which is there
/// with the reason.
async fn compare(runner: &Runner, rows: Vec<Row>, otherwise: &[(&str, &str, &str)]) {
    for row in rows {
        let (status, output) = run(runner, &plan(&row.definition)).await;
        let output = Output::of(&output);
        assert!(!row.results.is_empty(), "{}", row.name);
        if let Some((_, ours, _)) = otherwise.iter().find(|o| o.0 == row.name) {
            assert_eq!(output, Output::Whole((*ours).to_owned()), "{}", row.name);
            assert_eq!(status.as_str(), row.results[0].0);
            continue;
        }
        let results = row.results.iter().map(|(status, output)| match output {
            Output::Whole(text) => (&**status, Output::Whole(without(text))),
            Output::Long(..) => unreachable!("they are short"),
        });
        let results: Vec<_> = results.collect();
        assert!(
            results.contains(&(status.as_str(), output)),
            "{}: {} is not in {results:?}",
            row.name,
            run(runner, &plan(&row.definition)).await.1,
        );
    }
}

fn check(kind: &str, addr: &str) -> unsu_checks::Plan {
    plan(&json!({kind: addr, "Interval": "5s", "Timeout": "2s"}))
}

// req: CHK-001 (checks.md §4, §5.1)
#[tokio::test(start_paused = true)]
async fn tcp_results() {
    let net = target(&Pki::new(T), &Calls::default());
    let rows = c1_rows(&["TCP"]);
    assert_eq!(rows.len(), 19);
    compare(&runner(&net), rows, &[]).await;
}

// req: CHK-001 (checks.md §4, §5.3)
#[tokio::test(start_paused = true)]
async fn grpc_results() {
    let net = target(&Pki::new(T), &Calls::default());
    let mut rows = c1_rows(&["GRPC"]);
    // `both-tcp-grpc` is one of TCP.
    rows.retain(|r| r.definition.get("TCP").is_none());
    assert_eq!(rows.len(), 28);
    let otherwise = [
        (
            "grpc-tls-no-alpn",
            "rpc error: code = Unavailable desc = connection error: desc = \"transport: authentication handshake failed: credentials: cannot check peer: missing selected ALPN property\"",
            "what follows there is on versions of a library that unsu has not",
        ),
        (
            "grpc-plain-to-tls",
            "rpc error: code = Unavailable desc = connection error: desc = \"error reading server preface: http2: connection error detected: frame with invalid size\"",
            "the server of this test sends its TLS alert; the recorded one reset the connection before",
        ),
    ];
    compare(&runner(&net), rows, &otherwise).await;
}

// req: CHK-001 (checks.md §4, §5.4)
#[tokio::test(start_paused = true)]
async fn h2ping_results() {
    let net = target(&Pki::new(T), &Calls::default());
    let rows = c1_rows(&["H2PING"]);
    assert_eq!(rows.len(), 11);
    compare(&runner(&net), rows, &[]).await;
}

// req: CHK-001 (checks.md §4; ruling M11-Q16)
#[tokio::test(start_paused = true)]
async fn tls_is_the_recorded_one() {
    let pki = Pki::new("10.92.134.1");
    for (agent, files, shown) in [
        (
            "== agent on",
            pki.files(true),
            ", shows a certificate target.test",
        ),
        ("== agent off", TlsFiles::default(), ""),
        ("== agent ca", pki.files(false), ""),
    ] {
        let calls = Calls::default();
        let net = target(&pki, &calls);
        let rows = rows("c1tls-1.txt", agent, &["TCP", "GRPC", "H2PING"]);
        assert_eq!(rows.len(), 12);
        compare(&runner_with(&net, files), rows, &[]).await;
        let seen: Vec<_> = calls
            .lock()
            .unwrap()
            .iter()
            .map(|c| c.tls.clone().unwrap())
            .collect();
        let want = |name| format!("{name} TLSv1.3 ALPN h2{shown}");
        // The unknown CA leaves `TLSSkipVerify` alone.
        let want = if agent.ends_with("off") {
            vec![want("None")]
        } else {
            vec![want("None"), want("target.test"), want("None")]
        };
        assert_eq!(seen, want, "{agent}");
    }
}

// req: CHK-001 (checks.md §5.3)
#[tokio::test(start_paused = true)]
async fn the_grpc_request() {
    let calls = Calls::default();
    let net = target(&Pki::new(T), &calls);
    let runner = runner(&net);
    let mut compared = 0;
    for row in c1_rows(&["GRPC"]) {
        let is_over_tls = row.name.starts_with("grpc-tls");
        let plan = plan(&row.definition);
        calls.lock().unwrap().clear();
        run(&runner, &plan).await;
        let Some(want) = row.requests.iter().find(|r| {
            // `g-1` has the requests of others too.
            r["sni"].is_string() == is_over_tls
        }) else {
            continue;
        };
        let call = calls.lock().unwrap()[0].clone();
        let head: Vec<&str> = want["head"]
            .as_array()
            .unwrap()
            .iter()
            .map(|l| l.as_str().unwrap())
            .collect();
        let has = |name: &str| {
            let line = head
                .iter()
                .find_map(|l| l.strip_prefix(&format!("{name}: ")));
            line.unwrap().to_owned()
        };
        let uri = format!("{}://{}{}", has(":scheme"), has(":authority"), has(":path"));
        assert_eq!(call.uri, uri, "{}", row.name);
        for name in ["content-type", "te"] {
            assert_eq!(call.headers[name], has(name), "{}", row.name);
        }
        // Of the timeout nothing is gone here.
        assert_eq!(call.headers["grpc-timeout"], "2000000u");
        assert!(has("grpc-timeout").ends_with('u'));
        let body: String = call
            .body
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<Vec<_>>()
            .concat();
        assert_eq!(body, want["body"], "{}", row.name);
        compared += 1;
    }
    assert_eq!(compared, 13);
    // With a name of its own, which is that of `:authority` too.
    let tls = json!({"GRPC": format!("{T}:8011/g-1"), "GRPCUseTLS": true, "TLSSkipVerify": true, "TLSServerName": "wrong.test", "Interval": "5s", "Timeout": "2s"});
    calls.lock().unwrap().clear();
    run(&runner, &plan(&tls)).await;
    let call = calls.lock().unwrap()[0].clone();
    assert_eq!(call.uri, "https://wrong.test/grpc.health.v1.Health/Check");
    assert_eq!(call.tls.unwrap(), "wrong.test TLSv1.3 ALPN h2");
}

// req: CHK-001 (checks.md §5.3)
#[tokio::test(start_paused = true)]
async fn answers_of_grpc_that_are_not_recorded() {
    let net = target(&Pki::new(T), &Calls::default());
    let runner = runner(&net);
    for (addr, want) in [
        ("h:8010/g-99", "rpc error: code = Code(99) desc = \u{e4}%"),
        (
            "h:8010/g-404",
            "rpc error: code = Unknown desc = no status of gRPC, and 404 Not Found of HTTP",
        ),
        (
            "h:8010/g-long",
            "rpc error: code = ResourceExhausted desc = the answer is too long",
        ),
        (
            "h:x/g-1",
            "rpc error: code = Unavailable desc = connection error: desc = \"transport: Error while dialing: dial tcp: lookup tcp/x: unknown port\"",
        ),
        (
            "a b:8010/g-1",
            "rpc error: code = Internal desc = the name of the server: invalid uri character",
        ),
    ] {
        let got = run(&runner, &check("GRPC", addr)).await;
        assert_eq!(got, (Status::Critical, want.to_owned()));
    }
}

// req: CHK-001 (ruling M11-Q13)
#[tokio::test(start_paused = true)]
async fn connections_are_closed() {
    let net = target(&Pki::new(T), &Calls::default());
    let runner = runner(&net);
    for (kind, port) in [
        ("TCP", 8003),
        ("GRPC", 8010),
        ("GRPC", 8003),
        ("H2PING", 8010),
        ("H2PING", 8003),
        ("H2PING", 8012),
    ] {
        let mut plan = json!({kind: format!("h:{port}"), "Interval": "5s", "Timeout": "2s"});
        plan["H2PingUseTLS"] = json!(false);
        let start = Instant::now();
        run(&runner, &common::plan(&plan)).await;
        assert!(start.elapsed() <= 2 * S + 5 * MS);
        // The targets that wait do so for ten minutes, and then see that nobody is there.
        sleep(601 * S).await;
        assert_eq!(Arc::strong_count(&net.open), 1, "{kind} {port}");
    }
}

/// A server of UDP on loopback, and its address.
async fn udp_target() -> (UdpSocket, String) {
    let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let addr = socket.local_addr().unwrap().to_string();
    (socket, addr)
}

fn system() -> Runner {
    Runner::new(Arc::new(System::default()), TlsFiles::default()).unwrap()
}

/// What the recorded check `name` said first, at the address `addr`.
fn udp_text(name: &str, addr: &str) -> (Status, String) {
    let rows = c1_rows(&["UDP"]);
    let row = rows.iter().find(|r| r.name == name).unwrap();
    let there = row.definition["UDP"].as_str().unwrap();
    let (status, Output::Whole(output)) = &row.results[0] else {
        unreachable!("they are short");
    };
    let status = Status::parse(status).unwrap();
    (status, without(output).replace(there, addr))
}

// req: CHK-001 (checks.md §5.2)
#[tokio::test]
async fn udp_sends_nothing_and_takes_anything() {
    let runner = system();
    let big = "0000000\n".repeat(1000);
    for (name, says, wait) in [
        ("udp-answers", "hello", Duration::ZERO),
        ("udp-empty", "", Duration::ZERO),
        ("udp-late-1", "late", 300 * MS),
        ("udp-big", &*big, Duration::ZERO),
    ] {
        let (target, addr) = udp_target().await;
        let answers = async {
            let mut buf = [1; 16];
            let (length, from) = target.recv_from(&mut buf).await.unwrap();
            assert_eq!(length, 0);
            sleep(wait).await;
            target.send_to(says.as_bytes(), from).await.unwrap();
        };
        let plan = check("UDP", &addr);
        let (got, ()) = tokio::join!(run(&runner, &plan), answers);
        assert_eq!(got, udp_text(name, &addr));
        // One datagram
        assert!(target.try_recv_from(&mut [0]).is_err());
    }
    // ICMP
    let (target, addr) = udp_target().await;
    drop(target);
    let got = run(&runner, &check("UDP", &addr)).await;
    assert_eq!(got, udp_text("udp-closed", &addr));
    let got = run(&runner, &check("UDP", T)).await;
    assert_eq!(got, udp_text("udp-no-port", T));
}

// req: CHK-001 (ruling M11-Q1: Consul's check stands still for good)
#[tokio::test]
async fn udp_that_is_silent_is_critical_and_runs_again() {
    let runner = system();
    let (target, addr) = udp_target().await;
    let plan = plan(&json!({"UDP": addr, "Interval": "1s", "Timeout": "1s"}));
    for _ in 0..2 {
        let start = Instant::now();
        let got = run(&runner, &plan).await;
        let want = format!("read udp {addr}: i/o timeout");
        assert_eq!(got, (Status::Critical, want));
        assert!(start.elapsed() >= S);
        // Each run asked once.
        assert_eq!(target.try_recv_from(&mut [0]).unwrap().0, 0);
        assert!(target.try_recv_from(&mut [0]).is_err());
    }
}

/// The frames of HTTP/2 in what a client sent behind its preface: their kinds and flags, and what is in them.
fn frames(sent: &[u8]) -> Vec<(u8, u8, Vec<u8>)> {
    let mut rest = sent
        .strip_prefix(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n")
        .unwrap_or_default();
    let mut all = Vec::new();
    while let Some((head, more)) = rest.split_at_checked(9) {
        let length = usize::from(head[1]) << 8 | usize::from(head[2]);
        let Some((data, more)) = more.split_at_checked(length) else {
            break;
        };
        all.push((head[3], head[4], data.to_vec()));
        rest = more;
    }
    all
}

// req: CHK-001 (checks.md §5.4)
#[tokio::test(start_paused = true)]
async fn one_ping_and_a_goodbye() {
    let sent = Arc::new(Mutex::new(Vec::new()));
    let (seen, bad) = (Arc::clone(&sent), frame(4, 0, 0, &[0; 5]));
    let net = Fake::new(
        move |port| {
            let (seen, bad) = (Arc::clone(&seen), bad.clone());
            let serve = Port::Served(Arc::new(move |mut stream, _| {
                let (seen, bad) = (Arc::clone(&seen), bad.clone());
                Box::pin(async move {
                    let hello = if port == 1 { frame(4, 0, 0, &[]) } else { bad };
                    stream.write_all(&hello).await.unwrap();
                    let mut has_answered = false;
                    let mut part = [0; 1024];
                    while let Ok(length @ 1..) = stream.read(&mut part).await {
                        seen.lock().unwrap().extend_from_slice(&part[..length]);
                        let frames = frames(&seen.lock().unwrap());
                        let ping = frames.iter().find(|f| f.0 == 6);
                        if let Some((_, _, data)) = ping.filter(|_| !has_answered) {
                            has_answered = true;
                            stream.write_all(&frame(6, 1, 0, data)).await.unwrap();
                        }
                    }
                })
            }));
            (serve, None)
        },
        |_, _| Vec::new(),
    );
    let runner = runner(&net);
    let mut plan =
        json!({"H2PING": "h:1", "H2PingUseTLS": false, "Interval": "5s", "Timeout": "2s"});
    let start = Instant::now();
    assert_eq!(run(&runner, &common::plan(&plan)).await.0, Status::Passing);
    assert!(start.elapsed() < S);
    sleep(S).await;
    let kinds: Vec<_> = frames(&sent.lock().unwrap())
        .iter()
        .map(|f| (f.0, f.1))
        .collect();
    assert_eq!(kinds.iter().filter(|k| k.0 == 6).count(), 1, "{kinds:?}");
    // GOAWAY
    assert_eq!(kinds.last(), Some(&(7, 0)));
    // What the connection ended with counts, not that it ended.
    plan["H2PING"] = json!("h:2");
    let want =
        "HTTP2 ping failed: http2: connection error detected: unspecific protocol error detected";
    let got = run(&runner, &common::plan(&plan)).await;
    assert_eq!(got, (Status::Critical, want.to_owned()));
}
