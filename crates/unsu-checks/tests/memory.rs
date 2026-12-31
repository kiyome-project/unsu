//! What a target can cost a run (ruling M11-Q13). Its own test binary, so `dhat` can be the global
//! allocator.
#![allow(clippy::unwrap_used)] // test-only crate

mod common;

use std::io::Write as _;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use common::{Fake, Port, S, Step, frame, plan, run, runner, send};
use flate2::Compression;
use flate2::write::GzEncoder;
use serde_json::json;
use tokio::io::AsyncWriteExt as _;
use unsu_checks::{Plan, Status};

#[global_allocator]
static ALLOC: dhat::Alloc = dhat::Alloc;

/// `cargo test` runs tests side by side, and all that they take would count.
fn alone() -> MutexGuard<'static, ()> {
    static ONE: Mutex<()> = Mutex::new(());
    ONE.lock().unwrap_or_else(PoisonError::into_inner)
}

/// One run of `plan` at `net`, which has to end in time and in 256 KiB; that counts the target's 16 KiB each way
/// and what it sends at once too.
///
/// By the real clock: a target that never stops leaves a paused one no time to go on.
async fn bounded(name: &str, net: &Arc<Fake>, plan: &Plan) -> (Status, String) {
    let runner = runner(net);
    let profiler = dhat::Profiler::builder().testing().build();
    let run = tokio::time::timeout(5 * S, run(&runner, plan)).await;
    let peak = dhat::HeapStats::get().max_bytes;
    drop(profiler);
    let (status, output) = run.unwrap();
    assert!(output.len() < 5000);
    assert!(peak < 256 << 10, "{name}: {peak} bytes");
    // The target may still be there.
    assert!(Arc::strong_count(&net.open) <= 2);
    (status, output)
}

/// A gzip of zeros: its start with 1 MiB of them, and what makes one more each time it follows.
fn zeros() -> (Vec<u8>, Vec<u8>) {
    let mut gzip = GzEncoder::new(Vec::new(), Compression::default());
    let mut next = || {
        gzip.write_all(&vec![0; 1 << 20]).unwrap();
        gzip.flush().unwrap();
        std::mem::take(gzip.get_mut())
    };
    let first = next();
    // The first one of these can begin otherwise.
    next();
    let more = next();
    assert_eq!(more, next());
    (first, more)
}

// req: CHK-001 (ruling M11-Q13)
#[tokio::test]
#[allow(clippy::await_holding_lock)] // one runtime for each test
async fn no_target_holds_a_run() {
    let _one = alone();
    let ok = |rest: &str| send(&format!("HTTP/1.1 200 OK\r\n{rest}\r\n"));
    let part = || vec![b'0'; 16 << 10];
    let (first, more) = zeros();
    let never = Step::Wait(600 * S);
    let chunk = || {
        [
            format!("{:x}\r\n", 16 << 10).into_bytes(),
            part(),
            b"\r\n".to_vec(),
        ]
        .concat()
    };
    for (name, steps, want) in [
        ("silence", vec![never.clone()], Status::Critical),
        (
            "a header without an end",
            vec![send("HTTP/1.1 200 OK\r\nX: "), Step::Again(part(), 1 << 20)],
            Status::Critical,
        ),
        (
            "headers without an end",
            vec![
                send("HTTP/1.1 200 OK\r\n"),
                Step::Again(b"X: y\r\n".to_vec(), 1 << 30),
            ],
            Status::Critical,
        ),
        (
            "a line without an end",
            vec![Step::Again(part(), 1 << 20)],
            Status::Critical,
        ),
        (
            "interim answers without an end",
            vec![Step::Again(
                b"HTTP/1.1 100 Continue\r\n\r\n".to_vec(),
                1 << 30,
            )],
            Status::Critical,
        ),
        (
            "10 GB",
            vec![
                ok("Content-Length: 10000000000\r\n"),
                Step::Again(part(), 1 << 20),
            ],
            Status::Passing,
        ),
        (
            "chunks",
            vec![
                ok("Transfer-Encoding: chunked\r\n"),
                Step::Again(chunk(), 1 << 20),
            ],
            Status::Passing,
        ),
        (
            "16 GiB of zeros in a gzip",
            vec![
                ok("Content-Encoding: gzip\r\n"),
                Step::Send(first),
                Step::Again(more, 16 << 10),
            ],
            Status::Passing,
        ),
    ] {
        let net = Fake::always(steps);
        let plan = plan(&json!({"HTTP": "http://h/", "Interval": "5s", "Timeout": "1s"}));
        let (status, output) = bounded(name, &net, &plan).await;
        assert_eq!(status, want, "{name}: {output}");
    }
}

/// A server of HTTP/2 that sends its SETTINGS, and when the client's request is there `first` and `more` without
/// end. It takes all that comes.
fn floods(first: Vec<u8>, more: Vec<u8>) -> Arc<Fake> {
    let serve = Port::Served(Arc::new(move |stream, _| {
        let (first, more) = (first.clone(), more.clone());
        Box::pin(async move {
            let (mut from, mut to) = tokio::io::split(stream);
            let flood = async {
                to.write_all(&frame(4, 0, 0, &[])).await.unwrap();
                tokio::time::sleep(S / 20).await;
                let mut sent = to.write_all(&first).await;
                while sent.is_ok() {
                    sent = to.write_all(&more).await;
                }
            };
            let mut sink = tokio::io::sink();
            tokio::join!(flood, tokio::io::copy(&mut from, &mut sink))
                .1
                .ok();
        })
    }));
    Fake::new(move |_| (serve.clone(), None), |_, _| Vec::new())
}

// req: CHK-001 (ruling M11-Q13)
#[tokio::test]
#[allow(clippy::await_holding_lock)] // one runtime for each test
async fn a_server_that_floods_is_cut() {
    let _one = alone();
    // A setting that nobody knows (RFC 9113 §6.5.2)
    let settings = frame(4, 0, 0, &[0xff, 0xff, 0, 0, 0, 1]);
    // `:status: 200` (RFC 7541, appendix A), on the first stream of a client
    let head = |flags| frame(1, flags, 1, &[0x88]);
    // A header without an index: `x` with 100 bytes
    let header = [&[0, 1, b'x', 100][..], &[b'y'; 100]].concat();
    for (name, first, more) in [
        ("SETTINGS", Vec::new(), settings),
        ("PING", Vec::new(), frame(6, 0, 0, &[7; 8])),
        ("answers to no PING", Vec::new(), frame(6, 1, 0, &[7; 8])),
        ("WINDOW_UPDATE", Vec::new(), frame(8, 0, 0, &[0, 0, 0, 0])),
        (
            "frames that nobody knows",
            Vec::new(),
            frame(0x77, 0, 0, &[0; 16 << 10]),
        ),
        // END_HEADERS is 4: it never comes.
        ("a header without an end", head(0), frame(9, 0, 1, &header)),
        (
            "interim answers",
            Vec::new(),
            frame(1, 4, 1, &[8, 3, b'1', b'0', b'3']),
        ),
        ("DATA", head(4), frame(0, 0, 1, &[0; 16 << 10])),
        ("small DATA", head(4), frame(0, 0, 1, &[0])),
        ("empty DATA", head(4), frame(0, 0, 1, &[])),
        ("a frame too long", Vec::new(), vec![0xff; 16 << 10]),
    ] {
        for kind in ["GRPC", "H2PING"] {
            let net = floods(first.clone(), more.clone());
            let plan = plan(
                &json!({kind: "h:1", "H2PingUseTLS": false, "Interval": "5s", "Timeout": "1s"}),
            );
            let (status, _) = bounded(&format!("{kind}: {name}"), &net, &plan).await;
            assert_eq!(status, Status::Critical);
        }
    }
}

// req: CHK-001 (checks.md §6.2; ruling M11-Q13)
#[tokio::test]
#[allow(clippy::await_holding_lock)] // one runtime for each test
async fn a_flood_takes_no_memory() {
    let _one = alone();
    let plan = plan(&json!({"ScriptArgs": ["yes"], "Interval": "5s", "Timeout": "2s"}));
    let runner = common::local();
    // Others go on beside it, on the one thread of this test.
    let longest = Arc::new(Mutex::new(std::time::Duration::ZERO));
    let gaps = Arc::clone(&longest);
    let others = tokio::spawn(async move {
        let mut last = std::time::Instant::now();
        loop {
            tokio::time::sleep(S / 200).await;
            let mut longest = gaps.lock().unwrap();
            *longest = longest.max(last.elapsed());
            last = std::time::Instant::now();
        }
    });
    let profiler = dhat::Profiler::builder().testing().build();
    let (status, output) = run(&runner, &plan).await;
    let peak = dhat::HeapStats::get().max_bytes;
    drop(profiler);
    others.abort();
    assert_eq!(status, Status::Critical);
    assert!(
        output.starts_with("Timed out (2s) running check\n\nCaptured 4096 of "),
        "{output:.99}"
    );
    assert!(output.len() < 4200);
    assert!(peak < 256 << 10, "{peak} bytes");
    let longest = *longest.lock().unwrap();
    assert!(longest < S / 10, "{longest:?}");
}
