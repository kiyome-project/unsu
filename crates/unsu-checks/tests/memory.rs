//! What a target can cost a run (ruling M11-Q13). Its own test binary, so `dhat` can be the global
//! allocator.
#![allow(clippy::unwrap_used)] // test-only crate

mod common;

use std::io::Write as _;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use common::{Fake, S, Step, plan, run, runner, send};
use flate2::Compression;
use flate2::write::GzEncoder;
use serde_json::json;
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
