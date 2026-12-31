//! Docker checks against the recording (`checks.md` §7; rulings M11-Q1, M11-Q12), with a server on a unix socket
//! that answers as `fixtures/server/m11/fakedocker.py`.
#![allow(clippy::unwrap_used, clippy::indexing_slicing)] // test-only crate

mod common;

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use common::{Output, S, local, plan, recorded, run};
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _};
use tokio::net::{TcpListener, UnixListener};
use tokio::time::sleep;
use unsu_checks::{Plan, Runner, Status};

#[derive(Default)]
struct Fake {
    /// The first line of each request, its content type, and its body.
    seen: Mutex<Vec<(String, bool, String)>>,
    /// The end of each exec
    ends: Mutex<HashMap<String, Instant>>,
    /// The execs of the container `each`, and the most that ran at once
    each: Mutex<(usize, usize)>,
}

fn frame(stream: u8, text: &[u8]) -> Vec<u8> {
    let length = u32::try_from(text.len()).unwrap().to_be_bytes();
    [&[stream, 0, 0, 0][..], &length, text].concat()
}

impl Fake {
    async fn serve(self: Arc<Self>, mut stream: impl AsyncRead + AsyncWrite + Unpin) {
        let mut head = Vec::new();
        while !head.ends_with(b"\r\n\r\n") {
            let Ok(byte) = stream.read_u8().await else {
                return;
            };
            head.push(byte);
        }
        let head = String::from_utf8(head).unwrap();
        let length = head
            .lines()
            .find_map(|l| l.strip_prefix("Content-Length: "));
        let mut body = vec![0; length.map_or(0, |l| l.parse().unwrap())];
        stream.read_exact(&mut body).await.unwrap();
        let line = head.lines().next().unwrap().to_owned();
        let is_json = head.contains("Content-Type: application/json\r\n");
        let body = String::from_utf8(body).unwrap();
        self.seen
            .lock()
            .unwrap()
            .push((line.clone(), is_json, body));

        let path: Vec<_> = line.split(' ').nth(1).unwrap().split('/').collect();
        let who = path[2].trim_start_matches("id-").to_owned();
        let (kind, n) = who.split_once('-').unwrap_or((&who, "0"));
        let text = |v: &Value| v.to_string().into_bytes();
        let (status, body) = match (path[1], path[3], kind) {
            ("containers", _, "missing") => (404, text(&json!({"message": "No such container"}))),
            ("containers", _, "stopped") => (409, text(&json!({"message": "it is not running"}))),
            ("containers", _, "angry") => (500, text(&json!({"message": "no space left"}))),
            ("containers", _, "silly") => (201, b"[]".to_vec()),
            ("containers", _, "each") => {
                let mut each = self.each.lock().unwrap();
                each.0 += 1;
                (201, text(&json!({"Id": format!("id-each-{}", each.0)})))
            }
            ("containers", ..) => (201, text(&json!({"Id": format!("id-{who}")}))),
            (_, "start", "gone") => (409, text(&json!({"message": "it has stopped"}))),
            (_, "start", _) => {
                let late: u32 = if kind == "late" {
                    n.parse().unwrap()
                } else if kind == "each" {
                    2
                } else {
                    0
                };
                let end = Instant::now() + late * S;
                {
                    let mut ends = self.ends.lock().unwrap();
                    ends.insert(who.clone(), end);
                    let run = ends.values().filter(|end| **end > Instant::now());
                    let mut each = self.each.lock().unwrap();
                    each.1 = each.1.max(run.count());
                }
                sleep(late * S).await;
                let out = match kind {
                    "big" => (0..1000)
                        .map(|i| format!("{i:07}\n"))
                        .collect::<Vec<_>>()
                        .concat(),
                    _ => format!("out of {who}\n"),
                };
                (200, [frame(1, out.as_bytes()), frame(2, b"err\n")].concat())
            }
            (_, "json", "forgotten") => (404, text(&json!({"message": "No such exec instance"}))),
            (_, "json", _) => {
                let mut ends = self.ends.lock().unwrap();
                let end = ends.get(&who).copied().unwrap_or_else(Instant::now);
                let runs = kind == "running" || end > Instant::now();
                let code = match kind {
                    "exit" => json!(n.parse::<i64>().unwrap()),
                    // As Docker has it: none until the end, which here is a bit later than that of the output.
                    "closes" if end + S / 5 > Instant::now() => json!(null),
                    _ if end > Instant::now() => json!(null),
                    _ => json!(0),
                };
                ends.entry(who.clone()).or_insert(end);
                let runs = runs || code.is_null();
                (200, text(&json!({"Running": runs, "ExitCode": code})))
            }
            _ => (404, text(&json!({"message": "page not found"}))),
        };
        let head = format!(
            "HTTP/1.1 {status} X\r\nContent-Length: {}\r\n\r\n",
            body.len()
        );
        let _ = stream.write_all(&[head.as_bytes(), &body].concat()).await;
        // Until the client closes
        let _ = stream.read_u8().await;
    }

    fn requests(&self) -> Vec<String> {
        let mut seen = self.seen.lock().unwrap();
        let lines = seen
            .drain(..)
            .map(|s| s.0.trim_end_matches(" HTTP/1.1").to_owned());
        lines.collect()
    }
}

/// A runner whose Docker is a [`Fake`] on a socket in the directory.
fn docker() -> (TempDir, Arc<Fake>, Runner) {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("docker.sock");
    let listener = UnixListener::bind(&path).unwrap();
    let fake = Arc::new(Fake::default());
    let server = Arc::clone(&fake);
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            tokio::spawn(Arc::clone(&server).serve(stream));
        }
    });
    let host = format!("unix://{}", path.display());
    (dir, fake, local().docker_host(&host))
}

fn check(container: &str) -> Plan {
    plan(
        &json!({"DockerContainerID": container, "ScriptArgs": ["check", "it now"], "Timeout": "1s", "Interval": "1s"}),
    )
}

// req: CHK-001 (checks.md §7; rulings M11-Q1, M11-Q12)
#[tokio::test]
async fn results_are_the_recorded_ones() {
    let (_dir, _fake, runner) = docker();
    let mut compared = 0;
    for row in recorded("c1docker-1.txt", "== d1") {
        // One was refused, one is an HTTP check, and one takes 15 s: 30 s without a timeout are in `plan.rs`.
        if ["no-args", "with-http", "no-timeout"].contains(&&*row.name) {
            continue;
        }
        let (status, output) = run(&runner, &plan(&row.definition)).await;
        let (want, text) = &row.results[0];
        match (&*row.name, text) {
            ("late-4", _) => {
                // Q1; Consul waits.
                assert_eq!(status, Status::Critical);
                assert_eq!(output, "Timed out (2s) running check");
            }
            (_, Output::Whole(text)) => {
                assert_eq!(status.as_str(), want, "{}: {output}", row.name);
                // Q12: without the 8 bytes before each part
                let mut parts = text.split(['\u{1}', '\u{2}']);
                let first = parts.next().unwrap().to_owned();
                let rest: String = parts.map(|p| &p[7..]).collect();
                assert_eq!(output, first + &rest, "{}", row.name);
            }
            (_, Output::Long(..)) => {
                assert_eq!(status.as_str(), want);
                // There 8020 bytes: two heads of 8. `OutputMaxSize` 10 changes nothing in both.
                assert!(
                    output.starts_with("Captured 4096 of 8004 bytes\n...\n"),
                    "{output}"
                );
                assert!(output.ends_with("0000999\nerr\n"));
                assert_eq!(output.len(), 32 + 4096);
            }
        }
        compared += 1;
    }
    assert_eq!(compared, 12);
}

// req: CHK-001 (checks.md §7)
#[tokio::test]
async fn three_requests() {
    let (_dir, fake, runner) = docker();
    run(&runner, &check("exit-0")).await;
    let log = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../fixtures/server/m11/logs/c1docker-1.txt"
    );
    let log = std::fs::read_to_string(log).unwrap();
    let seen = std::mem::take(&mut *fake.seen.lock().unwrap());
    assert_eq!(seen.len(), 3);
    for (line, is_json, body) in seen {
        let line = line.trim_end_matches(" HTTP/1.1");
        // `docker: ["POST /containers/exit-0/exec", ...] {...}`
        let want = log
            .lines()
            .find(|l| l.contains(&format!("docker: [\"{line}\"")))
            .unwrap();
        let want = want.split_once("\"] ").map_or("", |(_, body)| body);
        assert_eq!(body, want, "{line}");
        assert_eq!(is_json, line.starts_with("POST"));
    }
}

// req: CHK-001 (checks.md §7)
#[tokio::test]
async fn failures() {
    let (_dir, _fake, runner) = docker();
    for (container, want) in [
        (
            "angry",
            "create exec failed for container angry with status 500: no space left",
        ),
        (
            "silly",
            "create exec failed for container silly: no Id in the answer",
        ),
        (
            "gone",
            "start exec failed for container gone with status 409: it has stopped",
        ),
        (
            "forgotten",
            "inspect exec failed for container forgotten: no ExitCode",
        ),
        ("", "create exec failed for unknown container "),
        ("..", "create exec failed for unknown container .."),
    ] {
        let got = run(&runner, &check(container)).await;
        assert_eq!(got, (Status::Critical, want.to_owned()));
    }
    // The code comes after the end of the output.
    assert_eq!(run(&runner, &check("closes")).await.0, Status::Passing);

    // `d2`: no socket, but there it is that of the system.
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("none").display().to_string();
    let rows = recorded("c1docker-1.txt", "== d2");
    let Output::Whole(want) = &rows[0].results[0].1 else {
        unreachable!("it is short");
    };
    let want = want.replace("%2Fvar%2Frun%2Fdocker.sock", &path.replace('/', "%2F"));
    let want = want.replace("/var/run/docker.sock", &path);
    let runner = local().docker_host(&format!("unix://{path}"));
    assert_eq!(
        run(&runner, &check("exit-0")).await,
        (Status::Critical, want)
    );

    for (host, shown) in [
        ("ssh://me:geheim@h", "ssh://me:***@h"),
        ("tcp://me:geheim@127.0.0.1:1", "tcp://me:***@127.0.0.1:1"),
        ("tcp://geheim@127.0.0.1:1", "tcp://***@127.0.0.1:1"),
        ("geheim@h:1", "***@h:1"),
    ] {
        let want = format!(
            "create exec failed for container x: DOCKER_HOST is neither unix://PATH nor tcp://HOST:PORT: {shown:?}"
        );
        let got = run(&local().docker_host(host), &check("x")).await;
        assert_eq!(got, (Status::Critical, want));
    }
}

// req: CHK-001 (checks.md §7)
#[tokio::test]
async fn docker_over_tcp() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let runner = local().docker_host(&format!("tcp://{addr}/"));
    let server = tokio::spawn(async move {
        let fake = Arc::new(Fake::default());
        for _ in 0..3 {
            let (stream, _) = listener.accept().await.unwrap();
            tokio::spawn(Arc::clone(&fake).serve(stream));
        }
    });
    let want = "out of exit-1\nerr\n".to_owned();
    assert_eq!(
        run(&runner, &check("exit-1")).await,
        (Status::Warning, want)
    );
    server.await.unwrap();
    // `d3`: nobody listens.
    let rows = recorded("c1docker-1.txt", "== d3");
    let Output::Whole(want) = &rows[0].results[0].1 else {
        unreachable!("it is short");
    };
    let want = want.replace("10.92.135.1:8009", &addr.to_string());
    assert_eq!(
        run(&runner, &check("exit-0")).await,
        (Status::Critical, want)
    );
}

// req: CHK-001 (ruling M11-Q1)
#[tokio::test]
async fn an_exec_that_still_runs_is_not_doubled() {
    let (_dir, fake, runner) = docker();
    let late = (Status::Critical, "Timed out (1s) running check".to_owned());
    let text = format!("{} (the program of an earlier run has not ended)", late.1);
    let still = (Status::Critical, text);
    let start = Instant::now();
    assert_eq!(run(&runner, &check("late-2")).await, late);
    assert!(start.elapsed() >= S && start.elapsed() < 2 * S);
    let first = ["POST /containers/late-2/exec", "POST /exec/id-late-2/start"];
    assert_eq!(fake.requests(), first);
    // It runs for another second: the next runs only ask.
    for _ in 0..2 {
        assert_eq!(run(&runner, &check("late-2")).await, still);
        assert_eq!(fake.requests(), ["GET /exec/id-late-2/json"]);
    }
    // Not so one that has more time: it is another check.
    let mut long = check("late-2");
    long.timeout = 9 * S;
    assert_eq!(run(&runner, &long).await.0, Status::Passing);
    fake.requests();
    // Another command does not wait for it.
    assert_eq!(run(&runner, &check("exit-0")).await.0, Status::Passing);
    fake.requests();
    // It is over by now.
    assert_eq!(run(&runner, &check("late-2")).await, late);
    let ask = "GET /exec/id-late-2/json";
    assert_eq!(fake.requests(), [ask, first[0], first[1]]);
    // Nothing is left of the old one.
    sleep(S + S / 2).await;
    assert_eq!(run(&runner, &check("late-2")).await, late);
    assert_eq!(fake.requests(), [ask, first[0], first[1]]);
}

// req: CHK-001 (ruling M11-Q1)
#[tokio::test]
async fn equal_checks_have_one_exec_each() {
    let (_dir, fake, runner) = docker();
    let checks = [check("each"), check("each")];
    for _ in 0..8 {
        tokio::join!(run(&runner, &checks[0]), run(&runner, &checks[1]));
        sleep(S / 5).await;
    }
    let (all, most) = *fake.each.lock().unwrap();
    assert!(all > 2, "{all}");
    assert_eq!(most, 2);
}

// req: CHK-001 (ruling M11-Q12)
#[tokio::test]
async fn an_id_is_one_segment_of_the_path() {
    let (_dir, fake, runner) = docker();
    run(&runner, &check("a/../b?x#y%\r\n\u{e4}")).await;
    let want = "POST /containers/a%2F..%2Fb%3Fx%23y%25%0D%0A%C3%A4/exec";
    assert_eq!(fake.requests()[0], want);
    // Nobody is there: the text has not all of a long one.
    let (_, output) = run(
        &local().docker_host("unix:///nope"),
        &check(&"%".repeat(20_000)),
    )
    .await;
    assert!(output.len() < 2000, "{}", output.len());
}

// req: CHK-001 (ruling M11-Q11)
#[tokio::test]
async fn stop_ends_docker_checks() {
    let (_dir, fake, runner) = docker();
    let runner = Arc::new(runner);
    let running = Arc::clone(&runner);
    let running = tokio::spawn(async move { run(&running, &check("late-9")).await });
    let start = Instant::now();
    while fake.seen.lock().unwrap().len() < 2 {
        assert!(start.elapsed() < 5 * S);
        sleep(Duration::from_millis(5)).await;
    }
    let start = Instant::now();
    runner.stop().await;
    assert!(start.elapsed() < S / 2);
    let want = "the agent stops".to_owned();
    assert_eq!(running.await.unwrap(), (Status::Critical, want));
}
