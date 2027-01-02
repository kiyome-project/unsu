use std::ffi::OsStr;
use std::io::Write as _;
use std::net::{TcpListener, TcpStream};
use std::ops::Range;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use super::shown;
use crate::command::tests::{Ran, golden, request, talk, unsu};
use crate::io::Exit;

const ID: &str = "446c5cec-3ab3-082c-ea64-183729347c30";

fn first_line(case: &str) -> String {
    let all = golden(&format!("../agent/{case}.stderr"));
    format!("{}\n", all.lines().next().unwrap_or_default())
}

// req: EXEC-001, CLI-001, CLI-003
#[test]
fn what_is_refused_asks_nobody() {
    for (case, args) in [
        ("exec-none", &[][..]),
        ("exec-bad-node", &["-node=[", "uptime"]),
        ("exec-bad-service", &["-service=[", "uptime"]),
        ("exec-bad-tag", &["-service=x", "-tag=[", "uptime"]),
        ("exec-tag-alone", &["-tag=x", "uptime"]),
        ("exec-bad-wait", &["-wait=1x", "uptime"]),
        ("gone-exec-uptime", &["-http-addr=127.0.0.1:1", "uptime"]),
    ] {
        let (exit, out, err) = unsu(&[&["exec"], args].concat());
        // Behind the reason Consul has the whole help, unsu only after a flag.
        let line = err.split_inclusive('\n').next().unwrap_or_default();
        assert_eq!((exit, &*out, line), (Exit::Error, "", &*first_line(case)));
        assert_eq!(err == line, case != "exec-bad-wait", "{err}");
        assert_eq!(golden(&format!("../agent/{case}.code")).trim(), "1");
    }
    // unsu texts
    for (args, why) in [
        (["-wait=0", "x"], "-wait must be 100ms at least\n"),
        (["-wait=-2s", "x"], "-wait must be 100ms at least\n"),
        (
            ["-prefix=", "x"],
            "-prefix must not be empty or begin with /\n",
        ),
        (
            ["-prefix=/a", "x"],
            "-prefix must not be empty or begin with /\n",
        ),
    ] {
        let got = unsu(&[&["exec"][..], &args].concat());
        assert_eq!(got, (Exit::Error, String::new(), why.to_owned()));
    }
}

fn run(args: &[&str], stdin: &[u8], answers: Vec<Option<(u16, String)>>) -> (Ran, String) {
    let args: Vec<_> = [&["exec"], args].concat();
    let args: Vec<_> = args.iter().map(OsStr::new).collect();
    let mut out = Vec::new();
    let ran = talk(&args, stdin, &mut out, answers);
    (ran, String::from_utf8(out).expect("UTF-8"))
}

#[expect(clippy::unnecessary_wraps, reason = "as `talk` takes it")]
fn ok(text: impl Into<String>) -> Option<(u16, String)> {
    Some((200, text.into()))
}

fn own() -> Option<(u16, String)> {
    ok(r#"{"Config":{"Datacenter":"dc1","NodeName":"c1"}}"#)
}

fn made() -> Option<(u16, String)> {
    ok(format!("{{\"ID\":\"{ID}\"}}"))
}

// req: EXEC-001 (`events.md` §4.1, `fixtures/server/m14/logs/f1exec-1.txt`)
#[test]
fn the_recorded_requests() {
    let session = r#"{"Behavior":"delete","Name":"Remote Exec","TTL":"15s","Node":"c1","NodeChecks":["serfHealth"]}"#;
    let script = "#!/bin/sh\necho script $0 $#; cat $0 | head -n 3\n";
    for (args, stdin, job) in [
        (
            &["hostname"][..],
            "",
            r#"{"Command":"hostname","Wait":2000000000}"#,
        ),
        (
            &[
                "echo out; sleep 0.5; echo err >&2;",
                "printf no-newline; exit 3",
            ],
            "",
            r#"{"Command":"echo out; sleep 0.5; echo err \u003e\u00262; printf no-newline; exit 3","Wait":2000000000}"#,
        ),
        (
            &["-shell=false", "echo", "$HOME", "a  b"],
            "",
            r#"{"Args":["echo","$HOME","a  b"],"Wait":2000000000}"#,
        ),
        (
            &["-"],
            script,
            r#"{"Script":"IyEvYmluL3NoCmVjaG8gc2NyaXB0ICQwICQjOyBjYXQgJDAgfCBoZWFkIC1uIDMK","Wait":2000000000}"#,
        ),
    ] {
        // The event is refused: so it ends at once, and cleans up.
        let refused = Some((500, "no".to_owned()));
        let answers = vec![
            own(),
            made(),
            ok("true"),
            refused,
            ok("true"),
            ok("true"),
            ok("true"),
        ];
        let args = [&["-node=^c2$", "-wait-repl=0"], args].concat();
        let (ran, out) = run(&args, stdin.as_bytes(), answers);
        assert_eq!((ran.exit, &*out), (Exit::Error, ""));
        let want = "Failed to fire event: Unexpected response code: 500 (no)\n";
        assert_eq!(ran.err, want);
        let requests = ran.requests.into_iter();
        let requests: Vec<_> = requests
            .map(|(line, body)| (line, String::from_utf8(body).expect("UTF-8")))
            .collect();
        let end = (format!("PUT /v1/session/destroy/{ID}"), String::new());
        let want = [
            ("GET /v1/agent/self".to_owned(), String::new()),
            ("PUT /v1/session/create".to_owned(), session.to_owned()),
            (
                format!("PUT /v1/kv/_rexec/{ID}/job?acquire={ID}"),
                job.to_owned(),
            ),
            (
                "PUT /v1/event/fire/_rexec?node=%5Ec2%24".to_owned(),
                format!(r#"{{"Prefix":"_rexec","Session":"{ID}"}}"#),
            ),
            end.clone(),
            (format!("DELETE /v1/kv/_rexec/{ID}?recurse="), String::new()),
            end,
        ];
        assert_eq!(requests, want);
    }
}

// req: EXEC-001 (`events.md` §4.3)
#[test]
fn another_datacenter() {
    let cross = "cross datacenter lock must be created at server agent";
    let answers = vec![
        own(),
        ok(r#"[{"Node":"t1"}]"#),
        Some((500, cross.to_owned())),
    ];
    let (ran, out) = run(&["-datacenter=dc2", "-verbose", "hostname"], b"", answers);
    let want = "Remote exec in foreign datacenter, using Session TTL\nBinding session to remote node t1@dc2\n";
    assert_eq!((ran.exit, &*out), (Exit::Error, want));
    let want = format!("Failed to create session: Unexpected response code: 500 ({cross})\n");
    assert_eq!(ran.err, want);
    let (line, body) = ran.requests.last().expect("a request");
    assert_eq!(line, "PUT /v1/session/create?dc=dc2");
    let want = r#"{"Behavior":"delete","Name":"Remote Exec via c1@dc1","TTL":"15s","Node":"t1","NodeChecks":[]}"#;
    assert_eq!(String::from_utf8_lossy(body), want);

    let why = "rpc error making call: No path to datacenter";
    let answers = vec![own(), Some((500, why.to_owned()))];
    let (ran, _) = run(&["-datacenter=nope", "hostname"], b"", answers);
    let want = format!(
        "Failed to create session: Failed to find Consul server in remote datacenter: Unexpected response code: 500 \
         ({why})\n"
    );
    assert_eq!((ran.exit, ran.err), (Exit::Error, want));
}

// req: EXEC-001, ARC-6 (`events.md` §4.3)
#[test]
fn a_script_that_is_too_large_is_refused_before_a_session() {
    for (size, asks) in [(370_000, true), (400_000, false)] {
        let (ran, _) = run(&["-"], &vec![b'a'; size], vec![own()]);
        assert_eq!(ran.exit, Exit::Error);
        assert_eq!(!ran.requests.is_empty(), asks, "{size}");
        assert_eq!(
            ran.err.contains("the command is too large"),
            !asks,
            "{size}"
        );
    }
}

// req: EXEC-001 (ruling M14-Q17)
#[test]
fn a_node_cannot_steer_the_terminal() {
    let bytes = b"    f: a\xff\x00\tb\x1b[31m\r\n";
    assert_eq!(shown(bytes, false), bytes);
    let text = String::from_utf8(shown(bytes, true)).expect("UTF-8");
    assert_eq!(text, "    f: a\u{fffd}\\x00\tb\\x1b[31m\\r\n");
}

/// An agent and the nodes behind it: the keys that are there, and from when on, and when nobody leads, so that a
/// read is held.
struct Played {
    begun: Instant,
    keys: Vec<(u64, &'static str)>,
    held: Range<u64>,
    /// The value of a key with this in its name cannot be read.
    unread: &'static str,
    /// While no key is there.
    removed: Range<u64>,
}

impl Played {
    /// What `unsu exec` with `args` says to it, and how many seconds it takes.
    fn run(
        args: &[&str],
        keys: &[(u64, &'static str)],
        held: Range<u64>,
        unread: &'static str,
    ) -> (Exit, String, String, f64) {
        Self::without(args, keys, held, unread, 0..0)
    }

    /// [`run`](Self::run), and the keys are removed for a while.
    fn without(
        args: &[&str],
        keys: &[(u64, &'static str)],
        held: Range<u64>,
        unread: &'static str,
        removed: Range<u64>,
    ) -> (Exit, String, String, f64) {
        let listener = TcpListener::bind("127.0.0.1:0").expect("a port");
        let to = format!("-http-addr={}", listener.local_addr().expect("its address"));
        let (begun, keys) = (Instant::now(), keys.to_vec());
        let played = Arc::new(Self {
            begun,
            keys,
            held,
            unread,
            removed,
        });
        thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let played = Arc::clone(&played);
                thread::spawn(move || played.answer(stream));
            }
        });
        let args = [&["exec", &to, "-wait-repl=0"], args, &["x"]].concat();
        let (exit, out, err) = unsu(&args);
        (exit, out, err, begun.elapsed().as_secs_f64())
    }

    fn millis(&self) -> u64 {
        u64::try_from(self.begun.elapsed().as_millis()).expect("a short test")
    }

    fn answer(&self, mut stream: TcpStream) {
        let (head, _) = request(&mut stream);
        let path = head.split(' ').nth(1).unwrap_or_default().to_owned();
        let number = |name: &str| {
            let found = path.split(['?', '&']).find_map(|p| p.strip_prefix(name));
            found.and_then(|n| n.trim_end_matches("ms").parse::<u64>().ok())
        };
        let (mut status, mut index) = (200, 0);
        let body = if path.starts_with("/v1/agent/self") {
            r#"{"Config":{"Datacenter":"dc1","NodeName":"c1"}}"#.to_owned()
        } else if path.contains("/create") || path.contains("/fire/") {
            format!("{{\"ID\":\"{ID}\"}}")
        } else if path.contains("keys=") {
            let end = self.millis() + number("wait=").unwrap_or(0);
            loop {
                let now = self.millis();
                if self.held.contains(&now) {
                    thread::sleep(Duration::from_millis(self.held.end - now));
                    continue;
                }
                if self.removed.contains(&now) {
                    status = 404;
                    break String::new();
                }
                let there = self.keys.iter().filter(|(from, _)| *from <= now);
                let all: Vec<_> = there.map(|(_, k)| format!("\"_rexec/{ID}/{k}\"")).collect();
                index = all.len() + 1;
                if number("index=") != u64::try_from(index).ok() || now >= end {
                    break format!("[{}]", all.join(","));
                }
                thread::sleep(Duration::from_millis(10));
            }
        } else if head.starts_with("GET") {
            if !self.unread.is_empty() && path.contains(self.unread) {
                status = 500;
            }
            index = 1;
            // "0"
            r#"[{"Key":"k","Value":"MA=="}]"#.to_owned()
        } else {
            "true".to_owned()
        };
        let long = body.len();
        // Who asked may have gone.
        let _ = write!(
            stream,
            "HTTP/1.1 {status} X\r\nX-Consul-Index: {index}\r\nConnection: close\r\nContent-Length: {long}\r\n\r\n{body}"
        );
    }
}

const ENDED: &str = "==> f: finished with exit code 0\n1 / 1 node(s) completed / acknowledged\n";

// req: EXEC-001 (`events.md` §4.6, ruling M14-Q10)
#[test]
fn an_election_is_no_silence() {
    let all = [(0, "job"), (0, "f/ack"), (0, "f/exit")];
    let late = [(0, "job"), (0, "f/ack"), (7500, "f/exit")];
    let quiet = [
        (0, "job"),
        (0, "f/ack"),
        (1900, "f/out/00000"),
        (7500, "f/exit"),
    ];
    thread::scope(|scope| {
        // From the event on; while somebody runs; in the middle of a read.
        for (keys, held) in [
            (&all[..], 0..5000),
            (&late, 1000..7000),
            (&late, 2500..7000),
            (&quiet, 3000..7000),
        ] {
            scope.spawn(move || {
                let (exit, out, err, _) = Played::run(&[], keys, held.clone(), "");
                assert!(out.ends_with(ENDED), "{held:?}: {out}{err}");
                assert_eq!((exit, &*err), (Exit::Ok, ""), "{held:?}");
            });
        }
        // For ever.
        scope.spawn(|| {
            let (exit, out, err, took) = Played::run(&[], &all, 0..60_000, "");
            assert_eq!((exit, &*out), (Exit::Error, ""));
            assert_eq!(err, "Error reading the answers of the nodes: no answer\n");
            assert!((15.0..40.0).contains(&took), "{took}");
        });
        // Nobody says anything, but the servers do.
        scope.spawn(|| {
            let (exit, out, _, took) = Played::run(&[], &all[..1], 0..0, "");
            assert_eq!(
                (exit, &*out),
                (Exit::Ok, "0 / 0 node(s) completed / acknowledged\n")
            );
            assert!(took >= 2.0, "{took}");
        });
    });
}

// req: EXEC-001
#[test]
fn keys_that_are_removed_are_silence() {
    let keys = [(0, "job"), (0, "f/ack"), (3000, "f/exit")];
    thread::scope(|scope| {
        // Not for ever, though the session lives.
        scope.spawn(|| {
            let (exit, _, err, took) = Played::without(&[], &keys, 0..0, "", 500..40_000);
            assert_eq!(exit, Exit::Error);
            assert_eq!(
                err,
                "Error reading the answers of the nodes: the keys of this command are gone\n"
            );
            assert!((15.0..39.0).contains(&took), "{took}");
        });
        // One answer without them ends nothing.
        scope.spawn(|| {
            let (exit, out, err, _) = Played::without(&[], &keys, 0..0, "", 500..1500);
            assert!(out.ends_with(ENDED), "{out}{err}");
            assert_eq!((exit, &*err), (Exit::Ok, ""));
        });
    });
}

// req: EXEC-001
#[test]
fn a_node_ends_after_its_output() {
    // The list is sorted by name.
    let keys = [(0, "job"), (0, "f/ack"), (0, "f/exit"), (0, "f/out/00000")];
    let (exit, out, err, _) = Played::run(&[], &keys, 0..0, "");
    assert_eq!((exit, &*err), (Exit::Ok, ""));
    assert_eq!(out, format!("    f: 0\n{ENDED}"));
}

// req: EXEC-001, ARC-6
#[test]
fn a_value_that_cannot_be_read_does_not_hold_it_for_ever() {
    thread::scope(|scope| {
        // `/v1/txn` can write such a key.
        scope.spawn(|| {
            let keys = [(0, "job"), (0, "f/ack"), (0, "f/out//x"), (0, "f/exit")];
            let (exit, out, err, _) = Played::run(&[], &keys, 0..0, "");
            assert_eq!((exit, &*out), (Exit::Ok, ENDED));
            assert!(
                err.starts_with("Invalid key. ") && err.lines().count() == 1,
                "{err}"
            );
        });
        scope.spawn(|| {
            let keys = [(0, "job"), (0, "f/ack"), (0, "f/exit")];
            let (exit, _, err, took) = Played::run(&[], &keys, 0..0, "/exit");
            assert_eq!(exit, Exit::Error);
            assert!(
                err.starts_with("Error reading the answers of the nodes: "),
                "{err}"
            );
            assert!(took < 40.0, "{took}");
        });
    });
}
