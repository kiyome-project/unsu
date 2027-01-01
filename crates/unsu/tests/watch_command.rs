//! `unsu watch` as a process, against a real `unsu agent -dev` (`events.md` §3.6).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only crate

#[path = "support/agent.rs"]
mod agent;
mod support;

use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::thread::sleep;
use std::time::{Duration, Instant};

use agent::{Agent, BOUND, wait_until};
use kiyome_xtask::fixtures::{HttpTransport, Transport as _};
use nix::sys::signal::{Signal, kill};
use nix::unistd::Pid;

struct Place {
    agent: Agent,
    dir: tempfile::TempDir,
}

impl Place {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let agent = Agent::start(&["-dev"], dir.path());
        let place = Self { agent, dir };
        place.put("1");
        place
    }

    /// Writes the key `w/a`, as soon as there is a leader.
    fn put(&self, value: &str) {
        let url = format!("http://{}/v1/kv/w/a", self.agent.http_addr());
        wait_until("a write", BOUND, || {
            let sent = HttpTransport::default().send(
                "PUT",
                &url,
                &BTreeMap::new(),
                Some(value.as_bytes()),
            );
            sent.is_ok_and(|a| a.status == 200)
        });
    }

    fn file(&self, name: &str) -> PathBuf {
        self.dir.path().join(name)
    }

    fn read(&self, name: &str) -> String {
        fs::read_to_string(self.file(name)).unwrap_or_default()
    }

    /// `unsu watch ARGS`, in the directory of the files.
    fn watch(&self, args: &[&str]) -> Child {
        let mut cmd = Command::new(assert_cmd::cargo::cargo_bin("unsu"));
        cmd.env("CONSUL_HTTP_ADDR", self.agent.http_addr())
            .env_remove("SHELL")
            .env_remove("CONSUL_LOCK_HELD")
            .current_dir(self.dir.path())
            .arg("watch")
            .args(args)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        cmd.spawn().unwrap()
    }
}

impl Drop for Place {
    /// It ends by itself: only so its coverage is written.
    fn drop(&mut self) {
        if !std::thread::panicking() {
            self.agent.signal(Signal::SIGINT);
            self.agent.ended();
        }
    }
}

const KEY: [&str; 2] = ["-type=key", "-key=w/a"];

fn pid(child: &Child) -> Pid {
    Pid::from_raw(child.id().try_into().unwrap())
}

fn ended(child: Child) -> (Option<i32>, String, String) {
    let out = child.wait_with_output().unwrap();
    let text = |bytes| String::from_utf8(bytes).unwrap();
    (out.status.code(), text(out.stdout), text(out.stderr))
}

fn recorded(case: &str, what: &str) -> String {
    let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../../fixtures/cli/agent");
    fs::read_to_string(format!("{dir}/{case}.{what}")).unwrap()
}

/// Without the indexes, as the recorder has them.
fn masked(text: &str) -> String {
    let index = regex::Regex::new("(Index\":)[0-9]+").unwrap();
    index
        .replace_all(text, "$1<n>")
        .replace("\"LockIndex\":<n>", "\"LockIndex\":0")
}

// req: WCH-001, CLI-001, CLI-003
#[test]
fn a_child_gets_each_state() {
    let place = Place::new();
    let program = "cat; echo \"$CONSUL_INDEX ${CONSUL_LOCK_HELD-no}\"; echo x >>runs";
    let child = place.watch(&[&KEY[..], &[program]].concat());
    wait_until("the first run", BOUND, || place.read("runs").len() == 2);
    place.put("2");
    wait_until("the second run", BOUND, || place.read("runs").len() == 4);
    // It waits for the next change, with no program.
    sleep(Duration::from_millis(300));
    kill(pid(&child), Signal::SIGINT).unwrap();
    let (code, out, err) = ended(child);
    assert_eq!((code, &*err), (Some(0), ""));
    let lines: Vec<_> = out.lines().collect();
    assert_eq!(lines.len(), 4, "{out}");
    assert_eq!(masked(lines[0]) + "\n", recorded("watch-child", "stdout"));
    assert!(lines[2].contains("\"Value\":\"Mg==\""), "{out}");
    for (body, said) in [(lines[0], lines[1]), (lines[2], lines[3])] {
        let index = said.strip_suffix(" no").unwrap();
        assert!(body.contains(&format!("\"ModifyIndex\":{index},")), "{out}");
    }
}

// req: WCH-001, CLI-001, CLI-003
#[test]
fn a_child_that_fails_ends_it_with_1() {
    let place = Place::new();
    for (case, args) in [
        ("watch-child-fails", &["exit", "3"][..]),
        ("watch-child-no-shell", &["-shell=false", "nosuchprogram"]),
    ] {
        // Flags stand before the first argument.
        let (flags, words) = args.split_at(usize::from(args[0].starts_with('-')));
        let got = ended(place.watch(&[flags, &KEY, words].concat()));
        assert_eq!(got, (Some(1), String::new(), recorded(case, "stderr")));
    }
    let (code, _, err) = ended(place.watch(&[&KEY[..], &["kill -9 $$"]].concat()));
    assert_eq!(
        (code, &*err),
        (Some(1), "Error executing handler: signal: killed\n")
    );
    // One that does not read is none.
    let child = place.watch(&[&KEY[..], &["exec <&-; echo x >>runs"]].concat());
    wait_until("its run", BOUND, || !place.read("runs").is_empty());
    sleep(Duration::from_millis(300));
    kill(pid(&child), Signal::SIGTERM).unwrap();
    assert_eq!(ended(child), (Some(0), String::new(), String::new()));
}

// req: WCH-001 (`events.md` §3.2 and §3.6)
#[test]
fn the_last_state_always_arrives() {
    let place = Place::new();
    let program = "cat >>bodies; while [ ! -e go ]; do sleep 0.05; done";
    let child = place.watch(&[&KEY[..], &[program]].concat());
    wait_until("the first run", BOUND, || {
        place.read("bodies").ends_with('\n')
    });
    for value in ["2", "3", "4"] {
        place.put(value);
    }
    // Longer than the time from one question to the next.
    sleep(Duration::from_millis(2500));
    fs::write(place.file("go"), "").unwrap();
    wait_until("the last state", BOUND, || {
        place.read("bodies").contains("NA==")
    });
    sleep(Duration::from_millis(300));
    kill(pid(&child), Signal::SIGINT).unwrap();
    assert_eq!(ended(child).0, Some(0));
    assert_eq!(
        place.read("bodies").lines().count(),
        2,
        "{}",
        place.read("bodies")
    );
}

// req: WCH-001, CLI-001
#[test]
fn sigint_ends_with_0() {
    let place = Place::new();
    // The program and what it has started end with it, also if it is killed.
    for (signal, code) in [(Signal::SIGINT, Some(0)), (Signal::SIGKILL, None)] {
        let _ = fs::remove_file(place.file("pids"));
        let program = "sleep 1000 & echo $$ $! >pids.new; mv pids.new pids; wait";
        let child = place.watch(&[&KEY[..], &[program]].concat());
        wait_until("the program", BOUND, || place.file("pids").exists());
        // The guard learns of it a moment after its start.
        sleep(Duration::from_millis(500));
        let begun = Instant::now();
        kill(pid(&child), signal).unwrap();
        assert_eq!(ended(child).0, code);
        for id in place.read("pids").split_whitespace() {
            let id = Pid::from_raw(id.parse().unwrap());
            wait_until("its end", BOUND, || kill(id, None).is_err());
        }
        // Not only after the time of grace.
        assert!(begun.elapsed() < Duration::from_secs(5), "{signal}");
    }
}

// req: WCH-001, CLI-003 (ruling M14-Q16)
#[test]
fn a_wrong_filter_is_said_and_asked_again() {
    let place = Place::new();
    let child = place.watch(&["-type=nodes", "-filter=bogus =="]);
    // The second try comes 5 s to 6.25 s after the first one.
    sleep(Duration::from_secs(8));
    kill(pid(&child), Signal::SIGINT).unwrap();
    let (code, out, err) = ended(child);
    assert_eq!((code, &*out), (Some(0), ""));
    let time = regex::Regex::new(r"(?m)^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z ").unwrap();
    let err = time.replace_all(&err, "<time> ");
    let lines: Vec<_> = err.lines().collect();
    assert_eq!(lines.len(), 2, "{err}");
    // The reason is unsu's own, and the agent is the server here, so nothing is forwarded.
    let first = recorded("watch-bad-filter", "stderr");
    let (before, _) = first.split_once("rpc error").unwrap();
    for (line, again) in lines.iter().zip(["5s", "20s"]) {
        let is_it = line.starts_with(&format!("{before}Failed to create boolean expression"));
        assert!(
            is_it && line.ends_with(&format!(")\" retry={again}")),
            "{err}"
        );
    }
}
