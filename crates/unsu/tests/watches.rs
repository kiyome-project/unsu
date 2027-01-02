//! Watches of a real `unsu agent` (WCH-001, `events.md` §3).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only crate

#[path = "support/agent.rs"]
mod agent;
#[path = "support/secrets.rs"]
mod secrets;
mod support;

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::thread::sleep;
use std::time::{Duration, Instant};

use agent::{Agent, BOUND, wait_until};
use kiyome_xtask::fixtures::{HttpTransport, Transport as _};
use nix::sys::signal::Signal;
use serde_json::{Value, json};

struct Rig {
    agent: Agent,
    dir: tempfile::TempDir,
}

impl Rig {
    /// An agent of `-dev` with `config`, in which `@/` is the directory of the files.
    fn start(config: &Value, args: &[&str]) -> Self {
        let dir = tempfile::tempdir().unwrap();
        write(dir.path(), config);
        let file = format!("-config-file={}", dir.path().join("w.json").display());
        let args = [&["-dev", &file], args].concat();
        let agent = Agent::start(&args, dir.path());
        Self { agent, dir }
    }

    fn file(&self, name: &str) -> PathBuf {
        self.dir.path().join(name)
    }

    fn lines(&self, name: &str) -> Vec<String> {
        let text = fs::read_to_string(self.file(name)).unwrap_or_default();
        text.lines().map(str::to_owned).collect()
    }

    fn until(&self, name: &str, lines: usize) {
        wait_until(name, BOUND, || self.lines(name).len() >= lines);
    }

    fn send(&self, method: &str, path: &str, body: &str) -> (u16, String) {
        let url = format!("http://{}{path}", self.agent.http_addr());
        let body = (!body.is_empty()).then_some(body.as_bytes());
        let answer = HttpTransport::default().send(method, &url, &BTreeMap::new(), body);
        let answer = answer.unwrap();
        (answer.status, String::from_utf8(answer.body).unwrap())
    }

    /// Writes the key, as soon as there is a leader.
    fn put(&self, key: &str, value: &str) {
        let path = format!("/v1/kv/{key}");
        wait_until("a write", BOUND, || self.send("PUT", &path, value).0 == 200);
    }
}

fn write(dir: &Path, config: &Value) {
    let config = config
        .to_string()
        .replace("@/", &format!("{}/", dir.display()));
    fs::write(dir.join("w.json"), config).unwrap();
}

impl Drop for Rig {
    /// It ends by itself: only so its coverage is written.
    fn drop(&mut self) {
        if !std::thread::panicking() && self.agent.exited().is_none() {
            self.agent.signal(Signal::SIGINT);
            self.agent.ended();
        }
    }
}

/// The watch `what` with a program that runs `line`.
fn sh(what: Value, line: &str) -> Value {
    let mut watch = what;
    watch["args"] = json!(["/bin/sh", "-c", line]);
    watch
}

/// Without the numbers of this run.
fn masked(text: &str) -> String {
    let index = regex::Regex::new("(Index\":)[0-9]+").unwrap();
    index.replace_all(text, "${1}N").into_owned()
}

// req: WCH-001 (`events.md` §3.1, §3.2; rulings M14-Q3 and Q5)
#[test]
fn a_handler_gets_what_consul_gives() {
    let to = |name: &str, what| {
        sh(
            what,
            &format!("cat >>@/{name}; echo $CONSUL_INDEX >>@/{name}.index"),
        )
    };
    let config = json!({ "watches": [
        to("key", json!({ "type": "key", "key": "k/a" })),
        to("keyprefix", json!({ "type": "keyprefix", "prefix": "k/" })),
        to("services", json!({ "type": "services" })),
        to("nodes", json!({ "type": "nodes" })),
        to("service", json!({ "type": "service", "service": "web" })),
        to("checks", json!({ "type": "checks", "service": "web" })),
        to("event", json!({ "type": "event", "name": "ev" })),
        { "type": "key", "key": "k/a", "handler": "cat >>@/shell" },
    ], "http_config": { "block_endpoints": ["/v1/catalog/nodes"] } });
    let rig = Rig::start(&config, &[]);
    // The first run comes with the servers, also where nothing is.
    for name in [
        "key",
        "keyprefix",
        "services",
        "nodes",
        "service",
        "checks",
        "event",
        "shell",
    ] {
        rig.until(name, 1);
    }
    assert_eq!(rig.lines("key"), ["null"]);
    assert_eq!(rig.lines("keyprefix"), ["null"]);
    assert_eq!(rig.lines("service"), ["[]"]);
    assert_eq!(rig.lines("checks"), ["[]"]);
    assert_eq!(
        (rig.lines("event"), rig.lines("event.index")),
        (vec!["[]".to_owned()], vec!["1".to_owned()])
    );
    // `block_endpoints` is for others.
    assert_eq!(rig.send("GET", "/v1/catalog/nodes", "").0, 403);
    wait_until("the node", BOUND, || {
        let last = rig.lines("nodes").pop();
        last.is_some_and(|l| l.starts_with("[{\"ID\":\""))
    });

    rig.put("k/a", "1");
    rig.until("key", 2);
    rig.until("keyprefix", 2);
    rig.until("shell", 2);
    let entry = "{\"Key\":\"k/a\",\"CreateIndex\":N,\"ModifyIndex\":N,\"LockIndex\":N,\"Flags\":0,\
                 \"Value\":\"MQ==\",\"Session\":\"\"}";
    assert_eq!(masked(&rig.lines("key")[1]), entry);
    assert_eq!(rig.lines("shell"), rig.lines("key"));
    assert_eq!(masked(&rig.lines("keyprefix")[1]), format!("[{entry}]"));
    let index: u64 = rig.lines("key.index")[1].parse().unwrap();
    assert!(rig.lines("key")[1].contains(&format!("\"ModifyIndex\":{index},")));

    let web = json!({ "Name": "web", "Tags": ["v1"], "Check": { "TTL": "1h" } });
    assert_eq!(
        rig.send("PUT", "/v1/agent/service/register", &web.to_string())
            .0,
        200
    );
    wait_until("the service", BOUND, || {
        rig.lines("services")
            .last()
            .is_some_and(|l| l.contains("\"web\":[\"v1\"]"))
            && rig
                .lines("service")
                .last()
                .is_some_and(|l| l.contains("\"service:web\""))
            && rig
                .lines("checks")
                .last()
                .is_some_and(|l| l.contains("\"service:web\""))
    });
    assert_eq!(rig.send("PUT", "/v1/event/fire/ev", "x").0, 200);
    rig.until("event", 2);
    let event: Value = serde_json::from_str(&rig.lines("event")[1]).unwrap();
    assert_eq!(
        (&event[0]["Name"], &event[0]["Payload"]),
        (&json!("ev"), &json!("eA=="))
    );
    // What does not change starts nothing.
    assert_eq!(rig.lines("key").len(), 2);
}

// req: WCH-001 (ruling M14-Q3)
#[test]
fn no_port_is_needed() {
    let nodes = sh(json!({ "type": "nodes" }), "cat >>@/nodes");
    let rig = Rig::start(&json!({ "watches": [nodes] }), &["-http-port=-1"]);
    rig.until("nodes", 1);
}

// req: WCH-001
#[test]
fn a_watch_of_its_own_change_settles() {
    // The handler writes what it watches.
    let unsu = assert_cmd::cargo::cargo_bin("unsu");
    let put = format!(
        "CONSUL_HTTP_ADDR=$(cat @/addr) {} kv put k $CONSUL_INDEX",
        unsu.display()
    );
    let line = format!("echo x >>@/runs; {put}");
    let rig = Rig::start(
        &json!({ "watches": [sh(json!({ "type": "key", "key": "k" }), &line)] }),
        &[],
    );
    fs::write(rig.file("addr"), rig.agent.http_addr()).unwrap();
    rig.until("runs", 1);
    let begun = Instant::now();
    rig.put("k", "0");
    rig.until("runs", 4);
    sleep(Duration::from_secs(2));
    let most = begun.elapsed().as_secs() + 2;
    let runs = rig.lines("runs").len();
    assert!(
        runs <= 1 + usize::try_from(most).unwrap(),
        "{runs} in {most} s"
    );
}

// req: WCH-001, SEC-004 (ruling M14-Q12)
#[test]
fn no_secret_leaves_and_nobody_stays() {
    const MARK: &str = "unsu-test-mark-of-a-watch";
    let arg = |line: &str| json!(["/bin/sh", "-c", line, MARK]);
    let http = |path: String| {
        json!({ "type": "key", "key": "k", "handler_type": "http",
            "http_handler_config": { "path": path, "header": { "X-A": [MARK] } } })
    };
    let config = json!({ "watches": [
        { "type": "key", "key": "k", "token": MARK, "args": arg("cat; exit 3") },
        { "type": "key", "key": "k", "args": [format!("nosuchprogram {MARK}")] },
        { "type": "key", "key": "k", "args": arg("echo $$ >@/pid; trap '' TERM; while :; do sleep 0.1; done") },
        http(format!("http://u:{MARK}@127.0.0.1:1/{MARK}?{MARK}")),
        http(format!("http://nosuch.invalid/{MARK}")),
        http(MARK.to_owned()),
    ] });
    let mut rig = Rig::start(&config, &["-log-level=trace"]);
    rig.put("k", MARK);
    for text in [
        "exit status 3",
        "does not start",
        "Failed to invoke http watch handler",
        "no URL of http",
    ] {
        wait_until(text, BOUND, || rig.agent.has(text));
    }
    rig.until("pid", 1);
    let log = rig.agent.log();
    assert_eq!(secrets::leak(&log, &[MARK]), None);
    // A handler that hears no SIGTERM holds the agent up for a second at most.
    let begun = Instant::now();
    rig.agent.signal(Signal::SIGINT);
    let (_, log) = rig.agent.ended();
    assert!(begun.elapsed() < Duration::from_secs(10));
    assert_eq!(secrets::leak(&log, &[MARK]), None);
    let pid = rig.lines("pid").remove(0);
    wait_until("the end", BOUND, || {
        !Path::new(&format!("/proc/{pid}/cmdline")).exists()
            || fs::read(format!("/proc/{pid}/cmdline"))
                .unwrap_or_default()
                .is_empty()
    });
}

// req: WCH-001 (`events.md` §3.5)
#[test]
fn a_faulty_watch_ends_the_start() {
    let dir = tempfile::tempdir().unwrap();
    write(
        dir.path(),
        &json!({ "watches": [{ "type": "bogus", "args": ["true"] }] }),
    );
    let file = format!("-config-file={}", dir.path().join("w.json").display());
    let mut agent = Agent::spawn(agent::ports(), &["-dev", &file], dir.path());
    let (code, log) = agent.ended();
    assert_eq!(code, Some(1));
    let want = "w.json: watches[0]): Unsupported watch type: bogus";
    assert!(log.contains(want), "{log}");
}

// req: WCH-001, ARC-6 (rulings M14-Q4 and Q6)
#[test]
fn a_reload_changes_watches() {
    let key = |line: &str| sh(json!({ "type": "key", "key": "k" }), line);
    let (stays, hangs) = (
        key("cat >>@/stays"),
        key("echo $$ >>@/pid; trap '' TERM; while :; do sleep 0.1; done"),
    );
    let rig = Rig::start(&json!({ "watches": [stays, hangs] }), &[]);
    rig.until("stays", 1);
    rig.until("pid", 1);
    write(
        rig.dir.path(),
        &json!({ "watches": [stays, key("cat >>@/new"), { "type": "key", "key": "k", "args": [] }] }),
    );
    let begun = Instant::now();
    assert_eq!(rig.send("PUT", "/v1/agent/reload", "").0, 200);
    // The end of the program takes 10 s.
    assert!(begun.elapsed() < Duration::from_secs(5));
    let pid = rig.lines("pid").remove(0);
    let is_there = || fs::read(format!("/proc/{pid}/cmdline")).is_ok_and(|c| !c.is_empty());
    assert!(is_there() && rig.lines("new").is_empty());
    wait_until("the warning", BOUND, || {
        rig.agent.has("watches[2]: its args are empty")
    });
    rig.until("new", 1);
    assert!(!is_there() && begun.elapsed() >= Duration::from_secs(10));
    assert_eq!((rig.lines("stays").len(), rig.lines("pid").len()), (1, 1));
}
