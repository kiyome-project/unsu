#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)]

use std::collections::VecDeque;
use std::fs;
use std::path::{Path, PathBuf};

use kiyome_core::{RandomIdGen, SystemClock, SystemRng};
use serde_json::json;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpListener;
use tokio::sync::Notify;
use unsu_api::Secret;
use unsu_api::watch::{Answer, Asked};
use unsu_checks::{Runner, System, TlsFiles};

use super::*;

/// The most that anything here is waited for.
const BOUND: Duration = Duration::from_secs(30);

fn recorded() -> String {
    let path = "/../../fixtures/server/m14/logs/f1watch-1.txt";
    fs::read_to_string(env!("CARGO_MANIFEST_DIR").to_owned() + path).unwrap()
}

fn in_file(params: Value) -> WatchInFile {
    let Value::Object(params) = params else {
        panic!("no object: {params}")
    };
    WatchInFile {
        place: "w.json: watches[0]".to_owned(),
        params,
    }
}

fn check(params: Value) -> Result<(Vec<Watched>, Vec<String>), String> {
    check_watches(vec![in_file(params)])
}

fn of(params: Value) -> Watched {
    check(params).unwrap().0.remove(0)
}

// req: WCH-001 (`events.md` §3.5, ruling M14-Q6)
#[test]
fn what_consul_refuses_is_refused() {
    let log = recorded();
    let (mut refused, mut warned) = (0, Vec::new());
    for row in log.lines() {
        let Some((params, rest)) = row.split_once(": validate 0 '") else {
            continue;
        };
        let params = params.split_once('{').unwrap().1;
        let got = check(serde_json::from_str(&format!("{{{params}")).unwrap());
        let (code, text) = rest
            .split_once("; reload ")
            .unwrap()
            .1
            .split_once(' ')
            .unwrap();
        if code == "200" {
            warned.extend(got.expect(row).1);
            continue;
        }
        refused += 1;
        let Err(got) = got else {
            panic!("taken: {row}");
        };
        let got = got.strip_prefix("Failed to parse watch (w.json: watches[0]): ");
        let quote = text.chars().next().unwrap();
        let text = text
            .strip_prefix(quote)
            .unwrap()
            .strip_suffix(quote)
            .unwrap()
            .replace("\\'", "'");
        let text = text.trim_start_matches("Failed reloading watches: ");
        let text = text.rsplit_once("}): ").map_or(text, |(_, text)| text);
        // The words of a library of Go.
        if text.contains("decoding failed") {
            let want = "Failed to parse 'http_handler_config': Expecting the header \"a\" to be a list of strings";
            assert_eq!(got, Some(want), "{row}");
        } else {
            assert_eq!(got, Some(text), "{row}");
        }
    }
    assert_eq!(refused, 23);
    // unsu texts
    let has = |text: &str| warned.iter().any(|w| w.contains(text));
    for text in [
        "its args are empty",
        "no URL of http or https",
        "keys that nobody knows: [\"bogus\"]",
        "state \"odd\"",
        "the filter cannot be read",
    ] {
        assert!(has(text), "{text}: {warned:?}");
    }
    assert_eq!(warned.len(), 5, "{warned:?}");
}

// req: WCH-001
#[test]
fn a_definition_gives_its_handler() {
    let nodes = |more: Value| {
        let mut all = json!({ "type": "nodes" });
        let more = more.as_object().unwrap().clone();
        all.as_object_mut().unwrap().extend(more);
        check(all)
    };
    let handler = |more| nodes(more).unwrap().0.remove(0).1;
    let (_, warnings) = nodes(json!({ "handler": "a b" })).unwrap();
    let want = "w.json: watches[0]: The 'handler' field in watches has been deprecated and replaced with \
                the 'args' field";
    assert_eq!(warnings, [want]);
    assert!(handler(json!({ "handler": "a b" })) == Handler::Shell("a b".into()));
    assert!(handler(json!({ "args": "a b" })) == Handler::Script(vec!["a b".into()]));
    assert!(nodes(json!({ "args": ["a", 1] })).is_err());
    // As HCL has a block.
    let config = json!([{ "path": "http://h", "header": [{ "X": ["a"] }], "timeout": "2s",
        "tls_skip_verify": true }]);
    let http = handler(json!({ "handler_type": "http", "http_handler_config": config }));
    let Handler::Http(plan) = http else {
        panic!("no request");
    };
    assert_eq!(plan.timeout, Duration::from_secs(2));
    let Probe::Http {
        method,
        tls,
        header,
        ..
    } = plan.probe
    else {
        panic!("no request");
    };
    assert!(method == "POST" && tls.skip_verify);
    assert_eq!(
        header.last().unwrap(),
        &("X".to_owned(), vec!["a".to_owned()])
    );
    for (timeout, want) in [("", 10), ("0s", 10), ("-1s", 10), ("100h", 3600)] {
        let config = json!({ "path": "http://h", "timeout": timeout });
        let http = handler(json!({ "handler_type": "http", "http_handler_config": config }));
        assert!(matches!(http, Handler::Http(p) if p.timeout == Duration::from_secs(want)));
    }
    for (more, text) in [
        (
            json!({ "args": "a", "handler_type": "http", "http_handler_config": { "path": "http://h" } }),
            "args and",
        ),
        (
            json!({ "args": "a", "http_handler_config": {} }),
            "http_handler_config is not",
        ),
    ] {
        let (_, warnings) = nodes(more).unwrap();
        assert!(
            warnings.len() == 1 && warnings[0].contains(text),
            "{warnings:?}"
        );
    }
}

// req: ARC-6, WCH-001
#[test]
fn two_hundred_and_fifty_seven_are_refused() {
    let all = |n| vec![in_file(json!({ "type": "nodes", "args": ["true"] })); n];
    assert_eq!(check_watches(all(256)).unwrap().0.len(), 256);
    let why = "257 watches are defined, and 256 is the most";
    assert_eq!(check_watches(all(257)).err().unwrap(), why);
}

/// Who answers as the test says: each name of an event with what was said for it.
#[derive(Default)]
struct Script {
    said: Mutex<VecDeque<(String, Result<Answer, String>)>>,
    more: Notify,
}

impl Script {
    fn say(&self, name: &str, index: u64) {
        let body = json!([{ "ID": index.to_string() }]).to_string();
        let answer = Answer {
            body: Some(body.into()),
            index,
            hash: None,
        };
        self.put(name, Ok(answer));
    }

    fn put(&self, name: &str, answer: Result<Answer, String>) {
        let mut said = self.said.lock().unwrap();
        said.push_back((format!("name={name}"), answer));
        self.more.notify_waiters();
    }
}

impl Asks for Script {
    fn get<'a>(&'a self, path: String, _: &'a Secret) -> Asked<'a> {
        Box::pin(async move {
            loop {
                let more = self.more.notified();
                {
                    let mut said = self.said.lock().unwrap();
                    let is_it = |name: &str| path.split(['?', '&']).any(|p| p == name);
                    if let Some(at) = said.iter().position(|(name, _)| is_it(name)) {
                        return said.remove(at).unwrap().1;
                    }
                }
                more.await;
            }
        })
    }
}

struct Rig {
    asks: Arc<Script>,
    watches: Watches,
    dir: tempfile::TempDir,
    /// From one look to the next.
    step: Duration,
}

impl Rig {
    fn new(defs: &[Value]) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let asks = Arc::<Script>::default();
        let runner = Runner::new(Arc::new(System::default()), TlsFiles::default()).unwrap();
        let env = Env::new(
            Arc::new(SystemClock::new()),
            Arc::new(SystemRng::with_seed(7)),
            Arc::new(RandomIdGen),
        );
        let (to, runs) = (Arc::<Script>::clone(&asks), Arc::new(runner));
        let watches = Watches::start(defs_of(defs, dir.path()), to, runs, env);
        Self {
            asks,
            watches,
            dir,
            step: Duration::from_millis(5),
        }
    }

    fn file(&self, name: &str) -> PathBuf {
        self.dir.path().join(name)
    }

    fn lines(&self, name: &str) -> Vec<String> {
        let text = fs::read_to_string(self.file(name)).unwrap_or_default();
        text.lines().map(str::to_owned).collect()
    }

    async fn until(&self, name: &str, lines: usize) {
        let what = format!("{lines} lines of {name}");
        self.wait(&what, || self.lines(name).len() >= lines).await;
    }

    async fn ended(&self, pids: &[String]) {
        let none = || !pids.iter().any(|pid| is_alive(pid));
        self.wait("the end of a program", none).await;
    }

    async fn wait(&self, what: &str, mut is: impl FnMut() -> bool) {
        let begun = std::time::Instant::now();
        while !is() {
            assert!(begun.elapsed() < BOUND, "not in time: {what}");
            // Programs need real time, and the clock of a test that has paused it goes on by itself.
            let real = || std::thread::sleep(Duration::from_millis(2));
            tokio::task::spawn_blocking(real).await.unwrap();
            sleep(self.step).await;
        }
    }
}

/// `@` in a definition is the directory.
fn defs_of(defs: &[Value], dir: &Path) -> Vec<Watched> {
    let dir = dir.display().to_string();
    let read = |def: &Value| of(serde_json::from_str(&def.to_string().replace('@', &dir)).unwrap());
    defs.iter().map(read).collect()
}

fn event(name: &str, line: &str) -> Value {
    json!({ "type": "event", "name": name, "args": ["/bin/sh", "-c", line] })
}

fn is_alive(pid: &str) -> bool {
    let stat = fs::read_to_string(format!("/proc/{pid}/stat")).unwrap_or_default();
    let state = stat.rsplit_once(") ").map(|(_, rest)| rest.chars().next());
    state.is_some_and(|state| state != Some('Z'))
}

// req: WCH-001 (`events.md` §3.2, ruling M14-Q4)
#[tokio::test(flavor = "multi_thread")]
async fn one_run_at_a_time_and_a_hanging_one_holds_up_nobody() {
    let slow = "echo $CONSUL_INDEX >>@/a; while [ ! -e @/go ]; do sleep 0.02; done; echo end >>@/a";
    let rig = Rig::new(&[event("a", slow), event("b", "echo $CONSUL_INDEX >>@/b")]);
    for index in [1, 2, 3] {
        rig.asks.say("a", index);
        rig.asks.say("b", index);
    }
    rig.until("b", 3).await;
    assert_eq!(rig.lines("b"), ["1", "2", "3"]);
    assert_eq!(rig.lines("a"), ["1"]);
    fs::write(rig.file("go"), "").unwrap();
    rig.until("a", 4).await;
    assert_eq!(rig.lines("a"), ["1", "end", "3", "end"]);
    rig.watches.stop().await;
}

// req: WCH-001, ARC-6
#[tokio::test(flavor = "multi_thread")]
async fn sixteen_programs_at_once() {
    let line = "echo x >>@/in; while [ ! -e @/go ]; do sleep 0.05; done; echo x >>@/out";
    let rig = Rig::new(&vec![event("a", line); 20]);
    for _ in 0..20 {
        rig.asks.say("a", 1);
    }
    rig.until("in", 16).await;
    sleep(Duration::from_millis(300)).await;
    assert_eq!(rig.lines("in").len(), 16);
    fs::write(rig.file("go"), "").unwrap();
    rig.until("out", 20).await;
    rig.watches.stop().await;
}

// req: WCH-001 (ruling M14-Q5)
#[tokio::test(start_paused = true)]
async fn an_outage_starts_nothing() {
    let mut rig = Rig::new(&[event("a", "echo $CONSUL_INDEX >>@/a")]);
    rig.step = Duration::from_secs(1);
    let lost = || Err("No known Consul servers".to_owned());
    rig.asks.put("a", lost());
    rig.asks.say("a", 7);
    rig.until("a", 1).await;
    for _ in 0..3 {
        rig.asks.put("a", lost());
    }
    rig.asks.say("a", 7);
    rig.asks.say("a", 8);
    rig.until("a", 2).await;
    assert_eq!(rig.lines("a"), ["7", "8"]);
    rig.watches.stop().await;
}

// req: WCH-001 (ruling M14-Q4)
#[tokio::test(start_paused = true)]
async fn the_limit_ends_the_group() {
    // As in `plan::tests`: else another thread can say that nobody wants the lines.
    let _second = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
    let file = tempfile::NamedTempFile::new().unwrap();
    let log = tracing_subscriber::fmt().with_ansi(false);
    let log = log.with_writer(Mutex::new(file.reopen().unwrap())).finish();
    let _log = tracing::subscriber::set_default(log);
    // Time goes on as soon as nobody has anything to do.
    let line = "trap '' TERM; sleep 1000 & echo $! >>@/a; echo $$ >>@/a; wait; sleep 1000";
    let mut rig = Rig::new(&[event("a", line)]);
    rig.step = Duration::from_secs(1);
    let begun = Instant::now();
    rig.asks.say("a", 1);
    rig.until("a", 2).await;
    let pids = rig.lines("a");
    rig.ended(&pids).await;
    assert!(begun.elapsed() >= LIMIT, "{:?}", begun.elapsed());
    // After 1 min, and then every 10.
    let log = fs::read_to_string(file.path()).unwrap();
    let warned: Vec<_> = log.lines().filter(|l| l.contains("still runs")).collect();
    assert_eq!(warned.len(), 6, "{log}");
    for (line, after) in warned.iter().zip([60, 660]) {
        assert!(
            line.ends_with(&format!("type=\"event\" program=\"/bin/sh\" after={after}")),
            "{line}"
        );
    }
    assert!(log.contains("it ran for an hour, and is ended"), "{log}");
    // And the next state has its run.
    rig.asks.say("a", 2);
    rig.until("a", 4).await;
    rig.watches.stop().await;
    let pids = rig.lines("a");
    rig.ended(&pids).await;
}

// req: WCH-001
#[tokio::test(flavor = "multi_thread")]
async fn the_stop_ends_all_and_nothing_starts_after_it() {
    let line = "trap '' TERM; echo $$ >>@/a; while :; do sleep 0.05; done";
    let rig = Rig::new(&[event("a", line)]);
    rig.asks.say("a", 1);
    rig.until("a", 1).await;
    let begun = Instant::now();
    rig.watches.stop().await;
    assert!(begun.elapsed() < Duration::from_secs(3));
    let pid = rig.lines("a").remove(0);
    rig.ended(&[pid]).await;
    assert!(begun.elapsed() < Duration::from_secs(5));
    let late = defs_of(&[event("b", "echo x >>@/b")], rig.dir.path());
    rig.asks.say("b", 1);
    rig.watches.replace(late);
    sleep(Duration::from_millis(200)).await;
    assert_eq!(rig.lines("b"), [""; 0]);
}

/// The head and the body of one request to `listener`, which gets `answer`.
async fn serve(listener: &TcpListener, answer: &str) -> (Vec<String>, String) {
    let (mut io, _) = timeout(BOUND, listener.accept()).await.unwrap().unwrap();
    let (mut all, mut part) = (Vec::new(), [0; 4096]);
    loop {
        let n = io.read(&mut part).await.unwrap();
        all.extend(&part[..n]);
        let text = String::from_utf8_lossy(&all).into_owned();
        let Some((head, body)) = text.split_once("\r\n\r\n") else {
            continue;
        };
        let head: Vec<_> = head.split("\r\n").map(str::to_lowercase).collect();
        let long = head.iter().find_map(|l| l.strip_prefix("content-length: "));
        if body.len() >= long.map_or(0, |n| n.parse().unwrap()) {
            io.write_all(answer.as_bytes()).await.unwrap();
            return (head, body.to_owned());
        }
    }
}

/// The lines of the recorded request `first`, in their order but for the two that the address and the body make.
fn sent(first: &str) -> Vec<String> {
    let log = recorded();
    let row = log
        .lines()
        .find(|l| l.contains(&format!("its request: [\"{first}")));
    let (_, list) = row.unwrap().split_once("its request: ").unwrap();
    let list: Vec<String> = serde_json::from_str(list).unwrap();
    plain(list.iter().map(|l| l.to_lowercase()).collect())
}

fn plain(mut lines: Vec<String>) -> Vec<String> {
    lines.retain(|l| {
        ![
            "host: ",
            "content-length: ",
            "x-consul-index: ",
            "referer: ",
            "accept: ",
        ]
        .iter()
        .any(|n| l.starts_with(n))
    });
    lines.sort_unstable();
    lines
}

// req: WCH-001 (`events.md` §3.1, §3.3)
#[tokio::test(flavor = "multi_thread")]
async fn a_request_is_what_consul_sends() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let to = |path: &str| format!("http://{}{path}", listener.local_addr().unwrap());
    let http = |name: &str, mut config: Value| {
        config["path"] = to(config["path"].as_str().unwrap()).into();
        json!({ "type": "event", "name": name, "handler_type": "http", "http_handler_config": config })
    };
    let header = json!({ "X-One": ["a", "b"], "Content-Type": ["text/x"] });
    let rig = Rig::new(&[
        http(
            "a",
            json!({ "path": "/put", "method": "PUT", "header": header }),
        ),
        http("b", json!({ "path": "/e302" })),
    ]);
    let ok = "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
    rig.asks.say("a", 29);
    let (head, body) = serve(&listener, ok).await;
    assert!(head.contains(&"x-consul-index: 29".to_owned()), "{head:?}");
    assert!(
        body.starts_with("[{\"ID\":\"29\"") && body.ends_with("}]\n"),
        "{body}"
    );
    assert_eq!(plain(head), sent("PUT /put"));
    rig.asks.say("b", 1);
    let moved =
        "HTTP/1.1 302 Found\r\nLocation: /e302b\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
    let (head, _) = serve(&listener, moved).await;
    assert!(head[0].starts_with("post /e302 "), "{head:?}");
    let (head, body) = serve(&listener, ok).await;
    assert_eq!((plain(head), &*body), (sent("GET /e302b"), ""));
    rig.watches.stop().await;
}

/// A program that writes its number and the index, and hears no SIGTERM.
const HANGS: &str =
    "trap '' TERM; echo $$ >>@/pids; echo $CONSUL_INDEX >>@/a; while :; do sleep 0.02; done";

// req: WCH-001 (ruling M14-Q6)
#[tokio::test(flavor = "multi_thread")]
async fn an_equal_watch_goes_on() {
    let all = [event("a", HANGS), event("b", "echo $CONSUL_INDEX >>@/b")];
    let rig = Rig::new(&all);
    rig.asks.say("a", 1);
    rig.asks.say("b", 1);
    rig.until("a", 1).await;
    rig.until("b", 1).await;
    // In another order, and one is new.
    let new = [all[1].clone(), event("c", "echo x >>@/c"), all[0].clone()];
    rig.watches.replace(defs_of(&new, rig.dir.path()));
    rig.asks.say("c", 1);
    rig.asks.say("b", 2);
    rig.until("c", 1).await;
    rig.until("b", 2).await;
    assert_eq!(
        (rig.lines("a"), rig.lines("b")),
        (vec!["1".to_owned()], vec!["1".to_owned(), "2".to_owned()])
    );
    assert!(is_alive(&rig.lines("pids")[0]));
    rig.watches.stop().await;
}

// req: WCH-001 (ruling M14-Q4)
#[tokio::test(start_paused = true)]
async fn who_goes_takes_its_program_and_a_changed_one_waits_for_it() {
    let mut rig = Rig::new(&[event("a", HANGS)]);
    rig.step = Duration::from_millis(500);
    rig.asks.say("a", 1);
    rig.until("a", 1).await;
    let (begun, pid) = (Instant::now(), rig.lines("pids").remove(0));
    // It writes whether the old one is still there.
    let line = format!("kill -0 {pid} 2>/dev/null && echo old >>@/new || echo gone >>@/new");
    let new = defs_of(&[event("a", &line)], rig.dir.path());
    rig.watches.replace(new.clone());
    // A reload does not wait, nor does a second one lose the first wait.
    rig.watches.replace(Vec::new());
    rig.watches.replace(new);
    assert_eq!(begun.elapsed(), Duration::ZERO);
    sleep(GRACE / 2).await;
    rig.asks.say("a", 2);
    assert!(is_alive(&pid));
    rig.until("new", 1).await;
    assert!(begun.elapsed() >= GRACE);
    assert_eq!(rig.lines("new"), ["gone"]);
    rig.watches.stop().await;
}

// req: WCH-001
#[tokio::test(flavor = "multi_thread")]
async fn the_same_watch_twice_runs_twice() {
    let one = event("a", "echo $CONSUL_INDEX >>@/a");
    let rig = Rig::new(std::slice::from_ref(&one));
    rig.asks.say("a", 1);
    rig.until("a", 1).await;
    rig.watches
        .replace(defs_of(&[one.clone(), one.clone()], rig.dir.path()));
    rig.asks.say("a", 2);
    rig.asks.say("a", 2);
    rig.until("a", 3).await;
    rig.watches.replace(defs_of(&[one], rig.dir.path()));
    sleep(Duration::from_secs(1)).await;
    rig.asks.say("a", 3);
    rig.until("a", 4).await;
    assert_eq!(rig.lines("a"), ["1", "2", "2", "3"]);
    rig.watches.stop().await;
}

/// A log of all that is said on this thread.
fn logged() -> (
    tempfile::NamedTempFile,
    (tracing::Dispatch, tracing::subscriber::DefaultGuard),
) {
    // As in `plan::tests`: else another thread can say that nobody wants the lines.
    let second = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
    let file = tempfile::NamedTempFile::new().unwrap();
    let log = tracing_subscriber::fmt().with_ansi(false);
    let log = log.with_writer(Mutex::new(file.reopen().unwrap())).finish();
    (file, (second, tracing::subscriber::set_default(log)))
}

/// Ends the processes that a test has left, also if it fails.
struct Left(Vec<String>);

impl Drop for Left {
    fn drop(&mut self) {
        for pid in &self.0 {
            let _ = std::process::Command::new("kill")
                .args(["-KILL", pid])
                .status();
        }
    }
}

// req: WCH-001 (ruling M14-Q4)
#[tokio::test(start_paused = true)]
async fn what_a_handler_leaves_in_the_background_is_let_be() {
    let (log, _log) = logged();
    // One that holds the output and says nothing, and one that never stops saying.
    for (left, code) in [("sleep 1000", 0), ("yes", 3)] {
        let line = format!("{left} & echo $! >>@/left; echo $CONSUL_INDEX >>@/a; exit {code}");
        let mut rig = Rig::new(&[event("a", &line)]);
        rig.step = Duration::from_millis(500);
        let begun = Instant::now();
        rig.asks.say("a", 1);
        rig.until("a", 1).await;
        rig.asks.say("a", 2);
        rig.until("a", 2).await;
        assert!(begun.elapsed() >= AFTER, "{:?}", begun.elapsed());
        assert!(begun.elapsed() < SLOW, "{:?}", begun.elapsed());
        rig.until("left", 2).await;
        let pids = Left(rig.lines("left"));
        // Also at a reload and at the stop.
        rig.watches.replace(Vec::new());
        rig.watches.stop().await;
        // `yes` would end at a write that nobody reads.
        for _ in 0..50 {
            sleep(Duration::from_secs(1)).await;
        }
        assert!(pids.0.iter().all(|pid| is_alive(pid)), "{:?}", pids.0);
    }
    let log = fs::read_to_string(log.path()).unwrap();
    assert!(log.contains("exit status 3"), "{log}");
    assert!(!log.contains("still runs"), "{log}");
    assert!(!log.contains("an hour"), "{log}");
}

// req: WCH-001 (ruling M14-Q4)
#[tokio::test(start_paused = true)]
async fn a_program_that_has_ended_is_not_gone() {
    let (log, _log) = logged();
    let line = "sleep 1000 & echo $! >>@/left; echo $$ >>@/a; exit 3";
    for reload in [true, false] {
        let rig = Rig::new(&[event("a", line)]);
        rig.asks.say("a", 1);
        rig.until("a", 1).await;
        let pids = Left(rig.lines("left"));
        rig.ended(&rig.lines("a")).await;
        let begun = Instant::now();
        if reload {
            rig.watches.replace(Vec::new());
        }
        rig.watches.stop().await;
        assert!(begun.elapsed() < AFTER, "{:?}", begun.elapsed());
        assert!(is_alive(&pids.0[0]));
    }
    let log = fs::read_to_string(log.path()).unwrap();
    assert_eq!(log.matches("exit status 3").count(), 2, "{log}");
}

// req: WCH-001, ARC-6
#[tokio::test(start_paused = true)]
async fn a_watch_that_waits_for_a_place_says_so() {
    let (log, _log) = logged();
    let line = "echo x >>@/in; exec sleep 1000";
    let mut rig = Rig::new(&vec![event("a", line); PLACES + 1]);
    rig.step = Duration::from_secs(1);
    for _ in 0..=PLACES {
        rig.asks.say("a", 1);
    }
    rig.until("in", PLACES).await;
    let begun = Instant::now();
    let said = || fs::read_to_string(log.path()).unwrap();
    let waits = "a watch handler waits for a place";
    assert!(!said().contains(waits));
    rig.wait("the line", || said().contains(waits)).await;
    assert!(begun.elapsed() >= SLOW / 2, "{:?}", begun.elapsed());
    assert_eq!(said().matches(waits).count(), 1);
    // It goes on to wait, and has its place later.
    rig.until("in", PLACES + 1).await;
    rig.watches.stop().await;
}

// req: WCH-001
#[tokio::test(start_paused = true)]
async fn the_log_says_what_did_not_start_and_how_much_was_said() {
    let file = tempfile::NamedTempFile::new().unwrap();
    // As in `plan::tests`: else another thread can say that nobody wants the lines.
    let _second = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
    let log = tracing_subscriber::fmt().with_ansi(false);
    let log = log.with_max_level(tracing::Level::DEBUG);
    let log = log.with_writer(Mutex::new(file.reopen().unwrap())).finish();
    let _log = tracing::subscriber::set_default(log);
    let said = || fs::read_to_string(file.path()).unwrap();
    let failed = "Failed to run watch handler";
    let text = "args is one text and not a list";
    for (args, fails, is_text) in [
        (json!([]), false, false),
        (json!(["@/none"]), true, false),
        (json!("@/none -x"), true, true),
    ] {
        let first = json!({ "type": "event", "name": "a", "args": args });
        let mut rig = Rig::new(&[first, event("b", "sleep 0.2; printf 12345")]);
        rig.step = Duration::from_millis(50);
        let before = said().len();
        rig.asks.say("a", 1);
        rig.asks.say("b", 1);
        let now = || said().split_off(before);
        // The line of `b`, and that of `a` if it has one.
        rig.wait("the lines", || {
            now().contains("bytes=5") && (!fails || now().contains(failed))
        })
        .await;
        rig.watches.stop().await;
        assert_eq!(now().contains(failed), fails, "{args}: {}", now());
        assert_eq!(now().contains(text), is_text, "{args}: {}", now());
    }
}
