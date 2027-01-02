#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)]

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

use kiyome_core::SystemClock;
use kiyome_rpc::{Net, Router, SessionConfig, serve_session};
use serde_json::json;
use tokio::io::{AsyncReadExt as _, DuplexStream};
use unsu_config::{Source, Sources, load};

use super::*;
use crate::Client;

/// The most that anything here is waited for.
const BOUND: Duration = Duration::from_secs(30);
const S: &str = "5c7e0eac-7b7a-6b03-0a11-bdc22d5def98";
/// An agent of its own for each test: its start removes the scripts of the one with the same ID.
fn id() -> u128 {
    static NEXT: AtomicU32 = AtomicU32::new(0);
    let n = NEXT.fetch_add(1, Ordering::Relaxed);
    u128::from(std::process::id()) << 32 | u128::from(n)
}

/// The servers: what they hold, and what they were asked.
#[derive(Default)]
struct State {
    keys: BTreeMap<String, (Vec<u8>, String)>,
    sessions: BTreeSet<String>,
    asked: Vec<String>,
    /// They have no leader.
    is_down: bool,
    /// The one that a stale read asks lags.
    lags: bool,
    /// What begins so never has an answer.
    mute: Option<&'static str>,
}

#[derive(Clone, Default)]
struct Fake(Arc<Mutex<State>>);

impl Fake {
    fn state(&self) -> MutexGuard<'_, State> {
        self.0.lock().unwrap()
    }

    async fn ask<T>(
        &self,
        what: String,
        answer: impl FnOnce(&mut State) -> Result<T, String>,
    ) -> Result<T, String> {
        let (is_down, is_mute) = {
            let mut state = self.state();
            let is_mute = state.mute.is_some_and(|begin| what.starts_with(begin));
            // A command that writes for ever ends here, before it has all the memory.
            assert!(state.asked.len() < 100_000, "asked for ever: {what}");
            state.asked.push(what);
            (state.is_down, is_mute)
        };
        if is_mute {
            std::future::pending::<()>().await;
        }
        if is_down {
            // So long a server holds a request (`performance.rpc_hold_timeout`).
            sleep(Duration::from_secs(7)).await;
            return Err("rpc error making call: No cluster leader".to_owned());
        }
        let mut state = self.state();
        answer(&mut state)
    }

    fn destroy(&self, session: &str) {
        let mut state = self.state();
        state.sessions.remove(session);
        state.keys.retain(|_, (_, holder)| holder != session);
    }
}

impl Keys for Fake {
    fn get<'a>(&'a self, key: &'a str, stale: bool) -> Reply<'a, Option<(Vec<u8>, String)>> {
        Box::pin(async move {
            self.ask(format!("get {key} {stale}"), |s| {
                Ok(s.keys.get(key).filter(|_| !(stale && s.lags)).cloned())
            })
            .await
        })
    }

    fn lock<'a>(&'a self, key: &'a str, value: &'a [u8], session: &'a str) -> Reply<'a, bool> {
        Box::pin(async move {
            self.ask(format!("lock {key}"), |s| {
                if !s.sessions.contains(session) {
                    // As recorded (`events.md` §4.5).
                    return Err(format!(
                        "rpc error making call: raft apply failed: invalid session {session:?}"
                    ));
                }
                let held = (value.to_vec(), session.to_owned());
                let is_free = (s.keys.get(key)).is_none_or(|(_, holder)| holder == session);
                if is_free {
                    s.keys.insert(key.to_owned(), held);
                }
                Ok(is_free)
            })
            .await
        })
    }

    fn asker<'a>(&'a self, session: &'a str) -> Reply<'a, Option<String>> {
        Box::pin(async move {
            self.ask(format!("asker {session}"), |s| {
                Ok(s.sessions.contains(session).then(|| "c1".to_owned()))
            })
            .await
        })
    }
}

struct Rig {
    fake: Fake,
    exec: Exec,
    events: mpsc::Sender<Arc<Event>>,
    dir: tempfile::TempDir,
    log: tempfile::NamedTempFile,
    /// As in `plan::tests`: else another thread can say that nobody wants the lines.
    _log: (tracing::Dispatch, tracing::subscriber::DefaultGuard),
}

impl Rig {
    fn new() -> Self {
        Self::of(false, id())
    }

    fn of(off: bool, id: u128) -> Self {
        let second = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
        let log = tempfile::NamedTempFile::new().unwrap();
        let to = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_max_level(tracing::Level::TRACE)
            .with_writer(Mutex::new(log.reopen().unwrap()))
            .finish();
        let guard = tracing::subscriber::set_default(to);
        let fake = Fake::default();
        let (events, exec) = start(&fake, off, id);
        Self {
            fake,
            exec,
            events,
            dir: tempfile::tempdir().unwrap(),
            log,
            _log: (second, guard),
        }
    }

    /// The agent was killed, and has started again.
    fn restart(&mut self) {
        (self.events, self.exec) = start(&self.fake, false, id());
    }

    fn file(&self, name: &str) -> PathBuf {
        self.dir.path().join(name)
    }

    fn lines(&self, name: &str) -> Vec<String> {
        let text = fs::read_to_string(self.file(name)).unwrap_or_default();
        text.lines().map(str::to_owned).collect()
    }

    fn log(&self) -> String {
        fs::read_to_string(self.log.path()).unwrap()
    }

    /// Puts a job where the CLI does, as the value is; `@` in it is the directory. And makes its session.
    fn put(&self, session: &str, job: &str) {
        let job = job.replace('@', self.dir.path().to_str().unwrap());
        let mut state = self.fake.state();
        state.sessions.insert(session.to_owned());
        let held = (job.into(), session.to_owned());
        state.keys.insert(format!("_rexec/{session}/job"), held);
    }

    async fn event(&self, payload: &str) {
        let event = Event {
            name: "_rexec".to_owned(),
            payload: payload.into(),
            ..Event::default()
        };
        self.events.send(Arc::new(event)).await.unwrap();
    }

    async fn fire(&self, session: &str) {
        let payload = json!({ "Prefix": "_rexec", "Session": session });
        self.event(&payload.to_string()).await;
    }

    /// Runs `line`, which is silent for `wait` at most.
    async fn sh(&self, session: &str, line: &str, wait: Duration) {
        let job = json!({ "Command": line, "Wait": u64::try_from(wait.as_nanos()).unwrap() });
        self.put(session, &job.to_string());
        self.fire(session).await;
    }

    /// What this node wrote below the job.
    fn keys(&self, session: &str) -> BTreeMap<String, Vec<u8>> {
        let all = format!("_rexec/{session}/c2/");
        let state = self.fake.state();
        let own = state.keys.iter();
        own.filter_map(|(k, (v, _))| Some((k.strip_prefix(&all)?.to_owned(), v.clone())))
            .collect()
    }

    fn output(&self, session: &str) -> String {
        let keys = self.keys(session).into_iter();
        let out = keys.filter(|(key, _)| key.starts_with("out/"));
        String::from_utf8(out.flat_map(|(_, value)| value).collect()).unwrap()
    }

    /// Waits for the exit code.
    async fn exit(&self, session: &str) -> String {
        self.wait("an exit code", || self.keys(session).contains_key("exit"))
            .await;
        String::from_utf8(self.keys(session).remove("exit").unwrap()).unwrap()
    }

    async fn said(&self, text: &str) {
        self.wait(text, || self.log().contains(text)).await;
    }

    async fn wait(&self, what: &str, mut is: impl FnMut() -> bool) {
        let begun = std::time::Instant::now();
        while !is() {
            assert!(
                begun.elapsed() < BOUND,
                "not in time: {what}\n{}",
                self.log()
            );
            // Programs need real time, and the clock of a test that has paused it goes on by itself.
            let real = || std::thread::sleep(Duration::from_millis(2));
            tokio::task::spawn_blocking(real).await.unwrap();
            sleep(Duration::from_millis(5)).await;
        }
    }

    async fn ended(&self, pids: &[String]) {
        let none = || !pids.iter().any(|pid| is_alive(pid));
        self.wait("the end of a program", none).await;
    }
}

fn start(fake: &Fake, off: bool, id: u128) -> (mpsc::Sender<Arc<Event>>, Exec) {
    let (events, rx) = mpsc::channel(300);
    let who = (off, "c2".to_owned());
    let clock = Arc::new(SystemClock::new());
    (
        events,
        Exec::with(rx, Box::new(fake.clone()), who, id, clock),
    )
}

fn is_alive(pid: &str) -> bool {
    let stat = fs::read_to_string(format!("/proc/{pid}/stat")).unwrap_or_default();
    let state = stat.rsplit_once(") ").map(|(_, rest)| rest.chars().next());
    state.is_some_and(|state| state != Some('Z'))
}

fn base64(text: &str) -> String {
    let set = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    for three in text.as_bytes().chunks(3) {
        let all =
            three.iter().fold(0_u32, |n, b| n << 8 | u32::from(*b)) << (8 * (3 - three.len()));
        for i in 0..4 {
            let at = usize::try_from(all >> (18 - 6 * i) & 63).unwrap();
            out.push(if i > three.len() { '=' } else { set[at].into() });
        }
    }
    out
}

const LONG: Duration = Duration::from_mins(10);

// req: EXEC-001 (ruling M14-Q7)
#[tokio::test]
async fn no_exec_without_its_key() {
    let rig = Rig::of(true, id());
    for (i, job) in [
        json!({ "Command": "echo x >>@/a" }),
        json!({ "Args": ["/bin/touch", "@/a"] }),
        json!({ "Script": base64("#!/bin/sh\necho x >>/dev/null") }),
    ]
    .iter()
    .enumerate()
    {
        rig.put(&i.to_string(), &job.to_string());
        rig.fire(&i.to_string()).await;
    }
    rig.event("x").await;
    let count = || {
        rig.log()
            .matches("ignoring remote exec event, disabled.")
            .count()
    };
    // The others within a minute are only counted.
    rig.wait("a line", || count() == 1).await;
    sleep(Duration::from_millis(200)).await;
    assert_eq!(rig.fake.state().asked, [""; 0]);
    assert!(!rig.file("a").exists());
    assert_eq!(rig.log().lines().count(), 1, "{}", rig.log());
    rig.exec.stop().await;
}

/// The jobs of the recorded block `title`, and the keys that c2 wrote.
fn recorded(title: &str) -> (String, BTreeMap<String, String>) {
    let path = "/../../fixtures/server/m14/logs/f1exec-1.txt";
    let all = fs::read_to_string(env!("CARGO_MANIFEST_DIR").to_owned() + path).unwrap();
    let block = all.split_once(&format!(" === {title}\n")).unwrap().1;
    let block = block.split(" === ").next().unwrap();
    let (mut job, mut keys) = (String::new(), BTreeMap::new());
    for line in block.lines() {
        let Some((key, value)) = (line.split_once("  key _rexec/"))
            .and_then(|(_, rest)| rest.split_once('/')?.1.split_once(" = b'"))
        else {
            continue;
        };
        let value = value.rsplit_once("', session ").unwrap().0;
        let value = value.replace("\\n", "\n").replace("\\\\", "\\");
        match key.strip_prefix("c2/") {
            None => job = value,
            Some(key) => drop(keys.insert(key.to_owned(), value)),
        }
    }
    (job, keys)
}

/// `keys` with all the output as one, and the names of its pieces.
fn joined(keys: BTreeMap<String, String>) -> (BTreeMap<String, String>, Vec<String>) {
    let (out, mut rest): (BTreeMap<_, _>, BTreeMap<_, _>) =
        (keys.into_iter()).partition(|(key, _)| key.starts_with("out/"));
    rest.insert("out".to_owned(), out.values().map(String::as_str).collect());
    (rest, out.into_keys().collect())
}

// req: EXEC-001 (`events.md` §4.1, §4.2)
#[tokio::test]
async fn the_recorded_course() {
    for (i, title) in [
        "stdout and stderr, an exit code",
        "without a shell",
        "silent for 9 s, -wait=2s",
        "a program that is not there, without a shell",
    ]
    .into_iter()
    .enumerate()
    {
        let rig = Rig::new();
        let (job, mut want) = recorded(title);
        // A difference of the time alone: 3 s with an empty piece each 667 ms.
        let job = job.replace("sleep 9", "sleep 3").replace(
            "\"Wait\":2000000000}",
            if i == 2 {
                "\"Wait\":667000000}"
            } else {
                "\"Wait\":2000000000}"
            },
        );
        rig.put(S, &job);
        rig.fire(S).await;
        rig.exit(S).await;
        // ruling: M14-Q11: unsu says why.
        if i == 3 {
            let why = "exec: \"nosuchprogram\": executable file not found in $PATH\n";
            want.insert("out/00000".to_owned(), why.to_owned());
        }
        let got = rig.keys(S).into_iter();
        let got: BTreeMap<_, _> = got
            .map(|(k, v)| (k, String::from_utf8(v).unwrap()))
            .collect();
        // How the output is cut is a matter of time.
        let (got, pieces) = joined(got);
        assert_eq!(got, joined(want).0, "{title}");
        assert!(i != 2 || pieces.len() >= 3, "{pieces:?}");
        // In this order.
        let asked = rig.fake.state().asked.clone();
        let locks = asked.iter().filter_map(|a| a.strip_prefix("lock "));
        let locks: Vec<_> = locks.map(|k| k.rsplit_once("/c2/").unwrap().1).collect();
        let numbers = (0..pieces.len()).map(|n| format!("out/{n:05x}"));
        let order: Vec<_> = (["ack".to_owned()].into_iter().chain(numbers))
            .chain(["exit".to_owned()])
            .collect();
        assert_eq!(locks, order, "{title}");
        assert_eq!(asked[0], format!("get _rexec/{S}/job true"));
        rig.exec.stop().await;
    }
}

// req: EXEC-001 (`events.md` §4.2)
#[tokio::test]
async fn numbers_are_hexadecimal() {
    let rig = Rig::new();
    rig.sh(S, "head -c 70000 /dev/zero | tr '\\0' x", LONG)
        .await;
    assert_eq!(rig.exit(S).await, "0");
    let keys = rig.keys(S);
    let out: Vec<_> = keys.keys().filter(|k| k.starts_with("out/")).collect();
    // More of them on a slow machine.
    assert!(out.len() >= 18, "{out:?}");
    let want: Vec<_> = (0..out.len()).map(|n| format!("out/{n:05x}")).collect();
    assert_eq!(out, want.iter().collect::<Vec<_>>());
    assert!(want.contains(&"out/0000a".to_owned()));
    assert!(keys.values().all(|v| v.len() <= PIECE));
    assert_eq!(rig.output(S), "x".repeat(70_000));
}

// req: EXEC-001 (`events.md` §4.1)
#[tokio::test]
async fn a_job_that_is_late_is_asked_again() {
    let rig = Rig::new();
    rig.fake.state().lags = true;
    rig.sh(S, "echo x", LONG).await;
    assert_eq!(rig.exit(S).await, "0");
    let asked = rig.fake.state().asked[..2].to_vec();
    let job = |stale| format!("get _rexec/{S}/job {stale}");
    assert_eq!(asked, [job(true), job(false)]);
    let trying = "trying consistent fetch of remote exec job spec";
    assert!(rig.log().contains(trying));
    let rig = Rig::new();
    rig.sh(S, "echo x", LONG).await;
    assert_eq!(rig.exit(S).await, "0");
    assert!(!rig.log().contains(trying));
}

// req: EXEC-001 (ruling M14-Q8)
#[tokio::test(start_paused = true)]
async fn a_command_ends_with_its_session() {
    let rig = Rig::new();
    let line = "sleep 1000 & echo $! >>@/a; echo $$ >>@/a; trap 'echo term >>@/a; exit' TERM; wait";
    rig.sh(S, line, LONG).await;
    rig.wait("two", || rig.lines("a").len() == 2).await;
    let pids = rig.lines("a");
    let begun = Instant::now();
    rig.fake.destroy(S);
    rig.said("why=\"its session is gone\"").await;
    assert!(begun.elapsed() <= LOOK + GRACE, "{:?}", begun.elapsed());
    rig.ended(&pids).await;
    assert_eq!(rig.lines("a")[2..], ["term"]);
    assert_eq!(rig.keys(S).len(), 0);
    // Another one holds the key.
    let rig = Rig::new();
    rig.sh(S, "echo $$ >>@/a; sleep 1000", LONG).await;
    rig.wait("one", || rig.lines("a").len() == 1).await;
    let other = (Vec::new(), "other".to_owned());
    let ack = format!("_rexec/{S}/c2/ack");
    rig.fake.state().keys.insert(ack, other);
    rig.ended(&rig.lines("a")).await;
}

// req: EXEC-001 (ruling M14-Q8)
#[tokio::test(start_paused = true)]
async fn an_election_kills_no_command() {
    let rig = Rig::new();
    let line = "echo 1; echo 1 >>@/a; while [ ! -e @/go ]; do sleep 0.02; done; echo 2; exit 4";
    rig.sh(S, line, Duration::from_secs(2)).await;
    rig.wait("a piece", || rig.output(S) == "1\n").await;
    rig.fake.state().is_down = true;
    sleep(Duration::from_mins(9)).await;
    fs::write(rig.file("go"), "").unwrap();
    rig.fake.state().is_down = false;
    assert_eq!(rig.exit(S).await, "4");
    assert_eq!(rig.output(S), "1\n2\n");
    // None is skipped.
    let keys = rig.keys(S);
    let out = keys.keys().filter(|k| k.starts_with("out/"));
    for (n, key) in out.enumerate() {
        assert_eq!(*key, format!("out/{n:05x}"));
    }
}

// req: EXEC-001 (ruling M14-Q8)
#[tokio::test(start_paused = true)]
async fn ten_minutes_without_contact() {
    let rig = Rig::new();
    rig.sh(S, "echo $$ >>@/a; sleep 1000", LONG).await;
    rig.wait("one", || rig.lines("a").len() == 1).await;
    rig.fake.state().is_down = true;
    sleep(Duration::from_mins(9)).await;
    assert!(is_alive(&rig.lines("a")[0]));
    sleep(Duration::from_mins(2)).await;
    rig.said("why=\"no server answers for 10 minutes\"").await;
    rig.ended(&rig.lines("a")).await;
}

// req: EXEC-001, ARC-6 (ruling M14-Q8)
#[tokio::test(start_paused = true)]
async fn a_day_is_the_limit() {
    let rig = Rig::new();
    rig.sh(S, "trap '' TERM; echo $$ >>@/a; sleep 1000", LONG)
        .await;
    rig.wait("one", || rig.lines("a").len() == 1).await;
    sleep(Duration::from_hours(23)).await;
    assert!(is_alive(&rig.lines("a")[0]));
    sleep(Duration::from_hours(1) + 3 * LOOK).await;
    assert_eq!(rig.exit(S).await, "255");
    assert_eq!(rig.output(S), "unsu: ended, as it ran for 24 hours\n");
    rig.ended(&rig.lines("a")).await;
    rig.said("why=\"it ran for 24 hours\"").await;
}

// req: EXEC-001
#[tokio::test]
async fn the_agent_stops_and_takes_it_along() {
    let rig = Rig::new();
    rig.sh(
        S,
        "trap '' TERM; echo $$ >>@/a; while :; do sleep 0.05; done",
        LONG,
    )
    .await;
    rig.wait("one", || rig.lines("a").len() == 1).await;
    let begun = Instant::now();
    rig.exec.stop().await;
    assert!(begun.elapsed() < Duration::from_secs(3));
    rig.ended(&rig.lines("a")).await;
    assert!(rig.log().contains("why=\"the agent stops\""));
    rig.put("late", r#"{"Command":"echo x >>@/b"}"#);
    let late = Event {
        payload: br#"{"Prefix":"_rexec","Session":"late"}"#.into(),
        ..Event::default()
    };
    let _ = rig.events.send(Arc::new(late)).await;
    sleep(Duration::from_millis(200)).await;
    assert!(!rig.file("b").exists());
}

// req: EXEC-001 (ruling M14-Q9)
#[tokio::test]
async fn a_session_runs_once() {
    let mut rig = Rig::new();
    rig.sh(S, "echo x >>@/a", LONG).await;
    rig.exit(S).await;
    let reads = || {
        let job = format!("get _rexec/{S}/job");
        let asked = rig.fake.state().asked.clone();
        asked.iter().filter(|a| a.starts_with(&job)).count()
    };
    assert_eq!(reads(), 1);
    rig.fire(S).await;
    // Its `ack` is gone, but the agent has not forgotten, and reads nothing.
    rig.fake.state().keys.remove(&format!("_rexec/{S}/c2/ack"));
    rig.fire(S).await;
    // One after the other: the two before have been looked at.
    rig.sh("2", "echo x >>@/a", LONG).await;
    rig.exit("2").await;
    assert_eq!(reads(), 1);
    // Everybody in the pool can send them again: one line a minute.
    let aborted = |rig: &Rig| rig.log().matches("its session had its command").count();
    assert_eq!(aborted(&rig), 1);
    // And after a restart the key says it.
    rig.restart();
    rig.fire("2").await;
    rig.wait("two lines", || aborted(&rig) == 2).await;
    assert_eq!(rig.lines("a"), ["x", "x"]);
    // Not only the last one is remembered.
    for session in ["3", "4"] {
        rig.sh(session, "echo x >>@/b", LONG).await;
        rig.exit(session).await;
    }
    rig.fake.state().keys.remove("_rexec/3/c2/ack");
    rig.fire("3").await;
    rig.sh("5", "echo x >>@/c", LONG).await;
    rig.exit("5").await;
    assert_eq!(rig.lines("b"), ["x", "x"]);
}

// req: EXEC-001 (`events.md` §4.5)
#[tokio::test]
#[expect(clippy::too_many_lines, reason = "a table")]
async fn a_job_by_hand() {
    let rig = Rig::new();
    let script = base64("#!/bin/sh\necho script\n");
    // Each with its exit code and output, or the reason why there is no `ack`.
    let rows: [(String, Result<&str, &str>); 22] = [
        (String::new(), Err("unexpected end of JSON input")),
        ("hostname".into(), Err("it is no JSON")),
        ("[]".into(), Err("it is no JSON object")),
        (r#"{"Command":5}"#.into(), Err("Command is no text")),
        (r#"{"Args":"a"}"#.into(), Err("Args is no list of texts")),
        (
            r#"{"Args":["a",1]}"#.into(),
            Err("Args is no list of texts"),
        ),
        (r#"{"Script":"???"}"#.into(), Err("Script is no base64")),
        (r#"{"Wait":"2s"}"#.into(), Err("Wait is no whole number")),
        (r#"{"Wait":1.5}"#.into(), Err("Wait is no whole number")),
        (
            r#"{"Wait":1500000000.0}"#.into(),
            Err("Wait is no whole number"),
        ),
        ("{}".into(), Ok("")),
        ("null".into(), Ok("")),
        (r#"{"Args":[]}"#.into(), Ok("")),
        (
            r#"{"Args":null,"Command":null,"Script":null,"Wait":null}"#.into(),
            Ok(""),
        ),
        (r#"{"Command":"echo c","Odd":{}}"#.into(), Ok("c\n")),
        (
            r#"{"command":"echo c","wait":2000000000}"#.into(),
            Ok("c\n"),
        ),
        (
            r#"{"Command":"echo c","Args":["echo","a  b"]}"#.into(),
            Ok("a  b\n"),
        ),
        (
            format!(r#"{{"Command":"echo c","Script":"{script}"}}"#),
            Ok("script\n"),
        ),
        (
            format!(r#"{{"Args":["echo","a"],"Script":"{script}"}}"#),
            Ok("a\n"),
        ),
        // Without `#!`, as recorded (`f1exec-1.txt`, a script of 1000 bytes).
        (
            format!(r#"{{"Script":"{}"}}"#, base64("echo plain $#\n")),
            Ok("plain 0\n"),
        ),
        (r#"{"Command":"cat; echo $0 $#"}"#.into(), Ok("/bin/sh 0\n")),
        (
            r#"{"Command":"printf no-newline"}"#.into(),
            Ok("no-newline"),
        ),
    ];
    for (i, (job, want)) in rows.iter().enumerate() {
        let session = format!("s{i}");
        match want {
            Ok(want) => {
                rig.put(&session, job);
                rig.fire(&session).await;
                assert_eq!(rig.exit(&session).await, "0", "{job}");
                assert_eq!(rig.output(&session), *want, "{job}");
            }
            Err(why) => {
                // Its own agent: one such line a minute.
                let rig = Rig::new();
                rig.put(&session, job);
                rig.fire(&session).await;
                let text = format!(
                    "failed to decode remote exec spec session=\"{session}\" error=\"{why}\""
                );
                rig.said(&text).await;
                assert_eq!(rig.keys(&session).len(), 0, "{job}");
                rig.fire(&session).await;
                rig.sh("after", "", LONG).await;
                rig.exit("after").await;
                let lines = rig
                    .log()
                    .matches("failed to decode remote exec spec")
                    .count();
                assert_eq!(lines, 1, "{job}");
            }
        }
    }
    // Events by hand.
    for (i, payload) in [
        "null",
        r#"{"Session":"s0"}"#,
        r#"{"Prefix":"","Session":"s0"}"#,
        r#"{"Prefix":"_rexec"}"#,
        r#"{"Prefix":"none","Session":"s0"}"#,
    ]
    .into_iter()
    .enumerate()
    {
        rig.event(payload).await;
        let text = "remote exec aborted, job spec missing";
        let is = || rig.log().matches(text).count() == i + 1;
        rig.wait(payload, is).await;
    }
    for (payload, why) in [
        ("", "unexpected end of JSON input"),
        ("x", "it is no JSON"),
        (r#"{"Session":1}"#, "Session is no text"),
    ] {
        let rig = Rig::new();
        rig.event(payload).await;
        rig.said(&format!("error=\"{why}\"")).await;
        // Everybody in the pool can send them: one line a minute.
        rig.event(payload).await;
        rig.sh(S, "", LONG).await;
        rig.exit(S).await;
        let lines = rig
            .log()
            .matches("failed to decode remote exec event")
            .count();
        assert_eq!(lines, 1);
    }
}

// req: EXEC-001 (`events.md` §4.5)
#[tokio::test]
async fn a_prefix_is_a_place_of_keys_and_nothing_else() {
    let rig = Rig::new();
    for (i, prefix) in ["../../etc", "/", "my/exec", "a b"].into_iter().enumerate() {
        let session = format!("s{i}");
        let script = base64("#!/bin/sh\necho x\n");
        let job = format!(r#"{{"Script":"{script}"}}"#).into_bytes();
        let at = format!("{prefix}/{session}");
        rig.fake.state().sessions.insert(session.clone());
        // The lock on it is nobody's (`events.md` §4.5).
        let held = (job, String::new());
        rig.fake.state().keys.insert(format!("{at}/job"), held);
        let payload = json!({ "Prefix": prefix, "Session": session });
        rig.event(&payload.to_string()).await;
        let exit = format!("{at}/c2/exit");
        let is = || rig.fake.state().keys.contains_key(&exit);
        rig.wait(prefix, is).await;
        assert_eq!(rig.fake.state().keys[&exit].0, b"0");
    }
}

// req: EXEC-001 (`events.md` §4.5)
#[tokio::test(start_paused = true)]
async fn a_job_that_cannot_be_read() {
    let rig = Rig::new();
    // Nothing is asked for with a part of the name missing.
    for (prefix, session) in [("", S), ("_rexec", "")] {
        let payload = json!({ "Prefix": prefix, "Session": session });
        rig.event(&payload.to_string()).await;
    }
    rig.fake.state().is_down = true;
    rig.fire(S).await;
    rig.said("failed to get remote exec job").await;
    sleep(BEFORE).await;
    let job = |stale| format!("get _rexec/{S}/job {stale}");
    assert_eq!(rig.fake.state().asked, [job(true), job(false)]);
    let log = rig.log();
    assert!(!log.contains("job spec missing error") && !log.contains("do not answer"));
    assert_eq!(log.matches("job spec missing").count(), 2, "{log}");
    // The servers have 30 s.
    rig.fake.state().mute = Some("get");
    rig.fire("2").await;
    sleep(BEFORE / 2).await;
    assert!(!rig.log().contains("do not answer"));
    rig.said("remote exec aborted, the servers do not answer")
        .await;
}

// req: EXEC-001 (`events.md` §4.2)
#[tokio::test(start_paused = true)]
async fn output_is_kept_together_for_a_moment() {
    let rig = Rig::new();
    // While a thread blocks, the paused clock does not go on by itself: so `MORE` never passes.
    let (release, held) = std::sync::mpsc::channel::<()>();
    let frozen = tokio::task::spawn_blocking(move || held.recv());
    rig.sh(S, "echo a; sleep 0.2; echo b", LONG).await;
    let begun = std::time::Instant::now();
    while !rig.keys(S).contains_key("exit") {
        assert!(begun.elapsed() < BOUND, "{}", rig.log());
        let real = || std::thread::sleep(Duration::from_millis(2));
        tokio::task::spawn_blocking(real).await.unwrap();
    }
    drop(release);
    let _ = frozen.await;
    let keys = rig.keys(S);
    assert_eq!(keys["out/00000"], b"a\nb\n");
    assert_eq!(keys.len(), 3, "{keys:?}");
}

// req: EXEC-001 (`events.md` §4.2)
#[tokio::test]
async fn no_piece_is_empty_while_there_is_no_silence() {
    for (line, pieces) in [
        ("sleep 0.3", 0),
        ("sleep 0.3; echo x", 1),
        ("head -c 4096 /dev/zero | tr '\\0' x; sleep 0.8", 1),
    ] {
        let rig = Rig::new();
        rig.sh(S, line, LONG).await;
        assert_eq!(rig.exit(S).await, "0");
        let keys = rig.keys(S);
        let out = keys.keys().filter(|k| k.starts_with("out/"));
        assert_eq!(out.count(), pieces, "{line}");
    }
    // A part of a piece does not wait for the end.
    let rig = Rig::new();
    let line = "echo a; while [ ! -e @/go ]; do sleep 0.02; done";
    rig.sh(S, line, LONG).await;
    rig.wait("a piece", || rig.output(S) == "a\n").await;
    fs::write(rig.file("go"), "").unwrap();
    assert_eq!(rig.exit(S).await, "0");
}

/// The method and body of each request.
type Asked = Arc<Mutex<Vec<(String, Vec<u8>)>>>;

/// A server that only says what it was asked.
#[derive(Clone, Default)]
struct Wire(Asked);

impl Router for Wire {
    #[expect(clippy::unused_async_trait_impl, reason = "the trait")]
    async fn call(&self, method: String, body: Vec<u8>, _: SocketAddr) -> kiyome_rpc::Reply {
        self.0.lock().unwrap().push((method, body));
        Err("enough".to_owned().into())
    }
}

impl Net for Wire {
    type Stream = DuplexStream;
    type Listener = ();

    async fn accept(&self, (): &()) -> io::Result<(DuplexStream, SocketAddr)> {
        std::future::pending().await
    }

    async fn connect(&self, _: &str) -> io::Result<DuplexStream> {
        tokio::task::yield_now().await;
        let (near, mut far) = tokio::io::duplex(4096);
        let wire = self.clone();
        tokio::spawn(async move {
            let peer = SocketAddr::from(([10, 0, 0, 1], 1));
            // rpc.md §1
            assert_eq!(far.read_u8().await.unwrap(), 0x04);
            let _ = serve_session(Box::new(far), peer, wire, SessionConfig::default()).await;
        });
        Ok(near)
    }
}

// req: EXEC-001 (`events.md` §4.5)
#[tokio::test]
async fn what_the_servers_are_asked() {
    let wire = Wire::default();
    let mut sources = Sources::default();
    let hcl = "data_dir = \"/unused\"\nbind_addr = \"10.0.0.1\"";
    sources.sources.push(Source::Hcl(hcl.into()));
    let cfg = Arc::new(load(&sources).unwrap().config);
    let at = Arc::new(crate::servers::Servers::fixed(vec!["a".to_owned()]));
    let servers = Servers {
        upstream: Client::new(wire.clone(), cfg, None, at).into(),
        datacenter: "dc1".to_owned(),
    };
    for stale in [true, false] {
        assert!(servers.get("k", stale).await.is_err());
    }
    assert!(servers.lock("k", b"v", S).await.is_err());
    assert!(servers.asker(S).await.is_err());
    let asked = wire.0.lock().unwrap().clone();
    let methods: Vec<_> = asked.iter().map(|(method, _)| method.as_str()).collect();
    assert_eq!(methods, ["KVS.Get", "KVS.Get", "KVS.Apply", "Session.Get"]);
    for (i, stale) in [true, false].into_iter().enumerate() {
        let get: KeyRequest = kiyome_codec::from_slice(&asked[i].1).unwrap();
        assert_eq!((get.datacenter.as_str(), get.key.as_str()), ("dc1", "k"));
        assert_eq!((get.allow_stale, get.require_consistent), (stale, !stale));
    }
    let lock: KVSRequest = kiyome_codec::from_slice(&asked[2].1).unwrap();
    assert_eq!(
        (lock.datacenter.as_str(), lock.op.as_str()),
        ("dc1", "lock")
    );
    let entry = lock.dir_ent;
    assert_eq!((entry.key.as_str(), entry.session.as_str()), ("k", S));
    assert_eq!(entry.value.unwrap().0, b"v");
    let session: SessionSpecificRequest = kiyome_codec::from_slice(&asked[3].1).unwrap();
    assert_eq!(session.datacenter, "dc1");
    assert_eq!(session.session_id, S);
    assert!(session.allow_stale);
}

// req: EXEC-001 (`events.md` §4.5)
#[tokio::test]
async fn a_session_that_is_gone_runs_nothing() {
    for session in [S, "a/b"] {
        let rig = Rig::new();
        rig.put(session, r#"{"Command":"echo x >>@/a"}"#);
        rig.fake.state().sessions.clear();
        rig.fire(session).await;
        let want = format!(
            "failed to ack remote exec job session=\"{session}\" error=\"invalid session \\\"{session}\\\"\""
        );
        rig.said(&want).await;
        sleep(Duration::from_millis(200)).await;
        assert!(!rig.file("a").exists());
    }
    // One such line a minute.
    let rig = Rig::new();
    for session in ["1", "2"] {
        rig.put(session, "{}");
        rig.fake.state().sessions.remove(session);
        rig.fire(session).await;
    }
    rig.sh("3", "", LONG).await;
    rig.exit("3").await;
    assert_eq!(rig.log().matches("failed to ack").count(), 1);
}

// req: EXEC-001, ARC-6 (ruling M14-Q12)
#[tokio::test]
async fn a_flood_of_output_ends_at_1_mib() {
    let rig = Rig::new();
    let line = "head -c 5000000 /dev/zero | tr '\\0' x; echo end >>@/a; exit 7";
    rig.sh(S, line, LONG).await;
    assert_eq!(rig.exit(S).await, "7");
    assert_eq!(rig.lines("a"), ["end"]);
    let out = rig.output(S);
    let said = out.trim_start_matches('x');
    assert_eq!(said, "\nunsu: no more than 1 MiB of output is kept\n");
    assert_eq!(out.len() - said.len(), 1 << 20);
    // That much and no more needs no word.
    rig.sh("2", "head -c 1048576 /dev/zero | tr '\\0' x", LONG)
        .await;
    rig.exit("2").await;
    assert_eq!(rig.output("2").len(), 1 << 20);
}

// req: EXEC-001, ARC-6 (ruling M14-Q12)
#[tokio::test]
async fn the_fifth_is_told() {
    let rig = Rig::new();
    let line = "echo x >>@/in; while [ ! -e @/go ]; do sleep 0.02; done";
    for i in 0..4 {
        rig.sh(&i.to_string(), line, LONG).await;
    }
    rig.wait("four", || rig.lines("in").len() == 4).await;
    rig.sh("4", line, LONG).await;
    assert_eq!(rig.exit("4").await, "255");
    let why = "unsu: not run, as 4 commands of exec run on this agent\n";
    assert_eq!(rig.output("4"), why);
    assert!(rig.keys("4").contains_key("ack"));
    rig.said("remote exec ended session=\"4\" code=255").await;
    fs::write(rig.file("go"), "").unwrap();
    for i in 0..4 {
        assert_eq!(rig.exit(&i.to_string()).await, "0");
    }
    assert_eq!(rig.lines("in").len(), 4);
    rig.sh("5", line, LONG).await;
    assert_eq!(rig.exit("5").await, "0");
}

// req: EXEC-001, ARC-6 (ruling M14-Q9)
#[tokio::test]
async fn a_wait_of_nothing() {
    for wait in ["0", "-1", "null", "1", "99999999"] {
        let rig = Rig::new();
        rig.put(S, &format!(r#"{{"Command":"sleep 2.1","Wait":{wait}}}"#));
        rig.fire(S).await;
        assert_eq!(rig.exit(S).await, "0");
        assert!(rig.keys(S).len() <= 3, "{wait}: {:?}", rig.keys(S));
    }
    let of = |wait: u64| {
        job(format!(r#"{{"Wait":{wait}}}"#).as_bytes())
            .ok()
            .unwrap()
            .1
    };
    assert_eq!(of(100_000_000), WAIT_MIN);
    assert_eq!(of(u64::from(u32::MAX) * 1_000_000), WAIT_MAX);
}

// req: EXEC-001, SEC-001 (ruling M14-Q11)
#[tokio::test]
async fn no_file_is_left_and_no_other_reads_it() {
    let id = id();
    let files = format!("unsu-exec-{}-", Uuid::from_u128(id));
    let left = || {
        let all = fs::read_dir(temp_dir()).unwrap().flatten();
        all.filter(|e| e.file_name().to_string_lossy().starts_with(&files))
            .count()
    };
    let old = temp_dir().join(format!("{files}old"));
    // Also if it was switched off meanwhile.
    for off in [true, false] {
        fs::write(&old, "").unwrap();
        let _rig = Rig::of(off, id);
        let begun = Instant::now();
        while old.exists() {
            assert!(begun.elapsed() < BOUND, "it is left, off: {off}");
            sleep(Duration::from_millis(5)).await;
        }
    }
    let rig = Rig::of(false, id);
    let script = base64("#!/bin/sh\nstat -c %a $0\nsleep 0.3\n");
    rig.put(S, &format!(r#"{{"Script":"{script}"}}"#));
    rig.fire(S).await;
    rig.wait("the script", || left() == 1).await;
    assert_eq!(rig.exit(S).await, "0");
    assert_eq!(rig.output(S), "700\n");
    rig.wait("no script", || left() == 0).await;
    // One that cannot start.
    let script = base64("#!/no/such/shell\n");
    rig.put("2", &format!(r#"{{"Script":"{script}"}}"#));
    rig.fire("2").await;
    assert_eq!(rig.exit("2").await, "255");
    rig.wait("no script", || left() == 0).await;
}

// req: EXEC-001, SEC-004 (ruling M14-Q12)
#[tokio::test]
async fn each_job_leaves_a_trace_without_its_command() {
    let rig = Rig::new();
    let mark = "hunter2";
    let script = base64(&format!("#!/bin/sh\n# {mark}\nexit 3\n"));
    let jobs = [
        (format!(r#"{{"Command":"echo {mark}"}}"#), "command", 0),
        (format!(r#"{{"Args":["{mark}"]}}"#), "args", 255),
        (format!(r#"{{"Script":"{script}"}}"#), "script", 3),
        (r#"{"Command":"kill -9 $$"}"#.into(), "command", 255),
    ];
    for (i, (job, kind, code)) in jobs.iter().enumerate() {
        let session = i.to_string();
        rig.put(&session, job);
        rig.fire(&session).await;
        assert_eq!(rig.exit(&session).await, code.to_string());
        let begin = format!(
            "remote exec session=\"{i}\" event_id=\"{}\" asked_by=\"c1\" kind=\"{kind}\" size={}",
            Uuid::nil(),
            job.len()
        );
        rig.said(&begin).await;
        rig.said(&format!("remote exec ended session=\"{i}\" code={code}"))
            .await;
    }
    for bad in [mark.to_owned(), format!(r#"{{"Wait":"{mark}"}}"#)] {
        rig.put("bad", &bad);
        rig.fire("bad").await;
        rig.event(&bad).await;
    }
    rig.said("Wait is no whole number").await;
    let log = rig.log();
    assert!(!log.contains(mark) && !log.contains(&script), "{log}");
}

// req: EXEC-001 (`events.md` §4.2)
#[tokio::test]
async fn a_command_that_closes_its_output_still_runs() {
    let rig = Rig::new();
    let wait = Duration::from_millis(200);
    let line = "echo out; exec >/dev/null 2>&1; while [ ! -e @/go ]; do sleep 0.02; done; exit 4";
    rig.sh(S, line, wait).await;
    // `ack`, the output, and empty pieces.
    rig.wait("empty pieces", || rig.keys(S).len() >= 2 + 3)
        .await;
    fs::write(rig.file("go"), "").unwrap();
    assert_eq!(rig.exit(S).await, "4");
    assert_eq!(rig.output(S), "out\n");
}

// req: EXEC-001 (ruling M14-Q12)
#[tokio::test]
async fn a_key_that_another_session_holds_ends_it() {
    for (key, line) in [
        ("exit", "echo x"),
        ("out/00000", "echo x; echo $$ >>@/a; sleep 1000"),
    ] {
        let rig = Rig::new();
        let held = (Vec::new(), "other".to_owned());
        let key = format!("_rexec/{S}/c2/{key}");
        rig.fake.state().keys.insert(key, held);
        rig.sh(S, line, LONG).await;
        rig.said("why=\"another session holds one of its keys\"")
            .await;
        rig.ended(&rig.lines("a")).await;
        rig.exec.stop().await;
    }
}

// req: EXEC-001 (ruling M14-Q12)
#[tokio::test(start_paused = true)]
async fn who_asked_is_for_the_log_alone() {
    let rig = Rig::new();
    rig.fake.state().mute = Some("asker");
    rig.sh(S, "exit 3", LONG).await;
    assert_eq!(rig.exit(S).await, "3");
    assert!(rig.log().contains("asked_by=\"unknown\""));
    // An `ack` without an answer may be there: the log has its session.
    rig.fake.state().mute = Some("lock");
    rig.sh("2", "echo x >>@/a", LONG).await;
    sleep(2 * BEFORE).await;
    rig.said("remote exec aborted, the servers do not answer session=\"2\"")
        .await;
    assert!(!rig.file("a").exists());
}

// req: EXEC-001
#[test]
fn a_piece_ends_between_two_characters() {
    for (text, want) in [
        (&b"abc"[..], 3),
        ("ab\u{e4}".as_bytes(), 4),
        (b"ab\xc3", 2),
        (b"ab\xe2\x82", 2),
        (b"a\xf0\x9f\x98", 1),
        // No text at all.
        (b"ab\xff", 3),
        (b"\x80\x80\x80\x80", 4),
        (b"", 0),
    ] {
        assert_eq!(whole(text), want, "{text:?}");
    }
}
