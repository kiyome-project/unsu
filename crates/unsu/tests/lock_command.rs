//! `unsu lock` as a process, against a real `unsu agent -dev`: what becomes of its child.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only crate

#[path = "support/agent.rs"]
mod agent;
#[path = "support/http.rs"]
mod http;
mod support;

use std::ffi::OsStr;
use std::fs;
use std::io::{self, BufRead as _, Read as _, Write};
use std::os::unix::ffi::OsStrExt as _;
use std::os::unix::process::{CommandExt as _, ExitStatusExt as _};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant, SystemTime};

use agent::{Agent, BOUND, wait_until};
use nix::sys::signal::{Signal, kill};
use nix::unistd::{Pid, getpgid};
use serde_json::Value;

const S: Duration = Duration::from_secs(1);
/// The guard learns the ID of the child from `unsu lock`, a moment after the start. If that is killed in
/// this moment, a child that is not in the guard's group goes on.
const TOLD: Duration = Duration::from_millis(500);

/// An agent that can have sessions, and a directory for the files of the children.
struct Place {
    agent: Agent,
    addr: String,
    dir: tempfile::TempDir,
}

impl Place {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let agent = Agent::start(&["-dev"], dir.path());
        let addr = agent.http_addr();
        wait_until("its check", BOUND, || {
            http::get(&addr, "/v1/health/node/n1").contains("serfHealth")
        });
        Self { agent, addr, dir }
    }

    fn file(&self, name: &str) -> PathBuf {
        self.dir.path().join(name)
    }

    /// `unsu lock ARGS`, with `F` in them for the directory. No path of it itself: its random name can end
    /// with an `F`.
    fn lock(&self, args: &[&str]) -> Command {
        let mut cmd = Command::new(assert_cmd::cargo::cargo_bin("unsu"));
        let dir = self.dir.path().to_str().unwrap();
        cmd.env("CONSUL_HTTP_ADDR", &self.addr)
            .env_remove("SHELL")
            .arg("lock")
            .args(args.iter().map(|a| a.replace("F/", &format!("{dir}/"))))
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        cmd
    }

    /// The same as a process whose child has written its ID to the file `pid`: both IDs, and the
    /// group of the child.
    fn started(&self, args: &[&str]) -> (Child, Pid, Pid, Pid) {
        let file = self.file("pid");
        let _ = fs::remove_file(&file);
        let child = self.lock(args).spawn().unwrap();
        wait_until("the child", BOUND, || {
            fs::read_to_string(&file).is_ok_and(|t| t.ends_with('\n'))
        });
        if args.contains(&"-pass-stdin") {
            std::thread::sleep(TOLD);
        }
        let id = fs::read_to_string(&file).unwrap().trim().parse().unwrap();
        let unsu = Pid::from_raw(child.id().try_into().unwrap());
        let id = Pid::from_raw(id);
        (child, unsu, id, group_of(id))
    }

    fn sessions(&self) -> Vec<Value> {
        let answer = http::get(&self.addr, "/v1/session/list");
        serde_json::from_str(answer.split_once("\r\n\r\n").unwrap().1).unwrap()
    }

    fn put(&self, path: &str) {
        let mut io = std::net::TcpStream::connect(&self.addr).unwrap();
        let head = "Host: localhost\r\nConnection: close\r\nContent-Length: 0\r\n";
        write!(io, "PUT {path} HTTP/1.1\r\n{head}\r\n").unwrap();
        assert!(http::answer(&mut io).contains(" 200 OK"));
    }

    fn assert_clean(&self) {
        assert_eq!(self.sessions(), Vec::<Value>::new());
        let keys = http::get(&self.addr, "/v1/kv/?keys");
        assert!(keys.ends_with("\r\n\r\n[]"), "{keys}");
    }

    /// Ends the session of the one lock there is.
    fn lose(&self) {
        let sessions = self.sessions();
        let id = sessions[0]["ID"].as_str().unwrap();
        self.put(&format!("/v1/session/destroy/{id}"));
    }
}

impl Place {
    /// The same of the one at `prefix`.
    fn lose_at(&self, prefix: &str) {
        let sessions = self.sessions();
        let name = format!("unsu lock at '{prefix}'");
        let mine = sessions.iter().find(|s| s["Name"] == *name).unwrap();
        let id = mine["ID"].as_str().unwrap();
        self.put(&format!("/v1/session/destroy/{id}"));
    }
}

/// The exit code, standard output and standard error.
fn ended(child: Child) -> (Option<i32>, String, String) {
    let out = child.wait_with_output().unwrap();
    let text = |bytes| String::from_utf8(bytes).unwrap();
    (out.status.code(), text(out.stdout), text(out.stderr))
}

/// Whether `who` is alive, or anybody in this group, as a negative number. `kill` also finds the dead whose
/// parent has ended, for ever in a container without an init, as those of CI.
fn is_there(who: Pid) -> bool {
    let all = fs::read_dir("/proc").unwrap().flatten();
    all.filter_map(|e| fs::read_to_string(e.path().join("stat")).ok())
        .any(|stat| {
            let (id, rest) = (stat.split(' ').next(), stat.rsplit(") ").next().unwrap());
            // STATE PARENT GROUP
            let fields: Vec<_> = rest.split(' ').collect();
            let is = |text: &str, id: i32| text.parse() == Ok(id);
            !["Z", "X"].contains(&fields[0])
                && (is(id.unwrap(), who.as_raw()) || is(fields[2], -who.as_raw()))
        })
}

/// The group of the child `pid`, as a negative number.
fn group_of(pid: Pid) -> Pid {
    Pid::from_raw(-getpgid(Some(pid)).unwrap().as_raw())
}

// req: LOCK-001, CLI-001, CLI-003 (cli.md §6.5): the cases of `fixtures/cli/record.sh`.
#[test]
fn as_recorded() {
    let place = Place::new();
    let golden = |name: &str| {
        let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../../fixtures/cli/golden/");
        fs::read_to_string(format!("{dir}{name}")).unwrap()
    };
    let mut holder = None;
    for (case, args) in [
        ("child-ok", &["-verbose", "locks/ok", "true"][..]),
        ("child-fails", &["-shell", "locks/fail", "exit 3"]),
        (
            "child-fails-exit-code",
            &["-child-exit-code", "-shell", "locks/fail", "exit 3"],
        ),
        (
            "unquoted-words",
            &["locks/split", "sh", "-c", "echo hi; exit 3"],
        ),
        ("child-output", &["-shell", "locks/out", "echo from-child"]),
        ("semaphore", &["-n=2", "-verbose", "locks/sem", "true"]),
        ("semaphore-zero", &["-n=0", "locks/sem", "true"]),
        (
            "name",
            &["-name=my-session", "-verbose", "locks/named", "true"],
        ),
        ("no-args", &[]),
        ("no-child", &["locks/x"]),
        ("timeout", &["-timeout=2s", "locks/held", "true"]),
        (
            "timeout-verbose",
            &["-verbose", "-timeout=2s", "locks/held", "true"],
        ),
    ] {
        // The words here are those of the recording.
        let line: Vec<_> = golden(&format!("lock-{case}.cmd"))
            .replace('\\', "")
            .split_whitespace()
            .skip(2)
            .map(str::to_owned)
            .collect();
        assert_eq!(args.join(" "), line.join(" "));
        if case == "timeout" {
            place.assert_clean();
            holder = Some(place.started(&["locks/held", "echo $$ > F/pid; exec sleep 100"]));
        }
        let got = ended(place.lock(args).spawn().unwrap());
        let want = |what| golden(&format!("lock-{case}.{what}"));
        let code = want("code").trim().parse().ok();
        assert_eq!(got, (code, want("stdout"), want("stderr")), "{case}");
    }
    let (holder, unsu, ..) = holder.unwrap();
    kill(unsu, Signal::SIGTERM).unwrap();
    ended(holder);
    place.assert_clean();
}

// req: LOCK-001 (cli.md §6.5.7, `fixtures/cli/more/f3-child.txt`; rulings M7-Q34 and Q35)
#[test]
fn what_the_child_gets() {
    let place = Place::new();
    let run = |args: &[&str], stdin: &[u8]| {
        let mut child = place
            .lock(args)
            .env("CONSUL_HTTP_TOKEN", "envtoken")
            .stdin(Stdio::piped())
            .spawn()
            .unwrap();
        let _ = child.stdin.take().unwrap().write_all(stdin);
        ended(child)
    };
    let missing = "Error starting handler: exec: \"nosuch\": executable file not found in $PATH\n";
    for (args, code, out, err) in [
        (&["-pass-stdin", "w", "cat"][..], 0, "in\n", ""),
        (&["w", "cat"], 0, "", ""),
        (
            &["-token=flagtoken", "w", "env | grep -c flagtoken"],
            0,
            "0\n",
            "Error running handler: exit status 1\n",
        ),
        (
            &["w", "echo $CONSUL_HTTP_TOKEN $CONSUL_LOCK_HELD"],
            0,
            "envtoken true\n",
            "",
        ),
        (
            &[
                "-shell=false",
                "w",
                "printf",
                "%s.",
                "a b",
                "$X",
                "",
                "-n=2",
            ],
            0,
            "a b.$X..-n=2.",
            "",
        ),
        (&["w", ""], 0, "", ""),
        (
            &["-shell=false", "w", ""],
            0,
            "",
            "Error starting handler: exec: no command\n",
        ),
        (&["-shell=false", "w", "nosuch"], 0, "", missing),
        (
            &["-shell=false", "-child-exit-code", "w", "nosuch"],
            2,
            "",
            missing,
        ),
        (
            &["-child-exit-code", "w", "kill -9 $$"],
            2,
            "",
            "Error running handler: signal: killed\n",
        ),
    ] {
        let want = (Some(code), out.to_owned(), err.to_owned());
        assert_eq!(run(args, b"in\n"), want, "{args:?}");
        place.assert_clean();
    }
    let out = place
        .lock(&["w", "echo"])
        .env("SHELL", "")
        .output()
        .unwrap();
    assert_eq!(out.stdout, b"\n");
    let out = place.lock(&["-verbose", "/", "true"]).output().unwrap();
    assert!(out.stdout.starts_with(b"Setting up lock at path: .lock\n"));
    place.assert_clean();
    // Every reader of the sessions sees the name.
    let args = ["/w/", "echo $$ > F/pid; PASSWORD=hunter2 exec sleep 100"];
    let (child, unsu, ..) = place.started(&args);
    assert_eq!(place.sessions()[0]["Name"], "unsu lock at '/w/'");
    kill(unsu, Signal::SIGTERM).unwrap();
    ended(child);
    // What it leaves in the background goes on after its end, as with Consul.
    let args = ["w", "sleep 100 >&- 2>&- & echo $$ > F/pid; sleep 0.5"];
    let (child, _, _, group) = place.started(&args);
    assert_eq!(ended(child), (Some(0), String::new(), String::new()));
    std::thread::sleep(S);
    assert!(is_there(group));
    kill(group, Signal::SIGKILL).unwrap();
}

/// When `file` was written last.
fn written(file: &Path) -> SystemTime {
    fs::metadata(file).unwrap().modified().unwrap()
}

// req: LOCK-001 (ruling M7-Q32)
#[test]
fn the_child_ends_before_the_ttl() {
    let place = Place::new();
    // The shell ends at the signal, and what it started does not.
    let deaf = "echo $$ > F/pid; \
        (trap '' TERM; while :; do echo >> F/log; sleep 0.1; done) & \
        while :; do sleep 0.1; done";
    let (child, _, _, group) = place.started(&["-monitor-retry=100", "w", deaf]);
    // Into the time after a renewal, which is the worst.
    std::thread::sleep(6 * S);
    let agent = Pid::from_raw(place.agent.child.id().try_into().unwrap());
    kill(agent, Signal::SIGSTOP).unwrap();
    let stopped = SystemTime::now();
    wait_until("the end of the child", BOUND, || !is_there(group));
    kill(agent, Signal::SIGCONT).unwrap();
    let last = written(&place.file("log")).duration_since(stopped).unwrap();
    // The last renewal was sent up to 5 s before, and a server ends the session 30 s after it: nobody
    // else has the lock before. That it is 15 s but for the load, the tests of unsu-api show.
    assert!(last > 7 * S && last < 25 * S, "{last:?}");
    let (code, _, err) = ended(child);
    // The agent is there again, so all could be given back.
    assert_eq!(code, Some(0), "{err}");
    let want = "The lock was lost, so the command was ended: the session was not renewed for 10s: ";
    assert!(err.contains(want), "{err}");
    assert!(err.contains("\nError running handler: signal: "), "{err}");
    place.assert_clean();
}

// req: LOCK-001 (cli.md §6.5.5, `fixtures/cli/more/f3-lost.txt`)
#[test]
fn a_lost_lock_ends_the_child() {
    let mut place = Place::new();
    let soft = "trap 'echo bye; exit 0' TERM; echo $$ > F/pid; while :; do sleep 0.1; done";
    let (child, _, pid, _) = place.started(&["-verbose", "w", soft]);
    place.lose();
    let (code, got, err) = ended(child);
    let out = format!(
        "Setting up lock at path: w/.lock\nAttempting lock acquisition\nStarting handler\nbye\n\
         Lock lost, killing child\nTerminating child pid {pid}\nChild terminated\n\
         Cleanup succeeded\n"
    );
    assert_eq!((code, got), (Some(0), out));
    // The shell may say something about its own child before.
    let want = "The lock was lost, so the command was ended: \
                its keys do not name this session any more\n";
    assert!(err.ends_with(want), "{err}");
    place.assert_clean();

    // One that does not hear it
    let deaf = "trap '' TERM; echo $$ > F/pid; while :; do sleep 0.1; done";
    let (child, _, pid, _) = place.started(&["-verbose", "-child-exit-code", "w2", deaf]);
    place.lose();
    let began = Instant::now();
    let (code, out, err) = ended(child);
    assert!(began.elapsed() > 9 * S / 2, "{:?}", began.elapsed());
    assert_eq!(code, Some(2));
    let end = format!("Child did not exit after grace period of 5s\nKilling child pid {pid}\n");
    assert!(out.contains(&end), "{out}");
    assert!(
        err.ends_with("\nError running handler: signal: killed\n"),
        "{err}"
    );
    place.assert_clean();

    // The agent goes for good: the lock cannot be given back.
    let (child, _, _, group) = place.started(&["-monitor-retry=0", "w3", soft]);
    place.agent.child.kill().unwrap();
    let (code, _, err) = ended(child);
    assert_eq!(code, Some(1), "{err}");
    assert!(
        err.contains("\nLock release failed: failed to release lock: "),
        "{err}"
    );
    assert!(!is_there(group));
}

/// Standard output that is held up at one line while the session goes.
struct HeldUp<'a>(&'a Place);

impl Write for HeldUp<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes == b"Starting handler\n" {
            self.0.lose();
            std::thread::sleep(S * 3 / 2);
        }
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

// req: LOCK-001 (ruling M7-Q32)
#[test]
fn no_child_after_a_loss() {
    let place = Place::new();
    let file = place.file("ran");
    let touch = format!("touch {}", file.display());
    let args = ["lock", "-verbose", "w", &touch].map(Into::into).to_vec();
    let (mut stdin, mut out, mut err) = (io::empty(), HeldUp(&place), Vec::new());
    let io = unsu_cli::Io::new(&mut stdin, &mut out, &mut err);
    let env = |name: &str| (name == "CONSUL_HTTP_ADDR").then(|| place.addr.clone().into());
    let exit = unsu_cli::run(args, &env, io);
    assert_eq!(exit, Some(unsu_cli::Exit::Ok));
    let err = String::from_utf8(err).unwrap();
    let want = "The lock was lost before the command was started: ";
    assert!(err.starts_with(want), "{err}");
    assert!(!file.exists());
    place.assert_clean();
}

// req: LOCK-001 (cli.md §6.5.6, `fixtures/cli/more/f3-signals.txt`; ruling M7-Q33)
#[test]
fn signals_reach_the_child() {
    let place = Place::new();
    let shutdown = |out: &str| out.contains("\nShutdown triggered, killing child\n");
    for (signal, name) in [
        (Signal::SIGINT, "INT"),
        (Signal::SIGTERM, "TERM"),
        (Signal::SIGHUP, "HUP"),
    ] {
        let script = format!(
            "trap 'exit 0' TERM; trap 'echo got {name}; exit 0' {name}; echo $$ > F/pid; while :; do sleep 0.1; done"
        );
        let (child, unsu, _, group) = place.started(&["-verbose", "w", &script]);
        kill(unsu, signal).unwrap();
        // The same signal and SIGTERM come at once, as with Consul.
        let (code, out, err) = ended(child);
        assert_eq!(code, Some(0));
        assert!(!err.contains("Error"), "{err}");
        assert!(
            shutdown(&out) && out.contains(&format!("\ngot {name}\n")),
            "{out}"
        );
        assert!(!is_there(group));
        place.assert_clean();
    }

    let deaf = "trap '' INT TERM; echo $$ > F/pid; while :; do echo >> F/log; sleep 0.1; done";
    for signals in [1, 2] {
        let (child, unsu, _, group) = place.started(&["-verbose", "w", deaf]);
        let began = SystemTime::now();
        for _ in 0..signals {
            kill(unsu, Signal::SIGINT).unwrap();
            std::thread::sleep(S);
        }
        let (code, out, err) = ended(child);
        let last = written(&place.file("log")).duration_since(began).unwrap();
        let took = began.elapsed().unwrap();
        // The second signal ends the 5 s, and after one there are no other 5 s. The child is stopped before
        // it is killed, so what a busy machine takes for the rest does not count.
        let is_right = if signals == 1 {
            took >= 9 * S / 2 && last < 9 * S
        } else {
            last < 9 * S / 2
        };
        assert!(is_right, "{signals}: {last:?}, {took:?}");
        assert_eq!(code, Some(0));
        assert!(
            shutdown(&out) && err.ends_with("Error running handler: signal: killed\n"),
            "{out}{err}"
        );
        assert!(!is_there(group));
        place.assert_clean();
    }

    // Nothing of the terminal stops it, or a renewal would be late.
    for args in [&["w"][..], &["-pass-stdin", "w"]] {
        let script = "echo $$ > F/pid; exec sleep 100";
        let (child, unsu, ..) = place.started(&[args, &[script]].concat());
        kill(unsu, Signal::SIGTSTP).unwrap();
        std::thread::sleep(S / 2);
        let state = fs::read_to_string(format!("/proc/{unsu}/stat")).unwrap();
        assert!(!state.contains(") T "), "{state}");
        kill(unsu, Signal::SIGTERM).unwrap();
        assert_eq!(ended(child).0, Some(0));
        place.assert_clean();
    }

    // Under `nohup`
    let file = place.file("pid");
    let _ = fs::remove_file(&file);
    let lock = place.lock(&["w", "echo $$ > F/pid; exec sleep 3"]);
    let mut cmd = Command::new("sh");
    cmd.args(["-c", "trap '' HUP; exec \"$0\" \"$@\""])
        .arg(lock.get_program())
        .args(lock.get_args())
        .env("CONSUL_HTTP_ADDR", &place.addr)
        .env_remove("SHELL")
        .stderr(Stdio::piped());
    let child = cmd.spawn().unwrap();
    wait_until("the child", BOUND, || file.exists());
    let unsu = Pid::from_raw(child.id().try_into().unwrap());
    kill(unsu, Signal::SIGHUP).unwrap();
    let began = Instant::now();
    assert_eq!(ended(child), (Some(0), String::new(), String::new()));
    assert!(began.elapsed() > S);
}

// req: LOCK-001 (cli.md §6.5.6; ruling M7-Q33)
#[test]
fn a_signal_ends_the_wait() {
    let place = Place::new();
    let args = ["w", "echo $$ > F/pid; exec sleep 100"];
    let (holder, unsu, ..) = place.started(&args);
    for signal in [Signal::SIGINT, Signal::SIGTERM, Signal::SIGHUP] {
        let child = place.lock(&["-verbose", "w", "touch F/ran"]);
        let child = { child }.spawn().unwrap();
        wait_until("its session", BOUND, || place.sessions().len() == 2);
        let waiting = Pid::from_raw(child.id().try_into().unwrap());
        // Ctrl-Z is not the end of it.
        kill(waiting, Signal::SIGTSTP).unwrap();
        std::thread::sleep(S / 2);
        assert_eq!(place.sessions().len(), 2);
        kill(waiting, signal).unwrap();
        let out = "Setting up lock at path: w/.lock\nAttempting lock acquisition\n\
                   Cleanup succeeded\n";
        let err = "Shutdown triggered during lock acquisition\n";
        assert_eq!(ended(child), (Some(0), out.to_owned(), err.to_owned()));
        assert_eq!(place.sessions().len(), 1);
        assert!(!place.file("ran").exists());
    }
    kill(unsu, Signal::SIGINT).unwrap();
    ended(holder);
    place.assert_clean();
}

// req: LOCK-001 (cli.md §6.5.2)
#[test]
fn an_agent_that_does_not_answer() {
    let place = Place::new();
    let agent = Pid::from_raw(place.agent.child.id().try_into().unwrap());
    // Held by a session without a TTL: `unsu lock` would lose the lock to an agent that hangs for so long.
    place.put("/v1/session/create");
    let id = place.sessions()[0]["ID"].as_str().unwrap().to_owned();
    // cli.md §6.5.1
    let flags = 3_304_740_253_564_472_344_u64;
    place.put(&format!("/v1/kv/w/.lock?acquire={id}&flags={flags}"));
    // The time until the agent has said who it is counts.
    kill(agent, Signal::SIGSTOP).unwrap();
    let began = Instant::now();
    let child = place.lock(&["-timeout=20s", "w", "true"]).spawn().unwrap();
    std::thread::sleep(18 * S);
    kill(agent, Signal::SIGCONT).unwrap();
    let (code, _, why) = ended(child);
    let took = began.elapsed();
    let err = "Shutdown triggered or timeout during lock acquisition\n";
    assert_eq!((code, &*why), (Some(1), err), "{took:?}");
    // Were it not counted, the end would come 20 s after the answer.
    assert!(took >= 39 * S / 2 && took < 38 * S, "{took:?}");
    // Nothing has been asked for yet, so there is nothing to give back.
    kill(agent, Signal::SIGSTOP).unwrap();
    let late = place.lock(&["-timeout=1s", "w", "true"]).spawn().unwrap();
    assert_eq!(ended(late), (Some(1), String::new(), err.to_owned()));
    let child = place.lock(&["w", "true"]).spawn().unwrap();
    std::thread::sleep(S);
    kill(
        Pid::from_raw(child.id().try_into().unwrap()),
        Signal::SIGINT,
    )
    .unwrap();
    let err = "Shutdown triggered during lock acquisition\n";
    assert_eq!(ended(child), (Some(0), String::new(), err.to_owned()));
    kill(agent, Signal::SIGCONT).unwrap();
    // The session cannot be ended: that is said, and it is no clean end.
    let child = place.lock(&["-verbose", "w", "true"]).spawn().unwrap();
    wait_until("its session", BOUND, || place.sessions().len() == 2);
    kill(agent, Signal::SIGSTOP).unwrap();
    kill(
        Pid::from_raw(child.id().try_into().unwrap()),
        Signal::SIGINT,
    )
    .unwrap();
    let (code, out, err) = ended(child);
    kill(agent, Signal::SIGCONT).unwrap();
    assert_eq!(code, Some(1), "{err}");
    assert!(!out.contains("Cleanup succeeded"), "{out}");
    assert!(err.contains(" may still be there: "), "{err}");
}

// req: LOCK-001: a signal is heard also while the guard starts, as on a disk that hangs.
#[test]
fn a_guard_that_does_not_start() {
    let place = Place::new();
    let was_caught = |signal| {
        let child = place.lock(&["w", "true"]).spawn().unwrap();
        let unsu = Pid::from_raw(child.id().try_into().unwrap());
        let guard = loop {
            if let Some(guard) = find_guard(unsu) {
                break guard;
            }
            // On a busy host it can be over before anybody has looked.
            if !is_there(unsu) {
                ended(child);
                return false;
            }
        };
        // It can be too late for that.
        let _ = kill(guard, Signal::SIGSTOP);
        std::thread::sleep(S);
        if !is_there(unsu) {
            ended(child);
            return false;
        }
        kill(unsu, signal).unwrap();
        let err = "Shutdown triggered during lock acquisition\n";
        let (code, out, said) = ended(child);
        let _ = kill(guard, Signal::SIGKILL);
        assert_eq!((code, out), (Some(0), String::new()));
        // On a busy host it may just be slow, and have run its command to the end.
        if said.is_empty() {
            return false;
        }
        assert_eq!(said, err);
        true
    };
    for signal in [Signal::SIGINT, Signal::SIGTERM] {
        assert!((0..100).any(|_| was_caught(signal)));
    }
}

// req: LOCK-001: a wait that gets nowhere is not silent.
#[test]
fn writes_that_nobody_answers() {
    let agent = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = agent.local_addr().unwrap().to_string();
    std::thread::spawn(move || {
        for mut io in agent.incoming().flatten() {
            let mut head = String::new();
            let mut lines = io::BufReader::new(&io);
            while !head.ends_with("\r\n\r\n") && lines.read_line(&mut head).unwrap_or(0) > 0 {}
            let (code, body) = if head.starts_with("GET /v1/kv/") {
                ("404 Not Found", "")
            } else if head.starts_with("PUT /v1/kv/") {
                continue;
            } else if head.starts_with("PUT /v1/session/create") {
                ("200 OK", r#"{"ID":"s"}"#)
            } else if head.starts_with("PUT /v1/session/renew") {
                ("200 OK", "[{}]")
            } else {
                ("200 OK", r#"{"Config":{"Datacenter":"dc1"}}"#)
            };
            let len = body.len();
            let head = "Connection: close\r\nX-Consul-Index: 1\r\nContent-Length: ";
            let _ = write!(io, "HTTP/1.1 {code}\r\n{head}{len}\r\n\r\n{body}");
        }
    });
    let place = Place::new();
    let mut lock = place.lock(&["-timeout=66s", "w", "true"]);
    let child = lock.env("CONSUL_HTTP_ADDR", addr).spawn().unwrap();
    let (code, _, err) = ended(child);
    let want = "[WARN] no answer to a write for a minute: unsu lock tries again until -timeout\n";
    assert_eq!(code, Some(1), "{err}");
    assert_eq!(err.matches(want).count(), 1, "{err}");
}

// req: LOCK-001, CLI-003
#[test]
fn why_there_is_no_lock() {
    let place = Place::new();
    let refused = |mut cmd: Command, want: &str| {
        let (code, out, err) = ended(cmd.spawn().unwrap());
        assert_eq!((code, &*out), (Some(1), ""), "{err}");
        assert!(err.starts_with(want), "{err}");
    };
    let mut cmd = place.lock(&[]);
    cmd.arg(OsStr::from_bytes(b"\xff")).arg("true");
    refused(cmd, "the prefix is no UTF-8 text\n");
    let cmd = place.lock(&["-n=2", "/", "true"]);
    refused(cmd, "Lock setup failed: missing prefix\n");
    let mut cmd = place.lock(&["w", "true"]);
    cmd.env("CONSUL_HTTP_ADDR", "127.0.0.1:1");
    refused(cmd, "Error querying Consul agent: ");
    // Without a guard there is no lock: some number of open files is too small for its pipes only.
    let guarded = (4..64).find_map(|files| {
        let lock = place.lock(&["w", "true"]);
        let out = Command::new("sh")
            .args(["-c", &format!("ulimit -n {files}; exec \"$0\" \"$@\"")])
            .arg(lock.get_program())
            .args(lock.get_args())
            .env("CONSUL_HTTP_ADDR", &place.addr)
            .env_remove("SHELL")
            .output()
            .unwrap();
        let err = String::from_utf8_lossy(&out.stderr).into_owned();
        err.starts_with("cannot start the guard of the child: ")
            .then_some((out.status.code(), err))
    });
    let err = "cannot start the guard of the child: too many open files\n";
    assert_eq!(guarded, Some((Some(1), err.to_owned())));
    let (holder, unsu, ..) = place.started(&["-n=2", "w", "echo $$ > F/pid; exec sleep 100"]);
    let cmd = place.lock(&["-n=3", "w", "true"]);
    refused(cmd, "Lock acquisition failed: ");
    kill(unsu, Signal::SIGINT).unwrap();
    ended(holder);
    place.assert_clean();
}

// req: LOCK-001 (ruling M7-Q15)
#[test]
fn a_closed_pipe_does_not_free_the_lock() {
    let place = Place::new();
    let mut child = place
        .lock(&["-verbose", "w", "sleep 2; test -e F/other || echo > F/done"])
        .spawn()
        .unwrap();
    drop(child.stdout.take());
    wait_until("its session", BOUND, || place.sessions().len() == 1);
    let other = place.lock(&["w", "echo > F/other"]).spawn();
    assert_eq!(child.wait().unwrap().code(), Some(141));
    assert_eq!(ended(other.unwrap()).0, Some(0));
    assert!(place.file("done").exists() && place.file("other").exists());
}

/// Commands that leave the group in which `unsu lock` starts them.
const LEAVERS: [&[&str]; 4] = [
    &["timeout 3600 sh -c 'echo $$ > F/pid; exec sleep 100'"],
    &["timeout 3600 sh -c 'echo $$ > F/pid; exec sleep 100'; true"],
    &[
        "-shell=false",
        "bash",
        "-c",
        "set -m; sh -c 'echo $$ > F/pid; exec sleep 100' & wait",
    ],
    &[
        "-shell=false",
        "timeout",
        "3600",
        "sh",
        "-c",
        "echo $$ > F/pid; exec sleep 100",
    ],
];

// req: LOCK-001 (ruling M7-Q33): `timeout` and `set -m` make process groups of their own.
#[test]
fn a_group_of_its_own_does_not_save_a_command() {
    let place = Place::new();
    let mut n = 0;
    for command in LEAVERS {
        for how in ["loss", "TERM", "KILL"] {
            for flags in [&[][..], &["-pass-stdin"]] {
                n += 1;
                let prefix = format!("g{n}");
                let (options, words) = command.split_at(usize::from(command.len() > 1));
                let args = [flags, options, &[&*prefix], words].concat();
                let (child, unsu, pid, _) = place.started(&args);
                match how {
                    "loss" => place.lose_at(&prefix),
                    "TERM" => kill(unsu, Signal::SIGTERM).unwrap(),
                    _ => {
                        std::thread::sleep(TOLD);
                        kill(unsu, Signal::SIGKILL).unwrap();
                    }
                }
                wait_until(&format!("the end of {args:?} by {how}"), 4 * S, || {
                    !is_there(pid)
                });
                let (code, _, err) = ended(child);
                assert_eq!(code, (how != "KILL").then_some(0), "{args:?} {how}");
                assert_eq!(
                    err.contains("so the command was ended"),
                    how == "loss",
                    "{err}"
                );
            }
        }
    }
}

/// Processes that make a look through /proc last longer.
struct Crowd(Vec<Child>);

impl Crowd {
    fn new() -> Self {
        let sleep = |_| {
            Command::new("sleep")
                .arg("1000")
                .stdin(Stdio::null())
                .spawn()
                .unwrap()
        };
        Self((0..400).map(sleep).collect())
    }
}

impl Drop for Crowd {
    fn drop(&mut self) {
        for child in &mut self.0 {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

// req: LOCK-001: a signal that ends the shell must not orphan what it has started a moment before.
#[test]
fn one_that_starts_while_the_others_end_is_found() {
    let place = Place::new();
    let _crowd = Crowd::new();
    // Short, so that there is always one that has just begun. Without the shell it stays.
    let text = "echo >> \"$1\"\nsleep 0.02\nkill -0 $2 || { sleep 0.5; echo > \"$1.late\"; }\n";
    fs::write(place.file("work"), text).unwrap();
    let round = |n: usize| {
        let (prefix, log) = (format!("r{n}"), place.file(&format!("log{n}")));
        let (stdin, timeout) = [("true", ""), ("false", "timeout 60 ")][n % 2];
        let how = ["loss", "TERM", "KILL"][n / 2 % 3];
        let script = format!("while :; do {timeout}sh F/work F/log{n} $$; done");
        let mut child = place
            .lock(&[
                "-verbose",
                &format!("-pass-stdin={stdin}"),
                &prefix,
                &script,
            ])
            .spawn()
            .unwrap();
        let unsu = Pid::from_raw(child.id().try_into().unwrap());
        let began = Instant::now();
        while !log.exists() {
            if began.elapsed() > BOUND || child.try_wait().unwrap().is_some() {
                let _ = kill(unsu, Signal::SIGKILL);
                panic!("no work: {:?}", ended(child));
            }
            std::thread::sleep(S / 50);
        }
        let guard = guard_of(unsu);
        std::thread::sleep(TOLD);
        match how {
            "loss" => place.lose_at(&prefix),
            "TERM" => kill(unsu, Signal::SIGTERM).unwrap(),
            _ => kill(unsu, Signal::SIGKILL).unwrap(),
        }
        child.wait().unwrap();
        wait_until("the end of the guard", BOUND, || !is_there(guard));
        std::thread::sleep(S);
        let late = place.file(&format!("log{n}.late"));
        late.exists().then(|| format!("{how} {timeout}"))
    };
    let next = std::sync::atomic::AtomicUsize::new(0);
    let some = || {
        let next = || next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        std::iter::repeat_with(next)
            .take_while(|n| *n < 120)
            .filter_map(round)
            .collect::<Vec<_>>()
    };
    let went_on: Vec<_> = std::thread::scope(|scope| {
        let threads: Vec<_> = (0..8).map(|_| scope.spawn(some)).collect();
        threads
            .into_iter()
            .flat_map(|t| t.join().unwrap())
            .collect()
    });
    assert_eq!(went_on, Vec::<String>::new());
}

/// Ends `unsu lock` by `signal`, `after` a moment, while `many` start one program after the other, as a shell
/// does, and block their signals for `blocked` seconds at each start. Gives those that went on.
fn went_on(
    place: &Place,
    signal: Signal,
    many: u32,
    blocked: &str,
    after: Duration,
) -> Vec<String> {
    let name = format!("{signal}{many}.{}", after.as_millis());
    let text = "echo >> \"$1\"\nsleep 0.02\nkill -0 $2 || { sleep 0.5; echo > \"$1.late\"; }\n";
    fs::write(place.file(&format!("{name}.work")), text).unwrap();
    let text = "use POSIX; my ($work, $log, $blocked) = @ARGV;
                my $term = POSIX::SigSet->new(SIGTERM); my $id = $$;
                while (1) {
                    sigprocmask(SIG_BLOCK, $term); select(undef, undef, undef, $blocked);
                    my $new = fork; sigprocmask(SIG_UNBLOCK, $term);
                    exec 'timeout', '60', 'sh', $work, $log, $id if !$new;
                    waitpid($new, 0);
                }";
    fs::write(place.file(&format!("{name}.starter")), text).unwrap();
    let script = format!(
        "for i in $(seq {many}); do perl F/{name}.starter F/{name}.work F/{name}.$i {blocked} & done; wait"
    );
    let mut child = place.lock(&[&name, &script]).spawn().unwrap();
    let logs = |end: &str| {
        let name = |i: u32| format!("{name}.{i}{end}");
        let names = (1..=many).map(name);
        names.filter(|n| place.file(n).exists()).collect::<Vec<_>>()
    };
    wait_until("the work", BOUND, || logs("").len() == many as usize);
    let unsu = Pid::from_raw(child.id().try_into().unwrap());
    let guard = guard_of(unsu);
    std::thread::sleep(TOLD + after);
    kill(unsu, signal).unwrap();
    child.wait().unwrap();
    wait_until("the end of the guard", BOUND, || !is_there(guard));
    std::thread::sleep(S);
    logs(".late")
}

// req: LOCK-001: a shell blocks its signals while it starts a program, so SIGTERM ends it only after that.
#[test]
fn one_that_blocks_its_signals_while_it_starts_another_leaves_none() {
    let place = Place::new();
    // Each round at another moment. SIGKILL: the guard ends them.
    let some = |signal| {
        let round = |n| went_on(&place, signal, 1, "0.1", n * S / 50);
        (0..8).flat_map(round).collect::<Vec<_>>()
    };
    let went_on = std::thread::scope(|scope| {
        let by_guard = scope.spawn(|| some(Signal::SIGKILL));
        (some(Signal::SIGTERM), by_guard.join().unwrap())
    });
    assert_eq!(went_on, (vec![], vec![]));
}

// req: LOCK-001: to let one finish its start must not let the others begin the next one.
#[test]
fn many_that_start_others_leave_none() {
    let place = Place::new();
    let round = |n| went_on(&place, Signal::SIGTERM, 20, "0.005", n * S / 100);
    assert_eq!((0..3).flat_map(round).collect::<Vec<_>>(), [""; 0]);
}

// req: LOCK-001: one that blocks SIGTERM for good takes nothing from the time of grace of the others.
#[test]
fn a_command_that_blocks_sigterm_delays_no_other() {
    let place = Place::new();
    let script = "sh -c 'trap \"sleep 2; echo > F/done; exit\" TERM; echo $$ > F/pid; while :; do sleep 0.1; done' & \
                  exec env --block-signal=TERM sleep 1000";
    let (child, unsu, ..) = place.started(&["w", script]);
    std::thread::sleep(TOLD);
    let began = Instant::now();
    kill(unsu, Signal::SIGTERM).unwrap();
    assert_eq!(ended(child).0, Some(0));
    assert!(began.elapsed() >= 9 * S / 2, "{:?}", began.elapsed());
    assert!(place.file("done").exists());
}

// req: LOCK-001: what comes after the first signal ends too, and one that hears no SIGTERM.
#[test]
fn a_deaf_command_in_a_group_of_its_own_is_killed() {
    let place = Place::new();
    let script = "trap 'timeout 3600 sh -c \"trap : TERM; echo \\$\\$ > F/late; while :; do sleep 0.1; done\" & wait; wait' TERM; \
                  echo $$ > F/pid; while :; do sleep 0.1; done";
    let (child, unsu, ..) = place.started(&["w", script]);
    let began = Instant::now();
    kill(unsu, Signal::SIGTERM).unwrap();
    assert_eq!(ended(child).0, Some(0));
    assert!(began.elapsed() >= 9 * S / 2, "{:?}", began.elapsed());
    let late = fs::read_to_string(place.file("late")).unwrap();
    let late = Pid::from_raw(late.trim().parse().unwrap());
    assert!(!is_there(late));
    // The first process is gone, and `unsu lock` too, in the time of grace.
    let script = "timeout 3600 sh -c 'trap : TERM; echo $$ > F/pid; while :; do sleep 0.1; done'";
    let (mut child, unsu, pid, _) = place.started(&["w2", script]);
    kill(unsu, Signal::SIGTERM).unwrap();
    std::thread::sleep(S);
    assert!(is_there(pid));
    kill(unsu, Signal::SIGKILL).unwrap();
    child.wait().unwrap();
    wait_until("the end of the child", BOUND, || !is_there(pid));
}

// req: LOCK-001: what a process has left behind in its group is found by the group.
#[test]
fn one_whose_parent_has_ended_is_killed() {
    let place = Place::new();
    let late = place.file("late.sh");
    fs::write(
        &late,
        "trap '' TERM\necho $$ > \"$0.pid\"\nwhile :; do sleep 0.1; done\n",
    )
    .unwrap();
    let work = place.file("work.sh");
    let text = "trap 'trap \"\" TERM; sh \"$1\" & exit' TERM\necho $$ > \"$2\"\nwhile :; do sleep 0.1; done\n";
    fs::write(&work, text).unwrap();
    let args = [
        "-shell=false",
        "w",
        "timeout",
        "3600",
        "sh",
        "F/work.sh",
        "F/late.sh",
        "F/pid",
    ];
    let (child, unsu, ..) = place.started(&args);
    kill(unsu, Signal::SIGTERM).unwrap();
    assert_eq!(ended(child).0, Some(0));
    let late = fs::read_to_string(place.file("late.sh.pid")).unwrap();
    let late = Pid::from_raw(late.trim().parse().unwrap());
    assert!(!is_there(late));
}

// req: LOCK-001: as with `sudo`. Nobody else may come in while such a command works, but by a second
// signal.
#[test]
fn a_command_of_another_user_keeps_the_lock() {
    use std::os::unix::fs::{MetadataExt as _, PermissionsExt as _};

    // To give the command to somebody else. CI is root, `./dev` only with `PRIVILEGED=1`.
    if fs::metadata("/proc/self").unwrap().uid() != 0 {
        println!("skipped: this test needs root");
        return;
    }
    let place = Place::new();
    fs::set_permissions(place.dir.path(), fs::Permissions::from_mode(0o777)).unwrap();
    // The other way round than `sudo`, as only root can write the coverage: root that may not signal others.
    let script = "echo $$ > F/pid; exec sleep 1000";
    let start = || {
        let _ = fs::remove_file(place.file("pid"));
        let args = [
            "-shell=false",
            "w",
            "setpriv",
            "--reuid=1000",
            "sh",
            "-c",
            script,
        ];
        let lock = place.lock(&args);
        let mut child = Command::new("setpriv");
        child
            .arg("--bounding-set=-kill")
            .arg(lock.get_program())
            .args(lock.get_args())
            .env("CONSUL_HTTP_ADDR", &place.addr)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        let child = child.spawn().unwrap();
        wait_until("the command", BOUND, || {
            fs::read_to_string(place.file("pid")).is_ok_and(|t| t.ends_with('\n'))
        });
        let id = fs::read_to_string(place.file("pid")).unwrap();
        let unsu = Pid::from_raw(child.id().try_into().unwrap());
        (child, unsu, Pid::from_raw(id.trim().parse().unwrap()))
    };
    let still = |pid| format!("the command could not be ended: still running: {pid}");
    let kept = "The lock is kept until they end; a second signal gives it up\n";

    let (mut child, unsu, pid) = start();
    kill(unsu, Signal::SIGTERM).unwrap();
    // Longer than the session lives if nobody renews it.
    std::thread::sleep(40 * S);
    assert_eq!(child.try_wait().unwrap(), None);
    let other = place.lock(&["-timeout=1s", "w", "true"]).spawn().unwrap();
    assert_eq!(ended(other).0, Some(1));
    kill(pid, Signal::SIGKILL).unwrap();
    let err = format!(
        "{}. {kept}Error running handler: signal: killed\n",
        still(pid)
    );
    assert_eq!(ended(child), (Some(0), String::new(), err));
    place.assert_clean();

    let (mut child, unsu, pid) = start();
    kill(unsu, Signal::SIGTERM).unwrap();
    std::thread::sleep(8 * S);
    kill(unsu, Signal::SIGTERM).unwrap();
    child.wait().unwrap();
    // It holds the pipes too.
    assert_eq!(kill(pid, Signal::SIGKILL), Ok(()));
    let err = format!("{0}. {kept}{0}\n", still(pid));
    assert_eq!(ended(child), (Some(1), String::new(), err));
    place.assert_clean();

    let (mut child, _, pid) = start();
    place.lose();
    child.wait().unwrap();
    assert_eq!(kill(pid, Signal::SIGKILL), Ok(()));
    let err = format!("The lock was lost, but {}\n", still(pid));
    assert_eq!(ended(child), (Some(1), String::new(), err));
}

// req: LOCK-001 (ruling M7-Q33): the script that calls `unsu lock` is in the same group.
#[test]
fn the_caller_goes_on() {
    let place = Place::new();
    for signal in [Signal::SIGTERM, Signal::SIGKILL] {
        let _ = fs::remove_file(place.file("pid"));
        let lock = place.lock(&["-pass-stdin", "w", "echo $$ > F/pid; exec sleep 100"]);
        let mut caller = Command::new("sh");
        caller.args(["-c", "\"$0\" \"$@\" & echo $!; wait $!; sleep 1; echo on"]);
        caller.arg(lock.get_program()).args(lock.get_args());
        caller
            .env("CONSUL_HTTP_ADDR", &place.addr)
            .env_remove("SHELL");
        caller.stdout(Stdio::piped()).process_group(0);
        let mut caller = caller.spawn().unwrap();
        let mut out = io::BufReader::new(caller.stdout.take().unwrap());
        let mut line = String::new();
        out.read_line(&mut line).unwrap();
        wait_until("the child", BOUND, || {
            fs::read_to_string(place.file("pid")).is_ok_and(|t| t.ends_with('\n'))
        });
        std::thread::sleep(TOLD);
        kill(Pid::from_raw(line.trim().parse().unwrap()), signal).unwrap();
        let mut rest = String::new();
        out.read_to_string(&mut rest).unwrap();
        assert_eq!(rest, "on\n");
        assert_eq!(caller.wait().unwrap().code(), Some(0));
    }
}

/// The guard that `unsu` has started.
fn guard_of(unsu: Pid) -> Pid {
    find_guard(unsu).expect("a guard by its name")
}

fn find_guard(unsu: Pid) -> Option<Pid> {
    let ids = fs::read_to_string(format!("/proc/{unsu}/task/{unsu}/children")).unwrap();
    let mut ids = ids.split_whitespace().map(|id| id.parse().unwrap());
    let is_guard = |id: &i32| {
        let line = fs::read(format!("/proc/{id}/cmdline")).unwrap_or_default();
        line == b"unsu\0lock-guard\0"
    };
    ids.find(is_guard).map(Pid::from_raw)
}

// req: LOCK-001: without a guard nobody would end the command if `unsu lock` is killed.
#[test]
fn no_command_without_a_guard() {
    let place = Place::new();
    let (holder, holding, ..) = place.started(&["w", "echo $$ > F/pid; exec sleep 100"]);
    let child = place.lock(&["w", "touch F/ran"]).spawn().unwrap();
    wait_until("its session", BOUND, || place.sessions().len() == 2);
    kill(
        guard_of(Pid::from_raw(child.id().try_into().unwrap())),
        Signal::SIGKILL,
    )
    .unwrap();
    kill(holding, Signal::SIGTERM).unwrap();
    ended(holder);
    let err = "the guard of the child has ended, so the command was not started\n";
    assert_eq!(ended(child), (Some(1), String::new(), err.to_owned()));
    assert!(!place.file("ran").exists());
    place.assert_clean();
}

// req: LOCK-001: the ID of a child that has ended can be that of a stranger.
#[test]
fn the_guard_goes_before_anything_is_written() {
    let place = Place::new();
    let (reader, mut pipe) = io::pipe().unwrap();
    let mut lock = place.lock(&["-verbose", "w", "echo $$ > F/pid; sleep 1"]);
    let _ = fs::remove_file(place.file("pid"));
    let mut child = lock.stdout(pipe.try_clone().unwrap()).spawn().unwrap();
    let unsu = Pid::from_raw(child.id().try_into().unwrap());
    wait_until("the child", BOUND, || place.file("pid").exists());
    let guard = guard_of(unsu);
    // Nobody reads: the next line of `unsu lock` does not get through.
    let full = std::thread::spawn(move || pipe.write_all(&vec![b'x'; 1 << 20]));
    wait_until("the end of the guard", BOUND, || !is_there(guard));
    kill(unsu, Signal::SIGKILL).unwrap();
    child.wait().unwrap();
    drop(reader);
    assert!(full.join().unwrap().is_err());
}

// req: LOCK-001 (cli.md §6.5.7)
#[test]
fn a_caller_that_ignores_sigchld() {
    let place = Place::new();
    for (args, code) in [
        (&["w", "true"][..], 0),
        (&["-child-exit-code", "w", "exit 3"], 2),
    ] {
        let lock = place.lock(args);
        // A shell cannot ignore it for its children.
        let out = Command::new("python3")
            .args(["-Ic", "import os, signal, sys; signal.signal(signal.SIGCHLD, signal.SIG_IGN); os.execv(sys.argv[1], sys.argv[1:])"])
            .arg(lock.get_program())
            .args(lock.get_args())
            .env("CONSUL_HTTP_ADDR", &place.addr)
            .env_remove("SHELL")
            .output()
            .unwrap();
        let err = String::from_utf8(out.stderr).unwrap();
        assert_eq!(out.status.code(), Some(code), "{err}");
    }
}

// req: LOCK-001 (ruling M7-Q33): one that asks at the terminal is not of its group, and is stopped.
#[test]
fn a_command_that_asks_at_the_terminal() {
    let place = Place::new();
    let in_terminal = |args: &str| {
        let unsu = assert_cmd::cargo::cargo_bin("unsu");
        let line = format!("{} lock {args}; echo code $?", unsu.display());
        let out = Command::new("script")
            .args(["-qec", &line, "/dev/null"])
            .env("CONSUL_HTTP_ADDR", &place.addr)
            .env("SHELL", "/bin/sh")
            .stdin(Stdio::null())
            .output()
            .unwrap();
        String::from_utf8(out.stdout).unwrap().replace('\r', "")
    };
    let asked = "the command was ended: it asked for something at the terminal, which needs -pass-stdin\ncode 1\n";
    assert_eq!(in_terminal("w 'stty -echo </dev/tty'"), asked);
    // SIGTERM is enough, though the kernel has stopped it.
    let out = in_terminal("-verbose w 'stty -echo </dev/tty; sleep 100'");
    assert!(
        out.contains("\nChild terminated\n") && out.ends_with(asked),
        "{out}"
    );
    place.assert_clean();
    assert_eq!(
        in_terminal("-pass-stdin w 'stty -echo </dev/tty; echo ok'"),
        "ok\ncode 0\n"
    );
}

// req: LOCK-001: a guard ends its group, so it does not run in that of its caller.
#[test]
fn a_guard_does_not_end_a_script() {
    let out = Command::new("sh")
        .args(["-c", "\"$0\" lock-guard </dev/null; echo $?"])
        .arg(assert_cmd::cargo::cargo_bin("unsu"))
        .output()
        .unwrap();
    assert_eq!(out.stdout, b"1\n");
    assert_eq!(out.stderr, b"this command is a part of `unsu lock`\n");
}

// req: LOCK-001: nobody renews the lock then, so nobody may work under it.
#[test]
fn the_child_ends_with_an_unsu_that_is_killed() {
    let place = Place::new();
    let deaf = "(trap '' TERM; while :; do sleep 0.1; done) & \
                trap 'echo >> F/terms' TERM; echo $$ > F/pid; \
                while :; do echo >> F/log; sleep 0.1; done";
    let soft = "sleep 100 & echo $$ > F/pid; sleep 100; true";
    // How often the child was asked to end: once for each time of grace.
    let terms = || fs::read_to_string(place.file("terms")).map_or(0, |t| t.len());
    // SIGTERM first, and 5 s for its work.
    for (prefix, script, least, asked) in
        [("w0", soft, Duration::ZERO, 0), ("w1", deaf, 9 * S / 2, 1)]
    {
        let (mut child, unsu, _, group) = place.started(&[prefix, script]);
        kill(unsu, Signal::SIGKILL).unwrap();
        let began = Instant::now();
        assert_eq!(child.wait().unwrap().signal(), Some(9));
        wait_until("the end of the child", BOUND, || !is_there(group));
        assert!(began.elapsed() >= least, "{:?}", began.elapsed());
        assert_eq!(terms(), asked);
    }
    // Killed in the time of grace: there is no second one.
    let (mut child, unsu, _, group) = place.started(&["w", deaf]);
    kill(unsu, Signal::SIGTERM).unwrap();
    wait_until("the signal", BOUND, || terms() == 2);
    kill(unsu, Signal::SIGKILL).unwrap();
    let killed = SystemTime::now();
    assert_eq!(child.wait().unwrap().signal(), Some(9));
    wait_until("the end of the child", BOUND, || !is_there(group));
    assert_eq!(terms(), 2);
    // Nor a silent one. The guard stops the child before it kills it. The last sign can be from before.
    let last = written(&place.file("log")).duration_since(killed);
    let last = last.unwrap_or_default();
    assert!(last < 9 * S / 2, "{last:?}");
    // With standard input the signals can reach the child only.
    let script = "echo $$ > F/pid; exec sleep 100";
    let (mut child, unsu, pid, _) = place.started(&["-pass-stdin", "w4", script]);
    kill(unsu, Signal::SIGKILL).unwrap();
    child.wait().unwrap();
    wait_until("the end of the child", BOUND, || !is_there(pid));
    let script = "trap 'echo >> F/terms' TERM; echo $$ > F/pid; while :; do sleep 0.1; done";
    let (mut child, unsu, pid, _) = place.started(&["-pass-stdin", "w5", script]);
    kill(unsu, Signal::SIGKILL).unwrap();
    child.wait().unwrap();
    wait_until("the end of the child", BOUND, || !is_there(pid));
    assert_eq!(terms(), 3);
    let (mut child, unsu, pid, _) = place.started(&["-pass-stdin", "w6", script]);
    kill(unsu, Signal::SIGTERM).unwrap();
    wait_until("the signal", BOUND, || terms() == 4);
    kill(unsu, Signal::SIGKILL).unwrap();
    assert_eq!(child.wait().unwrap().signal(), Some(9));
    wait_until("the end of the child", BOUND, || !is_there(pid));
    assert_eq!(terms(), 4);
}
