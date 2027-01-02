//! `consul exec` of real agents (EXEC-001, `events.md` §4).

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
use std::io::{BufRead as _, BufReader, Read as _, Write as _};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::Duration;

use agent::{Agent, BOUND, runs, wait_until};
use kiyome_xtask::fixtures::{HttpTransport, Transport as _};
use nix::sys::signal::{Signal, kill};
use nix::unistd::Pid;
use serde_json::{Value, json};

/// It stands in every command here, and in no log.
const MARK: &str = "unsu-test-secret";

fn send(agent: &Agent, method: &str, path: &str, body: &str) -> (u16, String) {
    let url = format!("http://{}{path}", agent.http_addr());
    let body = (!body.is_empty()).then_some(body.as_bytes());
    let answer = HttpTransport::default().send(method, &url, &BTreeMap::new(), body);
    let answer = answer.unwrap();
    (answer.status, String::from_utf8(answer.body).unwrap())
}

/// The server s1, where it is off, and the clients c1, where it is on, and c2, whose file says that it is off.
fn cluster(dir: &Path) -> [Agent; 3] {
    let args = ["-dev", "-node=s1", "-log-level=debug"];
    let server = Agent::start(&args, dir);
    let join = format!("-retry-join=127.0.0.1:{}", server.ports[1]);
    let client = |name: &str, off: bool| {
        let file = dir.join(format!("{name}.json"));
        fs::write(&file, json!({ "disable_remote_exec": off }).to_string()).unwrap();
        let args = [
            format!("-node={name}"),
            format!("-data-dir={}", dir.join(name).display()),
            format!("-config-file={}", file.display()),
            "-retry-interval=1s".to_owned(),
            "-log-level=debug".to_owned(),
            join.clone(),
        ];
        let agent = Agent::start(&args.each_ref().map(String::as_str), dir);
        wait_until("the client to have a server", BOUND, || {
            let path = format!("/v1/health/node/{name}");
            send(&agent, "GET", &path, "").1.contains("serfHealth")
        });
        agent
    };
    let clients = (client("c1", false), client("c2", true));
    [server, clients.0, clients.1]
}

/// Only so their coverage is written.
fn end(agents: [Agent; 3]) {
    for mut agent in agents.into_iter().rev() {
        agent.signal(Signal::SIGINT);
        agent.ended();
    }
}

/// Does by hand what the CLI does (`events.md` §4.1); the session.
fn exec(agent: &Agent, line: &str) -> String {
    let session = json!({ "Name": "Remote Exec", "Behavior": "delete", "TTL": "60s" });
    let (status, text) = send(agent, "PUT", "/v1/session/create", &session.to_string());
    assert_eq!(status, 200, "{text}");
    let made: Value = serde_json::from_str(&text).unwrap();
    let id = made["ID"].as_str().unwrap().to_owned();
    let job = json!({ "Command": format!("{line} # {MARK}"), "Wait": 200_000_000 });
    let path = format!("/v1/kv/_rexec/{id}/job?acquire={id}");
    assert_eq!(send(agent, "PUT", &path, &job.to_string()).1.trim(), "true");
    let event = json!({ "Prefix": "_rexec", "Session": id }).to_string();
    assert_eq!(send(agent, "PUT", "/v1/event/fire/_rexec", &event).0, 200);
    id
}

fn value(agent: &Agent, session: &str, key: &str) -> String {
    let path = format!("/v1/kv/_rexec/{session}/{key}?raw");
    send(agent, "GET", &path, "").1
}

// req: EXEC-001, SEC-004 (rulings M14-Q7, Q8 and Q12)
#[test]
fn a_command_runs_where_it_is_allowed_and_ends_with_its_session() {
    let tmp = tempfile::tempdir().unwrap();
    let all = cluster(tmp.path());
    let [server, c1, c2] = &all;
    assert!(c1.has("disable_remote_exec is false"), "{}", c1.log());

    let id = exec(server, "echo out; echo err >&2; exit 3");
    wait_until("the exit code", BOUND, || value(c1, &id, "c1/exit") == "3");
    // How it is cut is a matter of time; what is not there is empty.
    let out = (0..32).map(|n| value(c1, &id, &format!("c1/out/{n:05x}")));
    assert_eq!(out.collect::<String>(), "out\nerr\n");
    for off in [server, c2] {
        let line = "ignoring remote exec event, disabled.";
        wait_until(line, BOUND, || off.has(line));
    }
    let keys = send(server, "GET", &format!("/v1/kv/_rexec/{id}/?keys"), "").1;
    assert!(keys.contains("c1/ack"), "{keys}");
    assert!(!keys.contains("c2/") && !keys.contains("s1/"), "{keys}");
    let begin = format!("session=\"{id}\" event_id=");
    assert!(c1.has(&begin) && c1.has("asked_by=\"s1\""), "{}", c1.log());
    let end_of = |id: &str, how: &str| format!("remote exec ended session=\"{id}\" {how}");
    wait_until("its end", BOUND, || c1.has(&end_of(&id, "code=3")));

    // The one who asked is gone.
    let pid = tmp.path().join("pid");
    let id = exec(server, &format!("echo $$ >{}; sleep 600", pid.display()));
    let read = || fs::read_to_string(&pid).unwrap_or_default();
    wait_until("the command", BOUND, || read().ends_with('\n'));
    let (status, _) = send(server, "PUT", &format!("/v1/session/destroy/{id}"), "");
    assert_eq!(status, 200);
    wait_until("its end", BOUND, || !runs(read().trim()));
    let gone = end_of(&id, "why=\"its session is gone\"");
    wait_until("the trace", BOUND, || c1.has(&gone));

    // The agent stops.
    fs::remove_file(&pid).unwrap();
    let id = exec(
        server,
        &format!(
            "trap '' TERM; echo $$ >{}; sleep 600; sleep 600",
            pid.display()
        ),
    );
    wait_until("the command", BOUND, || read().ends_with('\n'));
    c1.signal(Signal::SIGINT);
    wait_until("its end", Duration::from_secs(10), || !runs(read().trim()));
    let stops = end_of(&id, "why=\"the agent stops\"");
    wait_until("the trace", BOUND, || c1.has(&stops));
    for agent in &all {
        assert!(!agent.log().contains(MARK), "{}", agent.log());
    }
    end(all);
}

/// An agent of `-dev` with the name `node` that runs commands, if `on`.
fn alone(dir: &Path, node: &str, on: bool) -> Agent {
    let file = dir.join("exec.json");
    fs::write(&file, json!({ "disable_remote_exec": !on }).to_string()).unwrap();
    let args = [
        "-dev".to_owned(),
        format!("-node={node}"),
        format!("-config-file={}", file.display()),
        "-log-level=debug".to_owned(),
    ];
    let agent = Agent::start(&args.each_ref().map(String::as_str), dir);
    wait_until("the health of the server", BOUND, || {
        let health = send(&agent, "GET", &format!("/v1/health/node/{node}"), "");
        health.1.contains("serfHealth")
    });
    agent
}

fn stop(mut agent: Agent) {
    agent.signal(Signal::SIGINT);
    agent.ended();
}

/// `unsu exec ARGS`, asking `agent`.
fn unsu(agent: &Agent, args: &[&str]) -> Command {
    let mut cmd = Command::new(assert_cmd::cargo::cargo_bin("unsu"));
    cmd.env("CONSUL_HTTP_ADDR", agent.http_addr())
        .arg("exec")
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    cmd
}

fn masked(text: &str) -> String {
    let id = regex::Regex::new("[0-9a-f]{8}-[0-9a-f-]{27}").unwrap();
    let time = regex::Regex::new(r"in [0-9]+\.[0-9]{2} seconds").unwrap();
    let text = id.replace_all(text, "<id>");
    time.replace_all(&text, "in <n> seconds").into_owned()
}

/// Nothing is left of a command.
fn is_clean(agent: &Agent) -> bool {
    send(agent, "GET", "/v1/session/list", "").1.trim() == "[]"
        && send(agent, "GET", "/v1/kv/_rexec?keys", "").0 == 404
}

// req: EXEC-001, CLI-001, CLI-002, CLI-003 (`events.md` §4.3, ruling M14-Q10)
#[test]
fn the_command_says_what_consul_says() {
    let script = "#!/bin/sh\necho from a script\n";
    let tmp = tempfile::tempdir().unwrap();
    let on = alone(tmp.path(), "server-1", true);
    let verbose = ["-verbose", "-node=server-1", "-wait=2s", "echo", "hello"];
    let fails = [
        "-node=server-1",
        "-wait=2s",
        "echo out; echo err >&2; exit 3",
    ];
    let no_shell = ["-node=server-1", "-wait=2s", "-shell=false", "echo", "a  b"];
    let none = "no node took part: exec is off on agents by default (disable_remote_exec), or the filters match \
                none\n";
    let run = |agent: &Agent, rows: &[(&str, &[&str], &str)]| {
        let started: Vec<_> = rows
            .iter()
            .map(|(_, args, _)| {
                let mut child = unsu(agent, args).stdin(Stdio::piped()).spawn().unwrap();
                let mut stdin = child.stdin.take().unwrap();
                // One that reads nothing may have ended.
                let _ = stdin.write_all(script.as_bytes());
                child
            })
            .collect();
        for ((case, _, err), child) in rows.iter().zip(started) {
            let out = child.wait_with_output().unwrap();
            let golden = |what: &str| {
                let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../../fixtures/cli/agent");
                fs::read_to_string(format!("{dir}/{case}.{what}")).unwrap()
            };
            let text = |bytes| masked(&String::from_utf8(bytes).unwrap());
            assert_eq!(text(out.stderr), *err, "{case}");
            assert_eq!(text(out.stdout), golden("stdout"), "{case}");
            let code = out.status.code().unwrap().to_string();
            assert_eq!(code, golden("code").trim(), "{case}");
        }
        wait_until("nothing to be left", BOUND, || is_clean(agent));
    };
    let hello = ["-node=server-1", "-wait=2s", "echo", "hello"];
    let stdin = ["-node=server-1", "-wait=2s", "-"];
    run(
        &on,
        &[
            ("exec", &hello, ""),
            ("exec-fails", &fails, ""),
            ("exec-no-shell", &no_shell, ""),
        ],
    );
    run(
        &on,
        &[
            ("exec-stdin", &stdin, ""),
            ("exec-verbose", &verbose, ""),
            ("exec-off", &["-wait=1s", "-node=^nobody$", "uptime"], none),
        ],
    );
    stop(on);
    let tmp = tempfile::tempdir().unwrap();
    let off = alone(tmp.path(), "server-1", false);
    run(
        &off,
        &[
            ("exec-off", &["-wait=1s", "uptime"], none),
            (
                "exec-off-verbose",
                &["-verbose", "-wait=1s", "uptime"],
                none,
            ),
        ],
    );
    stop(off);
}

type Said = Vec<(&'static str, &'static str)>;

/// A command of which the test plays the nodes.
struct Played<'a> {
    agent: &'a Agent,
    child: Child,
    out: BufReader<std::process::ChildStdout>,
    id: String,
}

impl<'a> Played<'a> {
    fn start(agent: &'a Agent, args: &[&str]) -> Self {
        let args = [&["-verbose", "-node=^nobody$"], args, &["hostname"]].concat();
        Self::of(agent, unsu(agent, &args))
    }

    fn of(agent: &'a Agent, mut cmd: Command) -> Self {
        let mut child = cmd.spawn().unwrap();
        let mut out = BufReader::new(child.stdout.take().unwrap());
        let mut line = String::new();
        out.read_line(&mut line).unwrap();
        let id = line.trim().rsplit(' ').next().unwrap().to_owned();
        let mut played = Self {
            agent,
            child,
            out,
            id,
        };
        played.until("Fired remote execution event");
        played
    }

    fn until(&mut self, text: &str) {
        let mut line = String::new();
        while !line.starts_with(text) {
            line.clear();
            let n = self.out.read_line(&mut line).unwrap();
            assert!(n > 0, "it has ended before {text}");
        }
    }

    fn says(&self, key: &str, value: &str) {
        let id = &self.id;
        let path = format!("/v1/kv/_rexec/{id}/{key}?acquire={id}");
        // An empty value, too.
        let url = format!("http://{}{path}", self.agent.http_addr());
        let put =
            HttpTransport::default().send("PUT", &url, &BTreeMap::new(), Some(value.as_bytes()));
        assert_eq!(put.unwrap().body.trim_ascii(), b"true");
        thread::sleep(Duration::from_millis(100));
    }

    fn end(mut self) -> (Option<i32>, String, String) {
        let (mut out, mut err) = (String::new(), String::new());
        self.out.read_to_string(&mut out).unwrap();
        let mut from = self.child.stderr.take().unwrap();
        from.read_to_string(&mut err).unwrap();
        (self.child.wait().unwrap().code(), masked(&out), err)
    }
}

// req: EXEC-001, CLI-002, CLI-003 (`events.md` §4.6)
#[test]
#[expect(clippy::too_many_lines, reason = "a table")]
fn the_table_of_answers() {
    let tmp = tempfile::tempdir().unwrap();
    let agent = alone(tmp.path(), "s1", true);
    let first = [("f/ack", ""), ("f/out/00000", "first\n")];
    let with = |more: &[(&'static str, &'static str)]| [&first[..], more].concat();
    let begin = "==> f: acknowledged\n    f: first\n    f:\n";
    let done = "==> f: finished with exit code 0\n";
    let parse =
        "Failed to parse exit code 'abc': strconv.ParseInt: parsing \"abc\": invalid syntax\n";
    let bogus = "Unknown key 'f/bogus', ignoring.\nUnknown key 'loose', ignoring.\n";
    // What the nodes say, the exit code, the output up to the last line, that line, and the errors.
    let rows: [(Said, i32, String, &str, &str); 11] = [
        (
            with(&[("f/exit", "0")]),
            0,
            format!("{begin}{done}"),
            "1 / 1",
            "",
        ),
        (
            with(&[("f/exit", "0"), ("f/out/00001", "late\n")]),
            0,
            format!("{begin}{done}    f: late\n    f:\n"),
            "1 / 1",
            "",
        ),
        (with(&[]), 2, begin.into(), "0 / 1", ""),
        // A changed piece and a second exit are not seen.
        (
            with(&[("f/out/00000", "other\n"), ("f/exit", "0"), ("f/exit", "5")]),
            0,
            format!("{begin}{done}"),
            "1 / 1",
            "",
        ),
        (vec![("f/exit", "0")], 0, done.into(), "1 / 0", ""),
        // Not as Consul: it does not make up for the one that has not ended.
        (
            with(&[("g/exit", "0")]),
            2,
            format!("{begin}==> g: finished with exit code 0\n"),
            "1 / 1",
            "",
        ),
        (
            vec![
                ("f/out/00005", "five\n"),
                ("f/out/00001", "no end"),
                ("f/ack", ""),
                ("f/exit", "0"),
            ],
            0,
            format!("    f: five\n    f:\n    f: no end\n==> f: acknowledged\n{done}"),
            "1 / 1",
            "",
        ),
        (with(&[("f/exit", "abc")]), 2, begin.into(), "0 / 1", parse),
        (
            vec![
                ("f/ack", ""),
                ("g/ack", ""),
                ("f/exit", "-1"),
                ("g/exit", "300"),
            ],
            2,
            "==> f: acknowledged\n==> g: acknowledged\n==> f: finished with exit code -1\n\
             ==> g: finished with exit code 300\n"
                .into(),
            "2 / 2",
            "",
        ),
        (
            with(&[
                ("f/bogus", "x"),
                ("loose", "x"),
                ("f/out/zz", "zz"),
                ("f/out/00001/deep", "a\u{1b}[31m\u{0}b"),
                ("f/exit", "0"),
            ]),
            0,
            format!("{begin}    f: zz\n    f: a\u{1b}[31m\u{0}b\n{done}"),
            "1 / 1",
            bogus,
        ),
        (
            vec![
                ("x%20y/out/00000", "t"),
                ("a/b/ack", ""),
                ("a/b/out/00000", ""),
                ("a/b/exit", "0"),
            ],
            0,
            "    x y: t\n==> a/b: acknowledged\n==> a/b: finished with exit code 0\n".into(),
            "1 / 1",
            "",
        ),
    ];
    thread::scope(|all| {
        for (said, code, out, last, err) in &rows {
            let agent = &agent;
            all.spawn(move || {
                let played = Played::start(agent, &["-wait=2s"]);
                let since = std::time::Instant::now();
                for (key, value) in said {
                    played.says(key, value);
                }
                let (got, text, errors) = played.end();
                let want = format!(
                    "{out}{last} node(s) completed / acknowledged\nCompleted in <n> seconds\n"
                );
                assert_eq!((text, &*errors, got), (want, *err, Some(*code)), "{said:?}");
                // Twice as long while somebody runs.
                let twice = if *code == 2 && *last != "2 / 2" { 2 } else { 1 };
                assert!(
                    since.elapsed() >= Duration::from_secs(2) * twice,
                    "{said:?}"
                );
            });
        }
    });
    wait_until("nothing to be left", BOUND, || is_clean(&agent));
    stop(agent);
}

// req: EXEC-001 (ruling M14-Q17)
#[test]
fn a_node_cannot_steer_the_terminal() {
    let tmp = tempfile::tempdir().unwrap();
    let agent = alone(tmp.path(), "s1", true);
    let program = assert_cmd::cargo::cargo_bin("unsu");
    let line = format!(
        "{} exec -verbose -node=^nobody$ -wait=700ms x",
        program.display()
    );
    let mut cmd = Command::new("script");
    cmd.env("CONSUL_HTTP_ADDR", agent.http_addr())
        .args(["-qec", &line, "/dev/null"])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let played = Played::of(&agent, cmd);
    played.says("f/ack", "");
    played.says("f/out/00000", "a\tb\u{1b}[31m\u{7}\n");
    played.says("f/exit", "0");
    let (code, text, _) = played.end();
    assert_eq!(code, Some(0), "{text}");
    for want in ["==> f: acknowledged", "    f: a\tb\\x1b[31m\\x07"] {
        assert!(text.contains(want), "{text:?}");
    }
    assert!(
        !text.contains('\u{1b}') && !text.contains('\u{7}'),
        "{text:?}"
    );
    stop(agent);
}

fn interrupt(child: &Child, signal: Signal) {
    kill(Pid::from_raw(child.id().try_into().unwrap()), signal).unwrap();
}

// req: EXEC-001, CLI-003 (`events.md` §4.2)
#[test]
fn sigint_leaves_nothing_behind() {
    let tmp = tempfile::tempdir().unwrap();
    let agent = alone(tmp.path(), "s1", true);
    // Between the session and the event, without and with a second one; then while it runs.
    for (args, line, twice) in [
        (&["-wait-repl=20s", "x"][..], "Created", false),
        (&["-wait-repl=20s", "x"], "Uploaded", true),
        (&["echo $$; sleep 600"], "    s1: ", true),
    ] {
        let args = [&["-verbose", "-wait=5s"], args].concat();
        let mut child = unsu(&agent, &args).spawn().unwrap();
        let mut out = BufReader::new(child.stdout.take().unwrap());
        let mut read = String::new();
        while !read.starts_with(line) {
            read.clear();
            assert!(out.read_line(&mut read).unwrap() > 0, "{line}");
        }
        interrupt(&child, Signal::SIGINT);
        if twice {
            thread::sleep(Duration::from_millis(1));
            // It may be gone.
            let _ = kill(
                Pid::from_raw(child.id().try_into().unwrap()),
                Signal::SIGINT,
            );
        }
        let out = child.wait_with_output().unwrap();
        assert_eq!(out.status.code(), Some(1), "{line}");
        assert_eq!(String::from_utf8(out.stderr).unwrap(), "", "{line}");
        assert!(is_clean(&agent), "{line}");
        if let Some(pid) = read.trim().strip_prefix("s1: ") {
            wait_until("the end of the command", BOUND, || !runs(pid));
        }
    }
    stop(agent);
}

// req: EXEC-001 (ruling M14-Q8)
#[test]
fn the_session_lives_as_long_as_the_command_line() {
    let tmp = tempfile::tempdir().unwrap();
    let agent = alone(tmp.path(), "s1", true);
    // Nobody reads the output, which is more than a pipe holds, for longer than the session has without a renewal.
    let long = "head -c 300000 /dev/zero | tr '\\0' x; sleep 36; echo end";
    let mut held = unsu(&agent, &["-wait=5s", long]).spawn().unwrap();
    // And one is killed: then the session runs out.
    let mut killed = unsu(&agent, &["echo $$; sleep 600"]).spawn().unwrap();
    let mut out = BufReader::new(killed.stdout.take().unwrap());
    let mut line = String::new();
    out.read_line(&mut line).unwrap();
    let pid = line.trim().strip_prefix("s1: ").unwrap();
    interrupt(&killed, Signal::SIGKILL);
    killed.wait().unwrap();
    wait_until("the end of the command", Duration::from_secs(60), || {
        !runs(pid)
    });
    thread::sleep(Duration::from_secs(3));
    let mut text = String::new();
    let mut out = held.stdout.take().unwrap();
    out.read_to_string(&mut text).unwrap();
    assert_eq!(held.wait().unwrap().code(), Some(0));
    assert!(
        text.contains("    s1: end\n"),
        "{}",
        &text[text.len() - 200..]
    );
    assert!(text.ends_with("1 / 1 node(s) completed / acknowledged\n"));
    wait_until("nothing to be left", BOUND, || is_clean(&agent));
    stop(agent);
}
