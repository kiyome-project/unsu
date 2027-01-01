use std::collections::BTreeMap;
use std::io::Read as _;
use std::net::TcpListener;
use std::os::unix::fs::{PermissionsExt as _, symlink};
use std::thread;

use flate2::read::GzDecoder;
use nix::sys::signal::{Signal, kill};
use nix::unistd::Pid;

use super::*;
use crate::command::tests::{agent_case, request, unsu};

const WARNING: &str = "[WARN] Unable to capture pprof. Set enable_debug to true on target agent to \
                       enable profiling.\n";

/// An agent: what it answers by path, without the query. The streams stay open if `lives`.
fn agent(
    lives: bool,
    answer: impl Fn(&str, u16) -> (u16, String) + Clone + Send + 'static,
) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").expect("a port");
    let address = listener.local_addr().expect("its address");
    thread::spawn(move || {
        for stream in listener.incoming() {
            let (mut stream, answer) = (stream.expect("a connection"), answer.clone());
            thread::spawn(move || {
                let (head, _) = request(&mut stream);
                // One that looks whether the port is open sends nothing.
                let Some(path) = head.split([' ', '?']).nth(1) else {
                    return;
                };
                let (status, body) = answer(path, address.port());
                let text = format!("HTTP/1.1 {status} X\r\nConnection: close\r\n\r\n{body}");
                let _ = stream.write_all(text.as_bytes());
                if lives && (path.ends_with("/stream") || path.ends_with("/monitor")) {
                    thread::sleep(Duration::from_secs(60));
                }
            });
        }
    });
    address.to_string()
}

const METRICS: &str =
    "{\n    \"Timestamp\": \"2026-12-31 10:33:00 +0000 UTC\",\n    \"Gauges\": []\n}\n";

/// What a client agent of Consul answers.
fn client_agent(path: &str, port: u16) -> (u16, String) {
    let own = json!({
        "Config": { "NodeName": "../../c1", "Version": "2.1.1" },
        "DebugConfig": { "DNSPort": -1, "HTTPPort": port },
    });
    let servers = json!({ "Servers": [{
        "ID": "1", "Node": "s1", "Address": "192.0.2.1:8300", "Leader": true, "ProtocolVersion": "3",
        "Voter": true, "LastIndex": 21,
    }], "Index": 0 });
    let body = match path {
        "/v1/agent/self" => own.to_string(),
        "/v1/agent/host" => "{\"Host\":{}}".to_owned(),
        "/v1/agent/members" => "null\n".to_owned(),
        "/v1/agent/metrics/stream" => METRICS.to_owned(),
        "/v1/agent/monitor" => "one\ntwo\n".to_owned(),
        "/v1/operator/raft/configuration" => servers.to_string(),
        _ => return (404, String::new()),
    };
    (200, body)
}

/// `unsu debug ARGS -output=OUTPUT`, asked of `address`.
fn debug(address: &str, output: &Path, args: &[&str]) -> (Exit, String, String) {
    let address = format!("-http-addr={address}");
    let output = format!("-output={}", output.display());
    let args = [&["debug", &address, &output], args].concat();
    unsu(&args)
}

fn recorded(case: &str, what: &str) -> String {
    let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../../fixtures/cli/agent");
    fs::read_to_string(format!("{dir}/{case}.{what}")).expect(case)
}

/// `text` with `<time>` for the times of the intervals.
fn masked(text: &str) -> String {
    let lines = text.lines().map(|line| {
        let Some((before, after)) = line.split_once(" 20") else {
            return format!("{line}\n");
        };
        let (time, round) = after.rsplit_once(" (").expect(line);
        assert!(time.ends_with(" +0000 UTC"), "{line}");
        format!("{before} <time> ({round}\n")
    });
    lines.collect()
}

/// The files of an archive, with the directory that they are in.
fn unpacked(path: &Path) -> BTreeMap<String, String> {
    let file = File::open(path).expect("the archive");
    let mode = file.metadata().expect("its mode").permissions().mode();
    assert_eq!(mode & 0o777, 0o600);
    let mut files = BTreeMap::new();
    for entry in tar::Archive::new(GzDecoder::new(file))
        .entries()
        .expect("a tar")
    {
        let mut entry = entry.expect("an entry");
        if entry.header().entry_type().is_dir() {
            continue;
        }
        assert_eq!(entry.header().mode().expect("a mode") & 0o777, 0o600);
        let name = entry.path().expect("a name").display().to_string();
        let mut text = String::new();
        entry.read_to_string(&mut text).expect("its text");
        files.insert(name, text);
    }
    files
}

/// The names in `dir`.
fn names(dir: &Path) -> Vec<String> {
    let names = fs::read_dir(dir).expect("a directory");
    let names = names.map(|e| {
        e.expect("an entry")
            .file_name()
            .into_string()
            .expect("UTF-8")
    });
    let mut names: Vec<_> = names.collect();
    names.sort();
    names
}

// req: CLI-001, CLI-003
#[test]
fn what_is_refused_as_recorded() {
    for case in [
        "debug-argument",
        "debug-bad-capture",
        "debug-interval-above-duration",
        "debug-short-duration",
        "debug-short-interval",
        "gone-debug",
    ] {
        let (got, want) = agent_case(case, |path| client_agent(path, 0));
        assert_eq!(got, want, "{case}");
    }
    // unsu text. The recorded help has the flag, so unsu's names it too.
    let (_, out, err) = unsu(&["debug", "-h"]);
    assert!(format!("{out}{err}").contains("-since"), "{out}{err}");
    let (exit, _, err) = unsu(&["debug", "-since=1h"]);
    assert_eq!(exit, Exit::Error);
    assert!(err.contains("-since starts another program"), "{err}");
    let (exit, _, err) = unsu(&["debug", "-output=/"]);
    let want = "==> Capture validation failed: -output must end with a name\n";
    assert_eq!((exit, &*err), (Exit::Error, want));
}

// req: CLI-001, CLI-003, SEC-004. The one that takes the whole of the shortest time.
#[test]
fn the_archive_has_the_recorded_files() {
    let dir = tempfile::tempdir().expect("a directory");
    let output = dir.path().join("made/dbg");
    let address = agent(true, client_agent);
    let ran = debug(&address, &output, &["-duration=10s", "-interval=5s"]);
    let here = |text: String| text.replace("/tmp/dbg", output.to_str().expect("UTF-8"));
    assert_eq!(ran.0, Exit::Ok, "{}", ran.2);
    assert_eq!(masked(&ran.1), here(recorded("debug-archive", "stdout")));
    assert_eq!(ran.2, recorded("debug-archive", "stderr"));
    assert_eq!(names(&dir.path().join("made")), ["dbg.tar.gz"]);
    let files = unpacked(&dir.path().join("made/dbg.tar.gz"));
    let found: Vec<_> = files.keys().map(String::as_str).collect();
    let want = [
        "dbg/agent.json",
        "dbg/consul.log",
        "dbg/host.json",
        "dbg/index.json",
        "dbg/listpeers.json",
        "dbg/members.json",
        "dbg/metrics.json",
        "dbg/ports.json",
    ];
    assert_eq!(found, want);
    assert_eq!(files["dbg/members.json"], "null\n");
    assert_eq!(files["dbg/consul.log"], "one\ntwo\n");
    assert!(files["dbg/listpeers.json"].starts_with("Node  ID"));
    let json = |name: &str| -> Value { serde_json::from_str(&files[name]).expect(name) };
    let metrics: Value = serde_json::from_str(METRICS).expect("JSON");
    assert_eq!(json("dbg/metrics.json"), metrics);
    let want = json!({
        "Version": 1, "AgentVersion": "2.1.1", "Interval": "5s", "Duration": "10s",
        "Targets": ["metrics", "logs", "host", "agent", "members"],
    });
    assert_eq!(json("dbg/index.json"), want);
    let want = json!({ "Open": [address], "Closed": ["127.0.0.1:-1"] });
    assert_eq!(json("dbg/ports.json"), want);
}

// req: CLI-001, CLI-003, SEC-004
#[test]
fn without_an_archive_it_is_a_directory() {
    let dir = tempfile::tempdir().expect("a directory");
    let output = dir.path().join("static");
    let here = |text: String| text.replace("/tmp/static", output.to_str().expect("UTF-8"));
    let address = agent(true, client_agent);
    let args = ["-duration=10s", "-interval=5s", "-archive=false"];
    for (case, captures, exit) in [
        (
            "debug-static",
            &["-capture=agent", "-capture=members"][..],
            Exit::Ok,
        ),
        ("debug-existing", &["-capture=members"], Exit::Error),
    ] {
        let ran = debug(&address, &output, &[&args, captures].concat());
        let want = |what| here(recorded(case, what));
        assert_eq!(ran, (exit, want("stdout"), want("stderr")), "{case}");
        // §6; the second one did not touch it.
        let want = [
            "agent.json",
            "index.json",
            "listpeers.json",
            "members.json",
            "ports.json",
        ];
        assert_eq!(names(&output), want);
    }
    assert_eq!(names(dir.path()), ["static"]);
    let mode = fs::metadata(&output).expect("there").permissions().mode();
    assert_eq!(mode & 0o777, 0o700);
}

// req: SEC-004: also while it is written.
#[test]
fn it_is_0600_from_its_first_byte() {
    let dir = tempfile::tempdir().expect("a directory");
    let seen = dir.path().to_owned();
    let address = agent(true, move |path, port| {
        if path == "/v1/agent/members" {
            for name in names(&seen) {
                let mode = fs::metadata(seen.join(name)).expect("there").permissions();
                assert_eq!(mode.mode() & 0o077, 0);
            }
            assert_eq!(names(&seen).len(), 1);
            return (200, "\"seen\"".to_owned());
        }
        client_agent(path, port)
    });
    let (exit, _, err) = debug(&address, &dir.path().join("d"), &["-capture=members"]);
    assert_eq!((exit, &*err), (Exit::Ok, ""));
    let files = unpacked(&dir.path().join("d.tar.gz"));
    assert_eq!(files["d/members.json"], "\"seen\"\n");
    assert_eq!(names(dir.path()), ["d.tar.gz"]);
}

// req: CLI-001 (agent-operations.md §6)
#[test]
fn a_signal_writes_what_is_there() {
    for signal in [Signal::SIGTERM, Signal::SIGHUP] {
        a_signal_writes(signal);
    }
}

fn a_signal_writes(signal: Signal) {
    let dir = tempfile::tempdir().expect("a directory");
    let address = agent(true, move |path, port| {
        if path == "/v1/agent/monitor" {
            thread::spawn(move || {
                thread::sleep(Duration::from_secs(1));
                kill(Pid::this(), signal).expect("sent");
            });
        }
        client_agent(path, port)
    });
    let (exit, out, err) = debug(&address, &dir.path().join("d"), &[]);
    let want =
        "==> Error encountered during collection: stopping collection due to shutdown signal\n";
    assert_eq!((exit, err), (Exit::Ok, format!("{WARNING}{want}")));
    assert!(out.contains("Duration: '5m0s'\n") && out.contains("Interval: '30s'\n"));
    assert!(out.contains("    Saved debug archive: "), "{out}");
    let files = unpacked(&dir.path().join("d.tar.gz"));
    assert_eq!(files.len(), 8);
    assert_eq!(files["d/consul.log"], "one\ntwo\n");
}

// req: CLI-001 (ruling M13-Q4)
#[test]
fn an_agent_that_ends_leaves_an_archive() {
    let dir = tempfile::tempdir().expect("a directory");
    for (name, lives, body, want) in [
        ("a", false, "one\n", "the agent ended the stream of its log"),
        ("b", true, "", "the log is not one of lines"),
    ] {
        let address = agent(lives, move |path, port| match path {
            "/v1/agent/monitor" if body.is_empty() => (200, "x".repeat(LINE + 1)),
            "/v1/agent/monitor" => (200, body.to_owned()),
            // It says why, and the rest goes on.
            "/v1/agent/host" => (403, "Permission denied".to_owned()),
            _ => client_agent(path, port),
        });
        let args = ["-capture=logs", "-capture=host"];
        let (exit, out, err) = debug(&address, &dir.path().join(name), &args);
        assert_eq!(exit, Exit::Error);
        let (first, second) = err.split_once('\n').expect("two lines");
        assert!(
            first.starts_with("[WARN] host.json is missing: "),
            "{first}"
        );
        let want = format!("==> Error encountered during collection: {want}\n");
        assert_eq!(second, want);
        assert!(out.contains("    Saved debug archive: "), "{out}");
        let files = unpacked(&dir.path().join(format!("{name}.tar.gz")));
        assert_eq!(files[&format!("{name}/consul.log")], body);
    }
}

// req: SEC-004
#[test]
fn nothing_existing_is_overwritten() {
    let dir = tempfile::tempdir().expect("a directory");
    let path = |name: &str| dir.path().join(name);
    fs::write(path("file.tar.gz"), "mine").expect("written");
    symlink("nowhere", path("link.tar.gz")).expect("a link");
    let address = agent(true, client_agent);
    for name in ["file", "link"] {
        let (exit, out, err) = debug(&address, &path(name), &["-capture=host"]);
        let there = path(name).display().to_string();
        let want = format!(
            "==> Capture validation failed: output directory already exists: {there}.tar.gz\n"
        );
        assert_eq!((exit, &*out, err), (Exit::Error, "", want));
    }
    assert_eq!(names(dir.path()), ["file.tar.gz", "link.tar.gz"]);
    assert_eq!(fs::read(path("file.tar.gz")).expect("there"), b"mine");
    // One that appears during the run.
    let late = path("late.tar.gz");
    let address = agent(true, move |path, port| {
        if path == "/v1/agent/host" {
            fs::create_dir(&late).expect("made");
        }
        client_agent(path, port)
    });
    let (exit, out, err) = debug(&address, &path("late"), &["-capture=host"]);
    assert_eq!(exit, Exit::Error);
    assert!(!out.contains("Saved"), "{out}");
    assert_eq!(names(&path("late.tar.gz")), [""; 0]);
    // What was read is not lost.
    let files = err.trim_end().rsplit(' ').next().expect("a path");
    assert!(err.starts_with("==> Error creating the archive "), "{err}");
    assert!(
        names(Path::new(files)).contains(&"host.json".to_owned()),
        "{err}"
    );
}

// req: SEC-004: names of the agent are in the files only.
#[test]
fn a_name_from_the_agent_is_no_path() {
    let dir = tempfile::tempdir().expect("a directory");
    let address = agent(true, client_agent);
    let (exit, _, err) = debug(&address, &dir.path().join("in/d"), &["-capture=agent"]);
    assert_eq!((exit, &*err), (Exit::Ok, ""));
    let files = unpacked(&dir.path().join("in/d.tar.gz"));
    let found: Vec<_> = files.keys().map(String::as_str).collect();
    let want = [
        "d/agent.json",
        "d/index.json",
        "d/listpeers.json",
        "d/ports.json",
    ];
    assert_eq!(found, want);
    assert!(files["d/agent.json"].contains("../../c1"));
    assert_eq!(names(dir.path()), ["in"]);
}

// req: SEC-004 (ruling M13-Q4)
#[test]
fn no_secret_leaves() {
    const MARK: &str = "test-s3cr3t";
    let dir = tempfile::tempdir().expect("a directory");
    let address = agent(false, |path, _| {
        let secret = json!({
            "Config": { "Version": "2.1.1", "NodeName": "kept" },
            "DebugConfig": {
                "ACLTokens": { "ACLAgentToken": MARK },
                "EncryptKey": MARK,
                "KVMaxValueSize": 7,
                "Checks": [{ "HTTP": format!("http://u:{MARK}@h/"), "Header": { "X": [MARK] } }],
                "ScriptArgs": ["x", "--password", MARK],
                "Watches": [{ "args": ["curl", "-H", MARK], "type": "kept" }],
                "RetryJoinLAN": [format!("provider=aws secret_access_key={MARK}"), "192.0.2.1"],
            },
            "Meta": { "password": MARK },
        });
        let body = match path {
            "/v1/operator/raft/configuration" => return client_agent(path, 0),
            "/v1/agent/monitor" => {
                format!(
                    "2026-12-31T10:33:04Z [DEBUG] agent.server.rpc: failed: token={MARK} err=\"no\"\n2026-12-31T10:33:04Z [INFO] kept\n"
                )
            }
            _ => secret.to_string(),
        };
        (200, body)
    });
    let args = [
        "-capture=agent",
        "-capture=members",
        "-capture=host",
        "-capture=metrics",
    ];
    let (_, out, err) = debug(&address, &dir.path().join("a"), &args);
    let (_, more_out, more_err) = debug(&address, &dir.path().join("b"), &["-capture=logs"]);
    let mut all = format!("{out}{err}{more_out}{more_err}");
    for name in ["a", "b"] {
        for (file, text) in unpacked(&dir.path().join(format!("{name}.tar.gz"))) {
            assert!(!text.contains(MARK), "{file}: {text}");
            all.push_str(&text);
        }
    }
    assert!(!all.contains(MARK));
    // Of the agent, its host, its members and its metrics.
    for kept in [
        "\"KVMaxValueSize\": 7",
        "\"192.0.2.1\"",
        "\"type\": \"kept\"",
    ] {
        assert_eq!(all.matches(kept).count(), 4, "{kept}");
    }
    assert!(all.contains(
        " [DEBUG] agent.server.rpc: failed: token=hidden\n2026-12-31T10:33:04Z [INFO] kept\n"
    ));
}

// req: SEC-004 (ruling M13-Q4)
#[test]
fn a_line_of_the_log_ends_at_a_secret() {
    for (line, want) in [
        ("10:33:04.054Z [DEBUG] agent: a=b", None),
        (
            "unsu_server::tokens::x loaded",
            Some("unsu_server::tokens:hidden"),
        ),
        ("check failed: url=http://h:1/x err=refused", None),
        ("token=", None),
        ("token=t err=x", Some("token=hidden")),
        ("X-Consul-Token: t", Some("X-Consul-Token:hidden")),
        (
            r#"body="{\"Token\": \"t\"}""#,
            Some(r#"body="{\"Token hidden"#),
        ),
        ("GET /v1/kv/x?token=t", Some("GET /v1/kv/x?token=hidden")),
        ("url=http://h/x?key=t err=x", Some("url=http://h/x?hidden")),
        ("the token", None),
        ("'token': t", Some("'token hidden")),
        ("\"token\"\t: t", Some("\"token hidden")),
        ("token[0]=t", Some("token hidden")),
        ("token.secret.id=t", Some("token hidden")),
        ("args=[\"--token\", \"t\"]", Some("args=[\"--token hidden")),
        ("agent -encrypt=t", Some("agent -encrypt=hidden")),
        ("encrypt_verify_incoming = true", None),
        ("Authorization Bearer t", Some("Authorization hidden")),
        ("ACL token t not found", Some("ACL token hidden")),
        ("X%3Ftoken%3Dt", Some("X%3Ftoken hidden")),
        (r#"{"@level":"info","@message":"x"}"#, None),
        // Found in one pass: a line can have 1 MiB.
        (
            "\u{a0}ü a: b@c http://h/ü?x=t",
            Some("\u{a0}ü a: b@c http://h/ü?hidden"),
        ),
        (
            "\u{a0}ü b@c: x http://h/ü?x=t y",
            Some("\u{a0}ü b@c: x http://h/ü?hidden"),
        ),
        ("dial user:t@tcp(h)/db", Some("dial user:hidden")),
        ("dial http://u:p w@h/", Some("dial http:hidden")),
        ("-----BEGIN PRIVATE KEY-----", Some("hidden")),
    ] {
        assert_eq!(without_secrets(line), want.unwrap_or(line));
    }
}

/// What is written of a log that comes in these pieces.
fn written(pieces: &[&str]) -> String {
    let (mut lines, mut text) = (Lines::default(), String::new());
    for piece in pieces {
        text.push_str(&lines.shown(piece.as_bytes()));
    }
    text
}

// req: SEC-004 (ruling M13-Q4)
#[test]
fn a_secret_over_several_lines_is_hidden_to_the_next_record() {
    const NEXT: &str = "2026-12-31T10:33:04.054Z [DEBUG] agent: kept\n";
    for (what, secret, want) in [
        (
            "a whole key",
            "x:\n-----BEGIN PRIVATE KEY-----\ntest-s3cr3t\n-----END PRIVATE KEY-----\nmore\n",
            "x:\nhidden\nhidden\nhidden\nhidden\n",
        ),
        (
            "a key without an end",
            "-----BEGIN RSA PRIVATE KEY-----\ntest-s3cr3t\n\ntest-s3cr3t\n",
            "hidden\nhidden\nhidden\nhidden\n",
        ),
        (
            "a value on the next line",
            "x: token=\ntest-s3cr3t\n",
            "x: token=\nhidden\n",
        ),
        (
            "a name alone",
            "x: the token\ntest-s3cr3t\n",
            "x: the token\nhidden\n",
        ),
        (
            "a value that goes on",
            "x: {\"Token\": \"a\ntest-s3cr3t\"}\n",
            "x: {\"Token hidden\nhidden\n",
        ),
        (
            "what only looks like a record",
            "token=\n{\"a\": \"test-s3cr3t\"}\n2026-12-31T10:33:04Z test-s3cr3t\n",
            "token=\nhidden\nhidden\n",
        ),
    ] {
        for next in [
            NEXT,
            "2027-01-01T13:22:54.011398Z  INFO unsu_http::serve: kept\n",
            "2026-12-31T10:33:04.054+0100 [ERROR] agent: kept\n",
            "{\"@level\":\"info\",\"@message\":\"kept\",\"@timestamp\":\"2026-12-31T10:33:04.054Z\"}\n",
        ] {
            let log = format!("{NEXT}{secret}{next}plain\n");
            let want = format!("{NEXT}{want}{next}plain\n");
            for cut in 0..=log.len() {
                let (one, two) = log.split_at(cut);
                assert_eq!(written(&[one, two]), want, "{what}, cut at {cut}");
            }
        }
    }
}

// req: CLI-001 (ruling M13-Q4)
#[test]
fn the_size_is_bounded() {
    let dir = tempfile::tempdir().expect("a directory");
    let work = Work::new(&dir.path().join("d"), true, 2 << 20).expect("made");
    let mut file = work.create("x").expect("made");
    let half = vec![0; 1 << 20];
    assert_eq!(work.append(&mut file, &half), Ok(()));
    assert_eq!(work.append(&mut file, &half), Ok(()));
    let full = Err("the files would have more than 2 MiB".to_owned());
    assert_eq!(work.append(&mut file, b"x"), full);
    assert_eq!(file.metadata().expect("its size").len(), 2 << 20);
    drop(work);
    assert_eq!(names(dir.path()), [""; 0]);
}

// req: CLI-001 (ruling M13-Q4)
#[test]
fn an_answer_of_many_values_is_refused() {
    for (json, want) in [
        ("1", 1),
        ("[]", 3),
        ("[1,2]", 5),
        (r#"{"a":"[,{\",","b":[1]}"#, 8),
        ("]]1", 1),
    ] {
        assert_eq!(weight(json.as_bytes()), want, "{json}");
    }
    let dir = tempfile::tempdir().expect("a directory");
    let address = agent(false, |path, port| {
        if path != "/v1/agent/members" {
            return client_agent(path, port);
        }
        // Less than 3 MB that were some 130 MB.
        let many = "[0],".repeat(700_000);
        (200, format!("[{many}0]"))
    });
    let (_, _, err) = debug(&address, &dir.path().join("d"), &["-capture=members"]);
    let want = "[WARN] members.json is missing: the answer has too many values\n";
    assert_eq!(err, want);
}

// req: CLI-001 (ruling M13-Q4)
#[test]
fn a_long_line_takes_no_long_time() {
    for part in [":", "://", "?", "a:", "http://h?", "a@", " ", "tok"] {
        let line = part.repeat(LINE / part.len());
        let start = Instant::now();
        let _ = without_secrets(&line);
        assert!(start.elapsed() < Duration::from_secs(5), "{part}");
    }
}
