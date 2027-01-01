//! The commands of `unsu` that ask an agent, against a real `unsu agent -dev`.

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
use std::io::{Read as _, Write as _};
use std::net::TcpListener;
use std::os::unix::fs::PermissionsExt as _;
use std::path::Path;
use std::process::{Command, Stdio};

use agent::{Agent, BOUND, wait_until};
use kiyome_xtask::fixtures::{HttpTransport, Transport as _};
use nix::sys::signal::{Signal, kill};
use nix::unistd::Pid;

/// The exit code, standard output and standard error of `unsu ARGS`.
fn unsu(addr: &str, args: &[&str]) -> (Option<i32>, String, String) {
    let mut cmd = Command::new(assert_cmd::cargo::cargo_bin("unsu"));
    cmd.env_clear().env("CONSUL_HTTP_ADDR", addr).args(args);
    let out = cmd.output().unwrap();
    let text = |bytes| String::from_utf8(bytes).unwrap();
    (out.status.code(), text(out.stdout), text(out.stderr))
}

/// `unsu ARGS` with this standard input.
fn unsu_with(addr: &str, args: &[String], stdin: &[u8]) -> (Option<i32>, String, String) {
    let mut cmd = Command::new(assert_cmd::cargo::cargo_bin("unsu"));
    cmd.env_clear().env("CONSUL_HTTP_ADDR", addr).args(args);
    let mut child = cmd
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    // A command that does not read it may have ended.
    let _ = child.stdin.take().unwrap().write_all(stdin);
    let out = child.wait_with_output().unwrap();
    let text = |bytes| String::from_utf8(bytes).unwrap();
    (out.status.code(), text(out.stdout), text(out.stderr))
}

/// The words of a recorded command line behind `consul`, which a shell wrote with `\\`.
fn words(line: &str) -> Vec<String> {
    let (mut words, mut chars) = (vec![String::new()], line.trim_end().chars());
    while let Some(c) = chars.next() {
        match c {
            ' ' => words.push(String::new()),
            '\\' => words.last_mut().unwrap().extend(chars.next()),
            c => words.last_mut().unwrap().push(c),
        }
    }
    words.split_off(1)
}

// req: CLI-001, CLI-003, KV-001 (cli.md §6.4): the cases of `fixtures/cli/record.sh`, in its order.
#[test]
fn kv_as_recorded() {
    let tmp = tempfile::tempdir().unwrap();
    let agent = Agent::start(&["-dev"], tmp.path());
    let addr = agent.http_addr();
    let cli = concat!(env!("CARGO_MANIFEST_DIR"), "/../../fixtures/cli");
    let golden = |name: &str| fs::read_to_string(format!("{cli}/golden/{name}")).unwrap();
    let value = tmp.path().join("value.txt");
    fs::write(&value, "from file\n").unwrap();
    let get = || unsu(&addr, &["kv", "get", "-detailed", "app/a"]).1;
    wait_until("the leader", BOUND, || {
        unsu(&addr, &["kv", "get", "-recurse"]).0 == Some(0)
    });

    let script = fs::read_to_string(format!("{cli}/record.sh")).unwrap();
    let cases = script.split_whitespace().filter(|w| w.starts_with("kv-"));
    let mut count = 0;
    for case in cases {
        let line = golden(&format!("{case}.cmd"));
        let index = get();
        let index = index.lines().find_map(|l| l.strip_prefix("ModifyIndex"));
        let index = index.unwrap_or_default().trim();
        let line = line.replace("<ModifyIndex of app/a>", index);
        let mut args = words(&line.replace("/tmp/value.txt", value.to_str().unwrap()));
        // It stands without its group where the recorder replaced the index.
        if args[0] != "kv" {
            args.insert(0, "kv".to_owned());
        }
        let stdin = fs::read(format!("{cli}/golden/{case}.stdin")).unwrap_or_default();
        let (code, out, mut err) = unsu_with(&addr, &args, &stdin);
        // As `normalise.py` does it.
        let out: String = out
            .split_inclusive('\n')
            .map(|l| match l.split_once(' ') {
                Some((name @ ("CreateIndex" | "ModifyIndex"), index)) => {
                    let index = index.trim_start_matches(' ');
                    assert!(index.trim_end().parse::<u64>().is_ok(), "{l}");
                    format!("{name:<17}<index>\n")
                }
                _ => l.to_owned(),
            })
            .collect();
        if case == "kv-import-empty-list" {
            // unsu text: a list of nothing is told.
            let told = "[WARN] there is no entry in DATA: nothing was imported\n";
            assert_eq!(err, told);
            err.clear();
        }
        let got = (code.unwrap().to_string(), out, err);
        let want = |what| golden(&format!("{case}.{what}"));
        let want = (
            want("code").trim().to_owned(),
            want("stdout"),
            want("stderr"),
        );
        assert_eq!(got, want, "{case}");
        count += 1;
    }
    assert_eq!(count, 34);

    // `fixtures/cli/more/f8-put.txt`: the largest value, and one byte more.
    let put = |len| {
        unsu_with(
            &addr,
            &["kv", "put", "big", "-"].map(str::to_owned),
            &vec![b'x'; len],
        )
    };
    assert_eq!(put(512 * 1024).0, Some(0));
    assert_eq!(unsu(&addr, &["kv", "get", "big"]).1.len(), 512 * 1024 + 1);
    let (code, _, err) = put(512 * 1024 + 1);
    let want = "Error! Failed writing data: Unexpected response code: 413 (Request body(524289 \
                bytes) too large, max size: 524288 bytes.";
    assert!(code == Some(1) && err.starts_with(want), "{err}");
    assert_eq!(err.lines().count(), 1, "{err}");
}

// req: CLI-001, CLI-003 (agent-operations.md §2): the cases of `fixtures/cli/record-agent.sh` that need
// one agent and no more, in its order.
#[test]
fn maint_and_rtt_as_recorded() {
    let tmp = tempfile::tempdir().unwrap();
    let agent = Agent::start(&["-dev"], tmp.path());
    let addr = agent.http_addr();
    let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../../fixtures/cli/agent");
    let golden = |name: &str| fs::read_to_string(format!("{dir}/{name}")).unwrap();
    wait_until("the coordinate of the node", BOUND, || {
        unsu(&addr, &["rtt", "n1"]).0 == Some(0)
    });
    let register = ["services", "register", "-name=web", "-id=web-1"];
    assert_eq!(unsu(&addr, &register).0, Some(0));
    for case in [
        "maint-status-none",
        "maint-enable",
        "maint-status",
        "maint-enable-again-reason",
        "maint-status-again",
        "maint-disable",
        "maint-disable-again",
        "maint-enable-reason",
        "maint-status-reason",
        "maint-service-enable",
        "maint-status-both",
        "maint-service-disable",
        "maint-disable",
        "maint-service-unknown",
        "maint-service-unknown-disable",
        "maint-status-none",
        "rtt-same",
        "rtt-one",
        "rtt-unknown",
        "rtt-wan",
        "rtt-wan-unknown",
    ] {
        // This agent is the only node, and a server.
        let here = |text: &str| {
            let text = text.replace("server-1", "n1").replace("server-2", "n1");
            text.replace("client-1", "n1").replace("unsu-ref", "dc1")
        };
        let args = words(&here(&golden(&format!("{case}.cmd"))));
        let args: Vec<_> = args.iter().map(String::as_str).collect();
        let (code, mut out, err) = unsu(&addr, &args);
        if let Some((start, rest)) = out.split_once(" rtt: ") {
            let (number, end) = rest.split_once(" ms").unwrap();
            assert!(number.parse::<f64>().unwrap() < 10.0, "{out}");
            out = format!("{start} rtt: <n> ms{end}");
        }
        let mut want = here(&golden(&format!("{case}.stdout")));
        if case == "maint-status-again" {
            // ruling: M13-Q12: the new reason replaces the old one.
            want = "Node:\n  Name:   n1\n  Reason: second\n\n".to_owned();
        }
        let got = (code.unwrap().to_string(), out, err);
        let code = golden(&format!("{case}.code")).trim().to_owned();
        let mut told = here(&golden(&format!("{case}.stderr")));
        if case == "maint-status-both" {
            // `normalise.py` sorted its blocks, and left a newline of an empty text.
            told.clear();
        }
        assert_eq!(got, (code, want, told), "{case}");
    }
}

/// Registers `body` in the catalog.
fn register(addr: &str, body: &str) {
    let url = format!("http://{addr}/v1/catalog/register");
    let answer =
        HttpTransport::default().send("PUT", &url, &BTreeMap::new(), Some(body.as_bytes()));
    assert_eq!(answer.unwrap().status, 200);
}

// req: CLI-001, CLI-003 (cli.md §6.1, §6.2 and §6.9)
#[test]
#[expect(clippy::too_many_lines, reason = "one agent for all of them")]
fn members_catalog_and_info() {
    let tmp = tempfile::tempdir().unwrap();
    let agent = Agent::start(&["-dev"], tmp.path());
    let addr = agent.http_addr();
    let run = |args: &[&str]| unsu(&addr, args);
    let ok = |args: &[&str]| {
        let (code, out, err) = run(args);
        assert_eq!((code, &*err), (Some(0), ""), "{args:?}: {out}");
        out
    };
    wait_until("the leader and its registration", BOUND, || {
        run(&["catalog", "nodes"]).1.contains("n1")
    });

    let (lan, wan) = (agent.ports[1], agent.ports[2]);
    let row = |name: &str, port| {
        format!("{name}  127.0.0.1:{port}  alive   server  2.1.1  2         dc1  default    <all>")
    };
    for args in [
        &["members"][..],
        &["members", "-status=^alive$"],
        &["members", "-filter=Name == n1"],
        &["members", "-segment=_all"],
    ] {
        assert_eq!(
            ok(args).lines().nth(1),
            Some(&*row("n1  ", lan)),
            "{args:?}"
        );
    }
    let all = ok(&["members", "-wan"]);
    assert_eq!(all.lines().nth(1), Some(&*row("n1.dc1", wan)));
    let all = ok(&["members", "-detailed"]);
    assert!(
        all.contains("  acls=0,ap=default,") && all.contains(",segment=<all>,"),
        "{all}"
    );
    let none = (Some(2), String::new(), String::new());
    assert_eq!(run(&["members", "-status=failed"]), none);
    let (code, _, err) = run(&["members", "-filter=Bogus == x"]);
    let want = "Error retrieving members: Unexpected response code: 500 (Failed to create boolean \
                expression evaluator: Selector \"Bogus\" is not valid)\n";
    assert_eq!((code, &*err), (Some(1), want));

    register(
        &addr,
        r#"{"Node": "n2", "Address": "192.0.2.2", "ID": "00000000-0000-4000-8000-000000000002",
            "NodeMeta": {"a": "b"}, "TaggedAddresses": {"wan": "192.0.2.3"},
            "Service": {"Service": "web", "Tags": ["t2", "t1"]}}"#,
    );
    assert_eq!(ok(&["catalog", "datacenters"]), "dc1\n");
    let two = "n2    00000000  192.0.2.2  dc1";
    for args in [
        &["-service=web"][..],
        &["-node-meta=a=b"],
        &["-filter=Node == n2"],
        &["-service=web", "-near=n2", "-datacenter=dc1", "-stale"],
    ] {
        let all = ok(&[&["catalog", "nodes"], args].concat());
        assert_eq!(
            all,
            format!("Node  ID        Address    DC\n{two}\n"),
            "{args:?}"
        );
    }
    let all = ok(&["catalog", "nodes", "-detailed", "-near=_agent"]);
    assert!(
        all.contains("n1  ") && all.contains("  dc1  wan=192.0.2.3"),
        "{all}"
    );
    assert_eq!(all.lines().last().map(|l| l.ends_with("  a=b")), Some(true));
    assert_eq!(ok(&["catalog", "services"]), "consul\nweb\n");
    assert_eq!(
        ok(&["catalog", "services", "-tags"]),
        "consul      \nweb         t1,t2\n"
    );
    assert_eq!(ok(&["catalog", "services", "-node=n2"]), "web\n");
    assert_eq!(ok(&["catalog", "services", "-node-meta=a=b"]), "web\n");
    let (code, out, err) = run(&["catalog", "services", "-node=nope"]);
    assert_eq!((code, &*out), (Some(0), ""));
    assert!(err.starts_with("No services match"), "{err}");
    for (args, start) in [
        (
            &["nodes", "-datacenter=nope"][..],
            "nodes: Unexpected response code: 500 (",
        ),
        (
            &["services", "-datacenter=nope"],
            "services: Unexpected response code: 500 (",
        ),
        (
            &["nodes", "-filter=Bogus == x"],
            "nodes: Unexpected response code: ",
        ),
    ] {
        let (code, out, err) = run(&[&["catalog"], args].concat());
        assert_eq!((code, &*out), (Some(1), ""));
        assert!(err.starts_with(&format!("Error listing {start}")), "{err}");
    }

    let all = ok(&["info"]);
    let sections: Vec<_> = all.lines().filter(|l| !l.starts_with('\t')).collect();
    assert!(
        sections.is_sorted() && sections.contains(&"raft:"),
        "{sections:?}"
    );
    assert!(all.contains("\n\tversion = 2.1.1\n"), "{all}");
}

// req: CLI-001, CLI-003, WIRE-008 (gossip.md §2.1, `ports.serf_wan = -1`)
#[test]
fn members_without_a_wan_pool() {
    let tmp = tempfile::tempdir().unwrap();
    let agent = Agent::start(&["-dev", "-serf-wan-port=-1"], tmp.path());
    let addr = agent.http_addr();
    let url = format!("http://{addr}/v1/agent/members?wan=1");
    let answer = HttpTransport::default().send("GET", &url, &BTreeMap::new(), None);
    let answer = answer.unwrap();
    assert_eq!(
        (answer.status, answer.body.trim_ascii_end()),
        (200, &b"null"[..])
    );
    let none = (Some(2), String::new(), String::new());
    assert_eq!(unsu(&addr, &["members", "-wan"]), none);
    let (code, out, err) = unsu(&addr, &["members", "-detailed"]);
    assert_eq!((code, &*err), (Some(0), ""));
    assert!(
        out.contains(",port=") && !out.contains("wan_join_port"),
        "{out}"
    );
}

// req: CLI-001, CLI-003 (cli.md §6.3, §6.6 and §6.7)
#[test]
fn operator_and_services() {
    let tmp = tempfile::tempdir().unwrap();
    let agent = Agent::start(&["-dev"], tmp.path());
    let addr = agent.http_addr();
    let run = |line: &str| unsu(&addr, &line.split(' ').collect::<Vec<_>>());
    let ok = |line: &str| {
        let (code, out, err) = run(line);
        assert_eq!((code, &*err), (Some(0), ""), "{line}: {out}");
        out
    };
    let cli = concat!(env!("CARGO_MANIFEST_DIR"), "/../../fixtures/cli/golden");
    let golden = |name: &str| fs::read_to_string(format!("{cli}/{name}")).unwrap();
    wait_until("the leader and its health", BOUND, || {
        run("operator autopilot state")
            .1
            .starts_with("Healthy:                      true\n")
    });

    let config = "operator autopilot get-config";
    assert_eq!(ok(config), golden("autopilot-get-config.stdout"));
    let line = golden("autopilot-set-config.cmd");
    let line = line.trim().strip_prefix("consul ").unwrap();
    assert_eq!(ok(line), "Configuration updated!\n");
    assert_eq!(ok(config), golden("autopilot-get-config-after.stdout"));
    assert_eq!(
        ok("operator autopilot set-config -min-quorum=1"),
        "Configuration updated!\n"
    );
    let after = golden("autopilot-get-config-after.stdout");
    assert_eq!(ok(config), after.replace("MinQuorum = 2", "MinQuorum = 1"));

    let state = ok("operator autopilot state");
    assert!(state.contains("\n      Name:            n1\n"), "{state}");
    let state: serde_json::Value =
        serde_json::from_str(&ok("operator autopilot state -format=json")).unwrap();
    let id = state["Leader"].as_str().unwrap();
    let peers = ok("operator raft list-peers");
    let row = peers.lines().nth(1).unwrap();
    assert!(
        row.contains(id) && row.contains("  leader  true ") && row.ends_with("  -"),
        "{row}"
    );
    for case in [
        "raft-transfer-leader-unknown",
        "raft-remove-peer-unknown-id",
        "raft-remove-peer-unknown-address",
    ] {
        let line = golden(&format!("{case}.cmd"));
        let (code, out, err) = run(line.trim().strip_prefix("consul ").unwrap());
        // `normalise.py`: once for each server that sent it on
        let plain = |text: &str| text.replace("rpc error making call: ", "");
        assert_eq!((code, &*out), (Some(1), ""), "{case}");
        assert_eq!(
            plain(&err),
            plain(&golden(&format!("{case}.stderr"))),
            "{case}"
        );
    }

    // cli.md §6.3
    let line = "services register -name=web";
    assert_eq!(ok(line), "Registered service: web\n");
    let line = "services deregister -id=web";
    assert_eq!(ok(line), "Deregistered service: web\n");
    let (code, _, err) = run(line);
    assert_eq!(code, Some(1));
    assert!(err.contains("Unknown service ID \"web\""), "{err}");

    let file = tmp.path().join("two.hcl");
    let two =
        "services { name = \"a\" }\nservices { id = \"b1\", name = \"b\", check { ttl = \"1m\" } }";
    fs::write(&file, two).unwrap();
    let file = file.to_str().unwrap();
    let done = ok(&format!("services register {file}"));
    assert_eq!(done, "Registered service: a\nRegistered service: b\n");
    let url = format!("http://{addr}/v1/agent/checks");
    let checks = HttpTransport::default().send("GET", &url, &BTreeMap::new(), None);
    let checks = String::from_utf8(checks.unwrap().body).unwrap();
    assert!(checks.contains("service:b1"), "{checks}");
    let done = ok(&format!("services deregister {file}"));
    assert_eq!(done, "Deregistered service: a\nDeregistered service: b1\n");
}

/// `sh -c SCRIPT`, in which `$0` is `unsu` and `$1` is `file`.
fn sh(addr: &str, script: &str, file: &Path) -> Command {
    let mut cmd = Command::new("sh");
    cmd.args(["-c", script])
        .arg(assert_cmd::cargo::cargo_bin("unsu"))
        .arg(file)
        .env("CONSUL_HTTP_ADDR", addr);
    cmd
}

fn file_names(dir: &Path) -> Vec<String> {
    let names = fs::read_dir(dir).unwrap();
    let names = names.map(|e| e.unwrap().file_name().into_string().unwrap());
    let mut names: Vec<_> = names.collect();
    names.sort();
    names
}

// req: SNAP-001, SNAP-002, CLI-003 (cli.md §6.8; rulings M7-Q24 and Q26)
#[test]
fn save_then_restore() {
    let tmp = tempfile::tempdir().unwrap();
    let agents = [0, 1].map(|_| Agent::start(&["-dev"], tmp.path()));
    let [one, two] = [agents[0].http_addr(), agents[1].http_addr()];
    let ok = |addr: &str, args: &[&str]| {
        let (code, out, err) = unsu(addr, args);
        assert_eq!((code, &*err), (Some(0), ""), "{args:?}: {out}");
        out
    };
    for addr in [&one, &two] {
        wait_until("the leader", BOUND, || {
            unsu(addr, &["kv", "get", "-recurse"]).0 == Some(0)
        });
    }
    // Values that do not pack: the snapshot is many reads and chunks long.
    let mut state = 1_u64;
    for key in 0..20 {
        let mut value = Vec::new();
        while value.len() < 500_000 {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1);
            value.extend_from_slice(&state.to_be_bytes()[..4]);
        }
        let args = ["kv", "put", &format!("big/{key}"), "-"].map(str::to_owned);
        assert_eq!(unsu_with(&one, &args, &value).0, Some(0));
    }
    ok(&two, &["kv", "put", "only/two", "x"]);

    let dir = tmp.path().join("backups");
    fs::create_dir(&dir).unwrap();
    let file = dir.join("a.snap");
    let path = file.to_str().unwrap();
    for script in [
        "umask 0; exec \"$0\" snapshot save \"$1\"",
        "chmod 644 \"$1\"; umask 0; exec \"$0\" snapshot save \"$1\"",
    ] {
        let out = sh(&one, script, &file).output().unwrap();
        assert!(out.status.success(), "{out:?}");
        let text = String::from_utf8(out.stdout).unwrap();
        let index = text.strip_prefix("Saved and verified snapshot to index ");
        assert!(index.unwrap().trim_end().parse::<u64>().unwrap() > 20);
        let mode = fs::metadata(&file).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
        assert_eq!(file_names(&dir), ["a.snap"]);
    }
    let saved = fs::read(&file).unwrap();
    assert!(saved.len() > 9_000_000, "{}", saved.len());

    // What a full disk does, at some 4 MB: the write fails in the middle.
    let script = "trap '' XFSZ; ulimit -f 8000; exec \"$0\" snapshot save \"$1\"";
    let out = sh(&one, script, &file).output().unwrap();
    let err = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(1), "{err}");
    let want = "Error writing unverified snapshot file: file too large\n";
    assert!(err.contains(want), "{err}");
    // Not `assert_eq!`: it would print megabytes.
    assert!(fs::read(&file).unwrap().iter().eq(&saved));
    assert_eq!(file_names(&dir), ["a.snap"]);

    // req: SNAP-003: a snapshot of unsu
    let info = ok(&two, &["snapshot", "inspect", "-kvdetails", path]);
    assert!(info.contains("\n KVS "), "{info}");
    assert!(info.contains("\n big/19 "), "{info}");

    let restored = "Restored snapshot\n";
    assert_eq!(ok(&two, &["snapshot", "restore", path]), restored);
    let all = ok(&two, &["kv", "export"]);
    assert!(all.bytes().eq(ok(&one, &["kv", "export"]).bytes()) && all.contains("big/19"));
    assert!(!all.contains("only/two"));

    // req: SNAP-001: saves that overlap all the time still give backups.
    fs::write(&file, "old").unwrap();
    let twelve: Vec<_> = (0..12)
        .map(|_| {
            let mut cmd = sh(&one, "exec \"$0\" snapshot save \"$1\"", &file);
            let save = cmd.stdout(Stdio::piped()).stderr(Stdio::piped()).spawn();
            std::thread::sleep(std::time::Duration::from_millis(100));
            save.unwrap()
        })
        .collect();
    let mut done = 0;
    for save in twelve {
        let out = save.wait_with_output().unwrap();
        let err = String::from_utf8(out.stderr).unwrap();
        if out.status.success() {
            done += 1;
        } else {
            assert!(err.contains(": another save holds "), "{err}");
        }
    }
    assert!(done > 0);
    ok(&one, &["snapshot", "inspect", path]);
    assert_eq!(file_names(&dir), ["a.snap"]);

    ok(
        &one,
        &["snapshot", "save", "-append-filename=version,dc", path],
    );
    assert_eq!(file_names(&dir), ["a-2.1.1-dc1.snap", "a.snap"]);
    // A name without a directory.
    let script = "cd \"${1%/*}\" && exec \"$0\" snapshot save b.snap";
    let out = sh(&one, script, &file).output().unwrap();
    assert!(out.status.success(), "{out:?}");
    assert_eq!(file_names(&dir), ["a-2.1.1-dc1.snap", "a.snap", "b.snap"]);

    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../fixtures/snapshot/consul-2.1.1/snapshot.snap"
    );
    assert_eq!(ok(&two, &["snapshot", "restore", path]), restored);
    // Its populate.sh; the session on a node that is no member here may end, with its key.
    let all = ok(&two, &["kv", "get", "-recurse", "app/config/"]);
    assert_eq!(all, "app/config/a:alpha\napp/config/b:beta\n");
}

// req: SNAP-001 (ruling M7-Q24)
#[test]
fn a_signal_ends_a_save_without_a_trace() {
    let tmp = tempfile::tempdir().unwrap();
    let file = tmp.path().join("a.snap");
    fs::write(&file, "old").unwrap();
    // It sends the half, and then nothing.
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    std::thread::spawn(move || {
        let mut open = Vec::new();
        for stream in listener.incoming() {
            let mut stream = stream.unwrap();
            let _ = stream.read(&mut [0; 4096]);
            let head = "HTTP/1.1 200 OK\r\nX-Consul-Index: 7\r\nContent-Length: 9\r\n\r\nhalf";
            stream.write_all(head.as_bytes()).unwrap();
            open.push(stream);
        }
    });
    for (before, signal) in [
        ("", Signal::SIGINT),
        ("", Signal::SIGTERM),
        // As of a shell script with `&`.
        ("trap '' INT;", Signal::SIGINT),
    ] {
        let script = format!("{before} exec \"$0\" snapshot save \"$1\"");
        let mut cmd = sh(&addr, &script, &file);
        let child = cmd.stdout(Stdio::piped()).stderr(Stdio::piped()).spawn();
        let child = child.unwrap();
        let part = tmp.path().join("a.snap.unverified");
        wait_until("the first bytes", BOUND, || {
            fs::metadata(&part).is_ok_and(|m| m.len() > 0)
        });
        kill(Pid::from_raw(child.id().try_into().unwrap()), signal).unwrap();
        let out = child.wait_with_output().unwrap();
        assert_eq!((out.status.code(), &*out.stdout), (Some(1), &b""[..]));
        assert_eq!(out.stderr, b"Error saving snapshot: stopped by a signal\n");
        assert_eq!(fs::read(&file).unwrap(), b"old");
        assert_eq!(file_names(tmp.path()), ["a.snap"]);
    }
}

// req: SNAP-002, CLI-004: whoever presses Ctrl-C learns that it may be done.
#[test]
fn a_signal_in_a_restore_says_what_may_be() {
    let file = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../fixtures/snapshot/consul-2.1.1/snapshot.snap"
    );
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    for signal in [Signal::SIGINT, Signal::SIGTERM] {
        let script = "exec \"$0\" snapshot restore \"$1\"";
        let mut cmd = sh(&addr, script, Path::new(file));
        let child = cmd.stdout(Stdio::piped()).stderr(Stdio::piped()).spawn();
        let child = child.unwrap();
        // It reads the beginning, and never answers.
        let (mut stream, _) = listener.accept().unwrap();
        stream.read_exact(&mut [0; 4]).unwrap();
        kill(Pid::from_raw(child.id().try_into().unwrap()), signal).unwrap();
        let out = child.wait_with_output().unwrap();
        assert_eq!((out.status.code(), &*out.stdout), (Some(1), &b""[..]));
        let want = "Error restoring snapshot: stopped by a signal\n\
                    The restore may still be applied: look before you try again.\n";
        assert_eq!(String::from_utf8(out.stderr).unwrap(), want);
    }
}

// req: SNAP-003, SEC-004 (ruling M7-Q27)
#[test]
#[ignore = "a measurement"]
fn inspect_of_a_large_snapshot() {
    let tmp = tempfile::tempdir().unwrap();
    let file = tmp.path().join("a.snap");
    let meta = kiyome_snapshot::SnapshotMeta {
        version: 1,
        id: "2-55-1".into(),
        index: 55,
        term: 2,
        peers: Vec::new(),
        configuration: kiyome_snapshot::Configuration { servers: vec![] },
        configuration_index: 1,
        size: 0,
    };
    let mut head = Vec::new();
    kiyome_snapshot::StateBin::write_header(&mut head, 55).unwrap();
    let mut small = b"\x02\x82\xa3Key\xa3a/b\xa5Value\xc5\x03\xd5".to_vec();
    small.resize(1000, b'x');
    let small = small.repeat(1000);
    let zeros = vec![0; 1_000_000];
    // 200 MB of records; then one that says it has 4 GiB, and 500 MB behind it.
    let one = b"\x02\xc6\xff\xff\xff\xff".to_vec();
    for (head, piece, times, megabytes, want) in [
        (
            head.clone(),
            &small,
            200,
            64,
            "KVS        200000      190.7MB",
        ),
        (
            [head, one].concat(),
            &zeros,
            500,
            384,
            "a record is larger than",
        ),
    ] {
        let len = u64::try_from(head.len() + times * piece.len()).unwrap();
        let out = std::io::BufWriter::new(fs::File::create(&file).unwrap());
        kiyome_snapshot::write_archive_with(out, &meta, len, 0, |out| {
            out.write_all(&head)?;
            (0..times).try_for_each(|_| out.write_all(piece))
        })
        .unwrap();
        let script = format!(
            "ulimit -d {}; exec \"$0\" snapshot inspect -kvdetails \"$1\"",
            megabytes * 1024
        );
        let at = std::time::Instant::now();
        let out = sh("127.0.0.1:1", &script, &file).output().unwrap();
        let text = [out.stdout, out.stderr].concat();
        let text = String::from_utf8_lossy(&text);
        assert!(text.contains(want), "{text}");
        println!(
            "{want}: {:?}, {} bytes",
            at.elapsed(),
            fs::metadata(&file).unwrap().len()
        );
    }
}
