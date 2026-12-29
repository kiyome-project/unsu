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
use std::io::Write as _;
use std::process::{Command, Stdio};

use agent::{Agent, BOUND, wait_until};
use kiyome_xtask::fixtures::{HttpTransport, Transport as _};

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
        let (code, out, err) = unsu_with(&addr, &args, &stdin);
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

    // ruling: M7-Q19
    let (code, out, err) = run("services register -name=web");
    assert_eq!((code, &*out), (Some(1), ""));
    assert!(
        err.contains("unsu servers do not take services of an agent yet"),
        "{err}"
    );
}
