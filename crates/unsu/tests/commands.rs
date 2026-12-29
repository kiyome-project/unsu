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
use std::process::Command;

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
