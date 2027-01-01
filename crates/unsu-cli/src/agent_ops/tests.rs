use std::collections::BTreeSet;

use serde_json::{Value, json};
use unsu_structs::base64;

use crate::command::tests::{agent_case, asked, unsu};
use crate::io::Exit;

// req: CLI-001, CLI-003 (`keygen`, `keygen-argument`)
#[test]
fn keys_are_random_and_32_bytes() {
    let keys: BTreeSet<_> = (0..20)
        .map(|i| {
            let args = if i % 2 == 0 {
                &["keygen"][..]
            } else {
                &["keygen", "x"]
            };
            let (exit, out, err) = unsu(args);
            assert_eq!((exit, &*err), (Exit::Ok, ""));
            let key = out.strip_suffix('\n').expect("a line");
            let bytes = base64(key.as_bytes()).expect("Base64");
            assert_eq!((key.len(), bytes.len()), (44, 32));
            assert_ne!(bytes, [0; 32]);
            bytes
        })
        .collect();
    assert_eq!(keys.len(), 20);
}

const NO_REASON: &str = "Maintenance mode is enabled for this node, but no reason was provided. This \
                         is a default message.";

fn check(id: &str, service: &str, notes: &str) -> Value {
    json!({"CheckID": id, "ServiceID": service, "Notes": notes, "Status": "critical"})
}

// req: CLI-001, CLI-002, CLI-003
#[test]
fn maint_as_recorded() {
    let node = |why: &str| json!({"_node_maintenance": check("_node_maintenance", "", why)});
    let mut both = node("two words");
    let id = "_service_maintenance:web-1";
    both[id] = check(id, "web-1", "upgrade");
    both["web-http"] = check("web-http", "web-1", "another check");
    for (case, checks) in [
        ("maint-argument", json!({})),
        ("maint-both", json!({})),
        ("maint-disable-again", json!({})),
        ("maint-disable", json!({})),
        ("maint-enable-again-reason", json!({})),
        ("maint-enable", json!({})),
        ("maint-enable-reason", json!({})),
        ("maint-reason-alone", json!({})),
        ("maint-service-alone", json!({})),
        ("maint-service-disable", json!({})),
        ("maint-service-enable", json!({})),
        ("maint-service-unknown", json!({})),
        ("maint-service-unknown-disable", json!({})),
        ("maint-status-again", node(NO_REASON)),
        ("maint-status-both", both),
        ("maint-status", node(NO_REASON)),
        ("maint-status-none", json!({})),
        ("maint-status-reason", node("two words")),
        ("gone-maint", json!({})),
        ("gone-maint-disable", json!({})),
        ("gone-maint-enable", json!({})),
        ("gone-maint-enable-service", json!({})),
    ] {
        let unknown = "Unknown service ID \"web\". Ensure that the service ID is passed, not the \
                       service name.";
        let (got, mut want) = agent_case(case, move |path| match path {
            "/v1/agent/self" => (200, r#"{"Config": {"NodeName": "client-1"}}"#.to_owned()),
            "/v1/agent/checks" => (200, checks.to_string()),
            path if path.starts_with("/v1/agent/service/maintenance/web?") => {
                (404, unknown.to_owned())
            }
            _ => (200, String::new()),
        });
        if case == "maint-status-both" {
            // `normalise.py` sorted its blocks, and left a newline of an empty text.
            want.2.clear();
        }
        assert_eq!(got, want, "{case}");
    }
}

// req: CLI-001 (`http-api.md` §4.2)
#[test]
fn the_requests_of_maint() {
    for (args, want) in [
        (&["-enable"][..], "maintenance?enable=true&reason="),
        (
            &["-enable", "-reason=a b&c"],
            "maintenance?enable=true&reason=a+b%26c",
        ),
        (&["-disable"], "maintenance?enable=false"),
        (
            &["-enable", "-service=a/b"],
            "service/maintenance/a%2Fb?enable=true&reason=",
        ),
        (
            &["-disable", "-service=web"],
            "service/maintenance/web?enable=false",
        ),
    ] {
        let (_, line) = asked(&[&["maint"], args].concat(), 200, "");
        assert_eq!(line, format!("PUT /v1/agent/{want} HTTP/1.1"));
    }
    // Of a script whose variable is empty: not the whole node.
    for action in ["-enable", "-disable"] {
        let ((exit, out, err), line) = asked(&["maint", action, "-service="], 200, "");
        assert_eq!((exit, &*out, &*line), (Exit::Error, "", ""));
        assert!(
            err.starts_with("-service needs the ID of a service"),
            "{err}"
        );
    }
    // What others wrote is no order for the terminal.
    let odd =
        json!({"_node_maintenance": {"CheckID": "_node_maintenance", "Notes": "a\u{1b}[2J\nb"}});
    let (got, _) = asked(&["maint"], 200, &odd.to_string());
    assert!(got.1.ends_with("  Reason: a\\x1b[2J\\nb\n\n"), "{}", got.1);
}

// req: CLI-001, CLI-002, CLI-003
#[test]
fn join_and_leave_as_recorded() {
    let refused = "1 error occurred:\n\t* failed to join <net>.11:1: dial tcp <net>.11:1: connect: \
                   connection refused\n\n";
    let enterprise =
        "Invalid query parameter: \"partition\" - Partitions are a Consul Enterprise feature";
    for case in [
        "force-leave-failed",
        "force-leave-left",
        "force-leave-partition",
        "force-leave-prune",
        "force-leave-unknown",
        "force-leave-unknown-prune",
        "force-leave-wan-client",
        "gone-force-leave-x",
        "gone-join-1.2.3.4",
        "gone-leave",
        "join-one",
        "join-partition",
        "join-refused",
        "join-refused-one-of-two",
        "join-self",
        "join-two",
        "join-wan-client",
        "leave",
    ] {
        let (got, want) = agent_case(case, move |path| {
            let (route, query) = path.split_once('?').unwrap_or((path, ""));
            let why = if query.contains("partition=default") {
                return (400, enterprise.to_owned());
            } else if route == "/v1/agent/force-leave/nope" && query.contains("wan=1") {
                "Must be a server to force-leave a node from the WAN cluster"
            } else if route == "/v1/agent/force-leave/nope" {
                "agent: No node found with name 'nope'"
            } else if query.contains("wan=1") {
                "Must be a server to join WAN cluster"
            } else if route.ends_with("11%3A1") {
                refused
            } else {
                return (200, String::new());
            };
            (500, why.to_owned())
        });
        assert_eq!(got, want, "{case}");
    }
    // The first line is the recorded one, what follows is the usage.
    for case in [
        "force-leave-none",
        "force-leave-two",
        "join-none",
        "leave-argument",
    ] {
        let (got, want) = agent_case(case, |path| panic!("{path}"));
        assert_eq!(got.0, want.0, "{case}");
        let first = |text: &str| {
            let line = text.lines().next().unwrap_or_default();
            line.replace("consul", "unsu")
        };
        assert_eq!(first(&got.1), first(&want.1), "{case}");
        assert_eq!(first(&got.2), first(&want.2), "{case}");
    }
}

// req: CLI-001 (agent-operations.md §3)
#[test]
fn the_requests_of_join_and_force_leave() {
    for (args, want) in [
        (&["join", "-wan", "a/b"][..], "join/a%2Fb?wan=1"),
        (
            &["force-leave", "-prune", "-wan", "n.dc2"],
            "force-leave/n.dc2?prune=1&wan=1",
        ),
        (&["leave"], "leave"),
    ] {
        let (_, line) = asked(args, 200, "");
        assert_eq!(line, format!("PUT /v1/agent/{want} HTTP/1.1"));
    }
}
