use std::ffi::OsStr;
use std::io;

use serde_json::{Value, json};

use crate::command::tests::{Ran, asked, golden, talk};
use crate::io::Exit;
use crate::kv::tests::{Broken, ok};

/// Runs `unsu operator LINE`; what it did and its standard output.
fn operator(line: &str, answers: Vec<Option<(u16, String)>>) -> (Ran, String) {
    let words = ["operator"].into_iter().chain(line.split_whitespace());
    let args: Vec<_> = words.map(OsStr::new).collect();
    let mut out = Vec::new();
    let ran = talk(&args, b"", &mut out, answers);
    (ran, String::from_utf8(out).expect("UTF-8"))
}

fn config() -> Value {
    json!({"CleanupDeadServers": true, "LastContactThreshold": "200ms", "MaxTrailingLogs": 250,
           "MinQuorum": 0, "ServerStabilizationTime": "10s", "RedundancyZoneTag": "",
           "DisableUpgradeMigration": false, "UpgradeVersionTag": "", "CreateIndex": 5,
           "ModifyIndex": 9, "FromTheFuture": {"a": 1}})
}

// req: CLI-001, CLI-003 (`fixtures/cli/golden`)
#[test]
fn golden_cases() {
    const UNKNOWN: &str = "rpc error making call: ";
    let unknown = |what: &str| {
        let body = format!("{UNKNOWN}{what} was not found in the Raft configuration");
        Some((500, body))
    };
    let config = config().to_string();
    let transferred = r#"{"Success":true}"#;
    for (case, answers, sent) in [
        (
            "autopilot-get-config",
            vec![ok(&config)],
            "GET /v1/operator/autopilot/configuration",
        ),
        (
            "autopilot-set-config-none",
            vec![ok(&config), ok("true")],
            "PUT /v1/operator/autopilot/configuration?cas=9",
        ),
        ("autopilot-state-bad-format", vec![], ""),
        (
            "raft-transfer-leader-any",
            vec![ok(transferred)],
            "POST /v1/operator/raft/transfer-leader",
        ),
        (
            "raft-transfer-leader-unknown",
            vec![Some((
                500,
                "Could not find address for server id nope".to_owned(),
            ))],
            "POST /v1/operator/raft/transfer-leader?id=nope",
        ),
        ("raft-remove-peer-none", vec![], ""),
        (
            "raft-remove-peer-unknown-id",
            vec![unknown("id \"nope\"")],
            "DELETE /v1/operator/raft/peer?id=nope",
        ),
        (
            "raft-remove-peer-unknown-address",
            vec![unknown("address \"1.2.3.4:8300\"")],
            "DELETE /v1/operator/raft/peer?address=1.2.3.4%3A8300",
        ),
        (
            "raft-remove-peer-id",
            vec![ok("")],
            "DELETE /v1/operator/raft/peer?id=00000000-0000-4000-8000-000000000003",
        ),
    ] {
        let read = |what| golden(&format!("{case}.{what}"));
        let line = read("cmd");
        let line = line.strip_prefix("consul operator ").expect(case);
        let (ran, out) = operator(line, answers);
        let code = if ran.exit == Exit::Ok { "0" } else { "1" };
        let got = (code, &*out, &*ran.err);
        assert_eq!(
            got,
            (read("code").trim(), &*read("stdout"), &*read("stderr")),
            "{case}"
        );
        let last = ran.requests.last().map_or("", |(line, _)| line);
        assert_eq!(last, sent, "{case}");
    }
}

// req: CLI-003 (cli.md §6.6; ruling M7-Q22)
#[test]
fn set_config_keeps_the_rest() {
    let run = |flags: &str| {
        let line = format!("autopilot set-config {flags}");
        let (ran, out) = operator(&line, vec![ok(&config().to_string()), ok("true")]);
        assert_eq!(
            (ran.exit, &*out),
            (Exit::Ok, "Configuration updated!\n"),
            "{flags}"
        );
        assert_eq!(
            ran.requests[0].0,
            "GET /v1/operator/autopilot/configuration"
        );
        serde_json::from_slice::<Value>(&ran.requests[1].1).expect("JSON")
    };
    assert_eq!(run(""), config());
    for (flag, name, value) in [
        (
            "-cleanup-dead-servers=F",
            "CleanupDeadServers",
            json!(false),
        ),
        (
            "-cleanup-dead-servers false",
            "CleanupDeadServers",
            json!(false),
        ),
        (
            "-last-contact-threshold=250ms",
            "LastContactThreshold",
            json!("250ms"),
        ),
        ("-max-trailing-logs=300", "MaxTrailingLogs", json!(300)),
        ("-min-quorum=2", "MinQuorum", json!(2)),
        (
            "-server-stabilization-time=1h",
            "ServerStabilizationTime",
            json!("1h0m0s"),
        ),
        // An old index would only be refused.
        ("-stale -min-quorum=2", "MinQuorum", json!(2)),
    ] {
        let mut want = config();
        want[name] = value;
        assert_eq!(run(flag), want, "{flag}");
    }
}

// req: CLI-003 (ruling M7-Q22): 0 would be written for it, or shown as if it were true.
#[test]
fn a_field_that_the_server_leaves_out() {
    for name in [
        "CleanupDeadServers",
        "LastContactThreshold",
        "MaxTrailingLogs",
        "MinQuorum",
        "ServerStabilizationTime",
        "ModifyIndex",
    ] {
        let mut config = config();
        config.as_object_mut().expect("an object").remove(name);
        for line in ["autopilot set-config -min-quorum=3", "autopilot get-config"] {
            let answers = vec![ok(&config.to_string()), ok("true")];
            let (ran, out) = operator(line, answers);
            assert_eq!((ran.exit, &*out), (Exit::Error, ""), "{name}");
            assert_eq!(ran.requests.len(), 1, "{name}");
            let want = format!("the answer has no {name}\n");
            assert!(ran.err.ends_with(&want), "{}", ran.err);
        }
    }
}

// req: CLI-003 (`http-api.md` §7.3: the true answer is empty)
#[test]
fn the_answer_of_somebody_else_is_no_success() {
    let (ran, out) = operator("raft remove-peer -id=a", vec![ok("<html>")]);
    assert_eq!((ran.exit, &*out), (Exit::Error, ""));
    let want = ": this is not the answer of an agent, which is empty\n";
    assert!(ran.err.contains(want), "{}", ran.err);
    assert!(ran.err.contains("The write may have been done"));
}

// req: CLI-003 (`fixtures/cli/more/f13-operator.txt`; ruling M7-Q22)
#[test]
fn two_at_once_lose_nothing() {
    let config = || ok(&config().to_string());
    let (ran, out) = operator(
        "autopilot set-config -min-quorum=3",
        vec![config(), ok("false")],
    );
    let want = "Configuration could not be atomically updated, please try again\n";
    assert_eq!((ran.exit, &*out, &*ran.err), (Exit::Error, want, ""));
    assert_eq!(
        ran.requests[1].0,
        "PUT /v1/operator/autopilot/configuration?cas=9"
    );
}

const NO_ID: &str =
    "Error transfering leadership: -id is empty. Without -id any other server may lead";

// req: CLI-001 (`fixtures/cli/more/f13-operator.txt`; rulings M7-Q8 and Q23): nothing is sent.
#[test]
fn what_is_refused() {
    for (line, want) in [
        (
            "raft remove-peer -id=a -address=1.2.3.4:8300",
            "Error removing peer: cannot give both an address and id",
        ),
        (
            "autopilot set-config -last-contact-threshold=5",
            "invalid value \"5\" for flag -last-contact-threshold: time: missing unit in duration \
             \"5\"",
        ),
        (
            "autopilot set-config -max-trailing-logs=-1",
            "invalid value \"-1\" for flag -max-trailing-logs: strconv.ParseUint: parsing \"-1\": \
             invalid syntax",
        ),
        (
            "autopilot set-config -min-quorum=x",
            "invalid value \"x\" for flag -min-quorum: strconv.ParseUint: parsing \"x\": invalid \
             syntax",
        ),
        (
            "autopilot set-config -min-quorum=18446744073709551616",
            "invalid value \"18446744073709551616\" for flag -min-quorum: strconv.ParseUint: parsing \
             \"18446744073709551616\": value out of range",
        ),
        (
            "autopilot set-config -cleanup-dead-servers=maybe",
            "invalid boolean value \"maybe\" for -cleanup-dead-servers: strconv.ParseBool: parsing \
             \"maybe\": invalid syntax",
        ),
        (
            "autopilot set-config -redundancy-zone-tag=z",
            "-redundancy-zone-tag needs Consul Enterprise",
        ),
        (
            "autopilot set-config -disable-upgrade-migration=true",
            "-disable-upgrade-migration needs Consul Enterprise",
        ),
        (
            "autopilot set-config min-quorum=3",
            "Too many arguments (expected 0, got 1)",
        ),
        // A shell variable that is not set.
        ("raft transfer-leader -id=", NO_ID),
        (
            "autopilot set-config -cleanup-dead-servers",
            "-cleanup-dead-servers needs a value",
        ),
        (
            "raft transfer-leader s2",
            "Too many arguments (expected 0, got 1)",
        ),
    ] {
        let (ran, out) = operator(line, vec![]);
        assert_eq!(
            (ran.exit, &*out, ran.requests.len()),
            (Exit::Error, "", 0),
            "{line}"
        );
        assert_eq!(ran.err.lines().next(), Some(want));
    }
    // As `"$X"` with a blank in it, or nothing.
    for id in ["", " "] {
        let args = ["operator", "raft", "transfer-leader", "-id", id];
        let ((exit, _, err), line) = asked(&args, 200, r#"{"Success":true}"#);
        assert_eq!(
            (exit, &*err, &*line),
            (Exit::Error, &*format!("{NO_ID}\n"), "")
        );
    }
}

// req: CLI-003 (`fixtures/cli/golden/autopilot-state*`)
#[test]
fn state() {
    let json = golden("autopilot-state-json.stdout");
    let json = json.replace("\"<n>\"", "7").replace("<v>", "5ms");
    let whole = |text: &str| text.replace("<status>", "leader").replace("<id>", "a");
    let json = whole(&json);
    let run = |line: &str, answer: &str| {
        let ((exit, out, err), _) = asked(&line.split(' ').collect::<Vec<_>>(), 200, answer);
        assert_eq!((exit, &*err), (Exit::Ok, ""));
        out
    };
    assert_eq!(run("operator autopilot state -format=json", &json), json);
    let want = golden("autopilot-state.stdout");
    let want = want.replace("Last Contact:    <n>", "Last Contact:    5ms");
    let got = run("operator autopilot state", &json);
    assert_eq!(got, whole(&want.replace("<n>", "7")));
    // A name does not steer the terminal, and in JSON it is as the server writes it.
    let odd = json.replace("server-1", "a\\u001b\\u003cb");
    let got = run("operator autopilot state", &odd);
    assert!(got.contains("Name:            a\\x1b<b\n"), "{got}");
    assert_eq!(run("operator autopilot state -format=json", &odd), odd);
}

// req: CLI-003 (cli.md §6.7, `fixtures/cli/more/f13-operator.txt`)
#[test]
fn list_peers() {
    let server = |n: u64, leader: bool, index: u64| {
        json!({"ID": format!("id-{n}"), "Node": format!("server-{n}"), "Address": format!("[::{n}]:8300"),
               "Leader": leader, "ProtocolVersion": "3", "Voter": n != 4, "LastIndex": index})
    };
    let run = |args: &[&str], servers: Vec<Value>| {
        let answer = json!({"Index": 0, "Servers": servers}).to_string();
        let ((exit, out, err), sent) = asked(args, 200, &answer);
        assert_eq!((exit, &*err), (Exit::Ok, ""));
        (out, sent)
    };
    let servers = vec![
        server(1, false, 9),
        server(2, true, 10),
        server(3, false, 10),
        server(4, false, 5),
    ];
    // An argument is no error, as recorded.
    let (out, sent) = run(&["operator", "raft", "list-peers", "x"], servers);
    let want = "\
Node      ID    Address      State     Voter  RaftProtocol  Commit Index  Trails Leader By
server-1  id-1  [::1]:8300  follower  true   3             9             1 commit
server-2  id-2  [::2]:8300  leader    true   3             10            -
server-3  id-3  [::3]:8300  follower  true   3             10            0 commits
server-4  id-4  [::4]:8300  follower  false  3             5             5 commits
"
    .replace("Address      ", "Address     ");
    assert_eq!(
        (&*out, &*sent),
        (&*want, "GET /v1/operator/raft/configuration HTTP/1.1")
    );
    // Without a leader
    let args = ["operator", "raft", "list-peers", "-stale"];
    let (out, sent) = run(&args, vec![server(1, false, 9)]);
    assert!(out.ends_with("  18446744073709551607 commits\n"), "{out}");
    assert_eq!(sent, "GET /v1/operator/raft/configuration?stale= HTTP/1.1");
}

// req: CLI-003 (`fixtures/cli/more/f13-operator.txt`)
#[test]
fn without_a_leader() {
    for (line, start) in [
        (
            "raft list-peers",
            "Error getting peers: Failed to retrieve raft configuration",
        ),
        ("autopilot state", "Error querying Autopilot state"),
        (
            "autopilot get-config",
            "Error querying Autopilot configuration",
        ),
        (
            "autopilot set-config",
            "Error querying Autopilot configuration",
        ),
    ] {
        let (ran, out) = operator(line, vec![Some((500, "No cluster leader".to_owned()))]);
        let want = format!("{start}: Unexpected response code: 500 (No cluster leader)\n");
        assert_eq!((ran.exit, &*out, &*ran.err), (Exit::Error, "", &*want));
    }
}

// req: CLI-003 (rulings M7-Q12, Q15 and Q23)
#[test]
fn a_write_whose_end_nobody_sees() {
    let maybe = "The write may have been done: read before you write again.";
    let peers = "`unsu operator raft list-peers` shows how it stands.";
    let config = config().to_string();
    for (line, before, answer, more) in [
        ("raft remove-peer -id=a", vec![], "", Some(peers)),
        (
            "raft transfer-leader",
            vec![],
            r#"{"Success":true}"#,
            Some(peers),
        ),
        ("autopilot set-config", vec![ok(&config)], "true", None),
    ] {
        let mut answers = before.clone();
        answers.push(None);
        let (ran, _) = operator(line, answers);
        let lines: Vec<_> = ran.err.lines().skip(1).collect();
        let want: Vec<_> = more.into_iter().chain([maybe]).collect();
        assert_eq!((ran.exit, lines), (Exit::Error, want), "{line}");

        let mut answers = before;
        answers.push(ok(answer));
        let args: Vec<_> = ["operator"]
            .into_iter()
            .chain(line.split(' '))
            .map(OsStr::new)
            .collect();
        let ran = talk(&args, b"", &mut Broken(io::ErrorKind::StorageFull), answers);
        assert_eq!(ran.exit, Exit::Error);
        assert_eq!(
            ran.err.lines().nth(1),
            Some("The write was done."),
            "{line}"
        );
    }
    let (ran, _) = operator("raft transfer-leader", vec![ok(r#"{"Success":false}"#)]);
    assert!(ran.err.contains("the server refused"), "{}", ran.err);

    // Nothing was written, and the other writes end so when they were done.
    for kind in [io::ErrorKind::StorageFull, io::ErrorKind::BrokenPipe] {
        let args = ["operator", "autopilot", "set-config"].map(OsStr::new);
        let answers = vec![ok(&config), ok("false")];
        let ran = talk(&args, b"", &mut Broken(kind), answers);
        let want = "Configuration could not be atomically updated, please try again\n";
        assert_eq!((ran.exit, &*ran.err), (Exit::Error, want));
    }
}
