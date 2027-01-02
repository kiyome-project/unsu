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
use std::path::Path;
use std::time::Duration;

use agent::{Agent, BOUND, runs, wait_until};
use kiyome_xtask::fixtures::{HttpTransport, Transport as _};
use nix::sys::signal::Signal;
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
    assert_eq!(value(c1, &id, "c1/out/00000"), "out\nerr\n");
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
