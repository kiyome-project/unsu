//! Events of users over the whole program: a server and a client agent, both on loopback, and
//! `unsu event` (`events.md` §2).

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
use nix::sys::signal::Signal;
use serde_json::Value;

/// A payload that no log may show, and how it looks in JSON.
const PAYLOAD: &str = "unsu-test-payload";
const ENCODED: &str = "dW5zdS10ZXN0LXBheWxvYWQ=";

fn send(agent: &Agent, method: &str, path: &str, body: &str) -> (u16, String) {
    let url = format!("http://{}{path}", agent.http_addr());
    let body = (!body.is_empty()).then_some(body.as_bytes());
    let answer = HttpTransport::default().send(method, &url, &BTreeMap::new(), body);
    let answer = answer.unwrap();
    (answer.status, String::from_utf8(answer.body).unwrap())
}

/// The names of the events that `agent` lists, in order, with their payloads.
fn listed(agent: &Agent) -> Vec<(String, String)> {
    let (status, body) = send(agent, "GET", "/v1/event/list", "");
    assert_eq!(status, 200, "{body}");
    let all: Vec<Value> = serde_json::from_str(&body).unwrap();
    let text = |v: &Value| v.as_str().unwrap_or_default().to_owned();
    all.iter()
        .map(|e| (text(&e["Name"]), text(&e["Payload"])))
        .collect()
}

// req: EVT-001, CLI-001, API-007, SEC-004
#[test]
fn an_event_reaches_whom_it_is_for() {
    let tmp = tempfile::tempdir().unwrap();
    let mut server = Agent::start(&["-dev", "-log-level=trace"], tmp.path());
    let (join, data) = (
        format!("-retry-join=127.0.0.1:{}", server.ports[1]),
        format!("-data-dir={}", tmp.path().join("c1").display()),
    );
    let args = ["-node=c1", "-retry-interval=1s", "-log-level=trace"];
    let mut client = Agent::start(&[&args[..], &[&join, &data]].concat(), tmp.path());
    wait_until("the client to have a server", BOUND, || {
        send(&client, "GET", "/v1/health/node/c1", "")
            .1
            .contains("serfHealth")
    });
    let service = "{\"Name\": \"web\", \"Tags\": [\"v1\"]}";
    let (status, text) = send(&client, "PUT", "/v1/agent/service/register", service);
    assert_eq!(status, 200, "{text}");

    let event = |agent: &Agent, args: &[&str]| {
        let mut cmd = Command::new(assert_cmd::cargo::cargo_bin("unsu"));
        cmd.env_clear().env("CONSUL_HTTP_ADDR", agent.http_addr());
        let out = cmd.arg("event").args(args).output().unwrap();
        let text = |bytes| String::from_utf8(bytes).unwrap();
        (out.status.code(), text(out.stdout), text(out.stderr))
    };
    for (by, args) in [
        (
            &server,
            &["-name=of-web", "-service=^web$", "-tag=^v", PAYLOAD][..],
        ),
        (&client, &["-name=of-n1", "-node=^n1$", PAYLOAD]),
        (&client, &["-name=of-all", PAYLOAD]),
    ] {
        let (code, out, err) = event(by, args);
        assert_eq!((code, &*err), (Some(0), ""), "{args:?}");
        assert!(out.starts_with("Event ID: ") && out.len() == 47, "{out}");
        // One after the other: two at once can come in any order.
        wait_until("the event", BOUND, || {
            let name = args[0].trim_start_matches("-name=");
            let has = |a: &&&Agent| listed(a).last().is_some_and(|(last, _)| last == name);
            [&server, &client].iter().any(|a| has(&a))
        });
    }
    let want = |names: [&str; 2]| names.map(|n| (n.to_owned(), ENCODED.to_owned()));
    for (agent, names) in [
        (&server, ["of-n1", "of-all"]),
        (&client, ["of-web", "of-all"]),
    ] {
        wait_until("the last event", BOUND, || listed(agent).len() == 2);
        assert_eq!(listed(agent), want(names));
    }

    // What is refused is not in a log or an error either.
    let long = PAYLOAD.repeat(20);
    let (code, _, err) = event(&client, &["-name=long", &long]);
    let want = "Error firing event: Unexpected response code: 413 (Event payload too large, \
                received 340 bytes";
    assert!(code == Some(1) && err.starts_with(want), "{err}");
    let name = "-name=".to_owned() + &"n".repeat(200);
    let (code, _, err) = event(&client, &[&name, &PAYLOAD.repeat(8)]);
    let want = "500 (rpc error making call: error broadcasting event: user event exceeds";
    assert!(code == Some(1) && err.contains(want), "{err}");
    for text in [server.log(), client.log(), err] {
        assert!(!text.contains(PAYLOAD) && !text.contains(ENCODED), "{text}");
        assert!(
            !text.contains(&format!("{:?}", PAYLOAD.as_bytes())),
            "{text}"
        );
    }
    assert!(client.has("new event"), "{}", client.log());
    // Only so their coverage is written.
    for agent in [&mut client, &mut server] {
        agent.signal(Signal::SIGINT);
        agent.ended();
    }
}
