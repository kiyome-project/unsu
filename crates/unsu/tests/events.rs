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
use std::path::Path;
use std::process::Command;
use std::time::{Duration, Instant};

use agent::{Agent, BOUND, wait_until};
use kiyome_xtask::fixtures::{HttpTransport, Transport as _};
use nix::sys::signal::Signal;
use serde_json::{Value, json};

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

/// The client agent c1 of `server`, when it has joined.
fn joined(server: &Agent, tmp: &Path) -> Agent {
    let (join, data) = (
        format!("-retry-join=127.0.0.1:{}", server.ports[1]),
        format!("-data-dir={}", tmp.join("c1").display()),
    );
    let args = ["-node=c1", "-retry-interval=1s", "-log-level=trace"];
    let client = Agent::start(&[&args[..], &[&join, &data]].concat(), tmp);
    wait_until("the client to have a server", BOUND, || {
        send(&client, "GET", "/v1/health/node/c1", "")
            .1
            .contains("serfHealth")
    });
    client
}

// req: EVT-001 (`events.md` §2.2)
#[test]
fn an_agent_that_joins_later_lists_no_old_event() {
    let tmp = tempfile::tempdir().unwrap();
    let mut server = Agent::start(&["-dev"], tmp.path());
    let fire = |name: &str| send(&server, "PUT", &format!("/v1/event/fire/{name}"), "");
    assert_eq!(fire("old").0, 200);
    wait_until("the event", BOUND, || listed(&server).len() == 1);
    let mut client = joined(&server, tmp.path());
    assert_eq!(fire("new").0, 200);
    wait_until("the new event", BOUND, || !listed(&client).is_empty());
    assert_eq!(listed(&client), [("new".to_owned(), String::new())]);
    for agent in [&mut client, &mut server] {
        agent.signal(Signal::SIGINT);
        agent.ended();
    }
}

// req: EVT-001, CLI-001, API-007, SEC-004
#[test]
fn an_event_reaches_whom_it_is_for() {
    let tmp = tempfile::tempdir().unwrap();
    let mut server = Agent::start(&["-dev", "-log-level=trace"], tmp.path());
    let mut client = joined(&server, tmp.path());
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

/// MiB that the process `pid` has in memory, by `proc(5)`.
fn used(pid: u32) -> u64 {
    let status = std::fs::read_to_string(format!("/proc/{pid}/status")).unwrap();
    let line = status.lines().find(|l| l.starts_with("VmRSS:")).unwrap();
    line.split_whitespace()
        .nth(1)
        .unwrap()
        .parse::<u64>()
        .unwrap()
        / 1024
}

// req: EVT-001, WCH-001, EXEC-001
#[test]
#[ignore = "a measurement, for the release build: docs/operating.md"]
fn what_events_watches_and_commands_cost() {
    const WATCHES: usize = 256;
    const SENDERS: usize = 20;
    const MINUTE: Duration = Duration::from_secs(60);
    let tmp = tempfile::tempdir().unwrap();
    let watches: Vec<_> = (0..WATCHES)
        .map(|i| json!({ "type": "event", "name": format!("e{i}"), "args": ["true"] }))
        .collect();
    let beat = json!({ "id": "beat", "name": "beat", "ttl": "10s" });
    let config =
        json!({ "disable_remote_exec": false, "watches": watches, "check": beat }).to_string();
    let file = tmp.path().join("c.json");
    std::fs::write(&file, config).unwrap();
    let mut agent = Agent::start(
        &["-dev", &format!("-config-file={}", file.display())],
        tmp.path(),
    );
    wait_until("a leader", BOUND, || {
        send(&agent, "GET", "/v1/status/leader", "").1.len() > 4
    });
    std::thread::sleep(Duration::from_secs(10));
    let pid = agent.child.id();
    println!("{WATCHES} watches: {} MiB", used(pid));
    for round in 1..=3 {
        let start = Instant::now();
        let (mut beats, fired, ran, most) = std::thread::scope(|s| {
            let agent = &agent;
            let senders: Vec<_> = (0..SENDERS)
                .map(|n| {
                    s.spawn(move || {
                        // Each 25 a second
                        let (mut count, mut late) = (0, 0);
                        for i in 0..25 * 60 {
                            let due = start + Duration::from_millis(40 * i + 2 * n as u64);
                            std::thread::sleep(due.saturating_duration_since(Instant::now()));
                            late += usize::from(due.elapsed() > Duration::from_secs(1));
                            let name = (n + SENDERS * usize::try_from(i).unwrap()) % WATCHES;
                            let path = format!("/v1/event/fire/e{name}");
                            count += usize::from(send(agent, "PUT", &path, "x").0 == 200);
                        }
                        (count, late)
                    })
                })
                .collect();
            let commands: Vec<_> = (0..4)
                .map(|_| {
                    s.spawn(move || {
                        std::thread::sleep(Duration::from_secs(20));
                        let line = "head -c 1048576 /dev/zero | tr '\\0' x";
                        let mut cmd = Command::new(assert_cmd::cargo::cargo_bin("unsu"));
                        cmd.args(["exec", &format!("-http-addr={}", agent.http_addr()), line]);
                        let out = cmd.output().unwrap().stdout;
                        String::from_utf8(out).unwrap().matches('x').count()
                    })
                })
                .collect();
            let (mut beats, mut most) = (Vec::new(), 0);
            for i in 0..50 * 60 {
                let due = start + Duration::from_millis(20 * i);
                std::thread::sleep(due.saturating_duration_since(Instant::now()));
                let path = "/v1/agent/check/pass/beat";
                let begun = Instant::now();
                assert_eq!(send(agent, "PUT", path, "").0, 200);
                beats.push(begun.elapsed());
                most = most.max(used(pid));
            }
            let fired: Vec<_> = senders.into_iter().map(|t| t.join().unwrap()).collect();
            let ran: Vec<_> = commands.into_iter().map(|t| t.join().unwrap()).collect();
            (beats, fired, ran, most)
        });
        let took = start.elapsed();
        beats.sort();
        let of = |percent: usize| beats[beats.len() * percent / 100];
        let (fired, late) = fired.iter().fold((0, 0), |a, b| (a.0 + b.0, a.1 + b.1));
        println!(
            "round {round}: {fired} events in {took:?}, {late} of them over 1 s late; x of the commands {ran:?}; \
             beat {:?} in the middle, {:?} p99, {:?} at most; {most} MiB at most, {} at the end",
            of(50),
            of(99),
            beats[beats.len() - 1],
            used(pid)
        );
        std::thread::sleep(MINUTE);
        println!("a minute later: {} MiB", used(pid));
        assert!(of(99) < Duration::from_millis(50));
        assert_eq!(fired, 30_000);
    }
    agent.signal(Signal::SIGINT);
    agent.ended();
}
