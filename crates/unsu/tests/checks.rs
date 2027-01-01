//! Checks at targets that the lab of `fixtures/server/m11` lacks. The job `checks` of the nightly run has them:
//! IPv6 is not on each machine, and the API of Docker is that of podman, whose socket and whose container
//! `unsu-checks` (of the dev image) have to be there.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only crate

#[path = "support/agent.rs"]
mod agent;
mod support;
#[path = "support/targets.rs"]
mod targets;

use std::collections::BTreeMap;
use std::net::Ipv6Addr;

use agent::{Agent, BOUND, command, wait_until};
use kiyome_xtask::fixtures::{HttpTransport, Transport as _};
use serde_json::{Value, json};
use targets::Targets;
use tempfile::TempDir;

const SOCKET: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../target/checks/podman.sock"
);

/// An agent with `checks`, whose first results are there.
fn with(docker_host: &str, checks: &[Value]) -> (Agent, TempDir, BTreeMap<String, Value>) {
    let dir = tempfile::tempdir().unwrap();
    let agent = Agent::start_as(|ports| {
        let mut cmd = command(ports, &["-dev", "-enable-script-checks"], dir.path());
        cmd.env("DOCKER_HOST", docker_host);
        cmd
    });
    let send = |method: &str, path: &str, body: &str| {
        let url = format!("http://{}{path}", agent.http_addr());
        let body = Some(body.as_bytes()).filter(|b| !b.is_empty());
        let answer = HttpTransport::default().send(method, &url, &BTreeMap::new(), body);
        let answer = answer.unwrap();
        assert_eq!(
            answer.status,
            200,
            "{}",
            String::from_utf8_lossy(&answer.body)
        );
        answer.body
    };
    let web = json!({"Name": "web", "Checks": checks});
    send("PUT", "/v1/agent/service/register", &web.to_string());
    let all = || -> BTreeMap<String, Value> {
        serde_json::from_slice(&send("GET", "/v1/agent/checks", "")).unwrap()
    };
    // Until then it is critical without an output.
    let has_run = |c: &Value| c["Output"] != "" || c["Status"] != "critical";
    wait_until("the first results", BOUND, || all().values().all(has_run));
    let all = all();
    (agent, dir, all)
}

// req: CHK-001
#[test]
#[ignore = "needs IPv6: the job `checks` of the nightly run"]
fn targets_at_an_address_of_ipv6() {
    let targets = Targets::start(Ipv6Addr::LOCALHOST.into());
    let (_agent, _dir, found) = with(&targets.docker_host(), &targets.checks());
    assert_eq!(found.len(), 6);
    for (id, check) in &found {
        assert_eq!(check["Status"], "passing", "{check}");
        assert!(targets.asked()[id.as_str()] > 0, "{id}");
    }
}

// req: CHK-001 (checks.md §7)
#[test]
#[ignore = "needs the socket of podman: the job `checks` of the nightly run"]
fn a_container_of_podman() {
    let of = |id: &str, container: &str, script: &str| {
        json!({
            "CheckID": id, "Name": id, "DockerContainerID": container, "Args": ["sh", "-c", script],
            "Interval": "1s", "Timeout": "5s",
        })
    };
    let checks = [
        of("good", "unsu-checks", "echo out; echo err >&2"),
        of("warns", "unsu-checks", "echo w; exit 1"),
        of("bad", "unsu-checks", "echo b; exit 3"),
        of("hangs", "unsu-checks", "sleep 20"),
        of("nowhere", "unsu-nobody", "true"),
    ];
    let (_agent, _dir, found) = with(&format!("unix://{SOCKET}"), &checks);
    let of = |id: &str| {
        let text = |key: &str| found[id][key].as_str().unwrap().to_owned();
        (text("Status"), text("Output"))
    };
    let (status, output) = of("good");
    // Two streams have no order.
    assert!(
        status == "passing" && output.contains("out\n") && output.contains("err\n"),
        "{output}"
    );
    assert_eq!(of("warns"), ("warning".to_owned(), "w\n".to_owned()));
    assert_eq!(of("bad"), ("critical".to_owned(), "b\n".to_owned()));
    let (status, output) = of("hangs");
    assert!(
        status == "critical" && output.starts_with("Timed out (5s)"),
        "{output}"
    );
    assert_eq!(
        of("nowhere"),
        (
            "critical".to_owned(),
            "create exec failed for unknown container unsu-nobody".to_owned()
        )
    );
}
