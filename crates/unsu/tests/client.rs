//! `unsu agent` without `-server` beside a server, both on loopback: what it answers, and what
//! becomes of its node when it ends.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only crate

#[path = "support/agent.rs"]
mod agent;
#[path = "client/metrics.rs"]
mod metrics;
#[path = "client/operate.rs"]
mod operate;
mod support;

use std::collections::BTreeMap;
use std::net::UdpSocket;
use std::path::Path;
use std::process::Command;
use std::time::{Duration, Instant};

use agent::{Agent, BOUND, wait_until};
use hickory_proto::op::{Message, MessageType, OpCode, Query, ResponseCode};
use hickory_proto::rr::{Name, RData, RecordType};
use kiyome_xtask::fixtures::{HttpTransport, Transport as _};
use nix::sys::signal::Signal;
use serde_json::{Value, json};
use tempfile::TempDir;

struct Answer {
    status: u16,
    headers: BTreeMap<String, String>,
    body: Vec<u8>,
}

impl Answer {
    fn text(&self) -> &str {
        std::str::from_utf8(&self.body).unwrap()
    }

    fn json(&self) -> Value {
        serde_json::from_slice(&self.body).unwrap()
    }
}

fn send(agent: &Agent, method: &str, path: &str, body: &[u8]) -> Answer {
    let url = format!("http://{}{path}", agent.http_addr());
    let body = (!body.is_empty()).then_some(body);
    let answer = HttpTransport::default().send(method, &url, &BTreeMap::new(), body);
    let answer = answer.unwrap();
    let headers = answer.headers.into_iter();
    Answer {
        status: answer.status,
        headers: headers.map(|(k, v)| (k.to_lowercase(), v)).collect(),
        body: answer.body,
    }
}

/// The JSON of a 200.
fn get(agent: &Agent, path: &str) -> Value {
    let answer = send(agent, "GET", path, b"");
    assert_eq!(answer.status, 200, "{path}: {}", answer.text());
    answer.json()
}

fn put(agent: &Agent, path: &str, body: &Value) -> Value {
    let answer = send(agent, "PUT", path, body.to_string().as_bytes());
    assert_eq!(answer.status, 200, "{path}: {}", answer.text());
    answer.json()
}

/// A `PUT` to one of the routes of the agent itself, which answer without a body.
fn change(agent: &Agent, path: &str, body: &Value) {
    let answer = send(agent, "PUT", path, body.to_string().as_bytes());
    assert_eq!((answer.status, answer.text()), (200, ""), "{path}");
}

/// The code of the answer of the agent's DNS, and the data of its records.
fn dns(agent: &Agent, name: &str, kind: RecordType) -> (ResponseCode, Vec<RData>) {
    let mut query = Message::new(1, MessageType::Query, OpCode::Query);
    query.add_query(Query::query(Name::from_ascii(name).unwrap(), kind));
    let io = UdpSocket::bind("127.0.0.1:0").unwrap();
    io.set_read_timeout(Some(BOUND)).unwrap();
    io.send_to(&query.to_vec().unwrap(), agent.dns_addr())
        .unwrap();
    let mut buf = [0; 4096];
    let len = io.recv(&mut buf).unwrap();
    let reply = Message::from_vec(&buf[..len]).unwrap();
    let data = reply.answers.iter().map(|r| r.data.clone());
    (reply.metadata.response_code, data.collect())
}

/// The names of the members that `agent` shows.
fn members(agent: &Agent) -> Vec<String> {
    let members = get(agent, "/v1/agent/members");
    let names = members.as_array().unwrap().iter();
    let mut names: Vec<_> = names.map(|m| m["Name"].as_str().unwrap().into()).collect();
    names.sort();
    names
}

/// The status of the `serfHealth` of the client in the catalog of `server`.
fn health(server: &Agent) -> Option<String> {
    let checks = get(server, "/v1/health/node/c1");
    let mut checks = checks.as_array()?.iter();
    let check = checks.find(|c| c["CheckID"] == "serfHealth")?;
    check["Status"].as_str().map(str::to_owned)
}

/// A client agent `c1` with `args` that joins `server`, once both know each other.
fn client_of(server: &Agent, args: &[&str], dir: &Path) -> Agent {
    let (join, data) = (
        format!("-retry-join=127.0.0.1:{}", server.ports[1]),
        format!("-data-dir={}", dir.join("c1").display()),
    );
    let mut all = vec!["-node=c1", "-retry-interval=1s", &join, &data];
    all.extend(args);
    let client = Agent::start(&all, dir);
    wait_until("the client in the catalog", BOUND, || {
        health(server).as_deref() == Some("passing")
    });
    // From the client: it has a server, and that sees it. After a kill it can have failed for a moment.
    wait_until("the server at the client", BOUND, || {
        send(&client, "GET", "/v1/health/node/c1", b"").status == 200
            && health(&client).as_deref() == Some("passing")
    });
    client
}

fn server(dir: &TempDir) -> Agent {
    let server = Agent::start(&["-dev"], dir.path());
    wait_until("a leader", BOUND, || {
        send(&server, "GET", "/v1/status/leader", b"").body.len() > 2
    });
    server
}

// req: AGT-001, AGT-002, API-001, WIRE-002
#[test]
#[allow(clippy::too_many_lines)] // one cluster for all routes
fn a_client_agent_answers_from_its_server() {
    let dir = tempfile::tempdir().unwrap();
    let s = server(&dir);
    let mut c = client_of(&s, &["-node-meta=rack:r1"], dir.path());

    wait_until("the metadata of the node", BOUND, || {
        get(&s, "/v1/catalog/node/c1")["Node"]["Meta"]["rack"] == "r1"
    });
    // http-api.md §4.6
    assert_eq!(put(&c, "/v1/kv/a", &json!(1)), true);
    let read = send(&c, "GET", "/v1/kv/a", b"");
    assert_eq!(read.json(), get(&s, "/v1/kv/a"));
    assert_eq!(read.headers["x-consul-knownleader"], "true");
    // A blocking read wakes at a write through the server.
    let path = format!("/v1/kv/a?index={}&wait=60s", read.headers["x-consul-index"]);
    let start = Instant::now();
    std::thread::scope(|scope| {
        let woken = scope.spawn(|| get(&c, &path));
        std::thread::sleep(Duration::from_millis(200));
        assert!(!woken.is_finished());
        put(&s, "/v1/kv/a", &json!(2));
        // base64 of `2`
        assert_eq!(woken.join().unwrap()[0]["Value"], "Mg==");
    });
    assert!(start.elapsed() < Duration::from_secs(30));

    let ops = json!([{"KV": {"Verb": "set", "Key": "t", "Value": "Mg=="}}]);
    let txn = put(&c, "/v1/txn", &ops);
    assert_eq!(txn["Results"][0]["KV"]["Key"], "t");
    assert_eq!(get(&s, "/v1/kv/t")[0]["Value"], "Mg==");

    // The agent that was asked holds the session.
    let session = put(&c, "/v1/session/create", &json!({}));
    let id = session["ID"].as_str().unwrap();
    let info = get(&s, &format!("/v1/session/info/{id}"));
    assert_eq!(info[0]["Node"], "c1");

    let service = json!({"Service": "web", "Address": "10.9.1.3", "Port": 80});
    let node = json!({"Node": "web-1", "Address": "10.9.0.1", "Service": service});
    assert_eq!(put(&c, "/v1/catalog/register", &node), true);
    let query = json!({"Name": "q", "Service": {"Service": "web"}});
    let made = send(&c, "POST", "/v1/query", query.to_string().as_bytes());
    assert_eq!(made.status, 200, "{}", made.text());
    let found = get(&c, "/v1/query/q/execute");
    assert_eq!(found["Nodes"][0]["Node"]["Node"], "web-1");
    // http-api.md §7.2
    let unknown = send(&c, "GET", "/v1/query/none/execute", b"");
    assert_eq!(unknown.status, 404, "{}", unknown.text());

    let archive = send(&c, "GET", "/v1/snapshot", b"");
    assert_eq!(archive.status, 200, "{}", archive.text());
    put(&c, "/v1/kv/a", &json!(3));
    let restored = send(&c, "PUT", "/v1/snapshot", &archive.body);
    assert_eq!(restored.status, 200, "{}", restored.text());
    assert_eq!(get(&c, "/v1/kv/a")[0]["Value"], "Mg==");

    // There is no other server; the message comes bare (rpc.md §5.1).
    let [here, there] = [&c, &s].map(|a| send(a, "POST", "/v1/operator/raft/transfer-leader", b""));
    assert_eq!((here.status, there.status), (500, 500));
    assert_eq!(here.text(), there.text());

    // http-api.md §7.6
    let own = get(&c, "/v1/agent/self");
    assert_eq!(own["Config"]["Server"], false);
    assert_eq!(own["Config"]["NodeName"], "c1");
    assert_eq!(own["DebugConfig"]["ServerMode"], false);
    assert_eq!(own["Member"]["Tags"]["role"], "node");
    let stats = own["Stats"].as_object().unwrap();
    let groups: Vec<_> = stats.keys().map(String::as_str).collect();
    assert_eq!(groups, ["agent", "build", "consul", "runtime", "serf_lan"]);
    let consul = json!({"acl": "disabled", "known_servers": "1", "server": "false"});
    assert_eq!(stats["consul"], consul);
    for agent in [&c, &s] {
        assert_eq!(members(agent), ["c1", "n1"]);
    }
    assert_eq!(get(&c, "/v1/agent/members?wan=1"), Value::Null);

    // The LAN pool, HTTP and DNS: no port of a server.
    assert_eq!(c.listening(), 3);
    assert_eq!([c.started("rpc"), c.started("serf_wan")], ["off", "off"]);
    assert_eq!(s.listening(), 5);

    c.signal(Signal::SIGTERM);
    let (code, log) = c.ended();
    // agent.md §9
    assert_eq!(code, Some(0), "{log}");
    assert!(log.contains("leaving=\"yes\""), "{log}");
    wait_until("the node to go", BOUND, || {
        get(&s, "/v1/catalog/node/c1").is_null()
    });
}

// req: AE-001, AE-002, API-001 (ruling M9-Q18)
#[test]
fn a_service_of_a_client_agent_is_in_the_catalog() {
    let dir = tempfile::tempdir().unwrap();
    let s = server(&dir);
    let c = client_of(&s, &[], dir.path());
    let web = json!({"Name": "web", "Port": 80, "Check": {"TTL": "1h"}});
    change(&c, "/v1/agent/service/register", &web);
    let status = |want: &str| {
        let found = get(&s, "/v1/health/service/web");
        let checks = found[0]["Checks"].as_array().cloned().unwrap_or_default();
        let mut checks = checks.iter();
        let check = checks.find(|c| c["CheckID"] == "service:web");
        check.is_some_and(|c| c["Status"] == want && c["Node"] == "c1")
    };
    wait_until("the service in the catalog", BOUND, || status("critical"));
    change(&c, "/v1/agent/check/pass/service:web", &json!(null));
    wait_until("the beat in the catalog", BOUND, || status("passing"));
    assert_eq!(get(&c, "/v1/agent/services")["web"]["Port"], 80);
    assert_eq!(get(&s, "/v1/agent/services"), json!({}));
    let health = send(&c, "GET", "/v1/agent/health/service/name/web", b"");
    assert_eq!(
        (health.status, &health.json()[0]["AggregatedStatus"]),
        (200, &json!("passing"))
    );
    // The store in the data directory of the client.
    assert!(dir.path().join("c1/agent/state.redb").exists());
    change(&c, "/v1/agent/service/deregister/web", &json!(null));
    wait_until("the catalog without it", BOUND, || {
        get(&s, "/v1/health/service/web") == json!([])
    });
    let left = get(&s, "/v1/health/node/c1");
    assert_eq!(left.as_array().unwrap().len(), 1, "{left}");
}

// req: AE-002, AE-001 (ruling M9-Q12)
#[test]
fn the_services_of_the_files_are_in_the_catalog() {
    let dir = tempfile::tempdir().unwrap();
    let s = server(&dir);
    let conf = dir.path().join("conf");
    std::fs::create_dir(&conf).unwrap();
    let write = |name: &str, text: &str| std::fs::write(conf.join(name), text).unwrap();
    write("a.hcl", "service { name = \"a\", port = 1 }");
    write(
        "b.json",
        r#"{"services": [{"name": "b", "check": {"ttl": "1h", "status": "passing"}}, {"name": "A"}],
            "check": {"name": "k", "service_id": "b", "ttl": "1h", "token": "s3cret"}}"#,
    );
    let arg = format!("-config-dir={}", conf.display());
    let ids = |of: &str| {
        let services = get(&s, "/v1/catalog/node/c1")["Services"].clone();
        let checks = get(&s, "/v1/health/node/c1");
        let checks = checks.as_array().unwrap().iter();
        let mut all: Vec<_> = services.as_object().unwrap().keys().cloned().collect();
        all.extend(checks.map(|c| c["CheckID"].as_str().unwrap().to_owned()));
        all.retain(|id| id != "serfHealth");
        all.sort();
        all.join(" ") == of
    };
    let mut c = client_of(&s, &[&arg], dir.path());
    wait_until("the services", BOUND, || ids("A b k service:b"));
    assert_eq!(get(&s, "/v1/health/service/b?passing"), json!([]));
    let warning = "a.hcl: service \"a\" does not count: ";
    assert!(c.has(warning) && !c.has("s3cret"), "{}", c.log());
    // Until the restart that of the API counts.
    change(
        &c,
        "/v1/agent/service/register",
        &json!({"Name": "b", "Port": 9}),
    );
    change(&c, "/v1/agent/service/register", &json!({"Name": "own"}));
    wait_until("the service of the API", BOUND, || {
        ids("A b k own service:b")
    });

    // Without a leave the node stays, and what is gone from the files goes from it.
    c.signal(Signal::SIGKILL);
    c.ended();
    write("a.hcl", "");
    write("b.json", r#"{"service": {"name": "b", "port": 2}}"#);
    // As one that is started again: from another address, while the server believes the old one alive, it
    // would be a second agent with the name, and end (gossip.md §10.11, §13.7).
    let gossip = format!("-serf-lan-port={}", c.ports[1]);
    let mut c = client_of(&s, &[&arg, &gossip], dir.path());
    wait_until("the services of the new files", BOUND, || ids("b own"));
    assert_eq!(get(&c, "/v1/agent/service/b")["Port"], 2);
    let warning = "service \"b\" counts, and the one with this ID that was registered over the API";
    assert!(c.has(warning), "{}", c.log());
    c.signal(Signal::SIGKILL);
    c.ended();

    // Before anything is there.
    write(
        "a.hcl",
        "check { name = \"k\", args = [\"true\"], interval = \"10s\" }",
    );
    let data = dir.path().join("c2");
    let data_arg = format!("-data-dir={}", data.display());
    let mut c = Agent::spawn(agent::ports(), &[&data_arg, &arg], dir.path());
    let (code, log) = c.ended();
    assert_eq!(code, Some(1), "{log}");
    let why = "a.hcl: check \"k\": Scripts are disabled on this agent; to enable, configure \
               'enable_script_checks' or 'enable_local_script_checks' to true";
    assert!(log.contains(why), "{log}");
    assert!(!data.join("agent").exists());
}

// req: DNS-001, AGT-004
#[test]
fn a_client_agent_answers_dns() {
    let dir = tempfile::tempdir().unwrap();
    let s = server(&dir);
    let c = client_of(&s, &[], dir.path());
    for (node, address, service, own) in [
        ("web-1", "10.9.0.1", "web", "10.9.1.3"),
        ("a-1", "10.9.1.4", "db", "10.9.0.1"),
        ("b-1", "FD00::5", "six", "fd00::6"),
    ] {
        let service = json!({"Service": service, "Address": own, "Port": 80});
        let node = json!({"Node": node, "Address": address, "Service": service});
        assert_eq!(put(&c, "/v1/catalog/register", &node), true);
    }
    let reverse = |last: char| format!("{last}.{}d.f.ip6.arpa.", "0.".repeat(29));
    let (node_v6, service_v6) = (reverse('5'), reverse('6'));
    for (name, kind, want) in [
        ("web-1.node.consul.", RecordType::A, "10.9.0.1"),
        ("web.service.consul.", RecordType::A, "10.9.1.3"),
        // A node before a service (dns.md §24).
        (
            "1.0.9.10.in-addr.arpa.",
            RecordType::PTR,
            "web-1.node.dc1.consul.",
        ),
        (
            "3.1.9.10.in-addr.arpa.",
            RecordType::PTR,
            "web.service.dc1.consul.",
        ),
        (&node_v6, RecordType::PTR, "b-1.node.dc1.consul."),
        (&service_v6, RecordType::PTR, "six.service.dc1.consul."),
        ("9.9.9.10.in-addr.arpa.", RecordType::PTR, ""),
        ("none.node.consul.", RecordType::A, ""),
        ("none.query.consul.", RecordType::A, ""),
    ] {
        let (code, data) = dns(&c, name, kind);
        let data: Vec<_> = data.iter().map(ToString::to_string).collect();
        if want.is_empty() {
            assert_eq!((code, data.len()), (ResponseCode::NXDomain, 0), "{name}");
        } else {
            assert_eq!((code, data), (ResponseCode::NoError, vec![want.to_owned()]));
        }
    }
    let (_, data) = dns(&c, "web.service.consul.", RecordType::SRV);
    let RData::SRV(srv) = &data[0] else {
        panic!("{data:?}")
    };
    assert_eq!((srv.port, data.len()), (80, 1));
}

// req: AGT-002
#[test]
fn a_client_agent_that_does_not_leave_turns_critical() {
    let dir = tempfile::tempdir().unwrap();
    let s = server(&dir);
    let args = ["-hcl", "skip_leave_on_interrupt = true"];
    let mut c = client_of(&s, &args, dir.path());
    c.signal(Signal::SIGINT);
    let (code, log) = c.ended();
    // agent.md §9
    assert_eq!(code, Some(1), "{log}");
    assert!(log.contains("leaving=\"no\""), "{log}");
    wait_until("the node to turn critical", BOUND, || {
        health(&s).as_deref() == Some("critical")
    });
}

/// The agent of `ports` once more, with `args`; it joins nobody by itself.
fn again(ports: [u16; 5], args: &[&str], dir: &Path) -> Agent {
    let agent = Agent::spawn(ports, args, dir);
    wait_until("the start", BOUND, || agent.has_started());
    agent
}

// req: AGT-002
#[test]
fn rejoin_after_leave_counts_at_the_start() {
    let dir = tempfile::tempdir().unwrap();
    let s = server(&dir);
    let data = format!("-data-dir={}", dir.path().join("c1").display());
    let (plain, rejoin) = (["-node=c1", &data], ["-node=c1", &data, "-rejoin"]);
    let passing = || health(&s).as_deref() == Some("passing");
    let leave = |mut c: Agent| {
        c.signal(Signal::SIGTERM);
        let (code, log) = c.ended();
        assert_eq!(code, Some(0), "{log}");
        wait_until("the node to go", BOUND, || {
            get(&s, "/v1/catalog/node/c1").is_null()
        });
    };
    let kill = |c: Agent| {
        drop(c);
        wait_until("the node to fail", BOUND, || !passing());
    };

    // agent.md §9.1: left without the key and started with it, then the reverse.
    let c = client_of(&s, &[], dir.path());
    let ports = c.ports;
    leave(c);
    let c = again(ports, &rejoin, dir.path());
    assert!(!c.has("rejoin_after_leave"), "{}", c.log());
    wait_until("the client that is back", BOUND, passing);
    leave(c);
    let c = again(ports, &plain, dir.path());
    std::thread::sleep(Duration::from_secs(5));
    assert_eq!(members(&c), ["c1"]);
    drop(c);

    // After an end without a leave it is back either way.
    let mut c = client_of(&s, &[], dir.path());
    for args in [&plain[..], &rejoin] {
        let ports = c.ports;
        kill(c);
        c = again(ports, args, dir.path());
        wait_until("the client after the kill", BOUND, passing);
    }
}

// req: AGT-002, RFT-006
#[test]
fn a_server_rejoins_after_a_leave_and_begins_as_a_non_voter() {
    let dir = tempfile::tempdir().unwrap();
    let s = server(&dir);
    let data = format!("-data-dir={}", dir.path().join("s2").display());
    let join = format!("-retry-join=127.0.0.1:{}", s.ports[1]);
    let args = ["-node=s2", "-server", &data, "-rejoin"];
    let voter = || {
        let found = get(&s, "/v1/operator/raft/configuration");
        let servers = found["Servers"].as_array().unwrap();
        let s2 = servers.iter().find(|s| s["Node"] == "s2");
        s2.map(|s| s["Voter"] == true)
    };
    let leaves = ["-hcl", "leave_on_terminate = true"];
    let mut first = args.to_vec();
    first.push(&join);
    first.extend(leaves);
    let mut s2 = Agent::start(&first, dir.path());
    wait_until("the second voter", BOUND, || voter() == Some(true));
    s2.signal(Signal::SIGTERM);
    let (code, log) = s2.ended();
    assert_eq!(code, Some(0), "{log}");
    wait_until("the server to go", BOUND, || voter().is_none());
    let _s2 = again(s2.ports, &args, dir.path());
    // Autopilot makes it a voter 10 s later at the earliest.
    wait_until("the server that is back", BOUND, || voter().is_some());
    assert_eq!(voter(), Some(false));
    wait_until("the voter that is back", BOUND, || voter() == Some(true));
}

// req: AGT-001, AGT-002, API-001, DNS-001
#[test]
fn a_client_agent_without_a_server_says_so_at_once() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("c.hcl");
    let data = dir.path().join("data");
    // Keys of a server, of which a client takes no notice.
    let hcl =
        "ports { server = 0 }\nautopilot { min_quorum = 3 }\nacl { tokens { agent = \"x\" } }";
    std::fs::write(&file, format!("data_dir = {data:?}\n{hcl}\n")).unwrap();
    let file = file.to_str().unwrap();
    let valid = Command::new(assert_cmd::cargo::cargo_bin("unsu"))
        .args(["validate", file])
        .output()
        .unwrap();
    assert_eq!(valid.status.code(), Some(0), "{valid:?}");
    let mut c = Agent::start(&["-node=c1", "-config-file", file], dir.path());
    // ruling: M9-Q14
    assert!(c.has("acl.tokens.agent"), "{}", c.log());

    // agent.md §7.1
    let start = Instant::now();
    for (method, path, status, text, index) in [
        ("GET", "/v1/catalog/nodes", 500, SERVERS, Some("1")),
        ("GET", "/v1/kv/a", 500, SERVERS, None),
        ("PUT", "/v1/kv/a", 500, SERVERS, None),
        ("GET", "/v1/snapshot", 500, SERVERS, None),
        ("GET", "/v1/status/leader", 500, SERVERS, None),
        (
            "POST",
            "/v1/operator/raft/transfer-leader",
            503,
            "resolver error: resolver produced no addresses",
            None,
        ),
    ] {
        let answer = send(&c, method, path, b"");
        assert_eq!((answer.status, answer.text()), (status, text), "{path}");
        let found = answer.headers.get("x-consul-index").map(String::as_str);
        assert_eq!(found, index, "{path}");
    }
    assert_eq!(members(&c), ["c1"]);
    let own = get(&c, "/v1/agent/self");
    assert_eq!(own["Stats"]["consul"]["known_servers"], "0");
    // agent.md §10.1: Consul denies the address and the servers, which nobody knows.
    for (name, kind) in [
        ("a.node.consul.", RecordType::A),
        ("consul.", RecordType::NS),
        ("1.0.9.10.in-addr.arpa.", RecordType::PTR),
    ] {
        let failed = (ResponseCode::ServFail, Vec::new());
        assert_eq!(dns(&c, name, kind), failed, "{name}");
    }
    assert!(start.elapsed() < Duration::from_secs(7), "it was held");

    c.signal(Signal::SIGINT);
    let (code, log) = c.ended();
    assert_eq!(code, Some(0), "{log}");
}

const SERVERS: &str = "No known Consul servers";
