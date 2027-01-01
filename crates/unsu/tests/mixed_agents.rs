//! Client agents of unsu at Consul 2.1.1 servers and the other way round, all on loopback in one container
//! without a network. What the scenarios of `compat-mixed` cannot show: a server that goes, a leave, a kill.
//! They need the program of the pinned image (`devenv/compose.yaml`) in `target/mixed/bin/consul`:
//!
//! ```text
//! fixtures/api/consul-binary.sh
//! NETWORK=none ./dev cargo nextest run -p unsu --run-ignored only --offline -E 'binary(mixed_agents)'
//! ```

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::print_stdout
)] // test-only crate

#[path = "support/agent.rs"]
mod agent;
mod support;
#[path = "support/targets.rs"]
mod targets;

use std::collections::BTreeMap;
use std::net::Ipv4Addr;
use std::path::Path;
use std::process::Command;
use std::time::{Duration, Instant};

use agent::{Agent, BOUND, unsu, wait_until, with_flags};
use kiyome_xtask::fixtures::{HttpTransport, Transport as _};
use nix::sys::signal::Signal;
use serde_json::{Value, json};
use targets::Targets;
use tempfile::TempDir;

const CONSUL: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../target/mixed/bin/consul");

/// The `Status` of a member (gossip.md §13.1).
const ALIVE: u64 = 1;
const LEFT: u64 = 3;
const FAILED: u64 = 4;

#[derive(Clone, Copy, Debug)]
enum Program {
    Unsu,
    Consul,
}

use Program::{Consul, Unsu};

/// The status and the body, or nothing from an agent that is gone.
fn send(agent: &Agent, method: &str, path: &str, body: &str) -> Option<(u16, Vec<u8>)> {
    let body = (!body.is_empty()).then_some(body.as_bytes());
    let url = format!("http://{}{path}", agent.http_addr());
    let answer = HttpTransport::default().send(method, &url, &BTreeMap::new(), body);
    answer.ok().map(|a| (a.status, a.body))
}

/// The JSON of a 200, else `Null`: while a leader is missing there are others.
fn get(agent: &Agent, path: &str) -> Value {
    let answer = send(agent, "GET", path, "").filter(|(status, _)| *status == 200);
    answer.map_or(Value::Null, |(_, b)| serde_json::from_slice(&b).unwrap())
}

fn put(agent: &Agent, path: &str, body: &Value) -> String {
    let body = if body.is_null() {
        String::new()
    } else {
        body.to_string()
    };
    let (status, answer) = send(agent, "PUT", path, &body).unwrap();
    let answer = String::from_utf8(answer).unwrap();
    assert_eq!(status, 200, "{path}: {answer}");
    answer
}

/// Starts `program` with `args` and `env`, and waits until its API answers.
fn start(
    program: Program,
    ports: [u16; 5],
    args: &[&str],
    env: Option<(&str, String)>,
    tmp: &Path,
) -> Agent {
    let mut cmd = match program {
        Unsu => with_flags(unsu(), ports, args, tmp),
        Consul => {
            let mut cmd = Command::new(CONSUL);
            cmd.arg("agent");
            // The gRPC ports have no flag here, and are the same for each agent.
            let own = "disable_update_check = true, ports { grpc = -1, grpc_tls = -1 }";
            let args: Vec<_> = args.iter().copied().chain(["-hcl", own]).collect();
            with_flags(cmd, ports, &args, tmp)
        }
    };
    cmd.envs(env);
    let mut agent = Agent::run(cmd, ports);
    wait_until("the API", BOUND, || {
        let ended = agent.exited().is_some();
        assert!(!ended, "{program:?} ended: {}", said(&agent));
        send(&agent, "GET", "/v1/agent/self", "").is_some_and(|(s, _)| s == 200)
    });
    agent
}

/// The log: Consul writes it to stdout.
fn said(agent: &Agent) -> String {
    let out = agent.stdout.lock().unwrap();
    format!("{}{}", String::from_utf8_lossy(&out), agent.log())
}

/// Three servers and the client agents that join them.
struct Cluster {
    dir: TempDir,
    servers: Vec<Agent>,
    join: Vec<String>,
    /// The first port of the test.
    port: u16,
}

impl Cluster {
    fn of(program: Program, port: u16) -> Self {
        let mut all = Self {
            dir: tempfile::tempdir().unwrap(),
            servers: Vec::new(),
            join: vec!["-retry-interval=1s".into()],
            port,
        };
        for i in 1..=3 {
            let args = ["-server", "-bootstrap-expect=3"];
            let server = all.agent(program, i, &format!("s{i}"), &args);
            all.join
                .push(format!("-retry-join=127.0.0.1:{}", server.ports[1]));
            all.servers.push(server);
        }
        wait_until("a leader", BOUND, || all.leader().is_some());
        all
    }

    /// The agent `name`, the `i`th of the cluster, with its data of before. Its ports are below those that the
    /// system gives to connections, and nobody else is in the container.
    fn agent(&self, program: Program, i: u16, name: &str, args: &[&str]) -> Agent {
        self.agent_with(program, i, name, args, None)
    }

    /// As [`Cluster::agent`], with a variable for its environment.
    fn agent_with(
        &self,
        program: Program,
        i: u16,
        name: &str,
        args: &[&str],
        env: Option<(&str, String)>,
    ) -> Agent {
        let ports = std::array::from_fn(|n| self.port + 10 * i + u16::try_from(n).unwrap());
        let (node, data) = (
            format!("-node={name}"),
            format!("-data-dir={}", self.dir.path().join(name).display()),
        );
        let mut all = vec![node.as_str(), data.as_str()];
        all.extend(self.join.iter().map(String::as_str));
        all.extend(args);
        start(program, ports, &all, env, self.dir.path())
    }

    /// The one that all servers name.
    fn leader(&self) -> Option<usize> {
        let named = self.servers.iter().map(|s| get(s, "/v1/status/leader"));
        let mut named: Vec<_> = named.collect();
        named.dedup();
        let [Value::String(addr)] = &named[..] else {
            return None;
        };
        let is = |s: &Agent| *addr == format!("127.0.0.1:{}", s.ports[0]);
        self.servers.iter().position(is)
    }

    /// Asks a server that runs.
    fn get(&self, path: &str) -> Value {
        get(&self.servers[0], path)
    }

    /// Waits until the check `id` of the node `c1` in the catalog has `status`; none if it is not there.
    fn wait(&self, id: &str, status: Option<&str>) {
        wait_until(&format!("{id} {status:?}"), BOUND, || {
            let checks = self.get("/v1/health/node/c1");
            // Else it is no answer.
            checks.as_array().is_some_and(|checks| {
                let check = checks.iter().find(|c| c["CheckID"] == id);
                check.map(|c| c["Status"].as_str().unwrap()) == status
            })
        });
    }
}

/// The status of the member `name` in the list of `agent`.
fn member(agent: &Agent, name: &str) -> Option<u64> {
    let members = get(agent, "/v1/agent/members");
    let mut members = members.as_array()?.iter();
    members.find(|m| m["Name"] == name)?["Status"].as_u64()
}

/// A client agent `c1` of one program at servers of the other, beside `c2` of the program of the servers.
fn a_life(client: Program, servers: Program, port: u16) {
    let mut all = Cluster::of(servers, port);
    let mut c1 = all.agent(client, 4, "c1", &[]);
    let c2 = all.agent(servers, 5, "c2", &[]);
    for (agent, other) in [(&c1, "c2"), (&c2, "c1")] {
        wait_until("both kinds of client", BOUND, || {
            member(agent, other) == Some(ALIVE)
        });
    }
    all.wait("serfHealth", Some("passing"));

    let web = json!({"ID": "web", "Name": "web", "Port": 80, "Tags": ["a"], "Check": {"CheckID": "beat", "TTL": "1h"}});
    put(&c1, "/v1/agent/service/register", &web);
    all.wait("beat", Some("critical"));
    put(&c1, "/v1/agent/check/pass/beat", &Value::Null);
    all.wait("beat", Some("passing"));
    let shown = all.get("/v1/health/service/web?passing");
    assert_eq!(shown[0]["Service"]["Port"], 80, "{shown}");
    assert_eq!(shown[0]["Service"]["Tags"], json!(["a"]), "{shown}");
    assert_eq!(shown[0]["Node"]["Node"], "c1", "{shown}");

    // The leader is stopped. It stays by default, as a server.
    let leader = all.leader().unwrap();
    let mut stopped = all.servers.remove(leader);
    stopped.signal(Signal::SIGTERM);
    wait_until("the end of the leader", BOUND, || {
        stopped.exited().is_some()
    });
    put(&c1, "/v1/agent/check/warn/beat", &Value::Null);
    all.wait("beat", Some("warning"));

    // The agent is killed.
    let session = put(&c1, "/v1/session/create", &json!({"LockDelay": "1ms"}));
    let session: Value = serde_json::from_str(&session).unwrap();
    let session = format!("/v1/session/info/{}", session["ID"].as_str().unwrap());
    assert_eq!(all.get(&session)[0]["Node"], "c1");
    c1.signal(Signal::SIGKILL);
    c1.child.wait().unwrap();
    all.wait("serfHealth", Some("critical"));
    wait_until("the end of the session", BOUND, || {
        all.get(&session) == json!([])
    });
    wait_until("c1 failed", BOUND, || member(&c2, "c1") == Some(FAILED));
    let mut c1 = all.agent(client, 4, "c1", &[]);
    all.wait("serfHealth", Some("passing"));
    // As it was: the state is on the disk.
    all.wait("beat", Some("warning"));

    // It leaves, and all of it goes.
    c1.signal(Signal::SIGTERM);
    wait_until("the end of the leave", BOUND, || c1.exited().is_some());
    all.wait("serfHealth", None);
    // A server of unsu that has just begun to lead waits for 60 s (docs/operating.md).
    wait_until("the node to go", 2 * BOUND, || {
        all.get("/v1/catalog/node/c1") == Value::Null
    });
    assert_eq!(all.get("/v1/health/service/web"), json!([]));
    wait_until("c1 left", BOUND, || member(&c2, "c1") == Some(LEFT));
    let c1 = all.agent(client, 4, "c1", &[]);
    all.wait("beat", Some("warning"));

    put(&c1, "/v1/agent/service/deregister/web", &Value::Null);
    all.wait("beat", None);
    assert_eq!(all.get("/v1/health/service/web"), json!([]));
    all.wait("serfHealth", Some("passing"));
}

// req: WIRE-001, AE-001, AGT-002
#[test]
#[ignore = "needs the program of Consul"]
fn a_client_agent_of_unsu_at_consul_servers() {
    a_life(Unsu, Consul, 20_000);
}

// req: WIRE-002, WIRE-001
#[test]
#[ignore = "needs the program of Consul"]
fn a_client_agent_of_consul_at_unsu_servers() {
    a_life(Consul, Unsu, 20_100);
}

// req: CHK-001, WIRE-001, AE-001
#[test]
#[ignore = "needs the program of Consul"]
fn checks_of_every_type_at_consul_servers() {
    let all = Cluster::of(Consul, 20_400);
    let targets = Targets::start(Ipv4Addr::LOCALHOST.into());
    let docker = Some(("DOCKER_HOST", targets.docker_host()));
    let c1 = all.agent_with(Unsu, 4, "c1", &["-enable-script-checks"], docker);
    let file = all.dir.path().join("there");
    std::fs::write(&file, "is there").unwrap();
    let args = json!(["sh", "-c", "cat \"$0\" || exit 2", file]);
    let mut checks = targets.checks();
    checks.push(json!({"CheckID": "script", "Name": "script", "Args": args, "Interval": "1s"}));
    checks.push(json!({"CheckID": "ttl", "Name": "ttl", "TTL": "1h", "Status": "passing"}));
    let web = json!({"Name": "web", "Checks": checks});
    put(&c1, "/v1/agent/service/register", &web);
    let alias = json!({"CheckID": "alias", "Name": "alias", "AliasService": "web"});
    let front = json!({"Name": "front", "Check": alias});
    put(&c1, "/v1/agent/service/register", &front);

    let types = [
        "alias", "docker", "grpc", "h2ping", "http", "script", "tcp", "ttl", "udp",
    ];
    for id in types {
        all.wait(id, Some("passing"));
    }
    let found = all.get("/v1/health/node/c1");
    let text = |c: &Value, key: &str| c[key].as_str().unwrap().to_owned();
    let found: BTreeMap<_, _> = found
        .as_array()
        .unwrap()
        .iter()
        .map(|c| (text(c, "CheckID"), c))
        .collect();
    for id in types {
        assert_eq!(found[id]["Type"], id, "{}", found[id]);
    }
    assert_eq!(text(found["script"], "Output"), "is there");
    assert!(text(found["http"], "Output").ends_with("200 OK Output: up"));

    std::fs::remove_file(&file).unwrap();
    for id in ["script", "alias"] {
        all.wait(id, Some("critical"));
    }
    all.wait("http", Some("passing"));
    assert_eq!(targets.asked().len(), 6, "{:?}", targets.asked());
    put(&c1, "/v1/agent/service/deregister/web", &Value::Null);
    all.wait("http", None);
}

/// An agent that is there for so long is not ended for its name any more.
const STAYS: Duration = Duration::from_secs(40);

/// Kills `c1` and starts it again and again with another address, as a supervisor does with a container,
/// until it stays. gossip.md §13.7 has why it ends before that.
fn a_new_address(client: Program, servers: Program, port: u16) {
    let all = Cluster::of(servers, port);
    let mut c1 = all.agent(client, 4, "c1", &[]);
    all.wait("serfHealth", Some("passing"));
    put(&c1, "/v1/agent/service/register", &json!({"Name": "there"}));
    wait_until("the service", BOUND, || {
        all.get("/v1/health/service/there") != json!([])
    });
    c1.signal(Signal::SIGKILL);
    c1.child.wait().unwrap();
    let (killed, mut ends) = (Instant::now(), Vec::new());
    let there = loop {
        let args = ["-bind=127.0.0.2", "-advertise=127.0.0.2"];
        c1 = all.agent(client, 4, "c1", &args);
        let here = || {
            let node = all.get("/v1/health/service/there");
            node[0]["Node"]["Address"] == "127.0.0.2" && node[0]["Checks"][0]["Status"] == "passing"
        };
        // The others settle a conflict some seconds after they have seen both.
        let mut since = None;
        wait_until("a new address", 3 * BOUND, || {
            since = here().then(|| since.unwrap_or_else(Instant::now));
            c1.exited().is_some() || since.is_some_and(|s: Instant| s.elapsed() > STAYS)
        });
        let Some(code) = c1.exited() else {
            break since.unwrap() - killed;
        };
        ends.push((killed.elapsed(), code.code()));
        assert!(killed.elapsed() < 3 * BOUND, "{ends:?}: {}", said(&c1));
        std::thread::sleep(Duration::from_secs(1));
    };
    println!("{client:?} at {servers:?}: there after {there:?}, ended before: {ends:?}");
    // Started at once it ends, and docs/operating.md says how.
    assert!(
        !ends.is_empty() && ends.iter().all(|(_, code)| *code == Some(1)),
        "{ends:?}"
    );
}

// req: AGT-002
#[test]
#[ignore = "needs the program of Consul"]
fn an_agent_with_a_new_address_at_unsu_servers() {
    a_new_address(Unsu, Unsu, 20_200);
}

// req: AGT-002, WIRE-001
#[test]
#[ignore = "needs the program of Consul"]
fn an_agent_with_a_new_address_at_consul_servers() {
    a_new_address(Unsu, Consul, 20_300);
}
