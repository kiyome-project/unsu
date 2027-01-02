//! A reload of a real `unsu agent`: the route, the command and SIGHUP (agent-operations.md §7; rulings M13-Q1
//! to Q4 and Q13).

#![allow(clippy::unwrap_used, clippy::panic, clippy::indexing_slicing)] // test-only crate

#[path = "support/agent.rs"]
mod agent;
#[path = "support/http.rs"]
#[allow(dead_code)] // only its parts
mod http;
#[path = "support/secrets.rs"]
mod secrets;
mod support;

use std::fs;
use std::io::Write as _;
use std::net::TcpStream;
use std::path::PathBuf;
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant};

use agent::{Agent, BOUND, wait_until};
use nix::sys::signal::Signal;
use rustls::pki_types::ServerName;
use rustls::{ClientConfig, ClientConnection, RootCertStore, StreamOwned};
use serde_json::{Value, json};
use tempfile::TempDir;

/// An agent with a directory of config files.
struct Rig {
    agent: Agent,
    dir: TempDir,
}

impl Rig {
    /// A server with `files` and `args`.
    fn start(files: &[(&str, &str)], args: &[&str]) -> Self {
        let dir = tempfile::tempdir().unwrap();
        fs::create_dir(dir.path().join("conf")).unwrap();
        let data = format!("data_dir = \"{}\"\n", dir.path().join("data").display());
        fs::write(dir.path().join("conf/0.hcl"), data).unwrap();
        for (name, text) in files {
            fs::write(dir.path().join("conf").join(name), text).unwrap();
        }
        let conf = format!("-config-dir={}", dir.path().join("conf").display());
        let args = [&["-server", "-bootstrap", &conf], args].concat();
        let agent = Agent::start(&args, dir.path());
        Self { agent, dir }
    }

    fn file(&self, name: &str) -> PathBuf {
        self.dir.path().join("conf").join(name)
    }

    fn write(&self, name: &str, text: &str) {
        fs::write(self.file(name), text).unwrap();
    }

    fn send(&self, method: &str, path: &str, body: &str) -> (u16, String) {
        send(&self.agent.http_addr(), method, path, body)
    }

    fn reload(&self) -> (u16, String) {
        self.send("PUT", "/v1/agent/reload", "")
    }

    fn get(&self, path: &str) -> Value {
        let (status, body) = self.send("GET", path, "");
        assert_eq!(status, 200, "{path}: {body}");
        serde_json::from_str(&body).unwrap()
    }

    /// All that a reload can change, as the API shows it.
    fn state(&self) -> [Value; 5] {
        let own = self.get("/v1/agent/self");
        [
            self.get("/v1/agent/services"),
            self.get("/v1/agent/checks"),
            own["Config"].clone(),
            own["DebugConfig"].clone(),
            own["Meta"].clone(),
        ]
    }

    fn setting(&self, name: &str) -> Value {
        self.get("/v1/agent/self")["DebugConfig"][name].clone()
    }

    fn wait_leader(&self) {
        let none = || self.get("/v1/status/leader") == "";
        wait_until("a leader", BOUND, || !none());
    }

    fn services(&self) -> Vec<String> {
        let all = self.get("/v1/agent/services");
        all.as_object().unwrap().keys().cloned().collect()
    }
}

impl Drop for Rig {
    /// It ends by itself: a reload leaves nothing that hangs, and only so its coverage is written.
    fn drop(&mut self) {
        if !std::thread::panicking() {
            self.agent.signal(Signal::SIGINT);
            self.agent.ended();
        }
    }
}

/// The status and the body of an answer.
fn send(addr: &str, method: &str, path: &str, body: &str) -> (u16, String) {
    let mut io = TcpStream::connect(addr).unwrap();
    io.set_read_timeout(Some(BOUND)).unwrap();
    let head = format!(
        "Host: localhost\r\nConnection: close\r\nContent-Length: {}",
        body.len()
    );
    write!(io, "{method} {path} HTTP/1.1\r\n{head}\r\n\r\n{body}").unwrap();
    let answer = http::answer(&mut io);
    let (head, body) = answer.split_once("\r\n\r\n").unwrap();
    let status = head.split(' ').nth(1).unwrap().parse().unwrap();
    (status, body.to_owned())
}

const WEB: &str = "service {\n  name = \"web\"\n  port = 80\n  check {\n    id = \"web-ttl\"\n    \
                   ttl = \"10h\"\n    status = \"passing\"\n  }\n}\n";

// req: ARC-6, SEC-004 (agent-operations.md §7.2, rulings M13-Q1, Q1a)
#[test]
fn a_faulty_reload_changes_nothing() {
    const MARK: &str = "test-mark-of-a-secret";
    let rig = Rig::start(&[("a.hcl", WEB)], &[]);
    let of_api = json!({"Name": "api", "Check": {"TTL": "10h", "Status": "passing"}});
    let (status, why) = rig.send("PUT", "/v1/agent/service/register", &of_api.to_string());
    assert_eq!(status, 200, "{why}");
    let before = rig.state();
    // Each comes with changes that are right, and that read before it.
    rig.write(
        "a.hcl",
        "node_meta { rack = \"b\" }\nlog_level = \"debug\"\nservice { name = \"new\" }",
    );
    for (faulty, text) in [
        ("service {", ""),
        ("no_such_key = 1", "no_such_key"),
        ("ports = \"x\"", "ports"),
        ("dns_config { node_ttl = \"x\" }", "node_ttl"),
        (&format!("encrypt = \"{MARK}\""), "encrypt"),
        (
            &format!("service {{ name = \"x\", token = [\"{MARK}\", \"y\"] }}"),
            "token",
        ),
        (
            &format!("service {{ name = \"x\", token = \"{MARK}\n }}"),
            "",
        ),
        ("node_meta { consul-x = \"1\" }", "consul-"),
        ("check { id = \"c\", name = \"c\" }", ""),
        ("log_level = \"loud\"", "loud"),
        ("data_dir = \"\"", "data_dir"),
        ("check_output_max_size = 0", "check_output_max_size"),
        ("service { id = \"x\" }", ""),
        (
            "check { name = \"c\", args = [\"true\"], interval = \"1h\" }",
            "disabled on this agent",
        ),
        (
            "check { name = \"c\", ttl = \"1h\", service_id = \"none\" }",
            "none",
        ),
        (
            "tls { defaults { ca_file = \"/none/of-these\"\n cert_file = \"/c\"\n key_file = \"/k\" } }",
            "/none/of-these",
        ),
        (
            "watches { type = \"bogus\", args = [\"true\"] }",
            "Failed reloading watches: ",
        ),
        (
            "watches { type = \"nodes\" }",
            "b.hcl: watches[0]): Must define a watch handler",
        ),
        (
            &format!("watches {{ type = \"key\", args = [\"{MARK}\"], token = \"{MARK}\" }}"),
            "Must specify a single key to watch",
        ),
    ] {
        rig.write("b.hcl", faulty);
        let (status, why) = rig.reload();
        assert_eq!(status, 500, "{faulty}: {why}");
        assert!(!why.is_empty() && why.contains(text), "{faulty}: {why}");
        assert_eq!(secrets::leak(&why, &[MARK]), None, "{faulty}");
        assert_eq!(rig.state(), before, "{faulty}");
    }
    wait_until("the last line", BOUND, || rig.agent.has("/none/of-these"));
    wait_until("the last line", BOUND, || {
        rig.agent.has("a single key to watch")
    });
    assert_eq!(secrets::leak(&rig.agent.log(), &[MARK]), None);

    // ruling: M13-Q1a: as at a start the last one counts.
    rig.write("b.hcl", "service { name = \"new\", port = 7 }");
    assert_eq!(rig.reload(), (200, String::new()));
    assert_eq!(rig.services(), ["api", "new"]);
    assert_eq!(rig.get("/v1/agent/services")["new"]["Port"], 7);
    wait_until("the warning", BOUND, || rig.agent.has("does not count: "));
}

// req: ARC-6, AGT-003 (rulings M13-Q4, Q13)
#[test]
fn what_a_reload_changes_and_what_it_names() {
    let rig = Rig::start(
        &[("a.hcl", WEB), ("b.hcl", "service { name = \"gone\" }")],
        &["-node-meta=rack:flag"],
    );
    rig.wait_leader();
    let port = rig.setting("DNSPort");
    fs::remove_file(rig.file("b.hcl")).unwrap();
    rig.write(
        "c.hcl",
        "node_meta { rack = \"file\", row = \"2\" }\nlog_level = \"debug\"\n\
         dns_config { node_ttl = \"7s\" }\ndiscard_check_output = true\n\
         performance { raft_multiplier = 7 }\ncheck_output_max_size = 9\ndisable_remote_exec = false",
    );
    assert_eq!(rig.reload(), (200, String::new()));
    // A deleted file takes its services, and a flag still wins.
    assert_eq!(rig.services(), ["web"]);
    let meta = rig.setting("NodeMeta");
    assert_eq!([&meta["rack"], &meta["row"]], ["flag", "2"]);
    let meta = &rig.get("/v1/agent/self")["Meta"];
    let own = [&meta["rack"], &meta["row"], &meta["consul-version"]];
    assert_eq!(own, ["flag", "2", "2.1.1"]);
    assert_eq!(rig.setting("DNSNodeTTL"), "7s");
    assert_eq!(rig.setting("Logging")["LogLevel"], "DEBUG");
    assert_eq!(rig.setting("DiscardCheckOutput"), true);
    // That of a beat too (fixtures/server/m13/logs/e2keys-1.txt).
    let beat = || {
        let (status, _) = rig.send("PUT", "/v1/agent/check/warn/web-ttl?note=output", "");
        assert_eq!(status, 200);
        let checks = rig.get("/v1/agent/checks");
        checks["web-ttl"]["Output"].clone()
    };
    assert_eq!(beat(), "");
    // What needs a restart is named, and the API shows what is in effect.
    let named = "these settings need a restart: ";
    wait_until("the warning", BOUND, || rig.agent.has(named));
    let log = rig.agent.log();
    let line = log.lines().find(|l| l.contains(named)).unwrap();
    assert!(line.contains("performance.raft_multiplier"), "{line}");
    assert!(line.contains("check_output_max_size"), "{line}");
    assert!(
        !line.contains("dns_config") && !line.contains("node_meta"),
        "{line}"
    );
    assert!(line.contains("disable_remote_exec"), "{line}");
    assert_eq!(rig.setting("DisableRemoteExec"), true);
    assert_eq!(rig.setting("CheckOutputMaxSize"), 4096);
    assert_eq!(rig.setting("DNSPort"), port);
    wait_until("the node in the catalog", BOUND, || {
        let nodes = rig.get("/v1/catalog/nodes");
        nodes[0]["Meta"]["row"] == "2"
    });
}

// req: ARC-6, CLI-001
#[test]
fn sighup_route_and_command_are_one() {
    let golden = |name: &str| {
        let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../../fixtures/cli/agent");
        fs::read_to_string(format!("{dir}/{name}")).unwrap()
    };
    let rig = Rig::start(&[], &[]);
    let run = |addr: &str, args: &[&str]| {
        let mut cmd = Command::new(assert_cmd::cargo::cargo_bin("unsu"));
        let out = cmd.env_clear().env("CONSUL_HTTP_ADDR", addr).args(args);
        let out = out.output().unwrap();
        let text = |bytes| String::from_utf8(bytes).unwrap();
        let code = format!("{}\n", out.status.code().unwrap());
        (code, text(out.stdout), text(out.stderr))
    };
    let want = |case: &str| {
        let of = |end: &str| golden(&format!("{case}.{end}"));
        (of("code"), of("stdout"), of("stderr"))
    };
    rig.write("a.hcl", "service { name = \"a\" }");
    rig.agent.signal(Signal::SIGHUP);
    wait_until("the service", BOUND, || rig.services() == ["a"]);
    rig.write("b.hcl", "service { name = \"b\" }");
    assert_eq!(rig.reload(), (200, String::new()));
    assert_eq!(rig.services(), ["a", "b"]);
    let addr = rig.agent.http_addr();
    for (case, args) in [
        ("reload", &["reload"][..]),
        ("reload-argument", &["reload", "x"]),
    ] {
        rig.write("c.hcl", &format!("service {{ name = \"{case}\" }}"));
        assert_eq!(run(&addr, args), want(case));
        assert_eq!(rig.services(), ["a", "b", case]);
    }
    assert_eq!(run("127.0.0.1:1", &["reload"]), want("gone-reload"));
    // Of a signal only the log can tell.
    rig.write("c.hcl", "no_such_key = 1");
    rig.agent.signal(Signal::SIGHUP);
    wait_until("the refusal", BOUND, || rig.agent.has("no_such_key"));
    assert_eq!(rig.services(), ["a", "b", "reload-argument"]);
}

// req: ARC-6, SEC-002, SEC-004 (agent-operations.md §8; rulings M13-Q1, Q19)
#[test]
fn a_reload_keeps_the_keyring() {
    const MARK: &str = "unsu-test-key-not-a-secret-0000";
    const RING: &str = "/v1/operator/keyring";
    let key = |n: u8| format!("{}=", secrets::base64(format!("{MARK}{n}").as_bytes()));
    let encrypt = |n: u8| format!("encrypt = \"{}\"", key(n));
    let rig = Rig::start(&[("a.hcl", &encrypt(1))], &["-log-level=trace"]);
    let change = |method: &str, n: u8| {
        let body = json!({ "Key": key(n) }).to_string();
        rig.send(method, RING, &body)
    };
    for (method, n) in [("POST", 2), ("PUT", 2), ("DELETE", 1)] {
        assert_eq!(change(method, n), (200, String::new()), "{method}");
    }
    let is_rotated = || {
        let rings = rig.get(RING);
        for ring in rings.as_array().unwrap() {
            assert_eq!(ring["Keys"], json!({ key(2): 1 }));
            assert_eq!(ring["PrimaryKeys"], json!({ key(2): 1 }));
        }
        let serf = rig.dir.path().join("data/serf");
        for file in ["local.keyring", "remote.keyring"] {
            let text = fs::read_to_string(serf.join(file)).unwrap();
            let kept: Value = serde_json::from_str(&text).unwrap();
            assert_eq!(kept, json!([key(2)]), "{file}");
        }
        rings
    };
    assert_eq!(is_rotated().as_array().unwrap().len(), 2);
    // With the key that is gone, with another one, and without one.
    for config in [encrypt(1), encrypt(3), String::new()] {
        rig.write("a.hcl", &config);
        assert_eq!(rig.reload(), (200, String::new()));
        is_rotated();
    }
    wait_until("the warning", BOUND, || {
        rig.agent.has("need a restart: encrypt")
    });
    // Nor does one that is refused after the change.
    assert_eq!(change("POST", 3), (200, String::new()));
    rig.write("a.hcl", "no_such_key = 1");
    assert_eq!(rig.reload().0, 500);
    assert_eq!(change("DELETE", 3), (200, String::new()));
    is_rotated();
    let mut list = Command::new(assert_cmd::cargo::cargo_bin("unsu"));
    let addr = rig.agent.http_addr();
    list.env_clear().env("CONSUL_HTTP_ADDR", addr);
    let out = list.args(["keyring", "-list"]).output().unwrap();
    let want = format!(
        "==> Gathering installed encryption keys...\n\nWAN:\n  {0} [1/1]\n\ndc1 (LAN):\n  {0} [1/1]\n",
        key(2)
    );
    assert_eq!(String::from_utf8(out.stdout).unwrap(), want);
    assert!(out.status.success());
    // No text has a key, also of what fails.
    for (method, n) in [("PUT", 3), ("DELETE", 2)] {
        let (status, why) = change(method, n);
        assert_eq!(status, 500);
        assert_eq!(secrets::leak(&why, &[MARK]), None);
    }
    let bad = json!({ "Key": format!("{}!", key(3)) }).to_string();
    let (status, why) = rig.send("POST", RING, &bad);
    assert!(
        status == 500 && why.contains("illegal base64 data"),
        "{why}"
    );
    assert_eq!(secrets::leak(&why, &[MARK]), None);
    assert_eq!(secrets::leak(&rig.agent.log(), &[MARK]), None);
}

// req: ARC-6, SEC-001 (ruling M13-Q13)
#[test]
fn a_reload_opens_no_scripts() {
    let rig = Rig::start(&[], &[]);
    let opens = "enable_script_checks = true\n";
    let script = json!({"Name": "s", "Args": ["true"], "Interval": "1h"}).to_string();
    rig.write("a.hcl", opens);
    assert_eq!(rig.reload().0, 200);
    wait_until("the warning", BOUND, || {
        rig.agent
            .has("these settings need a restart: enable_script_checks")
    });
    let asked = rig.send("PUT", "/v1/agent/check/register", &script);
    assert!(asked.1.contains("disabled on this agent"), "{asked:?}");
    let more = "check { name = \"s\", args = [\"true\"], interval = \"1h\" }";
    rig.write("a.hcl", &format!("{opens}{more}"));
    let (status, why) = rig.reload();
    assert_eq!(status, 500);
    assert!(why.contains("disabled on this agent"), "{why}");
    assert_eq!(rig.get("/v1/agent/checks"), json!({}));
}

// req: ARC-6 (ruling M13-Q3)
#[test]
fn a_reload_in_a_leave_is_500() {
    let slow = "performance { leave_drain_time = \"5s\" }";
    let rig = Rig::start(&[("a.hcl", slow)], &[]);
    rig.wait_leader();
    let addr = rig.agent.http_addr();
    let leave = std::thread::spawn(move || send(&addr, "PUT", "/v1/agent/leave", ""));
    wait_until("the leave", BOUND, || {
        rig.agent.has("as the HTTP API was asked to")
    });
    let (status, why) = rig.reload();
    assert_eq!(status, 500, "{why}");
    assert!(why.starts_with("unsu: the agent "), "{why}");
    assert_eq!(leave.join().unwrap().0, 200);
}

// req: ARC-6
#[test]
fn a_file_that_does_not_answer() {
    let rig = Rig::start(&[], &[]);
    let id = rig.dir.path().join("data/node-id");
    let own = fs::read_to_string(&id).unwrap();
    fs::remove_file(&id).unwrap();
    nix::unistd::mkfifo(&id, nix::sys::stat::Mode::S_IRWXU).unwrap();
    rig.write("a.hcl", "service { name = \"a\" }");
    for _ in 0..2 {
        let at = Instant::now();
        let (status, why) = rig.reload();
        let want = "unsu: the config files were not read within 10s";
        assert_eq!((status, &*why), (500, want));
        assert!(at.elapsed() < Duration::from_secs(20), "{:?}", at.elapsed());
        assert_eq!(rig.services(), [""; 0]);
    }
    // One thread waits for it. Once it is through, a reload works as before.
    fs::OpenOptions::new()
        .write(true)
        .open(&id)
        .unwrap()
        .write_all(own.as_bytes())
        .unwrap();
    fs::remove_file(&id).unwrap();
    fs::write(&id, own).unwrap();
    assert_eq!(rig.reload(), (200, String::new()));
    assert_eq!(rig.services(), ["a"]);
}

// req: ARC-6, SEC-001 (rulings M13-Q13, Q20)
#[test]
fn https_and_rpc_have_the_new_certificate() {
    let tmp = tempfile::tempdir().unwrap();
    let [cert, key] = ["cert.pem", "key.pem"].map(|name| tmp.path().join(name));
    let issue = || {
        let own = rcgen::generate_simple_self_signed(["localhost".to_owned()]).unwrap();
        fs::write(&cert, own.cert.pem()).unwrap();
        fs::write(&key, own.signing_key.serialize_pem()).unwrap();
        let mut roots = RootCertStore::empty();
        roots.add(own.cert.der().clone()).unwrap();
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let config = ClientConfig::builder_with_provider(provider);
        let config = config.with_safe_default_protocol_versions().unwrap();
        // It keeps its sessions: one of the old certificate does not go on.
        Arc::new(config.with_root_certificates(roots).with_no_client_auth())
    };
    let old = issue();
    let [https] = support::ports();
    let hcl = format!(
        "ports {{ https = {https} }}\n\
         tls {{ defaults {{ ca_file = \"{0}\", cert_file = \"{0}\", key_file = \"{1}\" }} }}",
        cert.display(),
        key.display()
    );
    let rig = Rig::start(&[("a.hcl", &hcl)], &[]);
    let shake = |config: &Arc<ClientConfig>, sock: TcpStream| {
        let name = ServerName::try_from("localhost").unwrap();
        let tls = ClientConnection::new(Arc::clone(config), name).unwrap();
        let mut io = StreamOwned::new(tls, sock);
        io.conn.complete_io(&mut io.sock).map(|_| io)
    };
    let connect = |config| shake(config, TcpStream::connect(("127.0.0.1", https)).unwrap());
    let rpc = |config| {
        let mut sock = TcpStream::connect(("127.0.0.1", rig.agent.ports[0])).unwrap();
        sock.write_all(&[3]).unwrap(); // TLS follows (rpc.md).
        shake(config, sock).is_ok()
    };
    let asks = |io: &mut StreamOwned<_, _>| {
        http::ask(io, "/v1/agent/services");
        http::answer(io).starts_with("HTTP/1.1 200 OK\r\n")
    };
    assert!(asks(&mut connect(&old).unwrap()));
    let mut open = connect(&old).unwrap();
    let new = issue();
    // The files alone change nothing.
    assert!(connect(&old).is_ok() && connect(&new).is_err());
    assert!(rpc(&old) && !rpc(&new));
    assert_eq!(rig.reload(), (200, String::new()));
    assert!(asks(&mut connect(&new).unwrap()));
    assert!(connect(&old).is_err());
    assert!(rpc(&new) && !rpc(&old));
    assert!(asks(&mut open), "a connection that is there stays");
}
