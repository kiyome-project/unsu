//! `unsu agent` as a process: what it serves, how it ends, and what it says when it does not
//! start (`cli.md` §4, `config.md` §9; rulings M4d-Q105, Q106, Q108).
//!
//! Every agent here binds and advertises 127.0.0.1 and joins nobody but a loopback port
//! that hangs up.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::print_stderr,
    clippy::indexing_slicing
)] // test-only crate

#[path = "support/agent.rs"]
mod agent;
#[path = "support/http.rs"]
mod http;
mod support;

use std::fs;
use std::net::TcpStream;
use std::os::unix::fs::{OpenOptionsExt as _, PermissionsExt as _};
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use agent::{Agent, BOUND, collect, command, ports, tcp_sockets, unsu, wait_until};
use kiyome_rpc::{Pool, PoolConfig, Preamble, TokioNet};
use nix::sys::resource::{Resource, getrlimit, setrlimit};
use nix::sys::signal::Signal;
use rustls::pki_types::ServerName;
use rustls::{ClientConfig, ClientConnection, RootCertStore, StreamOwned};
use tempfile::TempDir;
use unsu_structs::{DirEntry, IndexedDirEntries, KVSRequest, KeyRequest};

/// What "at once" is on a busy machine; a leave takes 3 s at the least (gossip.md §13.3).
const AT_ONCE: Duration = Duration::from_millis(2500);
/// base64 of `unsu-test-key-not-a-secret-00001`.
const KEY: &str = "dW5zdS10ZXN0LWtleS1ub3QtYS1zZWNyZXQtMDAwMDE=";
const PLAIN: &str = "unsu-test-key-not-a-secret-00001";

/// Waits until the other end has read all that was sent on `io`.
fn wait_read(io: &TcpStream) {
    let (ours, theirs) = (io.local_addr().unwrap(), io.peer_addr().unwrap());
    let port = |a: std::net::SocketAddr| format!(":{:04X}", a.port());
    // The bytes that wait at the end `at`: those to be acknowledged, and those to be read.
    let waiting = |at, to| {
        let mut sockets = tcp_sockets().into_iter();
        let found = sockets.find(|s| s[1].ends_with(&port(at)) && s[2].ends_with(&port(to)));
        found.map(|s| s[4].clone()).unwrap_or_default()
    };
    wait_until("the bytes to arrive", BOUND, || {
        waiting(ours, theirs).starts_with("00000000:")
    });
    wait_until("the other end to read", BOUND, || {
        waiting(theirs, ours).ends_with(":00000000")
    });
}

impl Agent {
    fn rpc_addr(&self) -> String {
        format!("127.0.0.1:{}", self.ports[0])
    }

    /// Calls `method` until it is served.
    fn call<T: serde::de::DeserializeOwned>(&self, method: &str, body: &[u8]) -> T {
        let rt = tokio::runtime::Runtime::new().unwrap();
        // rpc.md §1
        let preamble = Preamble {
            tls: None,
            byte: 0x04,
        };
        let pool = Pool::new(TokioNet, PoolConfig::new(preamble));
        let mut reply = None;
        wait_until(method, BOUND, || {
            let r = rt.block_on(pool.call(&self.rpc_addr(), method, body));
            reply = r.ok();
            reply.is_some()
        });
        kiyome_codec::from_slice(&reply.unwrap()).unwrap()
    }

    fn wait_leader(&self) {
        wait_until("a leader", BOUND, || {
            self.call::<String>("Status.Leader", &kiyome_rpc::EMPTY_MAP) == self.rpc_addr()
        });
    }

    fn set(&self, key: &str) {
        let body = enc(&KVSRequest {
            op: "set".into(),
            dir_ent: DirEntry {
                key: key.into(),
                value: Some(unsu_structs::go::Bytes(b"v".to_vec())),
                ..DirEntry::default()
            },
            ..KVSRequest::default()
        });
        // rpc.md §5: `false` for a set.
        assert!(!self.call::<bool>("KVS.Apply", &body));
    }

    fn has_key(&self, key: &str) -> bool {
        let body = enc(&KeyRequest {
            key: key.into(),
            ..KeyRequest::default()
        });
        let found: IndexedDirEntries = self.call("KVS.Get", &body);
        found.entries.is_some_and(|e| e.len() == 1)
    }
}

fn enc<T: serde::Serialize>(v: &T) -> Vec<u8> {
    kiyome_codec::to_vec(v).unwrap()
}

fn tmp() -> TempDir {
    tempfile::tempdir().unwrap()
}

fn entries(dir: &Path) -> Vec<std::path::PathBuf> {
    fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .collect()
}

fn mode(path: &Path) -> u32 {
    fs::metadata(path).unwrap().permissions().mode() & 0o777
}

/// Runs `unsu agent` with `args`, which must end by itself with exit code 1; its stderr.
fn refused<S: AsRef<std::ffi::OsStr>>(args: &[S]) -> String {
    let mut child = unsu();
    // Whatever goes wrong, no port of another address; a later `-bind` counts.
    let child = child.arg("-bind=127.0.0.1").args(args).stdin(Stdio::null());
    let mut child = child
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut agent = Agent {
        stdout: collect(child.stdout.take().unwrap()),
        stderr: collect(child.stderr.take().unwrap()),
        child,
        ports: [0; 5],
    };
    let (code, log) = agent.ended();
    assert_eq!(code, Some(1), "{log}");
    log
}

// req: ARC-1, RFT-004, CLI-002
#[test]
fn dev_agent_starts_leads_and_serves_rpc() {
    let tmp = tmp();
    let mut agent = Agent::start(&["-dev"], tmp.path());
    let dirs = entries(tmp.path());
    assert_eq!(dirs.len(), 1, "{dirs:?}");
    assert_eq!(mode(&dirs[0]), 0o700);
    assert_eq!(agent.started("data_dir"), dirs[0].display().to_string());
    assert!(dirs[0].join("raft/raft.redb").exists());

    agent.wait_leader();
    agent.set("k");
    assert!(agent.has_key("k") && !agent.has_key("other"));
    for (field, want) in [
        ("version", env!("CARGO_PKG_VERSION").to_owned()),
        ("node_name", "n1".into()),
        ("datacenter", "dc1".into()),
        ("advertise", agent.rpc_addr()),
        ("rpc", agent.rpc_addr()),
        ("serf_lan", format!("127.0.0.1:{}", agent.ports[1])),
        ("serf_wan", format!("127.0.0.1:{}", agent.ports[2])),
    ] {
        assert_eq!(agent.started(field), want);
    }
    let id = agent.started("node_id");
    assert_eq!(fs::read_to_string(dirs[0].join("node-id")).unwrap(), id);

    agent.signal(Signal::SIGTERM);
    let (code, log) = agent.ended();
    // config.md §9.9
    assert_eq!(code, Some(1), "{log}");
    assert!(log.contains("leaving=\"no\""), "{log}");
    // openraft's WARN lines mean something (ruling M4d-Q120).
    assert!(!log.contains("Double call"), "{log}");
    assert_eq!(entries(tmp.path()), [""; 0].map(std::path::PathBuf::from));
}

// req: ARC-6
#[test]
fn the_agent_raises_its_limit_of_open_files() {
    let nofile = Resource::RLIMIT_NOFILE;
    let (_, hard) = getrlimit(nofile).unwrap();
    // The agent inherits it.
    setrlimit(nofile, 256, hard).unwrap();
    let tmp = tmp();
    let agent = Agent::start(&["-dev"], tmp.path());
    let limits = fs::read_to_string(format!("/proc/{}/limits", agent.child.id())).unwrap();
    let line = limits.lines().find(|l| l.starts_with("Max open files"));
    let hard = hard.to_string();
    let found: Vec<_> = line.unwrap().split_whitespace().skip(3).take(2).collect();
    assert_eq!(found, [&hard, &hard]);
}

// req: ARC-6
#[test]
fn the_first_connection_that_cannot_be_accepted_is_a_warning() {
    // For the agent: a few more than it needs by itself. A quarter of them is for strangers on
    // port 8300 (ruling M5-Q87), but a `-dev` agent is a Raft member at 127.0.0.1, and members
    // are not counted.
    setrlimit(Resource::RLIMIT_NOFILE, 64, 64).unwrap();
    let tmp = tmp();
    let agent = Agent::start(&["-dev", "-log-level=debug"], tmp.path());
    agent.wait_leader();
    let conns: Vec<_> = (0..50)
        .map_while(|_| TcpStream::connect(agent.rpc_addr()).ok())
        .collect();
    assert!(conns.len() > 40, "{}", conns.len());
    let lines = |text: &str| agent.log().matches(text).count();
    wait_until("further errors", BOUND, || lines("Accept(") >= 3);
    assert_eq!(lines("cannot accept a connection"), 1, "{}", agent.log());
    assert!(
        agent
            .log()
            .contains(" WARN unsu_server::listen: cannot accept")
    );
}

// req: RFT-001, RFT-003, CLI-002
#[test]
fn sigterm_on_a_server_does_not_leave_by_default() {
    let tmp = tmp();
    let dir = tmp.path().join("data");
    let data = format!("-data-dir={}", dir.display());
    let args = [
        "-server",
        "-bootstrap",
        &data,
        "-hcl=performance { raft_multiplier = 1 }",
    ];
    let mut agent = Agent::start(&args, tmp.path());
    agent.wait_leader();
    agent.set("k");
    let (id, group) = (dir.join("node-id"), dir.join("raft/group"));
    let before = (fs::read(&id).unwrap(), fs::read(&group).unwrap());
    let started = agent.started("node_id");
    agent.signal(Signal::SIGTERM);
    let (code, log) = agent.ended();
    assert_eq!(code, Some(1), "{log}");
    assert!(log.contains("leaving=\"no\""), "{log}");
    assert!(log.contains("stopped without a leave"), "{log}");
    assert_eq!(mode(&dir), 0o700);

    let mut again = Agent::start(&args, tmp.path());
    wait_until("the leader", BOUND, || {
        !again
            .call::<String>("Status.Leader", &kiyome_rpc::EMPTY_MAP)
            .is_empty()
    });
    assert!(again.has_key("k"));
    assert_eq!(again.started("node_id"), started);
    assert_eq!((fs::read(&id).unwrap(), fs::read(&group).unwrap()), before);
    // SIGINT neither (config.md §9.9).
    again.signal(Signal::SIGINT);
    let (code, log) = again.ended();
    assert_eq!(code, Some(1), "{log}");
    assert!(log.contains("leaving=\"no\""), "{log}");
}

// req: RFT-004, CLI-002
#[test]
fn leave_settings_make_sigterm_leave() {
    let tmp = tmp();
    // config.md §9.9
    for (hcl, s) in [
        ("leave_on_terminate = true", Signal::SIGTERM),
        ("skip_leave_on_interrupt = false", Signal::SIGINT),
    ] {
        let mut agent = Agent::start(&["-dev", "-hcl", hcl], tmp.path());
        agent.wait_leader();
        agent.signal(s);
        let (code, log) = agent.ended();
        assert_eq!(code, Some(0), "{log}");
        assert!(log.contains("leaving=\"yes\""), "{log}");
        assert!(
            log.contains("the server has stopped after a leave"),
            "{log}"
        );
        // Nobody could remove the only voter: nothing to look at.
        assert!(!log.contains("Raft configuration"), "{log}");
        assert_eq!(entries(tmp.path()).len(), 0);
    }
}

// req: RFT-004, CLI-002
#[test]
fn second_signal_ends_at_once() {
    let tmp = tmp();
    let mut agent = Agent::start(&["-dev", "-hcl", "leave_on_terminate = true"], tmp.path());
    agent.wait_leader();
    agent.signal(Signal::SIGTERM);
    wait_until("the leave", BOUND, || agent.has("leaving=\"yes\""));
    // Not one of the two.
    agent.signal(Signal::SIGHUP);
    wait_until("its line", BOUND, || agent.has("SIGHUP"));
    assert_eq!(agent.exited(), None);
    let at = Instant::now();
    agent.signal(Signal::SIGINT);
    let (code, log) = agent.ended();
    let took = at.elapsed();
    assert_eq!(code, Some(1), "{log}");
    assert!(took < AT_ONCE, "{took:?}");
    assert!(!log.contains("after a leave"), "{log}");
    assert_eq!(entries(tmp.path()).len(), 0);
}

/// Whether the process `pid` runs. One that has ended and that nobody has asked for yet does not.
fn runs(pid: &str) -> bool {
    let stat = fs::read_to_string(format!("/proc/{pid}/stat")).unwrap_or_default();
    // proc(5): the state comes after the name in brackets.
    stat.rsplit_once(") ")
        .is_some_and(|(_, s)| !s.starts_with('Z'))
}

// req: CHK-001, SEC-005 (ruling M11-Q11)
#[test]
fn no_script_of_a_check_outlives_the_agent() {
    // At once, and in the middle of a leave.
    for leaves in [false, true] {
        let tmp = tmp();
        let of_checks = tempfile::tempdir().unwrap();
        let pids = of_checks.path().join("pids");
        let script = "sleep 600 & echo $$ $! > \"$1.new\"; mv \"$1.new\" \"$1\"; wait";
        let check = serde_json::json!({
            "enable_script_checks": true,
            "leave_on_terminate": leaves,
            "check": {
                "name": "long",
                "args": ["sh", "-c", script, "sh", pids],
                "interval": "1s",
                "timeout": "600s",
            }
        });
        let file = of_checks.path().join("check.json");
        fs::write(&file, check.to_string()).unwrap();
        let args = ["-dev", "-config-file", file.to_str().unwrap()];
        let mut agent = Agent::start(&args, tmp.path());
        agent.wait_leader();
        wait_until("the script", BOUND, || pids.exists());
        let pids = fs::read_to_string(&pids).unwrap();
        let pids: Vec<_> = pids.split_whitespace().collect();
        assert_eq!(pids.len(), 2);
        assert!(pids.iter().all(|pid| runs(pid)));
        agent.signal(Signal::SIGTERM);
        if leaves {
            wait_until("the leave", BOUND, || agent.has("leaving=\"yes\""));
            agent.signal(Signal::SIGINT);
        }
        let (code, log) = agent.ended();
        assert_eq!(code, Some(1), "{log}");
        // The agent waits for the program it started, but only signals the rest of its group: a busy machine takes
        // a while to end that. By itself it would sleep for longer than this waits.
        wait_until("the end of the script", BOUND, || {
            !pids.iter().any(|pid| runs(pid))
        });
    }
}

// req: AGT-001
#[test]
fn sighup_does_not_end_the_agent() {
    let tmp = tmp();
    let mut agent = Agent::start(&["-dev"], tmp.path());
    agent.signal(Signal::SIGHUP);
    wait_until("its line", BOUND, || agent.has("SIGHUP"));
    agent.wait_leader();
    agent.signal(Signal::SIGTERM);
    assert_eq!(agent.ended().0, Some(1));
}

// req: ARC-6
#[test]
fn a_closed_stderr_does_not_end_the_agent() {
    let tmp = tmp();
    // It says nothing before its stderr is closed; -dev logs a lot after.
    let start = || {
        let ports = ports();
        let (read, write) = std::io::pipe().unwrap();
        drop(read);
        let mut cmd = command(ports, &["-dev"], tmp.path());
        let mut agent = Agent {
            child: cmd.stdout(Stdio::null()).stderr(write).spawn().unwrap(),
            stdout: Arc::default(),
            stderr: Arc::default(),
            ports,
        };
        wait_until("the start", BOUND, || {
            // With every port open: RPC is before those of the API and DNS.
            agent.exited().is_some() || agent.listening() == ports.len()
        });
        // On a taken port it ends, and cannot say so here.
        agent.exited().is_none().then_some(agent)
    };
    let mut agent = (0..20).find_map(|_| start()).unwrap();
    agent.wait_leader();
    agent.set("k");
    agent.signal(Signal::SIGTERM);
    assert_eq!(agent.ended().0, Some(1));
    assert_eq!(entries(tmp.path()).len(), 0);
}

/// Fills the pipe behind `to`.
fn fill(mut to: &std::io::PipeWriter) {
    use nix::fcntl::{FcntlArg, OFlag, fcntl};
    use std::io::Write as _;
    fcntl(to, FcntlArg::F_SETFL(OFlag::O_NONBLOCK)).unwrap();
    // The last bytes one by one: a longer write needs room for all of it.
    for len in [4096, 1] {
        while to.write(&vec![b'x'; len]).is_ok() {}
    }
    fcntl(to, FcntlArg::F_SETFL(OFlag::empty())).unwrap();
}

// req: ARC-6, RFT-004
#[test]
fn a_stderr_that_nobody_reads_stops_neither_the_agent_nor_its_signals() {
    // Each connection logs a line at `debug`.
    let leave = ["-dev", "-hcl=leave_on_terminate = true"];
    for (args, signals) in [
        (&["-dev", "-log-level=debug"][..], &[Signal::SIGTERM][..]),
        (&leave, &[Signal::SIGTERM, Signal::SIGINT]),
    ] {
        let tmp = tmp();
        // Held, not read.
        let (_read, write) = std::io::pipe().unwrap();
        fill(&write);
        let start = || {
            let ports = ports();
            let mut cmd = command(ports, args, tmp.path());
            let stderr = write.try_clone().unwrap();
            let mut agent = Agent {
                child: cmd.stdout(Stdio::null()).stderr(stderr).spawn().unwrap(),
                stdout: Arc::default(),
                stderr: Arc::default(),
                ports,
            };
            wait_until("the start", BOUND, || {
                // With every port open: RPC is before those of the API and DNS.
                agent.exited().is_some() || agent.listening() == ports.len()
            });
            // On a taken port it ends, and cannot say so here.
            agent.exited().is_none().then_some(agent)
        };
        let mut agent = (0..20).find_map(|_| start()).unwrap();
        agent.wait_leader();
        for i in 0..20 {
            agent.set(&format!("k{i}"));
        }
        for (i, s) in signals.iter().enumerate() {
            if i > 0 {
                // Into the leave, which takes 3 s and would end with 0.
                std::thread::sleep(Duration::from_millis(500));
                assert_eq!(agent.exited(), None);
            }
            agent.signal(*s);
        }
        let at = Instant::now();
        assert_eq!(agent.ended().0, Some(1));
        assert!(at.elapsed() < Duration::from_secs(10), "{:?}", at.elapsed());
        assert_eq!(entries(tmp.path()).len(), 0);
    }
}

// req: CLI-002, AGT-001
#[test]
fn an_exhausted_retry_join_ends_the_agent() {
    let tmp = tmp();
    // Held for the whole test, so that no other agent can be there; it hangs up on whoever joins.
    let nobody = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let join = format!("-retry-join={}", nobody.local_addr().unwrap());
    std::thread::spawn(move || nobody.incoming().for_each(drop));
    let args = ["-dev", &join, "-retry-max=1", "-retry-interval=100ms"];
    let mut agent = Agent::start(&args, tmp.path());
    let (code, log) = agent.ended();
    // config.md §9.2, `fail-retry-max`
    assert_eq!(code, Some(1), "{log}");
    assert!(log.contains("the agent had to end: "), "{log}");
    assert_eq!(entries(tmp.path()).len(), 0);
}

// req: CLI-002, AGT-001
#[test]
#[allow(clippy::too_many_lines, reason = "one row per error")]
fn config_error_carries_the_cli_wrapper() {
    let tmp = tmp();
    let file = |name: &str, text: &str| {
        let path = tmp.path().join(name);
        fs::write(&path, text).unwrap();
        format!("-config-file={}", path.display())
    };
    let path = |name: &str| tmp.path().join(name).display().to_string();
    let good = file("good.hcl", "log_level = \"warn\"\n");
    let syntax = file("syntax.hcl", "server = true\nlog_level = [\n");
    let json = file("syntax.json", "{\n  \"server\": true,\n}\n");
    let unknown = file("unknown.hcl", "foo_bar = 1\n");
    let unknown_json = file("unknown.json", "{\"foo_bar\": 1}\n");
    let nested = file("nested.hcl", "ports {\n  nope = 1\n}\n");
    let wrong = file("wrong.hcl", "leave_on_terminate = \"x\"\n");
    let level = file("level.hcl", "log_level = \"nonsense\"\n");
    let one_error = |name: &str, key: &str| {
        let file = path(name);
        format!("==> failed to parse {file}: 1 error occurred:\n\t* invalid config key {key}\n\n\n")
    };
    let no_level = "==> Invalid log level: nonsense. Valid log levels are: [TRACE DEBUG INFO WARN ERR ERROR]\n";
    let server = "-server";
    let data = "-data-dir=/x";
    let rows: &[(&[&str], String)] = &[
        // config.md §9.8, the first table.
        (&[server], "==> data_dir cannot be empty\n".into()),
        (
            &[data, "-bootstrap-expect=3"],
            "==> 'bootstrap_expect > 0' requires 'server = true'\n".into(),
        ),
        (
            &[server, data, "-bootstrap", "-bootstrap-expect=3"],
            "==> 'bootstrap_expect > 0' and 'bootstrap = true' are mutually exclusive\n".into(),
        ),
        (
            &[server, data, "-encrypt=bad"],
            "==> encrypt has invalid key: illegal base64 data at input byte 0\n".into(),
        ),
        (
            &[server, data, "-bind=999.1.1.1"],
            "==> 1 error occurred:\n\t* bind_addr: invalid ip address: 999.1.1.1\n\n\n".into(),
        ),
        // `fixtures/cli/more/f16-validate.txt`
        (
            &[server, data, "-http-port=70000"],
            "==> 1 error occurred:\n\t* ports.http: invalid port: 70000\n\n\n".into(),
        ),
        (
            &[server, data, "-http-port=8500", "-dns-port=8500"],
            "==> HTTP address 127.0.0.1:8500 already configured for DNS\n".into(),
        ),
        (
            &[server, "-data-dir=/dev/null/x"],
            "==> Error getting info on data_dir: stat /dev/null/x: not a directory\n".into(),
        ),
        (
            &[server, "-data-dir=/dev/null"],
            "==> data_dir \"/dev/null\" is not a directory\n".into(),
        ),
        // unsu text
        (
            &[server, data, "-hcl", "acl { enabled = true }"],
            "==> acl.enabled = true is set, but unsu has no ACLs yet: remove it to start\n".into(),
        ),
        (
            &[server, data, "-raft-protocol=2"],
            "==> raft_protocol version 2 is not supported by this version of Consul\n".into(),
        ),
        // config.md §5.1
        (
            &[server, data, "-node-meta=a.b:v"],
            "==> node_meta invalid: Couldn't load metadata pair ('a.b', 'v'): Key contains \
             invalid characters\n"
                .into(),
        ),
        // Its second table. The position in a syntax error is Consul's, the text unsu's own.
        (
            &[server, data, &syntax],
            format!(
                "==> failed to parse {}: syntax error at line 3, column 1\n",
                path("syntax.hcl")
            ),
        ),
        (
            &[server, data, &json],
            format!(
                "==> failed to parse {}: syntax error at line 3, column 1\n",
                path("syntax.json")
            ),
        ),
        (
            &[server, data, &unknown],
            one_error("unknown.hcl", "foo_bar"),
        ),
        (
            &[server, data, &unknown_json],
            one_error("unknown.json", "foo_bar"),
        ),
        (
            &[server, data, &nested],
            one_error("nested.hcl", "ports.nope"),
        ),
        (
            &[server, data, &good, &unknown],
            one_error("unknown.hcl", "foo_bar"),
        ),
        // config.md §3.1
        (
            &[server, data, &wrong],
            format!(
                "==> failed to parse {}: decoding failed due to the following error(s):\n\n\
                 'leave_on_terminate' expected type 'bool', got unconvertible type 'string'\n",
                path("wrong.hcl")
            ),
        ),
        // config.md §9.8, `log_level`
        (&["-dev", "-log-level=nonsense"], no_level.into()),
        (&["-dev", &level], no_level.into()),
        // unsu's own.
        (
            &[server, data, "-advertise-wan=0.0.0.0"],
            "==> advertise_addr_wan cannot be 0.0.0.0, :: or [::]\n".into(),
        ),
    ];
    for (args, want) in rows {
        assert_eq!(refused(args), *want, "{args:?}");
    }
    // Once there is a log, an ERROR line (the 4 bytes of config.md §9.8).
    let log = refused(&["-dev", "-encrypt=YWJjZA=="]);
    let line = "Failed to configure keyring: Invalid key: key size must be 16, 24 or 32 bytes";
    let errors: Vec<&str> = log.lines().filter(|l| l.contains(" ERROR ")).collect();
    assert!(errors.len() == 1 && errors[0].ends_with(line), "{log}");
}

// req: CLI-002
#[test]
fn unknown_flag_is_refused() {
    // cli.md §4
    for args in [
        &["-bogus"][..],
        &["--bogus=1"],
        &["-dev", "-node", "n1", "-bogus", "x"],
    ] {
        let text = refused(args);
        let mut lines = text.lines();
        assert_eq!(lines.next(), Some("flag provided but not defined: -bogus"));
        assert!(
            text.contains("Usage:") && text.contains("-serf-lan-port"),
            "{text}"
        );
    }
    let text = refused(&["-dev=maybe"]);
    let want = "invalid boolean value \"maybe\" for -dev: strconv.ParseBool: parsing \"maybe\": invalid syntax\n";
    assert!(text.starts_with(want), "{text}");
    let text = refused(&["-config-format=yaml"]);
    let want = "invalid value \"yaml\" for flag -config-format: must be 'hcl' or 'json'\n";
    assert!(text.starts_with(want), "{text}");
    // Help is no error, and on stdout.
    for flag in ["-h", "-help", "--help"] {
        let out = unsu().arg(flag).output().unwrap();
        assert_eq!(out.status.code(), Some(0));
        assert_eq!(out.stderr, b"");
        let help = String::from_utf8(out.stdout).unwrap();
        assert!(help.contains("-serf-lan-port"), "{help}");
        // -rejoin and -ui.
        assert_eq!(help.matches("no effect yet").count(), 2, "{help}");
        assert!(help.contains("SIGKILL"), "{help}");
        assert!(help.contains("API and DNS listen on"), "{help}");
    }
}

// req: CLI-002
#[test]
fn a_client_agent_gets_no_directory_from_dev() {
    // `fixtures/config/golden/fail-dev-client.log`
    let text = refused(&["-dev", "-server=false"]);
    assert!(text.contains("data_dir"), "{text}");
    assert!(
        !Path::new("agent").exists(),
        "written to the working directory"
    );
}

/// The flags of the recorded help.
fn recorded_flags() -> Vec<String> {
    let help =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/cli/golden/help-agent.stdout");
    let help = fs::read_to_string(help).unwrap();
    let flags = help.lines().filter_map(|l| l.strip_prefix("  -"));
    flags
        .map(|l| l.split('=').next().unwrap().to_owned())
        .collect()
}

// req: CLI-002
#[test]
fn every_known_agent_flag_is_taken_or_refused_by_name() {
    let flags = recorded_flags();
    assert_eq!(flags.len(), 69); // cli.md §5.1
    let mut refusals = 0;
    for flag in flags {
        let value = if flag == "config-format" { "hcl" } else { "1" };
        // The parser goes from left to right, so `-bogus` shows that it took the flag before.
        let text = refused(&[&format!("-{flag}={value}"), "-bogus"]);
        let first = text.lines().next().unwrap();
        if first == format!("flag -{flag} is not supported by unsu yet") {
            refusals += 1;
        } else {
            assert_eq!(first, "flag provided but not defined: -bogus", "-{flag}");
        }
    }
    assert_eq!(refusals, 24);
}

// req: AGT-001
#[test]
fn a_taken_port_ends_the_start() {
    let keys = ["server", "serf_lan", "serf_wan", "http", "dns"];
    for (i, key) in keys.into_iter().enumerate() {
        for tcp in [true, false] {
            if ["server", "http"].contains(&key) && !tcp {
                continue; // The RPC port and the API are TCP only.
            }
            // Another port can be taken meanwhile as well: then the line names that one.
            let named = (0..20).any(|_| {
                let ports = ports();
                let _held: Box<dyn std::any::Any> = if tcp {
                    let Ok(l) = std::net::TcpListener::bind(("127.0.0.1", ports[i])) else {
                        return false;
                    };
                    Box::new(l)
                } else {
                    let Ok(s) = std::net::UdpSocket::bind(("127.0.0.1", ports[i])) else {
                        return false;
                    };
                    Box::new(s)
                };
                let tmp = tmp();
                let mut agent = Agent::spawn(ports, &["-dev"], tmp.path());
                let (code, log) = agent.ended();
                assert_eq!(code, Some(1), "{log}");
                assert_eq!(entries(tmp.path()).len(), 0);
                assert!(!log.contains("unsu server started"), "{log}");
                assert!(log.contains("Address already in use"), "{log}");
                log.contains(&format!(
                    "ports.{key}: cannot listen on 127.0.0.1:{}",
                    ports[i]
                ))
            });
            assert!(named, "{key}, TCP: {tcp}");
        }
    }
}

// req: AGT-001
#[test]
fn a_disabled_wan_port_starts() {
    let tmp = tmp();
    // After the port that the harness gives it: the last one counts.
    let mut agent = Agent::start(&["-dev", "-serf-wan-port=-1"], tmp.path());
    assert_eq!(agent.started("serf_wan"), "off");
    agent.wait_leader();
    // The agent would hold it to its end, another test only for a while.
    wait_until("the WAN port to be free", BOUND, || {
        std::net::TcpListener::bind(("127.0.0.1", agent.ports[2])).is_ok()
    });
    agent.signal(Signal::SIGTERM);
    assert_eq!(agent.ended().0, Some(1));
}

// req: AGT-001, API-001
#[test]
fn dev_agent_serves_http_on_loopback() {
    let tmp = tmp();
    let agent = Agent::start(&["-dev"], tmp.path());
    let leader = format!("\"{}\"", agent.rpc_addr());
    wait_until("the leader over HTTP", Duration::from_secs(10), || {
        let got = http::get(&agent.http_addr(), "/v1/status/leader");
        got.starts_with("HTTP/1.1 200 OK\r\n") && got.trim_end().ends_with(&leader)
    });
    assert_eq!(agent.started("http"), agent.http_addr());
    assert_eq!(agent.started("https"), "off");
    assert_eq!(agent.listening(), 5);
}

// req: SEC-005, API-008, AGT-001
#[test]
fn the_agent_restricts_who_may_write() {
    let tmp = tmp();
    // http-api.md §9.12: loopback is not exempt.
    let agent = Agent::start(&["-dev", "-allow-write-http-from=10.0.0.0/8"], tmp.path());
    let mut io = TcpStream::connect(agent.http_addr()).unwrap();
    io.set_read_timeout(Some(BOUND)).unwrap();
    let put = b"PUT /v1/kv/a HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Length: 1\r\n\r\nx";
    std::io::Write::write_all(&mut io, put).unwrap();
    let got = http::answer(&mut io);
    assert!(got.starts_with("HTTP/1.1 403 Forbidden\r\n"), "{got}");
    assert!(got.ends_with("\r\n\r\nAccess is restricted"), "{got}");
    let got = http::get(&agent.http_addr(), "/v1/status/leader");
    assert!(got.starts_with("HTTP/1.1 200 OK\r\n"), "{got}");
}

// req: AGT-001
#[test]
fn taken_http_port_refuses_the_start() {
    let tmp = tmp();
    let dir = tmp.path().join("data");
    let args = on(&dir);
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let held = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let taken = held.local_addr().unwrap();
    let port = format!("-http-port={}", taken.port());
    let args = [&args[..], &[&port]].concat();
    // Another port can be taken meanwhile as well: then the line names that one.
    let named = (0..20).any(|_| {
        let mut agent = Agent::spawn(ports(), &args, tmp.path());
        let (code, log) = agent.ended();
        assert_eq!(code, Some(1), "{log}");
        assert!(!dir.join("raft").exists(), "{log}");
        log.contains(&format!("ports.http: cannot listen on {taken} (TCP)"))
    });
    assert!(named);
}

// req: AGT-001
#[test]
fn http_port_off_opens_nothing() {
    // config.md §5.2
    for off in ["-http-port=-1", "-http-port=0"] {
        let tmp = tmp();
        let agent = Agent::start(&["-dev", off], tmp.path());
        // The RPC, the LAN, the WAN and DNS.
        assert_eq!(agent.listening(), 4, "{off}");
        assert_eq!(agent.started("http"), "off");
    }
}

// req: AGT-001
#[test]
fn both_families_can_be_listed() {
    if let Err(e) = std::net::TcpListener::bind("[::1]:0") {
        eprintln!("skipped, there is no IPv6 loopback here: {e}");
        return;
    }
    let tmp = tmp();
    let hcl = "client_addr = \"127.0.0.1 ::1\"";
    let mut agent = Agent::start(&["-dev", "-hcl", hcl], tmp.path());
    let addrs = [agent.http_addr(), format!("[::1]:{}", agent.ports[3])];
    for addr in &addrs {
        let got = http::get(addr, "/v1/status/leader");
        assert!(got.starts_with("HTTP/1.1 200 OK\r\n"), "{got}");
    }
    assert_eq!(agent.started("http"), addrs.join(","));
    let addrs = [agent.dns_addr(), format!("[::1]:{}", agent.ports[4])];
    for addr in &addrs {
        assert_eq!(code(&dns_udp(addr, &OUTSIDE)), 5, "{addr}");
        assert_eq!(code(&dns_tcp(addr, &OUTSIDE)), 5, "{addr}");
    }
    assert_eq!(agent.started("dns"), addrs.join(","));
    agent.signal(Signal::SIGTERM);
    assert_eq!(agent.ended().0, Some(1));
}

/// Labels of a name that is not under the domain: REFUSED, code 5 (RFC 1035 §4.1.1).
const OUTSIDE: [&str; 2] = ["example", "com"];

/// The code of a reply (RFC 1035 §4.1.1).
fn code(reply: &[u8]) -> u8 {
    reply[3] & 0xf
}

/// A query for the A record of `labels` (RFC 1035 §4.1).
fn dns_query(labels: &[&str]) -> Vec<u8> {
    let mut query = vec![0x12, 0x34, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0];
    for label in labels {
        query.push(u8::try_from(label.len()).unwrap());
        query.extend(label.as_bytes());
    }
    query.extend([0, 0, 1, 0, 1]);
    query
}

fn dns_udp(addr: &str, labels: &[&str]) -> Vec<u8> {
    let to: std::net::SocketAddr = addr.parse().unwrap();
    let io = std::net::UdpSocket::bind((to.ip(), 0)).unwrap();
    io.set_read_timeout(Some(BOUND)).unwrap();
    io.send_to(&dns_query(labels), to).unwrap();
    let mut reply = [0; 512];
    let len = io.recv(&mut reply).unwrap();
    reply[..len].to_vec()
}

fn dns_tcp(addr: &str, labels: &[&str]) -> Vec<u8> {
    use std::io::{Read as _, Write as _};
    let mut io = TcpStream::connect(addr).unwrap();
    io.set_read_timeout(Some(BOUND)).unwrap();
    let query = dns_query(labels);
    let len = u16::try_from(query.len()).unwrap().to_be_bytes();
    io.write_all(&[&len, query.as_slice()].concat()).unwrap();
    let mut len = [0; 2];
    io.read_exact(&mut len).unwrap();
    let mut reply = vec![0; u16::from_be_bytes(len).into()];
    io.read_exact(&mut reply).unwrap();
    reply
}

// req: DNS-006, AGT-001
#[test]
fn dev_agent_serves_dns_on_loopback() {
    let tmp = tmp();
    let mut agent = Agent::start(&["-dev"], tmp.path());
    let labels = ["n1", "node", "consul"];
    // One answer, 127.0.0.1.
    let found = |reply: &[u8]| {
        code(reply) == 0 && reply[7] == 1 && reply.windows(6).any(|w| w == [0, 4, 127, 0, 0, 1])
    };
    wait_until("the node over DNS", BOUND, || {
        found(&dns_udp(&agent.dns_addr(), &labels))
    });
    assert!(found(&dns_tcp(&agent.dns_addr(), &labels)));
    assert_eq!(agent.started("dns"), agent.dns_addr());
    // An idle connection does not hold up the stop.
    let _idle = TcpStream::connect(agent.dns_addr()).unwrap();
    let at = Instant::now();
    agent.signal(Signal::SIGTERM);
    assert_eq!(agent.ended().0, Some(1));
    assert!(at.elapsed() < AT_ONCE, "{:?}", at.elapsed());
}

// req: DNS-006, AGT-001
#[test]
fn dns_port_off_opens_nothing() {
    // dns.md §17
    for off in ["-dns-port=-1", "-dns-port=0"] {
        let tmp = tmp();
        let agent = Agent::start(&["-dev", off], tmp.path());
        // The RPC, the LAN, the WAN and the HTTP API.
        assert_eq!(agent.listening(), 4, "{off}");
        assert_eq!(agent.started("dns"), "off");
        // The agent would hold it to its end, another test only for a while.
        wait_until("the UDP port to be free", BOUND, || {
            std::net::UdpSocket::bind(("127.0.0.1", agent.ports[4])).is_ok()
        });
    }
}

// req: DNS-006, AGT-001
#[test]
fn dns_that_cannot_be_served_refuses_the_start() {
    let tmp = tmp();
    let dir = tmp.path().join("data");
    for (flag, want) in [
        // ruling: M6-Q26
        ("-domain=.", "domain must be a DNS name other than the root"),
        (
            "-alt-domain=a..b",
            "alt_domain must be a DNS name other than the root",
        ),
    ] {
        let args = [&on(&dir)[..], &[flag.to_owned()]].concat();
        let args: Vec<&str> = args.iter().map(String::as_str).collect();
        // Another port can be taken meanwhile: then the line names that one.
        let named = (0..20).any(|_| {
            let mut agent = Agent::spawn(ports(), &args, tmp.path());
            let (code, log) = agent.ended();
            assert_eq!(code, Some(1), "{log}");
            assert!(!dir.join("raft").exists(), "{log}");
            log.lines()
                .any(|l| l.contains(" ERROR ") && l.contains(want))
        });
        assert!(named, "{flag}");
    }
}

// req: AGT-001, SEC-004
#[test]
fn a_missing_certificate_refuses_the_start() {
    let tmp = tmp();
    let dir = tmp.path().join("data");
    // All taken: a start that came to one of them would name it.
    let held: [_; 6] = std::array::from_fn(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap());
    let [rpc, lan, wan, http, dns, https] = held.each_ref().map(|l| l.local_addr().unwrap().port());
    let args = [&on(&dir)[..], &[format!("-https-port={https}")]].concat();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let mut agent = Agent::spawn([rpc, lan, wan, http, dns], &args, tmp.path());
    let (code, log) = agent.ended();
    assert_eq!(code, Some(1), "{log}");
    // ruling: M5-Q14
    let want = "==> tls.https: cert_file and key_file must be set when ports.https is above 0, or ports.https to -1\n";
    assert_eq!(log, want);
    assert!(!dir.exists());
}

// req: AGT-001, SEC-001
#[test]
fn https_serves_with_the_configured_certificate() {
    let tmp = tmp();
    let own = rcgen::generate_simple_self_signed(["localhost".to_owned()]).unwrap();
    let file = |name: &str, pem: String| {
        let path = tmp.path().join(name);
        fs::write(&path, pem).unwrap();
        path.display().to_string()
    };
    let (cert, key) = (
        file("cert.pem", own.cert.pem()),
        file("key.pem", own.signing_key.serialize_pem()),
    );
    let hcl = format!(
        "tls {{ https {{ cert_file = \"{cert}\", key_file = \"{key}\" }} }}\n\
         client_addr = \"127.0.0.2\"\naddresses {{ https = \"127.0.0.1\" }}"
    );
    // HTTPS on the port that the harness gives to HTTP, which is off.
    let dir = tempfile::tempdir().unwrap();
    let args = [
        "-dev",
        "-hcl",
        &hcl,
        "-https-port=HTTP_PORT",
        "-http-port=-1",
    ];
    let mut agent = Agent::start(&args, dir.path());

    let mut roots = RootCertStore::empty();
    roots.add(own.cert.der().clone()).unwrap();
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let config = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let name = ServerName::try_from("localhost").unwrap();
    let tls = ClientConnection::new(Arc::new(config), name).unwrap();
    let mut io = StreamOwned::new(tls, TcpStream::connect(agent.http_addr()).unwrap());
    http::ask(&mut io, "/v1/status/leader");
    let got = http::answer(&mut io);
    assert!(got.starts_with("HTTP/1.1 200 OK\r\n"), "{got}");
    assert_eq!(agent.listening(), 5);
    assert_eq!(agent.started("http"), "off");
    assert_eq!(agent.started("https"), agent.http_addr());
    agent.signal(Signal::SIGTERM);
    assert_eq!(agent.ended().0, Some(1));
}

// req: API-004, RFT-004
#[test]
fn sigterm_with_a_blocked_read_ends_the_agent() {
    let tmp = tmp();
    let mut agent = Agent::start(&["-dev"], tmp.path());
    agent.wait_leader();
    agent.set("k");
    let index = |answer: &str| {
        let line = answer
            .lines()
            .find_map(|l| l.strip_prefix("X-Consul-Index: "));
        line.unwrap().parse::<u64>().unwrap()
    };
    let first = http::get(&agent.http_addr(), "/v1/kv/k");
    let at = index(&first);
    let mut io = TcpStream::connect(agent.http_addr()).unwrap();
    http::ask(&mut io, &format!("/v1/kv/k?index={at}&wait=10m"));
    io.set_read_timeout(Some(Duration::from_millis(500)))
        .unwrap();
    let early = std::io::Read::read(&mut io, &mut [0]);
    assert_eq!(early.unwrap_err().kind(), std::io::ErrorKind::WouldBlock);
    wait_read(&io);

    let begun = Instant::now();
    agent.signal(Signal::SIGTERM);
    // http-api.md §9.11
    io.set_read_timeout(Some(BOUND)).unwrap();
    let got = http::answer(&mut io);
    assert!(got.starts_with("HTTP/1.1 200 OK\r\n"), "{got}");
    assert_eq!(index(&got), at);
    assert_eq!(got.lines().last(), first.lines().last());
    let (code, log) = agent.ended();
    assert_eq!(code, Some(1), "{log}");
    let took = begun.elapsed();
    assert!(took < Duration::from_secs(10), "{took:?}");
}

// req: RFT-004, CLI-002
#[test]
fn a_second_signal_does_not_wait_for_a_request() {
    let tmp = tmp();
    let mut agent = Agent::start(&["-dev"], tmp.path());
    // Half a header has 5 s at the stop of the API (ruling M5-Q15).
    let mut half = TcpStream::connect(agent.http_addr()).unwrap();
    std::io::Write::write_all(&mut half, b"GET / HTTP/1.1\r\n").unwrap();
    // One that it has not read yet is closed at once.
    wait_read(&half);
    agent.signal(Signal::SIGTERM);
    wait_until("the stop", BOUND, || agent.has("leaving=\"no\""));
    let at = Instant::now();
    agent.signal(Signal::SIGINT);
    let (code, log) = agent.ended();
    assert_eq!(code, Some(1), "{log}");
    assert!(log.contains("before the server has stopped"), "{log}");
    assert!(at.elapsed() < AT_ONCE, "{:?}", at.elapsed());
}

/// A server of its own on `dir`.
fn on(dir: &Path) -> [String; 3] {
    let data = format!("-data-dir={}", dir.display());
    ["-server".into(), "-bootstrap".into(), data]
}

// req: AGT-001
#[test]
fn an_unusable_temporary_directory_ends_a_dev_start() {
    let tmp = tmp();
    let mut agent = Agent::spawn(ports(), &["-dev"], &tmp.path().join("none"));
    let (code, log) = agent.ended();
    assert_eq!(code, Some(1), "{log}");
    let want = "==> cannot create the temporary directory of -dev: ";
    assert!(log.starts_with(want) && log.contains("none"), "{log}");
}

// req: AGT-001, RFT-001, SEC-004
#[test]
fn an_unusable_data_dir_ends_the_start() {
    let tmp = tmp();
    let used = tmp.path().join("used");
    // Not by its mode, which does not stop root: another agent of this user has it open.
    fs::create_dir(&used).unwrap();
    fs::set_permissions(&used, fs::Permissions::from_mode(0o755)).unwrap();
    let args = on(&used);
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let mut first = Agent::start(&args, tmp.path());
    let warned = format!("the data directory {} (mode 0755)", used.display());
    assert!(first.has(&warned), "{}", first.log());
    assert_eq!(mode(&used.join("raft")), 0o700);
    assert_eq!(mode(&used.join("agent/state.redb")), 0o600);
    // Only an agent that ran before can have lost it.
    assert!(!first.has("state.redb is not there"), "{}", first.log());

    // Not a directory, and a link to nothing.
    let (serf, raft) = (tmp.path().join("serf-file"), tmp.path().join("raft-link"));
    fs::create_dir(&serf).unwrap();
    fs::write(serf.join("serf"), "").unwrap();
    fs::create_dir(&raft).unwrap();
    std::os::unix::fs::symlink("none", raft.join("raft")).unwrap();
    // What an agent registers is not to be lost unnoticed (AGT-003).
    let broken = tmp.path().join("broken");
    fs::create_dir_all(broken.join("agent")).unwrap();
    fs::write(broken.join("agent/state.redb"), "x").unwrap();

    // Nothing can be created in it, by root either; it is in use; what is in it cannot be used, and
    // is named.
    for (dir, what) in [
        (Path::new("/proc"), String::new()),
        (&used, String::new()),
        (&serf, format!("{}/serf: ", serf.display())),
        (&raft, format!("{}/raft is a symlink", raft.display())),
        (
            &broken,
            format!("{}/agent/state.redb is damaged", broken.display()),
        ),
    ] {
        let args = on(dir);
        let args: Vec<&str> = args.iter().map(String::as_str).collect();
        let named = (0..20).any(|_| {
            let mut agent = Agent::spawn(ports(), &args, tmp.path());
            let (code, log) = agent.ended();
            assert_eq!(code, Some(1), "{log}");
            assert!(!log.contains("unsu server started"), "{log}");
            let named = |l: &str| {
                l.contains(" ERROR ")
                    && l.contains(&format!("data directory {}: ", dir.display()))
                    && l.contains(&what)
            };
            log.lines().any(named) || !log.contains("Address already in use") && panic!("{log}")
        });
        assert!(named, "{}", dir.display());
    }
    first.wait_leader();
    first.signal(Signal::SIGTERM);
    assert_eq!(first.ended().0, Some(1));
}

// req: RFT-001, RFT-003
#[test]
fn a_refused_start_logs_no_node_id_line() {
    let tmp = tmp();
    let args = on(&tmp.path().join("data"));
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let mut agent = Agent::start(&args, tmp.path());
    agent.wait_leader();
    let own = agent.started("node_id");
    agent.signal(Signal::SIGTERM);
    agent.ended();
    let other = "-node-id=00000000-0000-4000-8000-000000000001";
    let args = [&args[..], &[other]].concat();
    let refused = (0..20).any(|_| {
        let mut agent = Agent::spawn(ports(), &args, tmp.path());
        let (code, log) = agent.ended();
        assert_eq!(code, Some(1), "{log}");
        assert!(!log.contains("node_id="), "{log}");
        // The whole refusal, on one line.
        let whole = |l: &str| {
            l.contains(&format!("Set node_id to {own}; change the file only if"))
                && l.ends_with("before it starts empty")
        };
        log.lines().any(whole) || !log.contains("Address already in use") && panic!("{log}")
    });
    assert!(refused);
}

// req: RFT-004, CLI-002
#[test]
fn sigterm_during_the_start_ends_it() {
    let tmp = tmp();
    let dir = tmp.path().join("data");
    fs::create_dir(&dir).unwrap();
    // The start reads the file, and a FIFO without a writer blocks its thread.
    let fifo = dir.join("node-id");
    nix::unistd::mkfifo(&fifo, nix::sys::stat::Mode::S_IRWXU).unwrap();
    let args = on(&dir);
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    for s in [Signal::SIGTERM, Signal::SIGINT] {
        let mut agent = Agent::spawn(ports(), &args, tmp.path());
        // Opens only once the start is in there; it then waits for what this never writes.
        let mut writer = fs::OpenOptions::new();
        writer.write(true).custom_flags(nix::libc::O_NONBLOCK);
        let mut held = None;
        wait_until("the start to read", BOUND, || {
            held = writer.open(&fifo).ok();
            held.is_some()
        });
        agent.signal(Signal::SIGHUP);
        wait_until("the line of SIGHUP", BOUND, || agent.has("SIGHUP"));
        assert_eq!(agent.exited(), None);
        let at = Instant::now();
        agent.signal(s);
        let (code, log) = agent.ended();
        assert_eq!(code, Some(1), "{log}");
        assert!(at.elapsed() < AT_ONCE, "{:?}", at.elapsed());
        assert!(log.contains("ending during the start"), "{log}");
        drop(held);
    }
}

// req: RFT-004, SEC-004
#[test]
fn a_dev_agent_ended_during_its_start_leaves_no_files() {
    let ended = |_: &i32| {
        let tmp = tmp();
        let mut agent = Agent::spawn(ports(), &["-dev"], tmp.path());
        let mut exited = false;
        // It is made before anything else of the start, and a start on a taken port removes it.
        wait_until("the directory", BOUND, || {
            exited = agent.exited().is_some();
            exited || !entries(tmp.path()).is_empty()
        });
        if !exited {
            agent.signal(Signal::SIGTERM);
        }
        let (code, log) = agent.ended();
        assert_eq!(code, Some(1), "{log}");
        assert_eq!(entries(tmp.path()).len(), 0, "{log}");
        let taken = log.contains("Address already in use");
        assert!(taken || !exited, "{log}");
        !taken
    };
    assert_eq!((0..20).filter(ended).take(5).count(), 5);
}

// req: AGT-001
#[test]
fn dev_agent_ignores_a_data_dir() {
    let (tmp, given) = (tmp(), tmp());
    let data = format!("-data-dir={}", given.path().display());
    let mut agent = Agent::start(&["-dev", &data], tmp.path());
    agent.wait_leader();
    let warned = format!("the data directory {} is not used", given.path().display());
    let log = agent.log();
    assert!(
        log.lines()
            .any(|l| l.contains(" WARN ") && l.contains(&warned)),
        "{log}"
    );
    assert_ne!(
        agent.started("data_dir"),
        given.path().display().to_string()
    );
    agent.signal(Signal::SIGTERM);
    assert_eq!(agent.ended().0, Some(1));
    assert_eq!(entries(given.path()).len(), 0);
    assert_eq!(entries(tmp.path()).len(), 0);
}

// req: SEC-004
#[test]
fn secrets_stay_out_of_the_output() {
    let bytes = format!("{:?}", PLAIN.as_bytes());
    let clean = |log: &str| {
        for secret in [KEY, PLAIN, bytes.trim_matches(['[', ']'])] {
            assert!(!log.contains(secret), "{log}");
        }
    };
    let tmp = tmp();
    let data = format!("-data-dir={}", tmp.path().join("data").display());
    let hcl = format!("encrypt = \"{KEY}\"");
    // The keyring files are written in the second.
    for args in [
        &["-dev", "-encrypt", KEY][..],
        &["-server", "-bootstrap", &data, "-hcl", &hcl],
    ] {
        let args = [args, &["-log-level=trace"]].concat();
        let mut agent = Agent::start(&args, tmp.path());
        agent.wait_leader();
        agent.signal(Signal::SIGTERM);
        let (_, log) = agent.ended();
        // More than by default.
        assert!(log.contains(" DEBUG "), "{log}");
        clean(&log);
    }

    // Not base64, of a wrong size, cut off from its flag by a blank, and in a file that is refused.
    let bad = format!("-encrypt={PLAIN}");
    let short = format!("-encrypt={}", &KEY[..40]);
    let file = tmp.path().join("bad.hcl");
    fs::write(&file, format!("encrypt = \"{KEY}\"\nfoo = [\n")).unwrap();
    let file = format!("-config-file={}", file.display());
    let bad_hcl = format!("-hcl=encrypt = \"{KEY}\" }}");
    for args in [
        &["-dev", "-log-level=trace", &bad][..],
        &["-dev", "-log-level=trace", &short],
        &["-dev", "-encrypt=", KEY],
        &["-dev", &file],
        &["-dev", &bad_hcl],
        &["-encrypt", KEY, "-bogus"],
        &[&format!("-encrypt:{KEY}")],
        &[&format!("-encrypt{KEY}")],
        &[&format!("--encrypt-{KEY}=x")],
    ] {
        let log = refused(args);
        clean(&log);
        assert!(!log.contains(&KEY[..4]), "{log}");
    }
    // Before the command, or after `help`.
    let glued = format!("-encrypt:{KEY}");
    let before = format!("--encrypt:{KEY}");
    for (args, code) in [
        (&["help", &glued][..], 127),
        (&["help", &before], 127),
        (&["help", KEY], 127),
        // What follows is not looked at.
        (&["help", "agent", KEY], 0),
        (&["help", "agent", &before], 0),
        (&[&before, "agent"], 127),
        (&[KEY], 127),
    ] {
        let mut cmd = Command::new(assert_cmd::cargo::cargo_bin("unsu"));
        let out = cmd.args(args).output().unwrap();
        let log = String::from_utf8([out.stdout, out.stderr].concat()).unwrap();
        assert_eq!(out.status.code(), Some(code), "{log}");
        assert!(!log.contains(&KEY[..4]), "{log}");
        assert!(log.contains("Usage: unsu"), "{log}");
    }
}
