//! `/v1/agent/{join,leave,force-leave,monitor}` at a server and a client agent (agent-operations.md §3, §4).

use std::io::{BufRead as _, BufReader, Read as _, Write as _};
use std::net::TcpStream;
use std::process::{Command, Stdio};

use super::*;

const LAN: usize = 1;
const WAN: usize = 2;

fn at(agent: &Agent, port: usize) -> String {
    format!("127.0.0.1:{}", agent.ports[port])
}

/// The status and the text of a `PUT`.
fn ask(agent: &Agent, path: &str) -> (u16, String) {
    let answer = send(agent, "PUT", path, b"");
    (answer.status, answer.text().to_owned())
}

/// The name and the status of each member: 1 is alive, 3 left, 4 failed.
fn statuses(agent: &Agent, path: &str) -> BTreeMap<String, u64> {
    let all = get(agent, path);
    let all = all.as_array().unwrap().iter();
    let status = |m: &Value| m["Status"].as_u64().unwrap();
    all.map(|m| (m["Name"].as_str().unwrap().into(), status(m)))
        .collect()
}

/// `unsu ARGS` at `agent`: its exit code and all it prints.
fn unsu(agent: &Agent, args: &[&str]) -> (Option<i32>, String) {
    let mut cmd = Command::new(assert_cmd::cargo::cargo_bin("unsu"));
    cmd.env_clear().env("CONSUL_HTTP_ADDR", agent.http_addr());
    let out = cmd.args(args).output().unwrap();
    let text = String::from_utf8([out.stdout, out.stderr].concat()).unwrap();
    (out.status.code(), text)
}

// req: API-007 (agent-operations.md §3; `fixtures/server/m13/logs/e2routes-1.txt`)
#[test]
fn the_recorded_requests_get_their_answers() {
    let dir = tempfile::tempdir().unwrap();
    let compat = ["-hcl", "compat_mode = true"];
    let s = Agent::start(&["-dev", compat[0], compat[1]], dir.path());
    let c = client_of(&s, &compat, dir.path());
    let text = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../fixtures/server/m13/logs/e2routes-1.txt"
    );
    let text = std::fs::read_to_string(text).unwrap();
    let (text, _) = text.split_once("=== force-leave of members").unwrap();
    let mut count = 0;
    for line in text.lines() {
        let Some((head, want)) = line.split_once(" -> ") else {
            continue;
        };
        let head: Vec<_> = head.split_whitespace().skip(1).collect();
        // A body can follow.
        let [agent, method, path, ..] = head[..] else {
            continue;
        };
        let of = path.strip_prefix("/v1/agent/").unwrap_or_default();
        let route = of.split(['/', '?']).next().unwrap();
        if !["join", "leave", "force-leave", "monitor"].contains(&route) {
            continue;
        }
        let (status, want) = want.split_once(' ').unwrap();
        let (headers, want) = want.split_once("}; ").unwrap();
        let (_, want) = want.split_once(" s; ").unwrap();
        let mut want = want[1..want.len() - 1].to_owned();
        // Those that ask DNS: `the_texts_of_a_join_that_failed`.
        if want.contains("lookup ") && of != "join/" {
            continue;
        }
        if agent == "s1:" && of == "force-leave/nope?wan=1" {
            // Consul forgets the name; unsu does not.
            want = want.replace("''", "'nope'");
        }
        let here = |text: &str, bare: &str| {
            text.replace("10.92.209.11:8301", &at(&s, LAN))
                .replace("10.92.209.11:8302", &at(&s, WAN))
                .replace("10.92.209.11:1", "127.0.0.1:1")
                .replace("10.92.209.11", bare)
                .replace("10.92.209.31", &at(&c, LAN))
        };
        let wan = path.contains("wan=");
        let path = here(path, &at(&s, if wan { WAN } else { LAN }));
        let want = here(&want, "").replace("\\n", "\n").replace("\\t", "\t");
        let agent = if agent == "s1:" { &s } else { &c };
        let got = send(agent, method, &path, b"");
        let shown = (got.status.to_string(), got.text());
        assert_eq!(shown, (status.to_owned(), &*want), "{line}");
        let headers: BTreeMap<String, String> =
            serde_json::from_str(&format!("{headers}}}")).unwrap();
        for name in [
            "Allow",
            "Content-Type",
            "Location",
            "X-Consul-Default-Acl-Policy",
        ] {
            let got = got.headers.get(&name.to_lowercase());
            assert_eq!(got, headers.get(name), "{name}: {line}");
        }
        count += 1;
    }
    assert_eq!(count, 50);
}

// req: API-007 (ruling M13-Q10)
#[test]
fn wan_means_what_it_says() {
    let dir = tempfile::tempdir().unwrap();
    let s = server(&dir);
    let c = client_of(&s, &[], dir.path());
    let join = format!("/v1/agent/join/{}", at(&s, LAN));
    let refused = "Must be a server to join WAN cluster";
    for (query, want) in [
        ("?wan", (500, refused)),
        ("?wan=1", (500, refused)),
        ("?wan=0", (200, "")),
        ("?wan=false", (200, "")),
    ] {
        let (status, text) = ask(&c, &format!("{join}{query}"));
        assert_eq!((status, &*text), want, "{query}");
    }
}

// req: API-007 (ruling M13-Q9; agent-operations.md §3)
#[test]
fn the_answer_of_a_leave_arrives() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = server(&dir);
    let mut c = client_of(&s, &[], dir.path());
    let leave = |agent: &mut Agent| {
        // Two at once, each on a slow connection.
        let asked = [0, 1].map(|_| {
            let mut io = TcpStream::connect(agent.http_addr()).unwrap();
            io.set_read_timeout(Some(BOUND)).unwrap();
            io.write_all(b"PUT /v1/agent/leave HTTP/1.1\r\n").unwrap();
            io
        });
        std::thread::sleep(Duration::from_millis(300));
        let asked = asked.map(|mut io| {
            io.write_all(b"Host: localhost\r\n\r\n").unwrap();
            io
        });
        for mut io in asked {
            let mut answer = String::new();
            io.read_to_string(&mut answer).unwrap();
            assert!(answer.starts_with("HTTP/1.1 200 OK\r\n"), "{answer}");
            let lower = answer.to_lowercase();
            assert!(lower.contains("\r\ncontent-length: 0\r\n"), "{answer}");
        }
        let (code, log) = agent.ended();
        assert_eq!(code, Some(0), "{log}");
        assert!(log.contains("as the HTTP API was asked to"), "{log}");
    };
    leave(&mut c);
    // It is no failed member, and its node goes from the catalog.
    assert_eq!(statuses(&s, "/v1/agent/members")["c1"], 3);
    wait_until("the node to go", BOUND, || health(&s).is_none());
    leave(&mut s);
}

// req: API-007 (ruling M13-Q9)
#[test]
fn a_leave_and_a_signal_at_once() {
    let dir = tempfile::tempdir().unwrap();
    let hcl = "performance { leave_drain_time = \"50s\" }";
    let mut s = Agent::start(&["-dev", "-hcl", hcl], dir.path());
    let mut io = TcpStream::connect(s.http_addr()).unwrap();
    io.write_all(b"PUT /v1/agent/leave HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .unwrap();
    wait_until("the leave", BOUND, || s.has("as the HTTP API was asked to"));
    let start = Instant::now();
    s.signal(Signal::SIGTERM);
    let (code, log) = s.ended();
    assert_eq!(code, Some(1), "{log}");
    assert!(start.elapsed() < Duration::from_secs(25), "{log}");
}

// req: API-007, CLI-001 (agent-operations.md §2, §3)
#[test]
fn a_failed_member_is_forgotten() {
    let dir = tempfile::tempdir().unwrap();
    let s = server(&dir);
    let mut c = client_of(&s, &[], dir.path());
    let status = || statuses(&s, "/v1/agent/members").get("c1").copied();
    // Once the first intent of the member is out: one of the same moment would count as much (gossip.md
    // §13.3).
    std::thread::sleep(Duration::from_secs(2));
    // One that lives says so, and stays.
    assert_eq!(ask(&s, "/v1/agent/force-leave/c1"), (200, String::new()));
    wait_until("the member to be back", BOUND, || status() == Some(1));
    for own in ["n1", "n1.dc1?wan=1"] {
        let path = format!("/v1/agent/force-leave/{own}");
        assert_eq!(ask(&s, &path), (200, String::new()), "{own}");
    }
    assert_eq!(statuses(&s, "/v1/agent/members")["n1"], 1);
    c.child.kill().unwrap();
    wait_until("the member to fail", BOUND, || status() == Some(4));
    // As in `members-after-force-leave` and `members-after-prune`.
    let none = (Some(0), String::new());
    assert_eq!(unsu(&s, &["force-leave", "c1"]), none);
    let (_, shown) = unsu(&s, &["members"]);
    let row = shown.lines().find(|l| l.starts_with("c1 ")).unwrap();
    assert_eq!(row.split_whitespace().nth(2), Some("left"), "{shown}");
    assert_eq!(unsu(&s, &["force-leave", "-prune", "c1"]), none);
    let (_, shown) = unsu(&s, &["members"]);
    assert!(
        shown.starts_with("Node ") && !shown.contains("\nc1 "),
        "{shown}"
    );
}

// req: API-007
#[test]
fn a_server_of_another_datacenter_joins_over_wan() {
    let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
    let one = Agent::start(&["-dev"], dirs[0].path());
    let other = ["-dev", "-node=n2", "-datacenter=dc2"];
    let two = Agent::start(&other, dirs[1].path());
    // Each list of the own datacenter has one entry, and the same one before and after.
    let own = |agent: &Agent| {
        let nodes = || {
            let answer = send(agent, "GET", "/v1/catalog/nodes", b"");
            (answer.status == 200).then(|| answer.json())
        };
        let one_node = || nodes().is_some_and(|n| n.as_array().is_some_and(|n| n.len() == 1));
        wait_until("the own node", BOUND, one_node);
        let raft = get(agent, "/v1/operator/raft/configuration");
        assert_eq!(raft["Servers"].as_array().unwrap().len(), 1);
        let node = nodes().unwrap()[0]["Node"].clone();
        // `LastIndex` goes on by itself.
        let server = &raft["Servers"][0];
        let server = ["ID", "Address", "Leader", "Voter"].map(|of| server[of].clone());
        (members(agent), node, server)
    };
    let before = [own(&one), own(&two)];
    let join = format!("/v1/agent/join/{}?wan=1", at(&two, WAN));
    assert_eq!(ask(&one, &join), (200, String::new()));
    let both = BTreeMap::from([("n1.dc1".to_owned(), 1), ("n2.dc2".to_owned(), 1)]);
    for agent in [&one, &two] {
        wait_until("both in the WAN pool", BOUND, || {
            statuses(agent, "/v1/agent/members?wan=1") == both
        });
    }
    let filter = "/v1/agent/members?wan=1&filter=Name%20%3D%3D%20%22n2.dc2%22";
    assert_eq!(statuses(&one, filter).len(), 1);
    let bad = "/v1/agent/members?wan=1&filter=Nope%20%3D%3D%20%22x%22";
    assert_eq!(send(&one, "GET", bad, b"").status, 500);
    std::thread::sleep(Duration::from_secs(3));
    assert_eq!([own(&one), own(&two)], before);
}

/// The status of a monitor, and its stream after the headers.
fn monitor(agent: &Agent, query: &str) -> (u16, BufReader<TcpStream>) {
    let mut io = TcpStream::connect(agent.http_addr()).unwrap();
    io.set_read_timeout(Some(BOUND)).unwrap();
    let head = format!("GET /v1/agent/monitor{query} HTTP/1.1\r\nHost: localhost\r\n\r\n");
    io.write_all(head.as_bytes()).unwrap();
    let mut io = BufReader::new(io);
    let mut head = String::new();
    while !head.ends_with("\r\n\r\n") {
        assert_ne!(io.read_line(&mut head).unwrap(), 0, "{head}");
    }
    let status = head.split(' ').nth(1).unwrap().parse().unwrap();
    (status, io)
}

/// Lets `agent` log a line at the level debug.
fn noise(agent: &Agent) {
    let mut io = TcpStream::connect(agent.http_addr()).unwrap();
    let _ = io.write_all(b"no HTTP\r\n\r\n");
}

// req: API-007 (ruling M13-Q7)
#[test]
fn the_log_goes_out_over_http() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = server(&dir);
    for (query, is_json) in [
        ("?loglevel=trace&logjson=false", false),
        ("?loglevel=trace", false),
        ("?loglevel=TRACE&logjson=true", true),
        ("?loglevel=trace&logjson", true),
    ] {
        let (status, mut io) = monitor(&s, query);
        assert_eq!(status, 200);
        let (mut size, mut line) = (String::new(), String::new());
        noise(&s);
        io.read_line(&mut size).unwrap();
        io.read_line(&mut line).unwrap();
        assert!(usize::from_str_radix(size.trim(), 16).is_ok(), "{size}");
        let parsed = serde_json::from_str::<Value>(&line);
        assert_eq!(parsed.is_ok(), is_json, "{query}: {line}");
    }

    // The seventeenth is refused, until another one goes.
    wait_until("the four to go", BOUND, || {
        let all: Vec<_> = (0..16).map(|_| monitor(&s, "?loglevel=err")).collect();
        let (status, mut refused) = monitor(&s, "");
        let full = all.iter().all(|(status, _)| *status == 200);
        if full {
            assert_eq!(status, 429);
            let want = "unsu: too many read the log of this agent already";
            let mut text = vec![0; want.len()];
            refused.read_exact(&mut text).unwrap();
            assert_eq!(text, want.as_bytes());
        }
        full
    });
    let mut last = None;
    wait_until("a place", BOUND, || {
        let (status, io) = monitor(&s, "?loglevel=info");
        last = Some(io);
        status == 200
    });

    // It ends with the agent, whole.
    s.signal(Signal::SIGTERM);
    let mut rest = String::new();
    last.unwrap().read_to_string(&mut rest).unwrap();
    assert!(
        rest.contains("stopping") && rest.ends_with("\r\n0\r\n\r\n"),
        "{rest}"
    );
    s.ended();
}

// req: CLI-001 (agent-operations.md §2; `monitor-interrupt`)
#[test]
fn an_interrupt_ends_the_monitor() {
    let dir = tempfile::tempdir().unwrap();
    let s = server(&dir);
    for signal in [Signal::SIGINT, Signal::SIGTERM] {
        let mut cmd = Command::new(assert_cmd::cargo::cargo_bin("unsu"));
        cmd.env_clear().env("CONSUL_HTTP_ADDR", s.http_addr());
        cmd.args(["monitor", "-log-level=trace"]);
        cmd.stdout(Stdio::piped()).stderr(Stdio::piped());
        let mut child = cmd.spawn().unwrap();
        let out = agent::collect(child.stdout.take().unwrap());
        let err = agent::collect(child.stderr.take().unwrap());
        wait_until("a line", BOUND, || {
            noise(&s);
            !out.lock().unwrap().is_empty()
        });
        let pid = nix::unistd::Pid::from_raw(child.id().cast_signed());
        nix::sys::signal::kill(pid, signal).unwrap();
        assert_eq!(child.wait().unwrap().code(), Some(0));
        assert_eq!(*err.lock().unwrap(), b"");
    }
}

// req: CLI-001, API-009 (agent-operations.md §6): what an agent of unsu gives, for the whole of the shortest time.
#[test]
fn debug_collects_what_an_agent_has() {
    let dir = tempfile::tempdir().unwrap();
    let s = server(&dir);
    let to = dir.path().join("debug");
    let output = format!("-output={}", to.display());
    let args = ["-archive=false", "-duration=10s", "-interval=5s", &output];
    let (code, text) = std::thread::scope(|scope| {
        let ran = scope.spawn(|| unsu(&s, &[&["debug"], &args[..]].concat()));
        // An agent at rest logs nothing.
        while !ran.is_finished() {
            noise(&s);
            std::thread::sleep(Duration::from_millis(500));
        }
        ran.join().unwrap()
    });
    assert_eq!(code, Some(0), "{text}");
    assert!(!text.contains("is missing"), "{text}");
    let read = |name: &str| std::fs::read_to_string(to.join(name)).unwrap();
    for (name, want) in [
        ("agent.json", "\"DebugConfig\""),
        ("consul.log", "DEBUG unsu_http::serve: "),
        ("host.json", "\"Memory\""),
        ("index.json", "\"Targets\""),
        ("listpeers.json", "leader"),
        ("members.json", "\"Name\""),
        ("metrics.json", "\"Timestamp\""),
        ("ports.json", &s.http_addr()),
    ] {
        assert!(read(name).contains(want), "{name}: {}", read(name));
    }
}
