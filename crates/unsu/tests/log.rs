//! What `unsu agent` logs and where to (ruling M13-Q15, agent-operations.md §12), and that no secret is
//! in it (ruling M13-Q4).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only crate

#[path = "support/agent.rs"]
mod agent;
#[path = "support/secrets.rs"]
mod secrets;
mod support;

use std::fs;
use std::io::{Read as _, Write as _};
use std::net::{TcpStream, UdpSocket};
use std::time::Duration;

use agent::{Agent, BOUND, unsu, wait_until};
use nix::sys::signal::Signal;
use secrets::{base64, leak};
use serde_json::{Value, json};

/// What `addr` answers to `method` `path` with `header` and `body`.
fn send(addr: &str, method: &str, path: &str, header: &str, body: &str) -> String {
    let mut io = TcpStream::connect(addr).unwrap();
    io.set_read_timeout(Some(BOUND)).unwrap();
    let head = format!(
        "Host: localhost\r\nConnection: close\r\nContent-Length: {}",
        body.len()
    );
    write!(
        io,
        "{method} {path} HTTP/1.1\r\n{head}\r\n{header}\r\n{body}"
    )
    .unwrap();
    let mut all = Vec::new();
    io.read_to_end(&mut all).unwrap();
    String::from_utf8_lossy(&all).into_owned()
}

// req: SEC-004 (ruling M13-Q4)
#[test]
#[expect(clippy::too_many_lines, reason = "one agent for all of them")]
fn no_secret_leaves() {
    // Each with a word of its own, so that a leak says where it comes from.
    const TOKEN: &str = "unsu-test-token-Zq7";
    // Three bytes a group: its Base64 has no padding.
    const VALUE: &str = "unsu-test-value-Xk9qz";
    const PLAIN: &str = "unsu-test-gossip-key-not-one-Wp3";
    let marks = [TOKEN, VALUE, PLAIN];
    for form in ["-log-json=false", "-log-json"] {
        let tmp = tempfile::tempdir().unwrap();
        let file = tmp.path().join("a.log");
        let log_file = format!("-log-file={}", file.display());
        let encrypt = format!("{}=", base64(PLAIN.as_bytes()));
        let args = [
            "-dev",
            "-log-level=trace",
            form,
            &log_file,
            "-encrypt",
            &encrypt,
            "-enable-script-checks",
        ];
        let mut agent = Agent::start(&args, tmp.path());
        let addr = agent.http_addr();
        wait_until("the leader", BOUND, || {
            send(&addr, "PUT", "/v1/kv/ready", "", "x").ends_with("true")
        });

        // The same over HTTP.
        let json = form == "-log-json";
        let path = format!("/v1/agent/monitor?loglevel=trace&logjson={json}&token={TOKEN}");
        let to = addr.clone();
        let monitor = std::thread::spawn(move || {
            let mut io = TcpStream::connect(to).unwrap();
            write!(io, "GET {path} HTTP/1.1\r\nHost: localhost\r\n\r\n").unwrap();
            let mut shown = Vec::new();
            io.read_to_end(&mut shown).unwrap();
            String::from_utf8_lossy(&shown).into_owned()
        });

        let headers = [
            format!("X-Consul-Token: {TOKEN}\r\n"),
            format!("Authorization: Bearer {TOKEN}\r\n"),
        ];
        let service = json!({"Name": "s", "Token": TOKEN, "Check": {"TTL": "1h", "Notes": "n"}});
        let value = base64(VALUE.as_bytes());
        let txn = json!([{"KV": {"Verb": "set", "Key": "k", "Value": value}}]);
        let query = json!({"Name": "q-HOW", "Token": TOKEN, "Service": {"Service": "s"}});
        let refused = json!([{"KV": {"Verb": TOKEN, "Key": "k", "Value": value}}]);
        for (method, path, body, want) in [
            ("PUT", "/v1/kv/k", VALUE.to_owned(), 200),
            ("GET", "/v1/kv/k", String::new(), 200),
            ("GET", "/v1/kv/k?raw", String::new(), 200),
            ("GET", "/v1/kv/?recurse", String::new(), 200),
            ("PUT", "/v1/txn", txn.to_string(), 200),
            (
                "PUT",
                "/v1/agent/service/register",
                service.to_string(),
                200,
            ),
            ("POST", "/v1/query", query.to_string(), 200),
            ("GET", "/v1/agent/self", String::new(), 200),
            ("PUT", "/v1/agent/join/127.0.0.1:1", String::new(), 500),
            ("PUT", "/v1/agent/force-leave/nope", String::new(), 500),
            // What is refused can quote what it got.
            ("PUT", "/v1/txn", refused.to_string(), 409),
            ("PUT", "/v1/txn", format!("[{VALUE}"), 400),
            (
                "PUT",
                "/v1/agent/service/register",
                format!("{{\"Name\": {VALUE}"),
                400,
            ),
            (
                "PUT",
                "/v1/session/create",
                format!("{{\"TTL\": \"{VALUE}\"}}"),
                500,
            ),
            ("GET", "/v1/kv/k?wait=x", String::new(), 400),
            ("PATCH", "/v1/kv/k", VALUE.to_owned(), 405),
            ("GET", "/v1/nothing", String::new(), 404),
        ] {
            let asked = if path.contains('?') { '&' } else { '?' };
            let with = format!("{path}{asked}token={TOKEN}");
            let ways = [(path, &*headers[0]), (path, &headers[1]), (&with, "")];
            for (how, (path, header)) in ways.into_iter().enumerate() {
                // No two queries have one name.
                let body = body.replace("HOW", &how.to_string());
                let answer = send(&addr, method, path, header, &body);
                let status = answer.split(' ').nth(1).unwrap_or_default();
                assert_eq!(status, want.to_string(), "{method} {path}: {answer}");
            }
        }
        // Checks, which are as often a place for a secret as the KV.
        let url = format!("http://u:{TOKEN}@127.0.0.1:1/{TOKEN}?token={TOKEN}");
        let answers = format!("http://{addr}/v1/kv/{TOKEN}?token={TOKEN}");
        let header = json!({"Authorization": [format!("Bearer {TOKEN}")]});
        let script = format!("echo {TOKEN} {VALUE}; exit 1");
        let checks = [
            json!({"HTTP": url, "Header": header, "Body": VALUE, "Method": "POST"}),
            json!({"HTTP": answers, "Header": header, "Body": VALUE}),
            json!({"Args": ["/bin/sh", "-c", script, TOKEN]}),
            json!({"Args": [format!("/nothing/{TOKEN}"), VALUE]}),
            json!({"Args": ["/bin/sleep", "60", TOKEN], "Timeout": "1s"}),
        ];
        let ids: Vec<_> = (0..checks.len()).map(|i| format!("c{i}")).collect();
        for (id, mut check) in ids.iter().zip(checks) {
            check["Name"] = json!(id);
            check["Interval"] = json!("1s");
            let path = "/v1/agent/check/register";
            let answer = send(&addr, "PUT", path, &headers[0], &check.to_string());
            assert!(answer.starts_with("HTTP/1.1 200 "), "{answer}");
        }
        wait_until("a run of each check", BOUND, || {
            let all = send(&addr, "GET", "/v1/agent/checks", "", "");
            let all = all.split_once("\r\n\r\n").map(|(_, body)| body.to_owned());
            let all: Value = serde_json::from_str(&all.unwrap_or_default()).unwrap_or_default();
            ids.iter()
                .all(|id| all[id]["Output"] != "" && all[id]["Output"].is_string())
        });
        // No HTTP at all, on each port.
        for port in [
            agent.ports[0],
            agent.ports[1],
            agent.ports[3],
            agent.ports[4],
        ] {
            let mut io = TcpStream::connect(("127.0.0.1", port)).unwrap();
            let _ = write!(io, "{TOKEN} {VALUE}\r\n\r\n");
        }
        let udp = UdpSocket::bind("127.0.0.1:0").unwrap();
        for port in [agent.ports[1], agent.ports[4]] {
            udp.send_to(TOKEN.as_bytes(), ("127.0.0.1", port)).unwrap();
        }
        // A client that goes away with its answer on the way.
        let mut io = TcpStream::connect(&addr).unwrap();
        write!(
            io,
            "GET /v1/kv/k?index=1000&token={TOKEN} HTTP/1.1\r\nHost: l\r\n\r\n"
        )
        .unwrap();
        std::thread::sleep(Duration::from_millis(300));
        drop(io);

        agent.signal(Signal::SIGTERM);
        let (_, log) = agent.ended();
        let debug = if form == "-log-json" {
            "\"@level\":\"debug\""
        } else {
            " DEBUG "
        };
        assert!(log.contains(debug), "{log}");
        assert_eq!(leak(&log, &marks), None);
        assert_eq!(leak(&fs::read_to_string(&file).unwrap(), &marks), None);
        let shown = monitor.join().unwrap();
        assert!(shown.contains(debug), "{shown}");
        assert_eq!(leak(&shown, &marks), None);
    }
}

// req: AGT-001
#[test]
fn the_file_has_the_lines_of_the_stream() {
    for form in ["-log-json=false", "-log-json"] {
        let tmp = tempfile::tempdir().unwrap();
        let dir = format!("{}/", tmp.path().display());
        let args = ["-dev", form, "-log-file", &dir, "-log-rotate-bytes=9"];
        let mut agent = Agent::start(&args, tmp.path());
        agent.signal(Signal::SIGTERM);
        let (_, log) = agent.ended();
        let file = fs::read_to_string(tmp.path().join("consul.log")).unwrap();
        // The last line too.
        assert_eq!(file, log);
        assert!(
            log.contains("log_rotate_bytes = 9 counts as 65536, the least"),
            "{log}"
        );
        if form == "-log-json" {
            for line in log.lines() {
                let line: Value = serde_json::from_str(line).unwrap();
                assert!(line["@timestamp"].is_string(), "{line}");
            }
        }
    }
}

// req: AGT-001
#[test]
fn a_log_file_that_cannot_be_opened_refuses_the_start() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().display().to_string();
    let log = tmp.path().join("new/consul.log").display().to_string();
    let why = "no such file or directory";
    for (given, want) in [
        (
            dir.clone(),
            format!("==> Failed to setup logging: open {dir}: is a directory\n"),
        ),
        (
            format!("{dir}/new/"),
            format!("==> Failed to setup logging: open {log}: {why}\n"),
        ),
    ] {
        let out = unsu().args(["-dev", "-log-file", &given]).output().unwrap();
        assert_eq!(out.status.code(), Some(1));
        assert_eq!(String::from_utf8(out.stderr).unwrap(), want);
        assert_eq!(out.stdout, b"");
    }
}
