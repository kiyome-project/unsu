//! The API on sockets, over a server that runs for real (rulings M5-Q10, Q15).
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)] // test-only crate

mod common;

use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use common::{DC, put, support};
use kiyome_core::Env;
use kiyome_rpc::TokioNet;
use kiyome_testkit::SeqIdGen;
use nix::sys::resource::{Resource, getrlimit, setrlimit};
use support::wait_until;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::{Instant, sleep, timeout};
use tokio_rustls::rustls::pki_types::ServerName;
use tokio_rustls::rustls::{ClientConfig, ServerConfig};
use tokio_rustls::{TlsConnector, client::TlsStream};
use unsu_config::{Config, Live, https_tls};
use unsu_http::{Api, HttpServer, Listener};
use unsu_server::{Gossip, Server, ServerOptions};
use unsu_state::KvRead as _;
use unsu_structs::SnapshotRequest;

struct Running {
    server: Server,
    http: HttpServer,
    addr: SocketAddr,
    /// What is in effect of the config and of the TLS of HTTPS.
    live: Live<Config>,
    tls: Option<Live<ServerConfig>>,
    _dir: tempfile::TempDir,
}

/// A single server without a leader, and its API on `on`.
async fn start(on: &str) -> Running {
    start_with(-1, "", on).await
}

/// As [`start`], with `hcl`; the API is on HTTPS when `https`, its port in the config, is above 0.
async fn start_with(https: i32, hcl: &str, on: &str) -> Running {
    let dir = tempfile::tempdir().unwrap();
    let rpc = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = rpc.local_addr().unwrap().port();
    let config = support::config(
        dir.path(),
        "",
        &format!(
            "{DC}bind_addr = \"127.0.0.1\"\nports {{\n  server = {port}\n  https = {https}\n}}\n{hcl}"
        ),
    );
    let opts = ServerOptions::from_config(Arc::clone(&config), &SeqIdGen::default()).unwrap();
    let env = Env::system().unwrap();
    let server = Server::start(TokioNet, rpc, opts, env).await.unwrap();
    let tcp = TcpListener::bind(on).await.unwrap();
    let addr = ([127, 0, 0, 1], tcp.local_addr().unwrap().port()).into();
    let tls = https_tls(&config).unwrap().map(Live::from);
    let live = Live::from(config);
    let api = Api::new(server.clone(), live.clone(), Gossip::default());
    let listener = Listener {
        tcp,
        tls: tls.clone(),
    };
    let http = HttpServer::start(vec![listener], api);
    Running {
        server,
        http,
        addr,
        live,
        tls,
        _dir: dir,
    }
}

/// Sends `request` on a new connection.
async fn send(to: SocketAddr, request: &str) -> TcpStream {
    let mut io = TcpStream::connect(to).await.unwrap();
    io.write_all(request.as_bytes()).await.unwrap();
    io
}

/// What the server sends until it closes; `request` must ask for that.
async fn read(io: &mut TcpStream) -> String {
    let mut all = String::new();
    let read = timeout(Duration::from_secs(20), io.read_to_string(&mut all));
    read.await.expect("still open").unwrap();
    all
}

// req: SEC-010, API-001
#[tokio::test]
async fn foreign_host_on_loopback_is_refused_on_every_listener() {
    // ruling: M5-Q10: the address of the connection counts, not that of the listener.
    for on in ["127.0.0.1:0", "0.0.0.0:0"] {
        let s = start(on).await;
        for (host, status) in [("evil.example", "403"), ("127.0.0.1", "404")] {
            let request =
                format!("GET /v1/nope HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n");
            let got = read(&mut send(s.addr, &request).await).await;
            assert!(got.starts_with(&format!("HTTP/1.1 {status} ")), "{got}");
        }
    }
}

// req: API-001
#[tokio::test]
async fn refusals_of_a_host_say_why_in_the_status_line() {
    let s = start("127.0.0.1:0").await;
    // `fixtures/api/server-agent/logs/f10-1.txt`; http-api.md §9.9.
    for (hosts, why) in [
        ("", "400 Bad Request: missing required Host header"),
        ("Host: a b\r\n", "400 Bad Request: malformed Host header"),
        ("Host: a\r\nHost: a\r\n", "400 Bad Request"),
    ] {
        let request = format!("GET /v1/kv/?keys HTTP/1.1\r\n{hosts}\r\n");
        let got = read(&mut send(s.addr, &request).await).await;
        assert!(got.starts_with(&format!("HTTP/1.1 {why}\r\n")), "{got}");
        assert!(got.ends_with(&format!("\r\n\r\n{why}")), "{got}");
        assert!(got.contains("\r\nConnection: close\r\n"), "{got}");
    }
}

// req: API-003, KV-001
#[tokio::test]
async fn a_raw_number_sign_names_no_other_key() {
    let s = start("127.0.0.1:0").await;
    let request = "PUT /v1/kv/config#1 HTTP/1.1\r\nHost: localhost\r\nContent-Length: 1\r\n\r\nx";
    let got = read(&mut send(s.addr, request).await).await;
    let why = "400 Bad Request: a # in the URL must be sent as %23";
    assert!(got.starts_with(&format!("HTTP/1.1 {why}\r\n")), "{got}");
    assert!(got.ends_with(&format!("\r\n\r\n{why}")), "{got}");
}

/// The status line and the body of the next answer.
async fn answer(io: &mut TcpStream) -> (String, String) {
    let mut head = String::new();
    while !head.ends_with("\r\n\r\n") {
        let byte = timeout(Duration::from_secs(20), io.read_u8()).await;
        head.push(char::from(byte.expect("no answer").unwrap()));
    }
    let mut lines = head.lines();
    let status = lines.next().unwrap().to_owned();
    let length = lines.find_map(|l| l.strip_prefix("Content-Length: "));
    let mut body = vec![0; length.unwrap().parse().unwrap()];
    io.read_exact(&mut body).await.unwrap();
    (status, String::from_utf8(body).unwrap())
}

// req: API-003, KV-001
#[tokio::test]
async fn a_body_that_no_route_reads_says_nothing_about_the_next_request() {
    let s = start("127.0.0.1:0").await;
    let mut io = TcpStream::connect(s.addr).await.unwrap();
    let mut ask = async |request: &str| {
        io.write_all(request.as_bytes()).await.unwrap();
        answer(&mut io).await.0
    };
    // Within hyper's first read, else the answer closes the connection (ruling M5-Q49).
    let put = |target: &str, end: &str| {
        let body = format!("{}{end}", "x".repeat(4 << 10));
        let length = body.len();
        format!(
            "PUT {target} HTTP/1.1\r\nHost: localhost\r\nContent-Length: {length}\r\n\r\n{body}"
        )
    };
    let get = |target: &str| format!("GET {target} HTTP/1.1\r\nHost: localhost\r\n\r\n");
    let json = r#","u":"http://ui.example/#/dc1"}"#;
    for (target, status) in [
        ("/v1/nope", "HTTP/1.1 404 Not Found"),
        ("/v1/catalog/nodes", "HTTP/1.1 405 Method Not Allowed"),
    ] {
        assert_eq!(ask(&put(target, json)).await, status);
        assert_eq!(ask(&get("/")).await, "HTTP/1.1 200 OK");
    }
    ask(&put("/v1/nope", "\n")).await;
    // ruling: M5-Q16.
    let why = "HTTP/1.1 400 Bad Request: a # in the URL must be sent as %23";
    assert_eq!(ask(&get("/v1/kv/config#1")).await, why);
}

// req: API-003, KV-001
#[tokio::test]
async fn an_answer_before_the_value_is_read_closes() {
    let s = start("127.0.0.1:0").await;
    let too_large = "Request body(524289 bytes) too large, max size: 524288 bytes. See \
        https://developer.hashicorp.com/docs/agent/config/config-files#kv_max_value_size.";
    let number = "strconv.ParseUint: parsing \"abc\": invalid syntax";
    // http-api.md §9.18; `fixtures/api/server-agent/logs/w1-1.txt`
    for (target, status, text) in [
        ("", 400, "Missing key name"),
        ("%2Fa", 500, "invalid key name, must not begin with '/'"),
        (
            "big?ns=x&flags=abc",
            400,
            "Invalid query parameter: \"ns\" - Namespaces are a Consul Enterprise feature",
        ),
        ("big?index=abc", 400, "Invalid index"),
        (
            "big?cas=1&acquire=x&flags=abc",
            400,
            "Conflicting flags: acquire=x&cas=1&flags=abc\n",
        ),
        ("big?flags=abc", 500, number),
        ("big?cas=abc", 500, number),
        ("big?acquire=", 413, too_large),
        ("big?dc=nope", 413, too_large),
    ] {
        let request = format!(
            "PUT /v1/kv/{target} HTTP/1.1\r\nHost: localhost\r\nContent-Length: 524289\r\n\r\n"
        );
        let got = read(&mut send(s.addr, &request).await).await;
        assert!(got.starts_with(&format!("HTTP/1.1 {status} ")), "{got}");
        assert!(got.contains("\r\nConnection: close\r\n"), "{got}");
        assert!(got.ends_with(&format!("\r\n\r\n{text}")), "{got}");
    }
}

// req: SEC-005, API-008
#[tokio::test]
async fn a_refused_write_does_not_wait_for_its_body() {
    let hcl = r#"http_config {
        allow_write_http_from = ["10.0.0.0/8"]
        block_endpoints = ["/v1/kv/b"]
    }"#;
    let s = start_with(-1, hcl, "127.0.0.1:0").await;
    // http-api.md §9.12; `fixtures/api/server-agent/logs/w11-1.txt`
    for (path, text) in [
        ("/v1/kv/a", "Access is restricted"),
        ("/v1/txn", "Access is restricted"),
        ("/v1/kv/b", "Endpoint is blocked by agent configuration"),
    ] {
        for body in [
            "Content-Length: 524289\r\n\r\n",
            "Content-Length: 524289\r\n\r\n[",
            "Content-Length: 10\r\nExpect: 100-continue\r\n\r\n",
            "Transfer-Encoding: chunked\r\n\r\n5\r\nab",
        ] {
            let request = format!(
                "PUT {path} HTTP/1.1\r\nHost: localhost\r\nX-Forwarded-For: 10.0.0.1\r\n{body}"
            );
            // Until the server closes, though the rest never comes.
            let got = read(&mut send(s.addr, &request).await).await;
            assert!(got.starts_with("HTTP/1.1 403 Forbidden\r\n"), "{got}");
            assert!(got.contains("\r\nConnection: close\r\n"), "{got}");
            assert!(got.ends_with(&format!("\r\n\r\n{text}")), "{got}");
        }
    }
    assert_eq!(s.server.client_writes(), 0);
}

// req: API-003, KV-001
#[tokio::test(flavor = "multi_thread")]
async fn a_delete_reads_no_body() {
    let s = start_with(-1, "bootstrap = true\n", "127.0.0.1:0").await;
    wait_until("a leader", || s.server.leadership().borrow().is_some())
        .await
        .unwrap();
    // http-api.md §9.24
    let delete = |sent: usize, announced: usize| {
        let body = "x".repeat(sent);
        format!(
            "DELETE /v1/kv/a HTTP/1.1\r\nHost: localhost\r\nContent-Length: {announced}\r\n\r\n{body}"
        )
    };
    put(&s.server, "a", 0, b"a").await;
    let mut io = send(s.addr, &delete(1 << 10, 1 << 10)).await;
    let (status, body) = answer(&mut io).await;
    assert_eq!(
        (status.as_str(), body.as_str()),
        ("HTTP/1.1 200 OK", "true")
    );
    let next = "GET /v1/kv/a HTTP/1.1\r\nHost: localhost\r\n\r\n";
    io.write_all(next.as_bytes()).await.unwrap();
    assert_eq!(answer(&mut io).await.0, "HTTP/1.1 404 Not Found");

    put(&s.server, "a", 0, b"a").await;
    let got = read(&mut send(s.addr, &delete(1 << 10, 300 << 10)).await).await;
    assert!(got.starts_with("HTTP/1.1 200 OK\r\n"), "{got}");
    assert!(got.contains("\r\nConnection: close\r\n"), "{got}");
    assert!(got.ends_with("\r\n\r\ntrue"), "{got}");
}

/// The first line of a blocking read's answer and its index.
fn head(answer: &str) -> (&str, u64) {
    let index = answer
        .lines()
        .find_map(|l| l.strip_prefix("X-Consul-Index: "));
    (
        answer.lines().next().unwrap(),
        index.unwrap().parse().unwrap(),
    )
}

// req: API-006, ARC-6
// A condition that never holds ends this test after 60 s, when `wait_until` gives up.
#[tokio::test(flavor = "multi_thread")]
async fn blocked_reads_end_with_their_client_or_the_stop() {
    let s = start_with(-1, "bootstrap = true\n", "127.0.0.1:0").await;
    wait_until("a leader", || s.server.leadership().borrow().is_some())
        .await
        .unwrap();
    put(&s.server, "a", 0, b"a").await;
    let first = "GET /v1/kv/a HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";
    let first = read(&mut send(s.addr, first).await).await;
    let (status, index) = head(&first);
    assert_eq!(status, "HTTP/1.1 200 OK");
    let blocking =
        format!("GET /v1/kv/a?wait=9m&index={index} HTTP/1.1\r\nHost: localhost\r\n\r\n");

    let gone = send(s.addr, &blocking).await;
    wait_until("the read to block", || s.server.blocking_reads() == 1)
        .await
        .unwrap();
    drop(gone);
    wait_until("the read to end", || s.server.blocking_reads() == 0)
        .await
        .unwrap();
    assert_eq!(s.server.detached_reads(), 0);

    let mut blocked = send(s.addr, &blocking).await;
    wait_until("the read to block", || s.server.blocking_reads() == 1)
        .await
        .unwrap();
    let stopped = timeout(Duration::from_secs(4), s.http.shutdown()).await;
    stopped.expect("still running");
    // http-api.md §9.11.
    let last = read(&mut blocked).await;
    assert_eq!(head(&last), ("HTTP/1.1 200 OK", index));
    assert_eq!(
        last.split("\r\n\r\n").nth(1),
        first.split("\r\n\r\n").nth(1)
    );
}

// req: API-006, ARC-6
#[tokio::test]
async fn without_a_leader_the_stop_takes_5_s() {
    let s = start("127.0.0.1:0").await;
    let request = "GET /v1/kv/a?index=1 HTTP/1.1\r\nHost: localhost\r\n\r\n";
    let mut held = send(s.addr, request).await;
    sleep(Duration::from_secs(1)).await;
    let start = Instant::now();
    s.http.shutdown().await;
    let took = start.elapsed();
    // Made again at the stop, the read would wait 7 s for a leader.
    let bounds = Duration::from_millis(4_500)..Duration::from_millis(6_500);
    assert!(bounds.contains(&took), "{took:?}");
    assert_eq!(read(&mut held).await, "");
}

// req: API-001, AGT-001, ARC-6
#[tokio::test]
async fn the_config_sets_the_limits() {
    // http-api.md §9.8.
    let hcl = "limits {\n  http_max_conns_per_client = 1\n}\n";
    let s = start_with(-1, hcl, "127.0.0.1:0").await;
    let _first = TcpStream::connect(s.addr).await.unwrap();
    let mut second = TcpStream::connect(s.addr).await.unwrap();
    let refusal = read(&mut second).await;
    assert!(refusal.starts_with("HTTP/1.1 429 "), "{refusal}");

    // ruling: M5-Q12.
    let pki = support::Pki::new();
    let https = pki.hcl("").replace("internal_rpc", "https");
    let hcl = format!("limits {{\n  https_handshake_timeout = \"1s\"\n}}\n{https}");
    let s = start_with(8501, &hcl, "127.0.0.1:0").await;
    let start = Instant::now();
    let mut silent = TcpStream::connect(s.addr).await.unwrap();
    assert_eq!(read(&mut silent).await, "");
    // Not the 5 s of the default.
    let took = start.elapsed();
    let limit = Duration::from_secs(1);
    assert!(took >= limit && took < 4 * limit, "{took:?}");
}

// req: ARC-6, API-001
#[tokio::test]
async fn half_of_the_open_files_are_for_connections() {
    let nofile = Resource::RLIMIT_NOFILE;
    let (soft, hard) = getrlimit(nofile).unwrap();
    // The limit counts when the API starts; this process has the clients' ends too.
    setrlimit(nofile, 64, hard).unwrap();
    let s = start("127.0.0.1:0").await;
    setrlimit(nofile, soft, hard).unwrap();
    let mut open = Vec::new();
    for _ in 0..32 {
        open.push(TcpStream::connect(s.addr).await.unwrap());
    }
    // ruling: M5-Q39.
    let refusal = read(&mut TcpStream::connect(s.addr).await.unwrap()).await;
    assert!(refusal.starts_with("HTTP/1.1 503 "), "{refusal}");
}

// req: API-003, API-005, KV-001
#[tokio::test]
async fn long_headers_and_a_large_value_go_together() {
    let s = start_with(-1, "bootstrap = true\n", "127.0.0.1:0").await;
    wait_until("a leader", || s.server.leadership().borrow().is_some())
        .await
        .unwrap();
    // Below the 64 KiB of ruling M5-Q75, on one connection.
    let token = "t".repeat(60_000);
    let headers = format!("Host: localhost\r\nX-A: {token}\r\n");
    let value = "v".repeat(512 << 10);
    let put = format!(
        "PUT /v1/kv/a HTTP/1.1\r\n{headers}Content-Length: {}\r\n\r\n{value}",
        value.len()
    );
    let mut io = send(s.addr, &put).await;
    assert_eq!(
        answer(&mut io).await,
        ("HTTP/1.1 200 OK".into(), "true".into())
    );
    let get = format!("GET /v1/kv/a?raw HTTP/1.1\r\n{headers}\r\n");
    io.write_all(get.as_bytes()).await.unwrap();
    assert_eq!(answer(&mut io).await.1.len(), value.len());
    // 16 000 bytes of filter, each of its names written as `%xx`.
    let filter = format!("Node!=\"{}\"", "%61".repeat(15_990));
    let filter = filter.replace('"', "%22").replace('=', "%3D");
    let get = format!(
        "GET /v1/catalog/nodes?filter={filter} HTTP/1.1\r\nHost: localhost\r\nX-A: {}\r\n\r\n",
        "t".repeat(15_000)
    );
    io.write_all(get.as_bytes()).await.unwrap();
    let (status, body) = answer(&mut io).await;
    assert_eq!(status, "HTTP/1.1 200 OK", "{body}");
    assert!(body.starts_with('['), "{body}");
}

/// A server that leads, with the key `old`.
async fn leading() -> Running {
    let s = start_with(-1, "bootstrap = true\n", "127.0.0.1:0").await;
    wait_until("a leader", || s.server.leadership().borrow().is_some())
        .await
        .unwrap();
    put(&s.server, "old", 0, b"v").await;
    s
}

fn has(s: &Running, key: &str) -> bool {
    s.server.reader().snapshot().kv_get(key).0.is_some()
}

/// `PUT /v1/snapshot` of `archive` in chunks, or with a `Content-Length` that is `more` than it
/// has; the last chunk only without `more`.
fn restore(archive: &[u8], chunked: bool, more: usize) -> Vec<u8> {
    let length = archive.len();
    let (line, size, end) = if chunked {
        let end = if more == 0 { "\r\n0\r\n\r\n" } else { "\r\n" };
        (
            "Transfer-Encoding: chunked".into(),
            format!("{length:x}\r\n"),
            end,
        )
    } else {
        (
            format!("Content-Length: {}", length + more),
            String::new(),
            "",
        )
    };
    let head = format!("PUT /v1/snapshot HTTP/1.1\r\nHost: localhost\r\n{line}\r\n\r\n{size}");
    [head.as_bytes(), archive, end.as_bytes()].concat()
}

// req: API-001, SNAP-001, SNAP-002
#[tokio::test(flavor = "multi_thread")]
async fn a_snapshot_goes_out_in_chunks_and_comes_back() {
    let s = leading().await;
    let get = "GET /v1/snapshot HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";
    let mut got = Vec::new();
    let mut io = send(s.addr, get).await;
    let read = timeout(Duration::from_secs(20), io.read_to_end(&mut got));
    read.await.expect("still open").unwrap();
    let at = got.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
    let head = String::from_utf8(got[..at].to_vec()).unwrap();
    // http-api.md §7.5
    assert!(head.starts_with("HTTP/1.1 200 OK\r\n"), "{head}");
    assert!(head.contains("\r\nTransfer-Encoding: chunked"), "{head}");
    let (mut chunks, mut archive) = (&got[at + 4..], Vec::new());
    loop {
        let at = chunks.windows(2).position(|w| w == b"\r\n").unwrap();
        let size = std::str::from_utf8(&chunks[..at]).unwrap();
        let size = usize::from_str_radix(size, 16).unwrap();
        let chunk = &chunks[at + 2..];
        archive.extend_from_slice(&chunk[..size]);
        chunks = &chunk[size + 2..];
        if size == 0 {
            break;
        }
    }
    assert_eq!(chunks, b"");

    for chunked in [false, true] {
        put(&s.server, "new", 0, b"v").await;
        let mut io = TcpStream::connect(s.addr).await.unwrap();
        io.write_all(&restore(&archive, chunked, 0)).await.unwrap();
        let (status, body) = answer(&mut io).await;
        assert_eq!((&*status, &*body), ("HTTP/1.1 200 OK", ""));
        assert!(has(&s, "old") && !has(&s, "new"));
    }
}

// req: API-001, SNAP-001, ARC-6
#[tokio::test(flavor = "multi_thread")]
async fn a_cut_put_restores_nothing() {
    // http-api.md §9.26; ruling: M5-Q48: an archive that is whole, but not its body.
    let s = leading().await;
    let archive = support::archive_with(50, &[("new".into(), b"v".to_vec())]);
    for chunked in [false, true] {
        let request = restore(&archive, chunked, 1);
        let head = request.windows(4).position(|w| w == b"\r\n\r\n").unwrap() + 4;
        let body = request[head..].to_vec();
        // It closes its sending side, and reads why.
        let mut io = TcpStream::connect(s.addr).await.unwrap();
        io.write_all(&request).await.unwrap();
        io.shutdown().await.unwrap();
        let got = read(&mut io).await;
        assert!(got.starts_with("HTTP/1.1 500 "), "{got}");
        assert!(got.contains("\r\nConnection: close\r\n"), "{got}");
        assert!(got.ends_with("\r\n\r\nunexpected EOF"), "{got}");
        assert!(has(&s, "old") && !has(&s, "new"));
        // It goes away. The go-on shows that the restore holds the slot and reads.
        let expect = "HTTP/1.1\r\nExpect: 100-continue\r\n";
        let request = String::from_utf8_lossy(&request[..head]).replacen("HTTP/1.1\r\n", expect, 1);
        let mut io = send(s.addr, &request).await;
        io.read_exact(&mut [0; 25]).await.unwrap();
        io.write_all(&body).await.unwrap();
        drop(io);
        // By a restore of no archive: a save gives the slot back only some time after its drop.
        let free = async {
            let probe = || {
                let archive = std::io::Cursor::new(b"none");
                (s.server).restore_snapshot(SnapshotRequest::default(), archive)
            };
            while probe().await.unwrap_err() == "a snapshot restore is already running" {
                sleep(Duration::from_millis(5)).await;
            }
        };
        timeout(Duration::from_secs(20), free).await.unwrap();
        assert!(has(&s, "old") && !has(&s, "new"));
    }
}

// req: API-001, SNAP-001, SEC-005
#[tokio::test]
async fn a_restore_refused_before_its_body_closes() {
    let hcl = "bootstrap = true\nlimits {\n  restore_max_bytes = 1048576\n}\n";
    let s = start_with(-1, hcl, "127.0.0.1:0").await;
    wait_until("a leader", || s.server.leadership().borrow().is_some())
        .await
        .unwrap();
    // http-api.md §9.26; rulings: M5-Q49, Q80
    let length = (4 << 20) + 1;
    let limit =
        "snapshot archive is larger than the limit of 4194304 bytes (limits.restore_max_bytes)";
    for (query, sent, text) in [
        ("?stale", 1, "stale not allowed for restore"),
        ("?dc=nope", 1, "No path to datacenter"),
        ("", length, limit),
    ] {
        let request = format!(
            "PUT /v1/snapshot{query} HTTP/1.1\r\nHost: localhost\r\nContent-Length: {}\r\n\r\n{}",
            length + 1,
            "x".repeat(sent),
        );
        let got = read(&mut send(s.addr, &request).await).await;
        assert!(got.starts_with("HTTP/1.1 500 "), "{got}");
        assert!(got.contains("\r\nConnection: close\r\n"), "{got}");
        assert!(got.ends_with(&format!("\r\n\r\n{text}")), "{got}");
    }
}

// req: API-001, ARC-6
// ruling: M13-Q13
#[tokio::test]
async fn the_limit_counts_connections_that_are_there() {
    let s = start("127.0.0.1:0").await;
    let limit = |n: u32| {
        let mut config = (*s.live.now()).clone();
        config.limits.http_max_conns_per_client = n;
        s.live.set(config);
    };
    let ask = "GET /v1/status/leader HTTP/1.1\r\nHost: localhost\r\n\r\n";
    let (mut one, mut two) = (send(s.addr, ask).await, send(s.addr, ask).await);
    answer(&mut one).await;
    answer(&mut two).await;
    limit(1);
    let refusal = read(&mut TcpStream::connect(s.addr).await.unwrap()).await;
    assert!(refusal.starts_with("HTTP/1.1 429 "), "{refusal}");
    // Those that are there stay.
    for io in [&mut one, &mut two] {
        io.write_all(ask.as_bytes()).await.unwrap();
        answer(io).await;
    }
    limit(3);
    let mut three = send(s.addr, ask).await;
    let (head, _) = answer(&mut three).await;
    assert!(head.starts_with("HTTP/1.1 200 "), "{head}");
    let refusal = read(&mut TcpStream::connect(s.addr).await.unwrap()).await;
    assert!(refusal.starts_with("HTTP/1.1 429 "), "{refusal}");
}

/// A connection over which a request was answered.
async fn over_https(to: SocketAddr, client: Arc<ClientConfig>) -> io::Result<TlsStream<TcpStream>> {
    let name = ServerName::try_from("server.dc1.consul").unwrap();
    let tcp = TcpStream::connect(to).await?;
    let mut io = TlsConnector::from(client).connect(name, tcp).await?;
    ask_https(&mut io).await.map(|()| io)
}

async fn ask_https(io: &mut TlsStream<TcpStream>) -> io::Result<()> {
    let ask = b"GET /v1/agent/self HTTP/1.1\r\nHost: localhost\r\n\r\n";
    io.write_all(ask).await?;
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        head.push(io.read_u8().await?);
    }
    let head = String::from_utf8(head).unwrap();
    assert!(head.starts_with("HTTP/1.1 200 "), "{head}");
    let length = head
        .lines()
        .find_map(|l| l.strip_prefix("Content-Length: "));
    let mut body = vec![0; length.unwrap().parse().unwrap()];
    io.read_exact(&mut body).await.map(drop)
}

// req: AGT-001, WIRE-006, SEC-001
// ruling: M13-Q13
#[tokio::test]
async fn https_has_the_new_certificate() {
    let (old, new) = (support::Pki::new(), support::Pki::new());
    let hcl = |pki: &support::Pki, more: &str| pki.hcl(more).replace("internal_rpc", "https");
    let s = start_with(8501, &hcl(&old, ""), "127.0.0.1:0").await;
    let dir = tempfile::tempdir().unwrap();
    let replace = |more: &str| {
        let hcl = format!("ports {{ https = 8501 }}\n{}", hcl(&new, more));
        let config = support::config(dir.path(), "", &hcl);
        let tls = s.tls.as_ref().unwrap();
        tls.set(https_tls(&config).unwrap().unwrap());
    };
    let mut first = over_https(s.addr, old.stranger()).await.unwrap();
    replace("");
    over_https(s.addr, old.stranger()).await.unwrap_err();
    let client = new.stranger();
    let mut second = over_https(s.addr, Arc::clone(&client)).await.unwrap();
    replace("verify_incoming = true");
    // Its session of before does not let it in.
    over_https(s.addr, client).await.unwrap_err();
    over_https(s.addr, new.client("client.dc1.consul"))
        .await
        .unwrap();
    // Those that are there keep their rights.
    ask_https(&mut first).await.unwrap();
    ask_https(&mut second).await.unwrap();
}

// req: AGT-001
// ruling: M13-Q4
#[tokio::test]
async fn self_shows_what_is_in_effect() {
    let s = start("127.0.0.1:0").await;
    let dir = tempfile::tempdir().unwrap();
    let new = support::config(
        dir.path(),
        "",
        "log_level = \"debug\"\nnode_name = \"other\"\ndns_config { node_ttl = \"7s\" }",
    );
    let shown = async || {
        let ask = "GET /v1/agent/self HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";
        let all = read(&mut send(s.addr, ask).await).await;
        let body = all.split_once("\r\n\r\n").unwrap().1;
        let body: serde_json::Value = serde_json::from_str(body).unwrap();
        let debug = &body["DebugConfig"];
        ["NodeName", "DNSNodeTTL"].map(|k| debug[k].as_str().unwrap().to_owned())
    };
    let [name, ttl] = shown().await;
    assert_eq!(ttl, "0s");
    let (now, kept) = s.live.now().reloaded(&new);
    assert!(kept.contains(&"node_name"), "{kept:?}");
    s.live.set(now);
    assert_eq!(shown().await, [name, "7s".to_owned()]);
}
