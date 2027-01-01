//! What the streams of `Subscribe` cost: three servers in processes of their own, on TCP. By hand, in
//! a release build:
//!
//! `./dev cargo test --release -p unsu-server --test subscribe_load -- --ignored --nocapture bounds`
//!
//! The bounds are twice what was measured with 4 processors, rounded; `docs/operating.md` has the
//! numbers.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::print_stdout,
    clippy::indexing_slicing
)] // test-only crate

#[path = "support/grpc.rs"]
mod client;
mod support;

use std::collections::BTreeMap;
use std::process::{Child, Command};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use client::{Stream, service};
use h2::client::SendRequest;
use kiyome_core::Env;
use kiyome_rpc::{Pool, PoolConfig, Preamble, TokioNet};
use kiyome_testkit::SeqIdGen;
use serde_json::{Value as Json, json};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpSocket, TcpStream};
use tokio::sync::watch;
use tokio::task::JoinSet;
use tokio::time::{Instant, sleep, timeout};
use unsu_rpc::subscribe::{Event, Payload};
use unsu_server::{Bootstrap, Server, ServerOptions};
use unsu_structs::RegisterRequest;

const SERVERS: usize = 3;
const CONNECTIONS: usize = 3000;
const EACH: usize = 8;
const SERVICES: usize = 400;
const INSTANCES: usize = 20;
const HUGE: usize = 10_000;

fn addr(i: usize) -> String {
    format!("127.0.0.1:{}", 18_300 + i)
}

/// One of the servers, for the test below; nothing by itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "a process of the measurement"]
async fn server() {
    let Ok(i) = std::env::var("UNSU_LOAD_SERVER") else {
        return;
    };
    let i: usize = i.parse().unwrap();
    let dir = std::env::var("UNSU_LOAD_DIR").unwrap();
    let hcl = format!(
        "node_id = \"{}\"\nlimits {{ rpc_max_conns_per_client = 0 }}\n\
         bind_addr = \"127.0.0.1\"\nports {{ server = {} }}",
        uuid::Uuid::from_u128(support::node_id(i, SERVERS)),
        18_300 + i
    );
    let config = support::config(dir.as_ref(), "raft_multiplier = 1", &hcl);
    let mut opts = ServerOptions::from_config(config, &SeqIdGen::default()).unwrap();
    let all = (1..=SERVERS).map(|j| (support::node_id(j, SERVERS), addr(j)));
    opts.bootstrap = Bootstrap::Members(all.collect());
    // One address has all the clients here.
    if std::env::var_os("UNSU_LOAD_ONE").is_none() {
        opts.stream_limits.of_one = usize::MAX;
    }
    let rpc = TcpListener::bind(addr(i)).await.unwrap();
    let _server = Server::start(TokioNet, rpc, opts, Env::system().unwrap())
        .await
        .unwrap();
    // Until the test kills it.
    std::future::pending::<()>().await;
}

/// The processes, killed when this is dropped, and their directories.
struct Servers(
    Vec<Child>,
    #[expect(dead_code, reason = "kept for its drop")] Vec<tempfile::TempDir>,
);

impl Drop for Servers {
    fn drop(&mut self) {
        for child in &mut self.0 {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

impl Servers {
    fn start() -> Self {
        Self::with(&[])
    }

    /// With `env` for the servers.
    fn with(env: &[(&str, &str)]) -> Self {
        let dirs: Vec<_> = (0..SERVERS).map(|_| tempfile::tempdir().unwrap()).collect();
        let start = |i: usize| {
            Command::new(std::env::current_exe().unwrap())
                .args(["--ignored", "--exact", "server"])
                .env("UNSU_LOAD_SERVER", (i + 1).to_string())
                .env("UNSU_LOAD_DIR", dirs[i].path())
                .envs(env.iter().copied())
                .spawn()
                .unwrap()
        };
        let children = (0..SERVERS).map(start).collect();
        Self(children, dirs)
    }

    /// The most resident memory in MiB that a server has now.
    fn memory(&self) -> usize {
        let of = |child: &Child| {
            let status = std::fs::read_to_string(format!("/proc/{}/status", child.id())).unwrap();
            let line = status
                .lines()
                .find_map(|l| l.strip_prefix("VmRSS:"))
                .unwrap();
            let kib: usize = line.trim().trim_end_matches(" kB").parse().unwrap();
            kib >> 10
        };
        self.0.iter().map(of).max().unwrap()
    }

    /// The processor time that the servers have taken since their start.
    fn work(&self) -> Duration {
        let of = |child: &Child| {
            let stat = std::fs::read_to_string(format!("/proc/{}/stat", child.id())).unwrap();
            let fields: Vec<_> = stat
                .rsplit_once(')')
                .unwrap()
                .1
                .split_whitespace()
                .collect();
            // utime and stime, in ticks of 10 ms.
            let ticks = |i: usize| fields[i].parse::<u64>().unwrap();
            Duration::from_millis(10 * (ticks(11) + ticks(12)))
        };
        self.0.iter().map(of).sum()
    }
}

#[derive(Clone)]
struct Client(Arc<Pool<TokioNet>>);

impl Client {
    async fn call(&self, i: usize, method: &str, body: &[u8]) -> Result<Bytes, String> {
        let reply = self.0.call(&addr(i), method, body).await;
        reply.map(Into::into).map_err(|e| e.to_string())
    }

    async fn register(&self, request: Json) {
        let request: RegisterRequest = serde_json::from_value(request).unwrap();
        let body = support::enc(&request);
        self.call(1, "Catalog.Register", &body).await.unwrap();
    }

    /// The leader and its term.
    async fn leader(&self) -> Option<(String, u64)> {
        let leader = self.call(1, "Status.Leader", &kiyome_rpc::EMPTY_MAP).await;
        let leader: String = kiyome_codec::from_slice(&leader.ok()?).unwrap();
        let stats = self
            .call(1, "Status.RaftStats", &kiyome_rpc::EMPTY_MAP)
            .await;
        let stats: Json = kiyome_codec::from_slice(&stats.ok()?).unwrap();
        (!leader.is_empty()).then(|| (leader, stats["LastTerm"].as_u64().unwrap()))
    }
}

/// An instance of `name` whose check says `n`.
fn instance(name: &str, node: &str, n: u64) -> Json {
    json!({"Node": node, "Address": "192.0.2.1",
        "Service": {"ID": name, "Service": name, "Port": 80, "Tags": ["v1", "primary"],
            "Meta": {"version": "1.2.3"}},
        "Checks": [{"Node": node, "CheckID": name, "Name": "up", "Status": "passing",
            "ServiceID": name, "Output": format!("{n} ok")}]})
}

/// Registers all of `requests`, 32 at a time.
async fn register_all(client: &Client, requests: impl Iterator<Item = Json>) {
    let mut writes = JoinSet::new();
    for request in requests {
        let client = client.clone();
        writes.spawn(async move { client.register(request).await });
        if writes.len() == 32 {
            writes.join_next().await.unwrap().unwrap();
        }
    }
    writes.join_all().await;
}

/// The largest number that the checks in `event` say.
fn said(event: &Event) -> Option<u64> {
    match event.payload.as_ref()? {
        Payload::Batch(batch) => batch.events.iter().filter_map(said).max(),
        Payload::Health(health) => {
            let check = health.instance.as_ref()?.checks.first()?;
            check.output.split_once(' ')?.0.parse().ok()
        }
        _ => None,
    }
}

async fn connect(i: usize, window: Option<u32>) -> SendRequest<Bytes> {
    let mut io = TcpStream::connect(addr(i)).await.unwrap();
    io.write_all(&[0x08]).await.unwrap();
    let mut builder = h2::client::Builder::new();
    // This library ends a connection when many small frames wait for their readers.
    builder
        .data_frame_budget(usize::MAX)
        .initial_max_send_streams(CALLS);
    if let Some(window) = window {
        builder.initial_window_size(window);
    }
    let (send, conn) = builder.handshake(io).await.unwrap();
    tokio::spawn(conn);
    send
}

/// The most calls that a connection takes by default (ruling M10-Q26).
const CALLS: usize = 8192 + 64;

/// Makes [`CALLS`] calls at once at server `i` that are refused, and reads the answers.
async fn refusals(i: usize) {
    let mut send = connect(i, None).await;
    let answers: Vec<_> = (0..CALLS)
        .map(|_| {
            let request = http::Request::post("http://s/x").body(()).unwrap();
            send.send_request(request, true).unwrap().0
        })
        .collect();
    for answer in answers {
        assert_eq!(answer.await.unwrap().headers()["grpc-status"], "12");
    }
}

/// A client with large windows, which reads nothing from its socket once `deaf` is set.
async fn connect_deaf(i: usize, mut deaf: watch::Receiver<bool>) -> SendRequest<Bytes> {
    let socket = TcpSocket::new_v4().unwrap();
    socket.set_recv_buffer_size(16 << 10).unwrap();
    let mut io = socket.connect(addr(i).parse().unwrap()).await.unwrap();
    io.write_all(&[0x08]).await.unwrap();
    let mut builder = h2::client::Builder::new();
    builder
        .initial_window_size(0)
        .initial_connection_window_size(1 << 30);
    let (send, mut conn) = builder.handshake(io).await.unwrap();
    tokio::spawn(async move {
        tokio::select! {
            _ = &mut conn => return,
            _ = deaf.wait_for(|deaf| *deaf) => conn.set_initial_window_size(1 << 24).unwrap(),
        }
        // Time to send the windows, but not to read what they bring.
        let _ = timeout(Duration::from_millis(1), &mut conn).await;
        std::future::pending::<()>().await;
    });
    send
}

/// The numbers that a stream has heard, with the time.
type Said = Vec<(u64, Instant)>;

/// What the streams have heard.
#[derive(Default)]
struct Heard {
    /// The snapshots that ended.
    snapshots: AtomicUsize,
    /// By service: each stream's numbers, with the time.
    said: Mutex<BTreeMap<String, Vec<Said>>>,
}

/// Reads the service `name` at server `i` for ever, as an agent does: after an end it subscribes again.
async fn read(heard: Arc<Heard>, mut send: SendRequest<Bytes>, name: String) {
    let me = {
        let mut said = heard.said.lock().unwrap();
        let of = said.entry(name.clone()).or_default();
        of.push(Vec::new());
        of.len() - 1
    };
    loop {
        let Ok(Ok(mut stream)) = Stream::open(&mut send, &service(&name)).await else {
            sleep(Duration::from_millis(100)).await;
            continue;
        };
        while let Ok(Ok(event)) = stream.next().await {
            if event.payload == Some(Payload::EndOfSnapshot(true)) {
                heard.snapshots.fetch_add(1, Ordering::Relaxed);
            } else if let Some(n) = said(&event) {
                let now = Instant::now();
                heard.said.lock().unwrap().get_mut(&name).unwrap()[me].push((n, now));
            }
        }
    }
}

fn percentile(mut all: Vec<Duration>, of_100: usize) -> Duration {
    all.sort_unstable();
    all[(all.len() * of_100 / 100).min(all.len() - 1)]
}

static NUMBER: AtomicU64 = AtomicU64::new(1);

/// `rate` changes a second for `seconds`, in turn for `names`: how long each took, and what it said
/// and when it was answered.
async fn change(
    client: &Client,
    names: &[String],
    rate: u32,
    seconds: u32,
) -> (Vec<Duration>, Vec<(String, u64, Instant)>) {
    let mut ticks = tokio::time::interval(Duration::from_secs(1) / rate);
    let mut writes = JoinSet::new();
    for i in 0..rate * seconds {
        ticks.tick().await;
        let client = client.clone();
        let name = names[i as usize % names.len()].clone();
        writes.spawn(async move {
            let n = NUMBER.fetch_add(1, Ordering::Relaxed);
            let start = Instant::now();
            client.register(instance(&name, "node-0", n)).await;
            (start.elapsed(), (name, n, Instant::now()))
        });
    }
    writes.join_all().await.into_iter().unzip()
}

/// How long after each write's answer the last stream had it.
fn late(heard: &Heard, writes: &[(String, u64, Instant)]) -> Vec<Duration> {
    let said = heard.said.lock().unwrap();
    let late = |(name, n, answered): &(String, u64, Instant)| {
        let last = said[name].iter().map(|of| {
            let first = of.iter().find(|(m, _)| m >= n);
            first.unwrap_or_else(|| panic!("{name} never said {n}")).1
        });
        last.max().unwrap().saturating_duration_since(*answered)
    };
    writes.iter().map(late).collect()
}

async fn until(what: &str, limit: Duration, mut done: impl FnMut() -> bool) -> Duration {
    let start = Instant::now();
    while !done() {
        assert!(start.elapsed() < limit, "{what} not within {limit:?}");
        sleep(Duration::from_millis(10)).await;
    }
    start.elapsed()
}

/// Asks server 1 for a snapshot, or sends it one.
async fn archive(restore: Option<&[u8]>) -> Vec<u8> {
    let header = support::snapshot_header(i64::from(restore.is_some()), false, "");
    let mut io = TcpStream::connect(addr(1)).await.unwrap();
    io.write_all(&[0x05]).await.unwrap();
    io.write_all(&header).await.unwrap();
    io.write_all(restore.unwrap_or_default()).await.unwrap();
    io.shutdown().await.unwrap();
    let mut out = Vec::new();
    io.read_to_end(&mut out).await.unwrap();
    let (reply, archive) = support::snapshot_reply(&out).await.unwrap();
    assert_eq!(reply.error, "");
    archive
}

// req: ARC-6, WIRE-001
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "a measurement"]
#[allow(clippy::too_many_lines, reason = "one case after the other")]
async fn bounds() {
    let servers = Servers::start();
    let mut pool = PoolConfig::new(Preamble {
        tls: None,
        byte: 0x04,
    });
    pool.call_timeout = Duration::from_secs(60);
    let client = Client(Arc::new(Pool::new(TokioNet, pool)));
    let leader = loop {
        if let Some(leader) = client.leader().await {
            break leader;
        }
        sleep(Duration::from_millis(100)).await;
    };
    // As many refusals at once as there can be, for clients that read. First, as the processes keep
    // the memory.
    for _ in 0..6 {
        let (before, start) = (servers.memory(), Instant::now());
        let mut calls = JoinSet::new();
        for i in 0..99 {
            calls.spawn(refusals(i % SERVERS + 1));
        }
        let mut most = before;
        while !calls.is_empty() {
            most = most.max(servers.memory());
            let _ = timeout(Duration::from_millis(10), async {
                calls.join_next().await.unwrap().unwrap();
            })
            .await;
        }
        println!(
            "99 connections with {CALLS} refusals at once: {before} MiB before, at most {most} MiB, {:?}",
            start.elapsed()
        );
        assert!(most <= 80, "{most} MiB");
    }

    let names: Vec<_> = (0..SERVICES).map(|i| format!("web-{i}")).collect();
    let all = names
        .iter()
        .flat_map(|name| (0..INSTANCES).map(move |i| instance(name, &format!("node-{i}"), 0)));
    register_all(&client, all).await;
    let huge = (0..HUGE).map(|i| instance("huge", &format!("huge-{i}"), 0));
    register_all(&client, huge.chain([instance("huge", "node-0", 0)])).await;
    let saved = archive(None).await;

    // The writes without a stream.
    let (alone, _) = change(&client, &names, 100, 20).await;
    let alone = percentile(alone, 99);
    let empty = servers.memory();
    println!("no streams: {empty} MiB, writes p99 {alone:?}");

    let heard = Arc::new(Heard::default());
    let mut readers = JoinSet::new();
    let start = Instant::now();
    for i in 0..CONNECTIONS {
        let send = connect(i % SERVERS + 1, None).await;
        for j in 0..EACH {
            let name = names[(i * EACH + j) % SERVICES].clone();
            readers.spawn(read(Arc::clone(&heard), send.clone(), name));
        }
    }
    let streams = CONNECTIONS * EACH;
    let snapshots = || heard.snapshots.load(Ordering::Relaxed);
    until("the snapshots", Duration::from_secs(60), || {
        snapshots() == streams
    })
    .await;
    println!(
        "{streams} streams on {CONNECTIONS} connections after {:?}",
        start.elapsed()
    );
    sleep(Duration::from_secs(5)).await;
    let quiet = servers.memory();
    let each = (quiet - empty) * 1024 / (streams / SERVERS);
    println!("quiet: {quiet} MiB, {each} KiB for a stream");
    assert!(each <= 16, "{each} KiB");

    let (with, writes) = change(&client, &names, 100, 20).await;
    sleep(Duration::from_secs(3)).await;
    let (with, late_by) = (percentile(with, 99), percentile(late(&heard, &writes), 99));
    println!(
        "100 changes a second: writes p99 {with:?}, the last stream p99 {late_by:?}, {} MiB",
        servers.memory()
    );
    assert!(late_by <= Duration::from_secs(1), "{late_by:?}");
    // At least some ms: below that it is the machine that is measured.
    let most = (alone * 3 / 2).max(Duration::from_millis(50));
    assert!(with <= most, "{with:?}, {alone:?} without");

    // A restore: every stream ends, and has the restored state on its next one.
    let before = snapshots();
    let start = Instant::now();
    archive(Some(&saved)).await;
    let restored = start.elapsed();
    let took = until("the restored state", Duration::from_secs(60), || {
        snapshots() >= before + streams
    })
    .await;
    println!(
        "restore: {restored:?}, then {took:?} until the last stream had it, {} MiB",
        servers.memory()
    );
    assert!(took <= Duration::from_secs(10), "{took:?}");
    assert_eq!(client.leader().await.unwrap(), leader);
    readers.shutdown().await;

    // Names without instances, as of agents that ask for what is not there yet.
    let work = async || {
        let before = servers.work();
        let (took, _) = change(&client, &names, 100, 10).await;
        (servers.work().saturating_sub(before), percentile(took, 99))
    };
    let (alone, _) = work().await;
    let heard = Arc::new(Heard::default());
    for i in 0..96 {
        let send = connect(i % SERVERS + 1, None).await;
        for j in 0..256 {
            readers.spawn(read(
                Arc::clone(&heard),
                send.clone(),
                format!("none-{i}-{j}"),
            ));
        }
    }
    until("the empty snapshots", Duration::from_secs(60), || {
        heard.snapshots.load(Ordering::Relaxed) == 96 * 256
    })
    .await;
    let (with, p99) = work().await;
    println!(
        "{} names without instances: 1000 writes take {with:?} of processor time, {alone:?} without; p99 {p99:?}",
        96 * 256
    );
    readers.shutdown().await;

    // One large service. The change is in one of its 10 001 instances.
    let huge = ["huge".to_owned()];
    let (alone, _) = change(&client, &huge, 20, 20).await;
    let heard = Arc::new(Heard::default());
    let start = Instant::now();
    for i in 0..50 {
        let send = connect(i % SERVERS + 1, None).await;
        for _ in 0..10 {
            readers.spawn(read(Arc::clone(&heard), send.clone(), "huge".to_owned()));
        }
    }
    let snapshots = || heard.snapshots.load(Ordering::Relaxed);
    until("the large snapshots", Duration::from_secs(60), || {
        snapshots() == 500
    })
    .await;
    println!(
        "500 streams of {HUGE} instances after {:?}",
        start.elapsed()
    );
    let (with, writes) = change(&client, &huge, 20, 20).await;
    sleep(Duration::from_secs(3)).await;
    let (alone, with) = (percentile(alone, 99), percentile(with, 99));
    let late_by = percentile(late(&heard, &writes), 99);
    println!(
        "20 changes a second: writes p99 {with:?}, {alone:?} without; the last stream p99 {late_by:?}, {} MiB",
        servers.memory()
    );
    let most = (alone * 3 / 2).max(Duration::from_millis(50));
    assert!(with <= most, "{with:?}, {alone:?} without");
    assert_eq!(client.leader().await.unwrap(), leader);
    readers.shutdown().await;

    // Nobody reads the sockets, and the windows are large.
    sleep(Duration::from_secs(5)).await;
    let before = servers.memory();
    let (deaf, told) = watch::channel(false);
    let mut kept = Vec::new();
    for i in 0..300 {
        let mut send = connect_deaf(i % SERVERS + 1, told.clone()).await;
        for _ in 0..EACH {
            kept.push(
                Stream::open(&mut send, &service("huge"))
                    .await
                    .unwrap()
                    .unwrap(),
            );
        }
    }
    let open = servers.memory();
    deaf.send_replace(true);
    let mut most = 0;
    for _ in 0..20 {
        sleep(Duration::from_secs(1)).await;
        most = most.max(servers.memory());
    }
    let of_one = |mib: usize| mib.saturating_sub(before) * 1024 / (kept.len() / SERVERS);
    println!(
        "{} streams whose sockets nobody reads: {} KiB each before the windows, {} KiB after, {most} MiB",
        kept.len(),
        of_one(open),
        of_one(most)
    );
    assert!(of_one(most) <= 32, "{}", of_one(most));
    drop(kept);

    // The same with as many streams as the connection has room for, and more.
    sleep(Duration::from_secs(5)).await;
    let before = servers.memory();
    let (deaf, told) = watch::channel(false);
    let mut kept = Vec::new();
    for i in 0..99 {
        let mut send = connect_deaf(i % SERVERS + 1, told.clone()).await;
        for _ in 0..64 {
            let stream = Stream::open(&mut send, &service("huge")).await;
            kept.push(stream.unwrap().unwrap());
        }
    }
    let open = servers.memory();
    deaf.send_replace(true);
    let mut most = 0;
    for _ in 0..20 {
        sleep(Duration::from_secs(1)).await;
        most = most.max(servers.memory());
    }
    let of_one = |mib: usize, before: usize| mib.saturating_sub(before) * 1024 / (99 / SERVERS);
    let (open, most) = (of_one(open, before), of_one(most, before));
    println!(
        "99 connections with 64 such streams: {open} KiB each before the windows, {most} KiB after"
    );
    assert!(most <= 2048, "{most} KiB");
    drop(kept);

    // 500 streams that read nothing, of a service that changes as a whole each second.
    let of_one_node = |i: usize| {
        let mut request = instance("slow", "slow", 0);
        request["Service"]["ID"] = format!("slow-{i}").into();
        request["Checks"][0]["ServiceID"] = format!("slow-{i}").into();
        request["Checks"][0]["CheckID"] = format!("slow-{i}").into();
        request
    };
    register_all(&client, (0..2000).map(of_one_node)).await;
    sleep(Duration::from_secs(5)).await;
    let before = servers.memory();
    let mut stuck = Vec::new();
    for i in 0..50 {
        let mut send = connect(i % SERVERS + 1, Some(16 << 10)).await;
        for _ in 0..10 {
            let mut stream = Stream::open(&mut send, &service("slow"))
                .await
                .unwrap()
                .unwrap();
            stream.reads = false;
            stuck.push(stream);
        }
    }
    let mut most = 0;
    for i in 0..70 {
        client
            .register(json!({"Node": "slow", "Address": format!("192.0.2.{i}")}))
            .await;
        most = most.max(servers.memory());
        sleep(Duration::from_secs(1)).await;
    }
    println!("500 that read nothing: at most {most} MiB, {before} before");
    assert!(most <= before + 256, "{most} MiB, {before} before");
    for stream in &mut stuck {
        let end = timeout(Duration::from_secs(1), async {
            while stream.next().await.unwrap().is_ok() {}
        });
        end.await.unwrap();
    }
    assert_eq!(client.leader().await.unwrap(), leader);
}

/// What the connections of one address cost server 1 that make all calls at once that they can: calls
/// that are refused, of clients that read and that do not, and subscriptions.
// req: ARC-6, WIRE-001
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "a measurement"]
async fn one_address() {
    // ruling: M10-Q26
    for (what, connections) in [
        ("refused", 1),
        ("refused", 4),
        ("refused", 99),
        ("unread", 1),
        ("unread", 4),
        ("unread", 99),
        ("subscribed", 1),
        ("subscribed", 4),
        // With more a connection can end (ruling M10-Q27).
        ("subscribed", 30),
    ] {
        let servers = Servers::with(&[("UNSU_LOAD_ONE", "1")]);
        sleep(Duration::from_secs(5)).await;
        let (before, start) = (servers.memory(), Instant::now());
        let mut most = before;
        let mut clients = JoinSet::new();
        for _ in 0..connections {
            clients.spawn(async move {
                match what {
                    "refused" => {
                        refusals(1).await;
                        (0, None, Vec::new())
                    }
                    "unread" => {
                        let mut io = TcpStream::connect(addr(1)).await.unwrap();
                        io.write_all(&[0x08]).await.unwrap();
                        let calls = support::calls(u32::try_from(CALLS).unwrap(), b"/x");
                        let all = io.write_all(&calls);
                        drop(timeout(Duration::from_secs(5), all).await);
                        (0, Some(io), Vec::new())
                    }
                    _ => {
                        let send = connect(1, None).await;
                        let mut calls = JoinSet::new();
                        for _ in 0..CALLS {
                            let mut send = send.clone();
                            calls.spawn(async move {
                                Stream::open(&mut send, &service("web")).await.unwrap()
                            });
                        }
                        let (mut open, mut refused) = (Vec::new(), 0);
                        while let Some(stream) = calls.join_next().await {
                            match stream.unwrap() {
                                Ok(stream) => open.push(stream),
                                Err((code, _)) => {
                                    assert_eq!(code, "14");
                                    refused += 1;
                                }
                            }
                        }
                        (refused, None, open)
                    }
                }
            });
        }
        let mut kept = Vec::new();
        while !clients.is_empty() {
            most = most.max(servers.memory());
            if let Ok(Some(done)) = timeout(Duration::from_millis(5), clients.join_next()).await {
                kept.push(done.unwrap());
            }
        }
        let took = start.elapsed();
        sleep(Duration::from_secs(1)).await;
        let after = servers.memory();
        let open: usize = kept.iter().map(|(_, _, open)| open.len()).sum();
        let refused: usize = kept.iter().map(|(refused, ..)| refused).sum();
        println!(
            "{what}, {connections} connections with {CALLS} calls at once: {before} MiB before, at most {most} MiB, {after} MiB after, {took:?}; {open} open, {refused} refused"
        );
        if what == "subscribed" {
            assert_eq!((open, refused), (8192, connections * CALLS - 8192));
        }
    }
}
