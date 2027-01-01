//! What client agents answer from what they keep, with the real program: three servers and two agents on
//! loopback while servers stop, are killed, are restored and lose each other, and an agent whose server
//! goes.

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

use std::collections::{BTreeMap, BTreeSet};
use std::hash::{BuildHasher, RandomState};
use std::io::{Read, Write};
use std::net::{Ipv4Addr, Shutdown, SocketAddr, TcpListener, TcpStream, UdpSocket};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};
use std::time::{Duration, Instant};

use agent::{Agent, BOUND, tcp_sockets, wait_until};
use hickory_proto::op::{Message, MessageType, OpCode, Query, ResponseCode};
use hickory_proto::rr::{Name, RData, RecordType};
use kiyome_xtask::fixtures::{HttpTransport, Transport as _};
use nix::sys::signal::Signal;
use serde_json::{Value, json};

/// How long one server and one agent have no way to the others.
const CUT: Duration = Duration::from_secs(90);
/// After how long at most an agent knows that its server is silent or has no leader, whatever feeds the
/// view: the next look is up to 30 s away and has 10 s for its answer (ruling M12-Q25), and 5 s for a busy
/// machine.
const UNAWARE: Duration = Duration::from_secs(45);
/// By how much an `Age` may be above the time since all was well: an agent may count from its last look at
/// the server, which is up to 30 s old, and a busy machine takes its time.
const TOO_OLD: Duration = Duration::from_secs(40);
/// What the two looks take with which a server is back, on a busy machine: one with the next change, and one
/// 5 s later. Less than that between two failures does not count (ruling M12-Q25).
const LOOKS: Duration = Duration::from_secs(15);
/// How long after a cut a server that was cut off may still count from the start of it: an agent that goes to it has
/// not looked at it again. Too high an `Age` is the safe side (ruling M12-Q25).
const DISTRUSTED: Duration = UNAWARE.saturating_add(LOOKS);
/// How long an agent has an `Age` that draws a server anew and gets one that is silent: 10 s for the look at it,
/// 5 s until the next one is sure (ruling M12-Q25), and 10 s for a busy machine.
const DRAWN: Duration = Duration::from_secs(25);
/// How long a reader with an index may be without an answer: an election, and a wait that ends at a server
/// that is gone. In a cut it is that much longer at the agent that is cut off.
const SPEECHLESS: Duration = Duration::from_secs(90);
/// How long the agent may take for the last state once all is well again. After a cut it has tried for so
/// long that its pauses are up to 2 min (ruling M12-Q14).
const LATE: Duration = Duration::from_secs(150);

/// splitmix64
struct Random(u64);

impl Random {
    fn below(&mut self, n: usize) -> usize {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let z = (self.0 ^ (self.0 >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        let z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        usize::try_from((z ^ (z >> 31)) % u64::try_from(n).unwrap()).unwrap()
    }
}

struct Answer {
    status: u16,
    headers: BTreeMap<String, String>,
    body: Vec<u8>,
}

impl Answer {
    fn header(&self, name: &str) -> &str {
        self.headers.get(name).map_or("", String::as_str)
    }

    fn index(&self) -> u64 {
        self.header("x-consul-index").parse().unwrap()
    }

    /// The ports of the instances of a `health/service`.
    fn ports(&self) -> Vec<u64> {
        let all: Value = serde_json::from_slice(&self.body).unwrap();
        let all = all.as_array().unwrap().iter();
        let mut ports: Vec<_> = all
            .map(|e| e["Service"]["Port"].as_u64().unwrap())
            .collect();
        ports.sort_unstable();
        ports
    }

    fn cached(&self) -> (&str, &str, &str) {
        let backend = self.header("x-consul-query-backend");
        (self.header("x-cache"), self.header("age"), backend)
    }
}

/// Nothing from an agent that is gone, or that says nothing for 30 s.
fn send(addr: &str, method: &str, path: &str, body: &[u8]) -> Option<Answer> {
    let url = format!("http://{addr}{path}");
    let body = (!body.is_empty()).then_some(body);
    let answer = HttpTransport::default().send(method, &url, &BTreeMap::new(), body);
    let answer = answer.ok()?;
    let headers = answer.headers.into_iter();
    Some(Answer {
        status: answer.status,
        headers: headers.map(|(k, v)| (k.to_lowercase(), v)).collect(),
        body: answer.body,
    })
}

/// A 200.
fn get(addr: &str, path: &str) -> Option<Answer> {
    send(addr, "GET", path, b"").filter(|a| a.status == 200)
}

/// The instance `id` of `web` with this port, past the agents.
fn register(addr: &str, id: &str, tags: &[&str], port: u64) -> bool {
    let service = json!({"ID": id, "Service": "web", "Port": port, "Tags": tags});
    let node = json!({"Node": "n", "Address": "192.0.2.1", "Service": service});
    let node = node.to_string();
    send(addr, "PUT", "/v1/catalog/register", node.as_bytes()).is_some_and(|a| a.status == 200)
}

/// The code of the answer of the DNS at `addr`, and the ports of its SRV records; nothing if none comes in
/// 20 s.
fn dns(addr: &str, name: &str) -> Option<(ResponseCode, Vec<u64>)> {
    let mut query = Message::new(1, MessageType::Query, OpCode::Query);
    let name = Name::from_ascii(name).unwrap();
    query.add_query(Query::query(name, RecordType::SRV));
    let io = UdpSocket::bind("127.0.0.1:0").unwrap();
    io.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
    io.send_to(&query.to_vec().unwrap(), addr).unwrap();
    let mut buf = [0; 4096];
    let len = io.recv(&mut buf).ok()?;
    let reply = Message::from_vec(&buf[..len]).unwrap();
    let ports = reply.answers.iter().filter_map(|r| match &r.data {
        RData::SRV(srv) => Some(u64::from(srv.port)),
        _ => None,
    });
    let mut ports: Vec<_> = ports.collect();
    ports.sort_unstable();
    Some((reply.metadata.response_code, ports))
}

fn lock<T>(of: &Mutex<T>) -> MutexGuard<'_, T> {
    of.lock().unwrap()
}

/// The ways to the RPC ports of the servers, each of which goes through a proxy. Gossip has its own.
#[derive(Default)]
struct Ways {
    /// The process of each agent.
    pids: BTreeMap<String, u32>,
    /// Who has no way to the others, but to each other.
    apart: BTreeSet<String>,
    /// How many connections for subscriptions there are at each server.
    streams: BTreeMap<String, usize>,
}

/// A connection through a proxy.
struct Way {
    peer: SocketAddr,
    /// Where it came in.
    port: u16,
    server: String,
    /// Who made it, once somebody asked.
    from: OnceLock<Option<String>>,
}

impl Way {
    /// Holds what is carried while there is no way, as a network does. Who made the connection takes long
    /// to find, so it is only asked while somebody is apart; nothing if nobody has it.
    fn pass(&self, ways: &Mutex<Ways>) -> Option<()> {
        while !lock(ways).apart.is_empty() {
            let from = self.from.get_or_init(|| whose(ways, self.peer, self.port));
            let (from, ways) = (from.as_ref()?, lock(ways));
            if ways.apart.contains(from) == ways.apart.contains(&self.server) {
                break;
            }
            drop(ways);
            std::thread::sleep(Duration::from_millis(20));
        }
        Some(())
    }
}

/// Whose end of a connection `peer` is, which goes to the port `to` (`proc(5)`, Linux).
fn whose(ways: &Mutex<Ways>, peer: SocketAddr, to: u16) -> Option<String> {
    // Not with the lock: this takes a while, and all that is carried waits for it.
    let pids = lock(ways).pids.clone();
    let (from, to) = (format!(":{:04X}", peer.port()), format!(":{to:04X}"));
    // A socket can be missing in the table while others come and go.
    let own = (0..20).find_map(|_| {
        let mut all = tcp_sockets().into_iter();
        all.find(|s| s[1].ends_with(&from) && s[2].ends_with(&to))
    })?;
    let own = format!("socket:[{}]", own[9]);
    let has = |pid: u32| {
        let fds = std::fs::read_dir(format!("/proc/{pid}/fd")).into_iter();
        let mut links = fds
            .flatten()
            .flatten()
            .map(|fd| std::fs::read_link(fd.path()));
        links.any(|l| l.is_ok_and(|l| l.as_os_str() == &*own))
    };
    pids.into_iter()
        .find(|(_, pid)| has(*pid))
        .map(|(name, _)| name)
}

/// Gives what comes at `from` to `to`.
fn carry(mut from: TcpStream, mut to: TcpStream, ways: &Mutex<Ways>, way: &Way) {
    let mut buf = vec![0; 64 << 10];
    loop {
        let n = from.read(&mut buf).unwrap_or_default();
        if way.pass(ways).is_none() || n == 0 || to.write_all(&buf[..n]).is_err() {
            let _ = to.shutdown(Shutdown::Write);
            let _ = from.shutdown(Shutdown::Read);
            return;
        }
    }
}

/// The way to the RPC port of `server`, which listens at `to`.
fn proxy(server: String, at: SocketAddr, to: SocketAddr, ways: Arc<Mutex<Ways>>) {
    let listener = TcpListener::bind(at).unwrap();
    std::thread::spawn(move || {
        for from in listener.incoming() {
            let (server, ways) = (server.clone(), Arc::clone(&ways));
            std::thread::spawn(move || {
                let from = from.ok()?;
                let way = Way {
                    peer: from.peer_addr().ok()?,
                    port: at.port(),
                    server,
                    from: OnceLock::new(),
                };
                way.pass(&ways)?;
                // To one that is gone the connection ends here.
                let to = TcpStream::connect(to).ok()?;
                let back = (to.try_clone().ok()?, from.try_clone().ok()?);
                // Else the last of several small messages waits for the answer to the first.
                to.set_nodelay(true).ok()?;
                from.set_nodelay(true).ok()?;
                let mut kind = [0];
                from.peek(&mut kind).ok()?;
                let streams = usize::from(kind == [0x08]);
                let count = |change: fn(usize, usize) -> usize| {
                    let mut ways = lock(&ways);
                    let all = ways.streams.entry(way.server.clone()).or_default();
                    *all = change(*all, streams);
                };
                count(|all, n| all + n);
                std::thread::scope(|s| {
                    s.spawn(|| carry(back.0, back.1, &ways, &way));
                    carry(from, to, &ways, &way);
                });
                count(|all, n| all - n);
                Some(())
            });
        }
    });
}

/// What the servers were told, in this order.
#[derive(Default)]
struct Writes {
    /// Whoever writes has it, with the number of writes.
    turn: Mutex<u64>,
    /// The port, and when it was answered if it was.
    all: Mutex<Vec<(u64, Option<Instant>)>>,
    /// When all last had the state of then.
    well: Mutex<Option<Instant>>,
    /// When the last cut ended.
    healed: Mutex<Option<Instant>>,
}

impl Writes {
    fn write(&self, addr: &str) -> bool {
        let mut last = lock(&self.turn);
        *last += 1;
        let port = 1000 + *last % 60_000;
        lock(&self.all).push((port, None));
        let ok = register(addr, "web", &["a"], port);
        if ok {
            lock(&self.all).last_mut().unwrap().1 = Some(Instant::now());
        }
        ok
    }

    /// For how long `port` has been wrong at `at`.
    fn wrong_for(&self, port: u64, at: Instant) -> Option<Duration> {
        let all = lock(&self.all);
        let known = all.iter().rposition(|(p, _)| *p == port)?;
        let next = all[known + 1..].iter().find_map(|(_, at)| *at);
        Some(next.map_or(Duration::ZERO, |next| at.saturating_duration_since(next)))
    }
}

/// What a reader saw last, and what it must never see.
#[derive(Default)]
struct Sight {
    port: u64,
    answers: usize,
    errors: usize,
    /// How long at most an answer was wrong beyond its `Age`.
    worst: Duration,
    /// Since when there are only errors, and for how long at most there were.
    fails_since: Option<Instant>,
    speechless: Duration,
    wrong: Vec<String>,
}

/// The servers `s1` to `s3` and the client agents `c1` and so on.
struct Cluster<'a> {
    dir: &'a Path,
    first: u16,
    /// Of the addresses that the servers announce, 127.0.NET.11 and above: 1 is the proxies, 0 the servers.
    net: u8,
    ways: Arc<Mutex<Ways>>,
    agents: BTreeMap<String, Agent>,
}

impl Drop for Cluster<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            for (name, agent) in &self.agents {
                println!("==> {name}\n{}", agent.log());
            }
        }
    }
}

const SERVERS: [&str; 3] = ["s1", "s2", "s3"];
const CLIENTS: [&str; 2] = ["c1", "c2"];

impl<'a> Cluster<'a> {
    /// Its ports are `first` and above, below those that the system gives to connections: a server that
    /// comes back must find its own free.
    fn new(first: u16, clients: usize, dir: &'a Path) -> Self {
        Self::with(1, first, clients, dir)
    }

    fn with(net: u8, first: u16, clients: usize, dir: &'a Path) -> Self {
        let ways = Arc::<Mutex<Ways>>::default();
        let mut all = Self {
            dir,
            first,
            net,
            ways,
            agents: BTreeMap::new(),
        };
        for (n, name) in SERVERS.into_iter().enumerate().filter(|_| net == 1) {
            let at = |net| {
                let ip = Ipv4Addr::new(127, 0, net, 11 + u8::try_from(n).unwrap());
                SocketAddr::from((ip, all.ports(name)[0]))
            };
            proxy(name.to_owned(), at(1), at(0), Arc::clone(&all.ways));
        }
        for name in SERVERS {
            all.start(name);
        }
        for n in 1..=clients {
            all.start(&format!("c{n}"));
        }
        wait_until("a leader", BOUND, || all.leader().is_some());
        all
    }

    fn ports(&self, name: &str) -> [u16; 5] {
        let (kind, n) = name.split_at(1);
        let n = n.parse::<u16>().unwrap() - 1;
        // The clients are behind the three servers.
        let n = if kind == "c" { n + 3 } else { n };
        std::array::from_fn(|i| self.first + 5 * n + u16::try_from(i).unwrap())
    }

    fn start(&mut self, name: &str) {
        let data = self.dir.join(name);
        let mut args = vec![
            format!("-node={name}"),
            format!("-data-dir={}", data.display()),
            "-retry-interval=1s".into(),
        ];
        for (n, server) in SERVERS.iter().enumerate() {
            let (net, n, lan) = (self.net, n + 11, self.ports(server)[1]);
            if *server == name {
                args.extend([
                    format!("-bind=127.0.0.{n}"),
                    format!("-advertise=127.0.{net}.{n}"),
                    format!("-serf-lan-bind=127.0.{net}.{n}"),
                    "-server".into(),
                    "-bootstrap-expect=3".into(),
                    // The proxies take their time while there is a cut, and all that they held then comes
                    // from one address.
                    "-hcl=performance { raft_multiplier = 3 }".into(),
                    "-hcl=limits { rpc_max_conns_per_client = 1000 }".into(),
                ]);
            } else {
                args.push(format!("-retry-join=127.0.{net}.{n}:{lan}"));
            }
        }
        if name.starts_with('c') {
            args.push("-hcl=dns_config { use_cache = true }".into());
        }
        let args: Vec<_> = args.iter().map(String::as_str).collect();
        let mut agent = Agent::spawn(self.ports(name), &args, self.dir);
        lock(&self.ways).pids.insert(name.into(), agent.child.id());
        wait_until(name, BOUND, || {
            assert!(agent.exited().is_none(), "{name} ended: {}", agent.log());
            agent.has_started()
        });
        self.agents.insert(name.to_owned(), agent);
    }

    fn stop(&mut self, name: &str, signal: Signal) {
        let mut agent = self.agents.remove(name).unwrap();
        agent.signal(signal);
        wait_until("the end of a server", BOUND, || agent.exited().is_some());
    }

    fn http(&self, name: &str) -> String {
        format!("127.0.0.1:{}", self.ports(name)[3])
    }

    /// The servers that run and have a way to the others.
    fn servers(&self) -> Vec<&'static str> {
        let ways = lock(&self.ways);
        let all = SERVERS.into_iter();
        all.filter(|s| self.agents.contains_key(*s) && !ways.apart.contains(*s))
            .collect()
    }

    /// As [`Self::leader`], after an election that a slow machine may bring at any time.
    fn a_leader(&self) -> &'static str {
        let mut leader = None;
        wait_until("a leader", BOUND, || {
            leader = self.leader();
            leader.is_some()
        });
        leader.unwrap()
    }

    /// The one that these servers name.
    fn leader(&self) -> Option<&'static str> {
        let named = self.servers().into_iter().map(|s| {
            let answer = get(&self.http(s), "/v1/status/leader")?;
            serde_json::from_slice::<String>(&answer.body).ok()
        });
        let named: BTreeSet<_> = named.collect();
        let mut named = named.into_iter();
        let (Some(Some(addr)), None) = (named.next(), named.next()) else {
            return None;
        };
        SERVERS
            .into_iter()
            .find(|s| addr.ends_with(&format!(":{}", self.ports(s)[0])))
    }

    /// The port that the leader has now.
    fn now(&self) -> Option<u64> {
        let leader = self.leader()?;
        let path = "/v1/health/service/web?consistent";
        let ports = get(&self.http(leader), path)?.ports();
        ports.first().copied()
    }

    /// Until all servers name one leader and have the state of now.
    fn settle(&self) {
        wait_until("all servers to have the last state", BOUND, || {
            let Some(now) = self.now() else {
                return false;
            };
            self.servers().iter().all(|s| {
                let own = get(&self.http(s), "/v1/health/service/web?stale");
                own.is_some_and(|own| own.ports() == [now])
            })
        });
    }
}

/// Who reads: the path at `http`, or nothing for the DNS.
struct Reader {
    name: String,
    http: String,
    dns: String,
    path: Option<&'static str>,
    sight: Mutex<Sight>,
}

impl Reader {
    /// Reads until `stop`. Between two reads that do not wait, 100 ms.
    fn run(&self, writes: &Writes, stop: &AtomicBool) {
        let mut index = 0;
        while !stop.load(Ordering::Relaxed) {
            let Some(path) = self.path else {
                let answer = dns(&self.dns, "web.service.consul.");
                let (code, ports) = answer.map_or((None, Vec::new()), |(c, p)| (Some(c), p));
                let is_right = code == Some(ResponseCode::NoError);
                self.saw(&ports, is_right, &format!("{code:?}"));
                std::thread::sleep(Duration::from_millis(100));
                continue;
            };
            let waits = path.contains("index=");
            let start = Instant::now();
            let of_it = if waits {
                format!("{path}{index}&wait=10s")
            } else {
                path.to_owned()
            };
            let Some(answer) = get(&self.http, &of_it) else {
                let mut sight = lock(&self.sight);
                sight.errors += 1;
                let since = *sight.fails_since.get_or_insert(start);
                sight.speechless = sight.speechless.max(since.elapsed());
                drop(sight);
                std::thread::sleep(Duration::from_millis(200));
                continue;
            };
            lock(&self.sight).fails_since = None;
            let ports = answer.ports();
            let age = Duration::from_secs(answer.header("age").parse().unwrap_or_default());
            let well = lock(&writes.well).unwrap();
            let healed = *lock(&writes.healed);
            let is_distrusted = healed.is_some_and(|at| at.elapsed() < DISTRUSTED);
            if age > well.elapsed() + TOO_OLD && !is_distrusted {
                let text = format!("Age {age:?}, {:?} after all was well", well.elapsed());
                lock(&self.sight).wrong.push(text);
            }
            self.saw(&ports, true, &format!("{:?}", answer.headers));
            if waits {
                // As every watcher does (http-api.md §3.4).
                index = if answer.index() < index {
                    0
                } else {
                    answer.index()
                };
                continue;
            }
            if let Some(port) = ports.first()
                && let Some(wrong) = writes.wrong_for(*port, start)
            {
                let more = wrong.saturating_sub(age);
                let mut sight = lock(&self.sight);
                sight.worst = sight.worst.max(more);
                if more > UNAWARE {
                    let text = format!("port {port} is wrong since {wrong:?}, with Age {age:?}");
                    sight.wrong.push(text);
                }
            }
            std::thread::sleep(Duration::from_millis(100));
        }
    }

    fn saw(&self, ports: &[u64], is_right: bool, how: &str) {
        let mut sight = lock(&self.sight);
        sight.answers += 1;
        match ports {
            [port] if is_right => sight.port = *port,
            _ => sight.wrong.push(format!("{ports:?}, {how}")),
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum Event {
    /// One server after the other is stopped and comes back.
    Rolling,
    /// The leader is killed and comes back.
    Killed,
    /// The state goes back to an earlier one.
    Restored,
    /// One server and the agent `c2` have no way to the other two.
    Cut,
}

fn happens(event: Event, all: &mut Cluster<'_>, writes: &Writes, random: &mut Random) {
    match event {
        Event::Rolling => {
            for name in SERVERS {
                all.stop(name, Signal::SIGTERM);
                all.start(name);
                all.settle();
            }
        }
        Event::Killed => {
            let leader = all.a_leader();
            all.stop(leader, Signal::SIGKILL);
            wait_until("another leader", BOUND, || all.leader().is_some());
            all.start(leader);
        }
        Event::Restored => {
            let at = all.http(all.a_leader());
            let turn = lock(&writes.turn);
            let saved = get(&at, "/v1/snapshot").unwrap().body;
            let then = all.now().unwrap();
            drop(turn);
            std::thread::sleep(Duration::from_secs(1));
            let _turn = lock(&writes.turn);
            let restored = send(&at, "PUT", "/v1/snapshot", &saved).unwrap();
            assert_eq!(restored.status, 200);
            lock(&writes.all).push((then, Some(Instant::now())));
        }
        Event::Cut => {
            let server = SERVERS[random.below(3)];
            println!("  {server} and c2 are cut off");
            lock(&all.ways).apart = [server.into(), "c2".into()].into();
            std::thread::sleep(CUT);
            let cached = |agent: &str| {
                let answer = get(&all.http(agent), "/v1/health/service/web?cached").unwrap();
                let age = answer.header("age").parse::<u64>().unwrap_or_default();
                (answer.ports(), age, answer.cached().2 == "streaming")
            };
            let (old, age, streams) = cached("c2");
            assert!(
                age > 0 || !streams,
                "c2 is cut off and shows {old:?} with Age 0"
            );
            // It can have drawn the server that is cut off a moment ago.
            let start = Instant::now();
            wait_until("c1, which is not cut off, to have Age 0", DRAWN, || {
                cached("c1").1 == 0
            });
            println!("  c1 has Age 0 after {:?}", start.elapsed());
            lock(&all.ways).apart.clear();
            *lock(&writes.healed) = Some(Instant::now());
        }
    }
}

/// Nobody missed the last state or saw a wrong one.
fn all_see_it(all: &Cluster<'_>, writes: &Writes, readers: &[Reader], event: Event, what: &str) {
    let nobody_writes = lock(&writes.turn);
    all.settle();
    let (now, start) = (all.now().unwrap(), Instant::now());
    let late = || readers.iter().filter(|r| lock(&r.sight).port != now);
    while late().next().is_some() && start.elapsed() < LATE {
        std::thread::sleep(Duration::from_millis(5));
    }
    println!("  all have the last state after {:?}", start.elapsed());
    for reader in readers {
        // Who waits says nothing until the next change.
        let next = Sight {
            port: now,
            ..Sight::default()
        };
        let sight = std::mem::replace(&mut *lock(&reader.sight), next);
        println!(
            "  {}: {} answers, {} errors, for up to {:?}; {:?} wrong beyond its Age",
            reader.name, sight.answers, sight.errors, sight.speechless, sight.worst
        );
        let (name, wrong) = (&reader.name, sight.wrong);
        assert!(wrong.is_empty(), "{what}: {name}: {wrong:#?}");
        assert_eq!(sight.port, now, "{what}: {name} missed the last state");
        // What is kept answers all the time.
        let most = match (reader.path, event) {
            (Some(path), _) if path.ends_with("?cached") => Duration::ZERO,
            (_, Event::Cut) if name.starts_with("c2") => CUT + SPEECHLESS,
            _ => SPEECHLESS,
        };
        let without = sight.speechless;
        assert!(
            without <= most,
            "{what}: {name} had only errors for {without:?}"
        );
    }
    drop(nobody_writes);
    wait_until("all agents to be in contact", LOOKS, || {
        CLIENTS.iter().all(|client| {
            let answer = get(&all.http(client), "/v1/health/service/web?cached");
            answer.is_some_and(|answer| answer.header("age") == "0")
        })
    });
    *lock(&writes.well) = Some(Instant::now());
}

/// `UNSU_SEED` gives the seed of a round that failed; the times on the machine differ.
fn rounds(rounds: usize, first: u16) {
    let seed = std::env::var("UNSU_SEED").map(|s| s.parse().unwrap());
    let seed = seed.unwrap_or_else(|_| RandomState::new().hash_one(0));
    let mut random = Random(seed);
    println!("seed {seed}");
    // Each once, in any order. Then a cut is one of ten, as it takes the longest.
    let mut events = vec![Event::Rolling, Event::Killed, Event::Restored, Event::Cut];
    for i in (1..events.len()).rev() {
        events.swap(i, random.below(i + 1));
    }
    while events.len() < rounds {
        events.push(match random.below(10) {
            0 => Event::Cut,
            1..4 => Event::Rolling,
            4..7 => Event::Killed,
            _ => Event::Restored,
        });
    }

    let dir = tempfile::tempdir().unwrap();
    let mut all = Cluster::new(first, CLIENTS.len(), dir.path());
    let (writes, stop) = (Writes::default(), AtomicBool::new(false));
    wait_until("the first write", BOUND, || writes.write(&all.http("s1")));
    all.settle();
    *lock(&writes.well) = Some(Instant::now());
    let readers: Vec<_> = CLIENTS
        .into_iter()
        .flat_map(|agent| {
            let paths = [
                Some("/v1/health/service/web?index="),
                Some("/v1/health/service/web?cached&index="),
                Some("/v1/health/service/web?cached"),
                None,
            ];
            let (http, port) = (all.http(agent), all.ports(agent)[4]);
            paths.map(|path| Reader {
                name: format!("{agent} {}", path.unwrap_or("DNS")),
                http: http.clone(),
                dns: format!("127.0.0.1:{port}"),
                path,
                sight: Mutex::default(),
            })
        })
        .collect();
    for client in CLIENTS {
        // One that has just started has nothing to answer from when it is cut off.
        wait_until("the agent to have a view", BOUND, || {
            let answer = get(&all.http(client), "/v1/health/service/web?cached");
            answer.is_some_and(|a| a.cached().0 == "HIT")
        });
    }
    let (ways, at) = (Arc::clone(&all.ways), SERVERS.map(|s| (s, all.http(s))));
    std::thread::scope(|scope| {
        for reader in &readers {
            scope.spawn(|| reader.run(&writes, &stop));
        }
        scope.spawn(|| {
            // One that is gone refuses at once.
            for (server, at) in at.iter().cycle() {
                if stop.load(Ordering::Relaxed) {
                    break;
                }
                if !lock(&ways).apart.contains(*server) {
                    writes.write(at);
                }
                std::thread::sleep(Duration::from_millis(200));
            }
        });
        let done = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            for (round, event) in events.iter().enumerate() {
                let what = format!("seed {seed}, round {round}, {event:?}");
                println!("{what}");
                happens(*event, &mut all, &writes, &mut random);
                all_see_it(&all, &writes, &readers, *event, &what);
            }
        }));
        stop.store(true, Ordering::Relaxed);
        if let Err(e) = done {
            std::panic::resume_unwind(e);
        }
    });
}

// req: CACHE-001, CACHE-002, BQ-4
#[test]
fn no_reader_misses_the_last_state() {
    rounds(10, 21_000);
}

// req: CACHE-001, CACHE-002, BQ-4
#[test]
#[ignore = "takes more than an hour: the job `cache-rounds` of the nightly run"]
fn no_reader_misses_the_last_state_in_two_hundred_rounds() {
    rounds(200, 21_200);
}

// req: CACHE-001, CACHE-002, DNS-001
#[test]
fn an_agent_answers_from_what_it_keeps() {
    let dir = tempfile::tempdir().unwrap();
    let mut server = Agent::start(&["-dev"], dir.path());
    let join = format!("-retry-join=127.0.0.1:{}", server.ports[1]);
    let data = format!("-data-dir={}", dir.path().join("c1").display());
    let use_cache = "-hcl=dns_config { use_cache = true }";
    let args = ["-node=c1", "-retry-interval=1s", &join, &data, use_cache];
    let agent = Agent::start(&args, dir.path());
    let (s, c, name) = (server.http_addr(), agent.http_addr(), agent.dns_addr());
    wait_until("a write", BOUND, || register(&s, "web-1", &["a"], 80));
    let path = "/v1/health/service/web";
    wait_until("the server at the agent", BOUND, || get(&c, path).is_some());

    let cached = || get(&c, &format!("{path}?cached")).unwrap();
    let first = cached();
    assert_eq!(first.cached(), ("MISS", "", "streaming"));
    assert_eq!(first.ports(), [80]);
    assert_eq!(cached().cached(), ("HIT", "0", "streaming"));
    let wait = |index| get(&c, &format!("{path}?index={index}&wait=60s")).unwrap();
    let now = wait(1);
    assert_eq!(
        (now.cached(), now.ports()),
        (("", "", "streaming"), vec![80])
    );
    let (woken, took) = std::thread::scope(|scope| {
        let waits = scope.spawn(|| (wait(now.index()), Instant::now()));
        std::thread::sleep(Duration::from_secs(1));
        let start = Instant::now();
        assert!(register(&s, "web-2", &["b"], 81));
        let (woken, at) = waits.join().unwrap();
        (woken, at - start)
    });
    assert_eq!(woken.ports(), [80, 81]);
    assert!(took < Duration::from_secs(5), "{took:?}");

    let (yes, no) = (ResponseCode::NoError, ResponseCode::NXDomain);
    let all = || dns(&name, "web.service.consul.");
    assert_eq!(all(), Some((yes, vec![80, 81])));
    assert_eq!(dns(&name, "b.web.service.consul."), Some((yes, vec![81])));
    assert_eq!(dns(&name, "nope.service.consul."), Some((no, vec![])));

    let killed = Instant::now();
    server.signal(Signal::SIGKILL);
    wait_until("the end", BOUND, || server.exited().is_some());
    wait_until("an age", BOUND, || {
        assert_eq!(all(), Some((yes, vec![80, 81])));
        let old = cached();
        assert_eq!((old.header("x-cache"), old.ports()), ("HIT", vec![80, 81]));
        let age: u64 = old.header("age").parse().unwrap();
        assert!(age <= killed.elapsed().as_secs(), "{age}");
        age >= 2
    });
    // Nobody denies it without a server.
    let fails = Some((ResponseCode::ServFail, vec![]));
    assert_eq!(dns(&name, "nope.service.consul."), fails);
}

/// The `q` of `of`, from 0 to 1.
fn quantile(of: &mut [Duration], q: f64) -> Duration {
    of.sort_unstable();
    #[allow(
        clippy::cast_precision_loss,
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss
    )]
    let at = (of.len() as f64 * q) as usize;
    of[at.min(of.len() - 1)]
}

/// MiB in memory, and the seconds of processor time so far (`proc(5)`, Linux: in hundredths).
fn used(pid: u32) -> (u64, f64) {
    let read = |file| std::fs::read_to_string(format!("/proc/{pid}/{file}")).unwrap();
    let status = read("status");
    let memory = status.lines().find(|l| l.starts_with("VmRSS")).unwrap();
    let memory: u64 = memory.split_whitespace().nth(1).unwrap().parse().unwrap();
    let stat = read("stat");
    let times = stat
        .rsplit_once(") ")
        .unwrap()
        .1
        .split(' ')
        .skip(11)
        .take(2);
    let ticks: u32 = times.map(|t| t.parse::<u32>().unwrap()).sum();
    (memory >> 10, f64::from(ticks) / 100.0)
}

fn host() -> String {
    std::fs::read_to_string("/proc/loadavg")
        .unwrap()
        .trim()
        .into()
}

/// How many times a second `clients` connections read `path`, each all the time for 10 s.
fn reads_a_second(addr: &str, path: &str, clients: usize) -> f64 {
    let request = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\n\r\n");
    let (took, start) = (Duration::from_secs(10), Instant::now());
    let count = || {
        let mut io = TcpStream::connect(addr).unwrap();
        let (mut buf, mut n) = (vec![0; 1 << 20], 0_u32);
        while start.elapsed() < took {
            io.write_all(request.as_bytes()).unwrap();
            let (mut head, mut left) = (Vec::new(), None);
            while left != Some(0) {
                let got = io.read(&mut buf).unwrap();
                assert!(got > 0);
                if let Some(left) = &mut left {
                    *left -= got;
                    continue;
                }
                head.extend_from_slice(&buf[..got]);
                let Some(end) = head.windows(4).position(|w| w == b"\r\n\r\n") else {
                    continue;
                };
                let text = String::from_utf8_lossy(&head[..end]).to_lowercase();
                assert!(text.starts_with("http/1.1 200"), "{text}");
                let (_, length) = text.split_once("content-length: ").unwrap();
                let length: usize = length.lines().next().unwrap().parse().unwrap();
                left = Some(end + 4 + length - head.len());
            }
            n += 1;
        }
        f64::from(n)
    };
    let all: f64 = std::thread::scope(|s| {
        let all: Vec<_> = (0..clients).map(|_| s.spawn(count)).collect();
        all.into_iter().map(|one| one.join().unwrap()).sum()
    });
    all / start.elapsed().as_secs_f64()
}

/// Registers `per` instances of each of `names`, several at once.
fn fill(addr: &str, names: &[String], per: usize) {
    let all: Vec<_> = names
        .iter()
        .flat_map(|name| (0..per).map(move |i| (name, i)))
        .collect();
    std::thread::scope(|s| {
        for part in all.chunks(all.len().div_ceil(32)) {
            s.spawn(move || {
                // 64 operations are the most of a transaction (http-api.md §5).
                for ops in part.chunks(64) {
                    let ops = ops.iter().map(|(name, i)| {
                        let id = format!("{name}-{i}");
                        let service = json!({"ID": id, "Service": name, "Port": 80, "Tags": ["v1", "blue"],
                            "Address": format!("10.1.{}.{}", i / 250, i % 250), "Meta": {"version": "1.2.3"}});
                        json!({"Service": {"Verb": "set", "Node": format!("n{}", i % 100), "Service": service}})
                    });
                    let ops = Value::from(ops.collect::<Vec<_>>()).to_string();
                    wait_until("a write", BOUND, || {
                        send(addr, "PUT", "/v1/txn", ops.as_bytes()).is_some_and(|a| a.status == 200)
                    });
                }
            });
        }
    });
}

/// The time from the begin of a write to a woken reader at `c1`, for `each` changes of each of `names`
/// every second, over 30 s: the middle, the 99th of 100 and the longest.
fn wakes(all: &Cluster<'_>, names: &[String], each: u32) -> String {
    let (agent, server) = (all.http("c1"), all.http(all.leader().unwrap()));
    let took = Mutex::new(Vec::new());
    std::thread::scope(|s| {
        for (n, name) in names.iter().enumerate() {
            let (agent, server, took) = (&agent, &server, &took);
            s.spawn(move || {
                let every = Duration::from_secs(1) / each;
                std::thread::sleep(
                    every * u32::try_from(n).unwrap() / u32::try_from(names.len()).unwrap(),
                );
                // A tag of its own, so that each answer is of one instance.
                let path = format!("/v1/health/service/{name}?tag=w");
                let node = |port| {
                    json!({"Node": "w", "Address": "192.0.2.1",
                        "Service": {"ID": format!("{name}-w"), "Service": name, "Tags": ["w"], "Port": port}})
                    .to_string()
                };
                let put = |port: u32| {
                    let node = node(port);
                    let done = send(server, "PUT", "/v1/catalog/register", node.as_bytes());
                    let done = done.unwrap();
                    let text = String::from_utf8_lossy(&done.body);
                    assert_eq!(done.status, 200, "{text}");
                };
                put(1001);
                // From the view: a hundred that ask the leader all the time leave it no time to write.
                wait_until("the first", BOUND, || {
                    get(agent, &format!("{path}&cached")).is_some_and(|a| a.ports() == [1001])
                });
                let mut index = get(agent, &format!("{path}&index=1")).unwrap().index();
                for i in 0..30 * each {
                    let port = 1002 + i;
                    std::thread::sleep(every);
                    std::thread::scope(|s| {
                        let waits = s.spawn(|| {
                            // Another change of the service can be before it.
                            loop {
                                let seen =
                                    get(agent, &format!("{path}&index={index}&wait=60s")).unwrap();
                                index = seen.index();
                                if seen.ports() == [u64::from(port)] {
                                    return Instant::now();
                                }
                            }
                        });
                        // Until the reader waits.
                        std::thread::sleep(Duration::from_millis(20));
                        let start = Instant::now();
                        put(port);
                        let woken = waits.join().unwrap();
                        lock(took).push(woken - start);
                    });
                }
            });
        }
    });
    let mut took = took.into_inner().unwrap();
    let (mid, most) = (quantile(&mut took, 0.5), quantile(&mut took, 0.99));
    format!(
        "{} writes: {mid:?}, 99 %: {most:?}, longest {:?}",
        took.len(),
        quantile(&mut took, 1.0)
    )
}

// req: CACHE-001, CACHE-002
#[test]
#[ignore = "a measurement, for the release build: docs/operating.md"]
fn what_the_views_of_an_agent_cost() {
    let dir = tempfile::tempdir().unwrap();
    // Without the proxies, which take their time.
    let mut all = Cluster::with(0, 21_400, 1, dir.path());
    let (server, agent) = (all.http(all.leader().unwrap()), all.http("c1"));
    let pid = all.agents["c1"].child.id();
    println!(
        "one worker thread for each agent; load of the host {}",
        host()
    );
    for i in 0..100 {
        let node = json!({"Node": format!("n{i}"), "Address": "192.0.2.1"}).to_string();
        send(&server, "PUT", "/v1/catalog/register", node.as_bytes()).unwrap();
    }
    let small: Vec<_> = (0..2047).map(|i| format!("s{i}")).collect();
    let big = ["big".to_owned()];
    fill(&server, &small, 5);
    fill(&server, &big, 10_000);
    println!("without a view: {} MiB", used(pid).0);
    let start = Instant::now();
    for name in small.iter().chain(&big) {
        let path = format!("/v1/health/service/{name}?cached");
        wait_until(name, BOUND, || get(&agent, &path).is_some());
    }
    println!(
        "2048 views after {:?}: {} MiB",
        start.elapsed(),
        used(pid).0
    );
    for name in small.iter().chain(&big) {
        let path = format!("/v1/health/service/{name}?cached");
        assert_eq!(
            get(&agent, &path).unwrap().header("x-cache"),
            "HIT",
            "{name}"
        );
    }
    let share = |what: &str, of: &dyn Fn() -> String| {
        let (start, before) = (Instant::now(), used(pid).1);
        let said = of();
        let (memory, after) = used(pid);
        let share = (after - before) / start.elapsed().as_secs_f64() * 100.0;
        println!(
            "{what}: {share:.1} % of a core, {memory} MiB; {said}; load of the host {}",
            host()
        );
    };
    for _ in 0..2 {
        share("no change", &|| {
            std::thread::sleep(Duration::from_secs(30));
            String::new()
        });
        share("100 changes a second, 100 readers", &|| {
            wakes(&all, &small[..100], 1)
        });
        share("one change a second of the large one", &|| {
            wakes(&all, &big, 1)
        });
        for (path, clients) in [
            ("s1?cached", 32),
            ("s1?stale", 32),
            ("s1", 32),
            ("big?cached", 8),
            ("big?stale", 8),
            ("big?cached&filter=Service.Port==1", 8),
            ("big?stale&filter=Service.Port==1", 8),
        ] {
            share(path, &|| {
                let of = format!("/v1/health/service/{path}");
                format!("{:.0} reads a second", reads_a_second(&agent, &of, clients))
            });
        }
    }
    all.stop("c1", Signal::SIGTERM);
}

// req: CACHE-002
#[test]
#[ignore = "a measurement, for the release build: docs/operating.md"]
fn where_subscriptions_are_after_a_rolling_restart() {
    let dir = tempfile::tempdir().unwrap();
    let mut all = Cluster::new(21_600, 30, dir.path());
    wait_until("a write", BOUND, || {
        register(&all.http("s1"), "web", &[], 80)
    });
    for n in 1..=30 {
        let path = "/v1/health/service/web?cached";
        wait_until("a view", BOUND, || {
            get(&all.http(&format!("c{n}")), path).is_some_and(|a| a.cached().0 == "HIT")
        });
    }
    let say = |all: &Cluster<'_>, what: &str| println!("{what}: {:?}", lock(&all.ways).streams);
    say(&all, "connections of 30 agents");
    for round in 1..=3 {
        for name in SERVERS {
            all.stop(name, Signal::SIGTERM);
            all.start(name);
            all.settle();
            say(&all, &format!("round {round}, {name} is back"));
        }
        std::thread::sleep(Duration::from_secs(60));
        say(&all, "a minute later");
    }
}
