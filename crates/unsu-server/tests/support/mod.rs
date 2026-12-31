//! In-process clusters on turmoil (spec 08 §2, M4-Q15), after `kiyome-raft/tests/cluster.rs`.
//!
//! Hosts `s1`..`sN` each run a [`Server`] on [`TurmoilNet`] (M4c-Q32) with a real redb log in
//! its own temporary data directory, its own `FakeClock` (offset per host) and `SeqIdGen`. The
//! simulation has a fixed link latency of one tick.

#![allow(
    dead_code,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // each test crate uses a different part

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::future::poll_fn;
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use kiyome_codec::Options;
use kiyome_core::{Env, IdGen, Rng as _};
use kiyome_gossip::TurmoilTransport;
use kiyome_raft::openraft::raft::InstallSnapshotRequest;
use kiyome_raft::openraft::{
    BasicNode, CommittedLeaderId, LogId, Membership, SnapshotMeta, StoredMembership, Vote,
};
use kiyome_rpc::rustls::client::WantsClientCert;
use kiyome_rpc::rustls::pki_types::{CertificateDer, PrivateKeyDer};
use kiyome_rpc::rustls::{ClientConfig, ConfigBuilder, RootCertStore};
use kiyome_rpc::{
    CallError, Net, Pool, PoolConfig, Preamble, RequestHeader, ResponseHeader, TurmoilNet,
    ValueReader,
};
use kiyome_testkit::{FakeClock, SeededRng, SeqIdGen};
use rcgen::{BasicConstraints, CertificateParams, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair};
use serde::Serialize;
use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _, ReadBuf};
use tokio_util::compat::{FuturesAsyncReadCompatExt as _, TokioAsyncReadCompatExt as _};
use unsu_config::{Config, Source, Sources, load};
use unsu_server::raft::{Committed, TypeConfig};
use unsu_server::{Bootstrap, GossipSockets, NodeOptions, Server, ServerNode, ServerOptions};
use unsu_structs::{
    Coordinate, CoordinateCoordinate, DirEntry, KVSRequest, RegisterRequest, Session,
    SessionRequest, SnapshotRequest, SnapshotResponse,
};

/// The RPC port (`rpc.md` §1: 8300 in the reference cluster).
pub const PORT: u16 = 8300;
/// One simulation step, and the fixed link latency.
pub const TICK: Duration = Duration::from_millis(1);
/// The election timeouts at `raft_multiplier` 1 (config.md §9.7; ruling M4c-Q13).
pub const ELECTION_MIN: Duration = Duration::from_secs(1);
pub const ELECTION_MAX: Duration = Duration::from_secs(2);
/// `unsu_rpc::RAFT_BYTE`.
const RAFT_BYTE: u8 = 0x55;
/// The type byte, the group ID and the frame length of a `0x55` connection (ruling M4d-Q94).
const HEAD: usize = 1 + unsu_rpc::GROUP_LEN + 4;

pub type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;

/// A simulation of `secs` seconds with a fixed latency (turmoil's default is random).
pub fn sim(secs: u64) -> turmoil::Sim<'static> {
    turmoil::Builder::new()
        .simulation_duration(Duration::from_secs(secs))
        .tick_duration(TICK)
        .min_message_latency(TICK)
        .max_message_latency(TICK)
        .rng_seed(7)
        .build()
}

/// 2026-01-01T00:00:00Z, the harness's wall time at the start of a simulation.
pub const EPOCH: i64 = 1_767_225_600;

/// A clock that follows simulated time (ruling M4d-Q29): monotonic time and `sleep` are tokio's,
/// which turmoil drives, and wall time is [`EPOCH`] plus the host's offset plus the time since
/// the simulation started, so hosts started late or restarted agree with the others. Create it
/// inside the host, so its monotonic start is the host's.
#[derive(Debug, Clone)]
pub struct SimClock {
    start: tokio::time::Instant,
    wall: jiff::Timestamp,
}

impl SimClock {
    pub fn new(offset_secs: i64) -> Self {
        Self {
            start: tokio::time::Instant::now(),
            wall: jiff::Timestamp::constant(EPOCH + offset_secs, 0),
        }
    }
}

impl kiyome_core::Clock for SimClock {
    fn now(&self) -> jiff::Timestamp {
        self.wall + turmoil::sim_elapsed().unwrap_or_else(|| self.monotonic())
    }

    fn monotonic(&self) -> Duration {
        self.start.elapsed()
    }

    fn sleep(&self, d: Duration) -> kiyome_core::Sleep {
        Box::pin(tokio::time::sleep(d))
    }
}

/// Host `i`'s `Env` on a [`SimClock`] without offset, a `SeededRng` of `i` and a `SeqIdGen`.
pub fn env(i: usize) -> Env {
    Env::new(
        Arc::new(SimClock::new(0)),
        Arc::new(SeededRng::new(i as u64)),
        Arc::new(SeqIdGen::default()),
    )
}

pub fn host(i: usize) -> String {
    format!("s{i}")
}

pub fn addr(i: usize) -> String {
    format!("s{i}:{PORT}")
}

/// Host `i`'s RPC address by its simulated IP, as [`Opts::ip_addrs`] advertises it.
pub fn ip_addr(i: usize) -> String {
    format!("{}:{PORT}", turmoil::lookup(host(i)))
}

/// The node ID of host `i` of `n`: `n + 1 - i`, so ascending node ID is not the host order.
pub fn node_id(i: usize, n: usize) -> u128 {
    0x0000_0000_0000_4000_8000_0000_0000_0000 | (n + 1 - i) as u128
}

/// The config of a server with data in `dir`: `raft_multiplier` 1 (unless `performance` sets
/// it) plus `performance` lines in its block, then `extra`; `bind_addr` 192.0.2.1 unless
/// `extra` sets one (M4c-Q50 refuses the unspecified default; the harness sets `rpc_addr`
/// itself).
pub fn config(dir: &Path, performance: &str, extra: &str) -> Arc<Config> {
    let bind = if extra.contains("bind_addr") {
        ""
    } else {
        "bind_addr = \"192.0.2.1\"\n"
    };
    let multiplier = if performance.contains("raft_multiplier") {
        ""
    } else {
        "  raft_multiplier = 1\n"
    };
    let hcl = format!(
        "data_dir = \"{}\"\n{bind}performance {{\n{multiplier}{performance}\n}}\n{extra}",
        dir.display()
    );
    let mut s = Sources::default();
    s.sources.push(Source::Hcl(hcl));
    s.flags.server = Some(true);
    Arc::new(load(&s).unwrap().config)
}

/// The sizes of the Raft frames a host received, in order.
pub type Frames = Arc<Mutex<Vec<u32>>>;

/// The peer IP and first byte of each connection a host accepted, in order.
pub type Accepted = Arc<Mutex<Vec<(IpAddr, u8)>>>;

/// [`TurmoilNet`] whose accepted connections record the length of a `0x55` request frame
/// (the 16 bytes of the group ID, then `kiyome_raft::network`: one big-endian `u32` length and
/// the frame; one per connection),
/// and their peer IP and first byte.
#[derive(Clone, Default)]
pub struct TapNet(Option<(Frames, Accepted)>, Dials);

/// What is wrong with the connections that a host dials.
#[derive(Default)]
pub struct Dialled {
    /// The address whose dials fail, and after how long.
    pub fails: Option<(String, Duration)>,
    /// How many did.
    pub failed: usize,
    /// The next answer to arrive is lost, and its connection with it, a second later.
    pub breaks: bool,
}

pub type Dials = Arc<Mutex<Dialled>>;

impl Net for TapNet {
    type Stream = Tap;
    type Listener = turmoil::net::TcpListener;

    async fn accept(&self, l: &Self::Listener) -> io::Result<(Tap, SocketAddr)> {
        let (io, peer) = TurmoilNet.accept(l).await?;
        let taps = self.0.clone().map(|(f, a)| (f, a, peer.ip()));
        Ok((Tap::new(io, taps, None), peer))
    }

    async fn connect(&self, addr: &str) -> io::Result<Tap> {
        let fails = {
            let mut dials = self.1.lock().unwrap();
            let fails = dials.fails.clone().filter(|(to, _)| to == addr);
            dials.failed += usize::from(fails.is_some());
            fails
        };
        if let Some((_, after)) = fails {
            tokio::time::sleep(after).await;
            return Err(io::ErrorKind::ConnectionRefused.into());
        }
        let io = TurmoilNet.connect(addr).await?;
        Ok(Tap::new(io, None, Some(self.1.clone())))
    }
}

pub struct Tap {
    io: turmoil::net::TcpStream,
    taps: Option<(Frames, Accepted, IpAddr)>,
    head: Vec<u8>,
    dials: Option<Dials>,
    broken: Option<Pin<Box<tokio::time::Sleep>>>,
}

impl Tap {
    fn new(
        io: turmoil::net::TcpStream,
        taps: Option<(Frames, Accepted, IpAddr)>,
        dials: Option<Dials>,
    ) -> Self {
        Self {
            io,
            taps,
            head: Vec::new(),
            dials,
            broken: None,
        }
    }
}

impl AsyncRead for Tap {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let before = buf.filled().len();
        if let Some(broken) = &mut self.broken {
            let broken = broken.as_mut().poll(cx);
            return broken.map(|()| Err(io::ErrorKind::ConnectionReset.into()));
        }
        let r = Pin::new(&mut self.io).poll_read(cx, buf);
        let dials = self.dials.as_ref().filter(|_| r.is_ready());
        if dials.is_some_and(|d| std::mem::take(&mut d.lock().unwrap().breaks)) {
            buf.set_filled(before);
            self.broken = Some(Box::pin(tokio::time::sleep(Duration::from_secs(1))));
            return self.poll_read(cx, buf);
        }
        if self.taps.is_some() && self.head.len() < HEAD {
            let new = &buf.filled()[before..];
            let take = new.len().min(HEAD - self.head.len());
            let first = self.head.is_empty() && take > 0;
            self.head.extend_from_slice(&new[..take]);
            let (frames, accepted, ip) = self.taps.as_ref().unwrap();
            if first {
                accepted.lock().unwrap().push((*ip, self.head[0]));
            }
            if self.head.len() == HEAD && self.head[0] == RAFT_BYTE {
                let len = u32::from_be_bytes(self.head[HEAD - 4..].try_into().unwrap());
                frames.lock().unwrap().push(len);
            }
        }
        r
    }
}

impl AsyncWrite for Tap {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.io).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
}

/// How a cluster is set up.
#[derive(Clone, Default)]
pub struct Opts {
    /// Lines inside the `performance` block.
    pub performance: String,
    /// Further top-level HCL.
    pub hcl: String,
    /// Overrides `ServerOptions::propose_timeout`.
    pub propose_timeout: Option<Duration>,
    /// Each host's clock offset from 2026-01-01T00:00:00Z, in seconds; 0 when missing.
    pub offsets: Vec<i64>,
    /// One host without `bootstrap = true` (`Bootstrap::None`).
    pub no_bootstrap: bool,
    /// Each host's `IdGen`; `SeqIdGen` when missing.
    pub ids: Option<fn() -> Arc<dyn IdGen>>,
    /// Overrides `ServerOptions::blocking_reply_budget`.
    pub blocking_reply_budget: Option<usize>,
    /// Overrides `ServerOptions::snapshot_limits`.
    pub snapshot_limits: Option<unsu_fsm::RestoreLimits>,
    /// Overrides `RaftTimings::chunk_bytes`, for a snapshot of many chunks that is small.
    pub chunk_bytes: Option<u64>,
    /// Servers advertise [`ip_addr`] rather than [`addr`], so a peer's address names its IP.
    pub ip_addrs: bool,
    /// Overrides `ServerOptions::stream_limits`.
    pub stream_limits: Option<unsu_server::StreamLimits>,
    /// Further `performance` lines of host `i` at `i - 1`.
    pub host_performance: Vec<String>,
    /// Further top-level HCL of host `i` at `i - 1`.
    pub host_hcl: Vec<String>,
}

enum Request {
    Crash(usize),
    Restart(usize),
    /// Crash host `i` and start it again on its data (a `ServerNode` host).
    RestartNode(usize),
    /// Crash host `i` and start it again on a new empty data directory.
    ReplaceNode(usize),
    /// Crash both hosts and start the second as the server of the first; with `true` also the
    /// first as that of the second.
    MoveNode(usize, usize, bool),
}

/// The running servers by host number; hosts register on start, the run loop removes them on
/// crash.
#[derive(Clone)]
pub struct Cluster {
    pub n: usize,
    servers: Arc<Mutex<BTreeMap<usize, Server>>>,
    clocks: Vec<FakeClock>,
    dirs: Arc<Mutex<Vec<tempfile::TempDir>>>,
    /// The `ServerNode`s of [`Cluster::start_nodes`] by host number.
    nodes: Arc<Mutex<BTreeMap<usize, Node>>>,
    /// How often each node host started a `ServerNode`.
    starts: Arc<Mutex<BTreeMap<usize, u64>>>,
    /// Each node host's shutdown requests (turmoil drops a socket only on its own host).
    stops: Arc<Mutex<BTreeMap<usize, Stops>>>,
    /// How long each node host has slept when it wakes.
    wakes: Arc<Mutex<BTreeMap<usize, tokio::sync::mpsc::UnboundedSender<Duration>>>>,
    /// The node ID of each host [`Cluster::replace_node`] replaced, and whether it bootstraps.
    replaced: Arc<Mutex<BTreeMap<usize, (uuid::Uuid, bool)>>>,
    /// Whose server runs on each host that [`Cluster::move_node`] touched: its first host.
    moved: Arc<Mutex<BTreeMap<usize, usize>>>,
    requests: Arc<Mutex<Vec<Request>>>,
    /// The Raft frames each host received.
    frames: Vec<Frames>,
    /// The connections each host accepted.
    accepted: Vec<Accepted>,
    dials: Vec<Dials>,
}

impl Cluster {
    /// Adds hosts `s1`..`sN`. One host is `bootstrap = true` (`Bootstrap::Single` through
    /// `from_config`, node ID from `SeqIdGen`); more are `Bootstrap::Members` of all, with the
    /// node IDs of [`node_id`] in their config.
    pub fn start(sim: &mut turmoil::Sim<'_>, n: usize, opts: &Opts) -> Self {
        let dirs: Vec<_> = (0..n).map(|_| tempfile::tempdir().unwrap()).collect();
        let clocks = (0..n)
            .map(|i| {
                let off = opts.offsets.get(i).copied().unwrap_or(0);
                FakeClock::new(jiff::Timestamp::constant(EPOCH + off, 0))
            })
            .collect();
        let cluster = Self {
            n,
            servers: Arc::default(),
            clocks,
            dirs: Arc::new(Mutex::new(dirs)),
            nodes: Arc::default(),
            starts: Arc::default(),
            stops: Arc::default(),
            wakes: Arc::default(),
            replaced: Arc::default(),
            moved: Arc::default(),
            requests: Arc::default(),
            frames: (0..n).map(|_| Frames::default()).collect(),
            accepted: (0..n).map(|_| Accepted::default()).collect(),
            dials: (0..n).map(|_| Dials::default()).collect(),
        };
        let members: BTreeMap<u128, String> = (1..=n).map(|i| (node_id(i, n), addr(i))).collect();
        for i in 1..=n {
            let hcl = format!(
                "{}\n{}",
                opts.hcl,
                opts.host_hcl.get(i - 1).map_or("", String::as_str)
            );
            let extra = if n == 1 {
                format!("bootstrap = {}\n{hcl}", !opts.no_bootstrap)
            } else {
                format!(
                    "node_id = \"{}\"\n{hcl}",
                    uuid::Uuid::from_u128(node_id(i, n)),
                )
            };
            let performance = format!(
                "{}\n{}",
                opts.performance,
                opts.host_performance.get(i - 1).map_or("", String::as_str)
            );
            let cfg = config(&cluster.dir(i), &performance, &extra);
            let (c, members, timeout) = (cluster.clone(), members.clone(), opts.propose_timeout);
            let reply_budget = opts.blocking_reply_budget;
            let (snapshot_limits, chunk_bytes) = (opts.snapshot_limits, opts.chunk_bytes);
            let (ip_addrs, stream_limits) = (opts.ip_addrs, opts.stream_limits);
            let ids = opts.ids.unwrap_or(|| Arc::new(SeqIdGen::default()));
            let tap = Some((
                Arc::clone(&cluster.frames[i - 1]),
                Arc::clone(&cluster.accepted[i - 1]),
            ));
            sim.host(host(i), move || {
                let (c, cfg, members, tap) = (c.clone(), cfg.clone(), members.clone(), tap.clone());
                async move {
                    let mut opts = ServerOptions::from_config(cfg, &SeqIdGen::default())?;
                    opts.rpc_addr = addr(i);
                    let mut members = members;
                    if ip_addrs {
                        opts.rpc_addr = ip_addr(i);
                        members = (1..=n).map(|j| (node_id(j, n), ip_addr(j))).collect();
                    }
                    if n > 1 {
                        opts.bootstrap = Bootstrap::Members(members);
                    }
                    if let Some(t) = timeout {
                        opts.propose_timeout = t;
                    }
                    if let Some(b) = reply_budget {
                        opts.blocking_reply_budget = b;
                    }
                    if let Some(l) = snapshot_limits {
                        opts.snapshot_limits = l;
                    }
                    if let Some(b) = chunk_bytes {
                        opts.timings.chunk_bytes = b;
                    }
                    if let Some(l) = stream_limits {
                        opts.stream_limits = l;
                    }
                    let env = Env::new(
                        Arc::new(c.clocks[i - 1].clone()),
                        Arc::new(SeededRng::new(i as u64)),
                        ids(),
                    );
                    let listener = turmoil::net::TcpListener::bind(("0.0.0.0", PORT)).await?;
                    let server =
                        Server::start(TapNet(tap, c.dials(i)), listener, opts, env).await?;
                    c.servers.lock().unwrap().insert(i, server);
                    std::future::pending::<()>().await;
                    Ok(())
                }
            });
        }
        cluster
    }

    pub fn dir(&self, i: usize) -> PathBuf {
        self.dirs.lock().unwrap()[i - 1].path().to_path_buf()
    }

    pub fn snapshots(&self, i: usize) -> PathBuf {
        self.dir(i).join("raft").join("snapshots")
    }

    pub fn frames(&self, i: usize) -> &Frames {
        &self.frames[i - 1]
    }

    pub fn dials(&self, i: usize) -> Dials {
        Arc::clone(&self.dials[i - 1])
    }

    /// The peer IP and first byte of each connection host `i` accepted.
    pub fn accepted(&self, i: usize) -> Vec<(IpAddr, u8)> {
        self.accepted[i - 1].lock().unwrap().clone()
    }

    /// Forgets the msgpack-RPC sessions (`0x04`) that all hosts accepted so far.
    pub fn forget_sessions(&self) {
        for a in &self.accepted {
            a.lock().unwrap().retain(|(_, b)| *b != 0x04);
        }
    }

    pub fn clock(&self, i: usize) -> &FakeClock {
        &self.clocks[i - 1]
    }

    pub fn all(&self) -> Vec<usize> {
        (1..=self.n).collect()
    }

    /// Removes host `i`'s server from the cluster, so the caller holds the last reference.
    pub fn take(&self, i: usize) -> Option<Server> {
        self.servers.lock().unwrap().remove(&i)
    }

    pub fn server(&self, i: usize) -> Option<Server> {
        self.servers.lock().unwrap().get(&i).cloned()
    }

    pub fn running(&self) -> Vec<usize> {
        self.servers.lock().unwrap().keys().copied().collect()
    }

    pub fn data(&self, i: usize) -> Option<unsu_state::Data> {
        self.server(i).map(|s| (**s.reader().snapshot()).clone())
    }

    /// The leader that a majority of `among` sees, as a host number.
    pub fn leader(&self, among: &[usize]) -> Option<usize> {
        let mut votes: BTreeMap<usize, usize> = BTreeMap::new();
        for i in among {
            // Not `leader_addr` for the leader itself: a host that was restarted has another clock than the test, so the
            // age of its quorum's last answer is wrong from here.
            let seen = self.server(*i).and_then(|s| {
                let known = s.leader_addr().is_some();
                let m = s.metrics();
                let m = m.borrow();
                let leader = m.current_leader.filter(|l| *l == m.id || known)?;
                let node = m.membership_config.membership().get_node(&leader)?;
                Some(node.addr.clone())
            });
            let named = |a: &str, j: usize| a == addr(j) || a == ip_addr(j);
            if let Some(l) = seen.and_then(|a| among.iter().copied().find(|j| named(&a, *j))) {
                *votes.entry(l).or_default() += 1;
            }
        }
        votes
            .into_iter()
            .find(|(_, n)| *n * 2 > among.len())
            .map(|(i, _)| i)
    }

    pub async fn started(&self) -> Result {
        wait_until("all servers to start", || self.running().len() >= self.n).await
    }

    /// Waits for a leader of `among` that has applied its term's first entry.
    pub async fn wait_leader(&self, among: &[usize]) -> Result<usize> {
        let mut leader = None;
        wait_until("a leader", || {
            leader = self.leader(among).filter(|l| {
                self.server(*l)
                    .is_some_and(|s| s.leadership().borrow().is_some())
            });
            leader.is_some()
        })
        .await?;
        Ok(leader.unwrap())
    }

    /// Proposes `entry` through the leader of `among`, retrying across leader changes.
    pub async fn propose(&self, among: &[usize], entry: Vec<u8>) -> Result<Committed> {
        for _ in 0..200 {
            if let Some(s) = self.leader(among).and_then(|l| self.server(l))
                && let Ok(committed) = s.propose(entry.clone()).await
            {
                return Ok(committed);
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        Err("propose failed".into())
    }

    /// Waits until `ids` all hold the same `Data` at the same index.
    pub async fn converged(&self, ids: &[usize]) -> Result<unsu_state::Snapshot> {
        let mut data = None;
        wait_until("convergence", || {
            let all: Vec<_> = ids
                .iter()
                .map(|i| self.server(*i).map(|s| s.reader().snapshot()))
                .collect();
            let Some(Some(first)) = all.first() else {
                return false;
            };
            let same = all.iter().all(|s| {
                s.as_ref()
                    .is_some_and(|s| s.index() == first.index() && ***s == ***first)
            });
            if same {
                data = Some(first.clone());
            }
            same
        })
        .await?;
        Ok(data.unwrap())
    }

    /// Waits until each of `ids` has purged its log past the last entry of host `behind`, so
    /// whichever leads can only send it a snapshot.
    pub async fn purged_past(&self, ids: &[usize], behind: usize) -> Result {
        let last = |i| self.server(i).unwrap().metrics().borrow().last_log_index;
        let purged = |i| self.server(i).unwrap().metrics().borrow().purged;
        wait_until("a purge past the log of the server behind", || {
            let last = last(behind);
            ids.iter().all(|i| purged(*i).map(|p| p.index) > last)
        })
        .await
    }

    /// Writes until each of `among` has purged all that its log holds now, so that no log proves
    /// whether the group was named; quick with a `raft_snapshot_threshold` of 10 and no trailing
    /// logs.
    pub async fn purge(&self, among: &[usize]) -> Result {
        let index = |i: &usize| self.server(*i).unwrap().metrics().borrow().last_log_index;
        let last = among.iter().map(index).max().flatten();
        let purged = |i: &usize| self.server(*i).unwrap().metrics().borrow().purged;
        for n in 0.. {
            if among.iter().all(|i| purged(i).map(|p| p.index) >= last) {
                break;
            }
            self.propose(among, kv_set(&format!("purge{n}"), b"v".to_vec()))
                .await?;
        }
        Ok(())
    }

    pub fn crash(&self, i: usize) {
        self.requests.lock().unwrap().push(Request::Crash(i));
    }

    pub fn restart(&self, i: usize) {
        self.requests.lock().unwrap().push(Request::Restart(i));
    }

    /// Drives `sim`, carrying out crash and restart requests from the test client.
    pub fn run(&self, sim: &mut turmoil::Sim<'_>) {
        loop {
            let requests = std::mem::take(&mut *self.requests.lock().unwrap());
            for r in requests {
                match r {
                    Request::Crash(i) => {
                        // First, so that the node's sockets are dropped on its own host.
                        self.servers.lock().unwrap().remove(&i);
                        self.nodes.lock().unwrap().remove(&i);
                        sim.crash(host(i));
                    }
                    Request::Restart(i) => sim.bounce(host(i)),
                    Request::RestartNode(i) => {
                        self.servers.lock().unwrap().remove(&i);
                        self.nodes.lock().unwrap().remove(&i);
                        sim.bounce(host(i));
                    }
                    Request::ReplaceNode(i) => {
                        self.servers.lock().unwrap().remove(&i);
                        self.nodes.lock().unwrap().remove(&i);
                        // The old node's tasks are gone before its directory is.
                        sim.crash(host(i));
                        self.dirs.lock().unwrap()[i - 1] = tempfile::tempdir().unwrap();
                        sim.bounce(host(i));
                    }
                    Request::MoveNode(from, to, swap) => {
                        for i in [from, to] {
                            self.servers.lock().unwrap().remove(&i);
                            self.nodes.lock().unwrap().remove(&i);
                            sim.crash(host(i));
                        }
                        self.dirs.lock().unwrap().swap(from - 1, to - 1);
                        let (a, b) = (self.first_host(from), self.first_host(to));
                        self.moved.lock().unwrap().extend([(to, a), (from, b)]);
                        sim.bounce(host(to));
                        if swap {
                            sim.bounce(host(from));
                        }
                    }
                }
            }
            if sim.step().unwrap() {
                break;
            }
        }
    }
}

/// A `ServerNode` on turmoil.
pub type Node = ServerNode<TurmoilTransport>;

/// Shutdown requests to a node's host: the node, whether it leaves, and the reply.
type Stops = tokio::sync::mpsc::UnboundedSender<(Node, bool, tokio::sync::oneshot::Sender<()>)>;

/// The gossip ports (`gossip.md` §2).
pub const SERF_LAN: u16 = 8301;
pub const SERF_WAN: u16 = 8302;

/// How a cluster of [`ServerNode`]s is set up (rulings M4d-Q29, Q34).
#[derive(Clone, Default)]
pub struct NodeOpts {
    /// The number of hosts.
    pub n: usize,
    /// `bootstrap_expect`; 0 for a static cluster (`Bootstrap::Members` of all hosts when
    /// `n` > 1, `bootstrap = true` when `n` is 1).
    pub expect: u32,
    /// Hosts 2.. get host 1's IP as `retry_join`, and the harness does not join them itself.
    pub retry_join_to_first: bool,
    /// Further top-level HCL.
    pub hcl: String,
    /// Lines inside the `performance` block; `raft_multiplier` 1 unless they set it.
    pub performance: String,
    /// Further top-level HCL of host `i` at `i - 1`; a `bootstrap_expect` here replaces `expect`.
    pub host_hcl: Vec<String>,
    /// Each host's clock offset from [`EPOCH`], in seconds; 0 when missing.
    pub offsets: Vec<i64>,
    /// Host `i` starts `start_after[i - 1]` into the simulation; at once when missing.
    pub start_after: Vec<Duration>,
    /// Overrides `ServerOptions::snapshot_limits`.
    pub snapshot_limits: Option<unsu_fsm::RestoreLimits>,
    /// Overrides `RaftTimings::chunk_bytes`, for a snapshot of many chunks that is small.
    pub chunk_bytes: Option<u64>,
}

/// The node ID of `ServerNode` host `i`.
pub fn node_uuid(i: usize) -> uuid::Uuid {
    uuid::Uuid::from_u128(0x0000_0000_0000_4000_8000_0000_0000_0000 | i as u128)
}

impl Cluster {
    /// Hosts `s1`..`sN`, each running a `ServerNode` on a [`SimClock`] `Env`: RPC on
    /// `0.0.0.0:8300`, gossip on `:8301` and `:8302`, `bind_addr` and `advertise_addr` the host's
    /// turmoil IP (F2). A static cluster bootstraps every host with the same `<IP>:8300` voter
    /// map, and the harness joins every host's LAN pool to host 1 (ruling M4d-Q34).
    pub fn start_nodes(sim: &mut turmoil::Sim<'_>, opts: &NodeOpts) -> Self {
        let cluster = Self {
            n: opts.n,
            servers: Arc::default(),
            clocks: Vec::new(),
            dirs: Arc::default(),
            nodes: Arc::default(),
            starts: Arc::default(),
            stops: Arc::default(),
            wakes: Arc::default(),
            replaced: Arc::default(),
            moved: Arc::default(),
            requests: Arc::default(),
            frames: Vec::new(),
            accepted: Vec::new(),
            dials: Vec::new(),
        };
        for _ in 0..opts.n {
            cluster.add_node(sim, opts);
        }
        cluster
    }

    /// Adds host `s<k>`, `k` one past the last host, with an empty data directory and `opts`'
    /// settings. A host past `opts.n` never bootstraps: it is in no bootstrap map, never
    /// `bootstrap = true` unless its `host_hcl` says so, and gets `bootstrap_expect` only from 2
    /// up; it joins through every host before it.
    pub fn add_node(&self, sim: &mut turmoil::Sim<'_>, opts: &NodeOpts) {
        let i = {
            let mut dirs = self.dirs.lock().unwrap();
            dirs.push(tempfile::tempdir().unwrap());
            dirs.len()
        };
        let (c, o) = (self.clone(), opts.clone());
        sim.host(host(i), move || {
            let (c, o) = (c.clone(), o.clone());
            async move {
                let delay = o.start_after.get(i - 1).copied().unwrap_or_default();
                // A restarted host does not wait again, nor one that a server moved to.
                let elapsed = turmoil::sim_elapsed().unwrap_or_default();
                if c.first_host(i) == i {
                    tokio::time::sleep(delay.saturating_sub(elapsed)).await;
                }
                let node = Box::pin(c.run_node(i, &o)).await?;
                // ruling: M4d-Q97: from the first moment of the pool.
                let tags = node.membership().lan().local_member().tags;
                let named = node.server().group().is_some();
                assert!(!named || tags.contains_key(unsu_server::GROUP_TAG));
                let (tx, mut stops) = tokio::sync::mpsc::unbounded_channel();
                c.stops.lock().unwrap().insert(i, tx);
                let (tx, mut wakes) = tokio::sync::mpsc::unbounded_channel();
                c.wakes.lock().unwrap().insert(i, tx);
                c.servers.lock().unwrap().insert(i, node.server().clone());
                c.nodes.lock().unwrap().insert(i, node.clone());
                *c.starts.lock().unwrap().entry(i).or_default() += 1;
                // Host 1; an added host every host before it, so any one reachable will do.
                let last = if i > o.n { i - 1 } else { 1 };
                let to: Vec<String> = (1..=last)
                    .map(|j| format!("{}:{SERF_LAN}", turmoil::lookup(host(j))))
                    .collect();
                if i > 1 && !o.retry_join_to_first {
                    // Until one is up; `join.rs` tests the join itself.
                    while node.membership().lan().join(&to).await.is_err() {
                        tokio::time::sleep(Duration::from_secs(1)).await;
                    }
                }
                drop(node);
                loop {
                    tokio::select! {
                        Some((node, leave, done)) = stops.recv() => {
                            Node::shutdown(node, leave).await;
                            let _ = tokio::sync::oneshot::Sender::send(done, ());
                        }
                        Some(slept) = wakes.recv() => pass_time(slept),
                        else => std::future::pending::<()>().await,
                    }
                }
            }
        });
    }

    async fn run_node(&self, i: usize, o: &NodeOpts) -> Result<Node> {
        let ip = turmoil::lookup(host(i));
        let replaced = self.replaced.lock().unwrap().get(&i).copied();
        let bootstraps = replaced.is_some_and(|(_, b)| b);
        let first = self.first_host(i);
        let mut extra = format!(
            "node_name = \"{}\"\nnode_id = \"{}\"\nbind_addr = \"{ip}\"\nadvertise_addr = \"{ip}\"\n",
            host(first),
            replaced.map_or_else(|| node_uuid(first), |(id, _)| id)
        );
        let added = i > o.n;
        let hcl = o.host_hcl.get(i - 1).map_or("", String::as_str);
        if bootstraps {
            extra.push_str("bootstrap = true\n");
        } else if hcl.contains("bootstrap_expect") {
            // The host's own value; HCL refuses a duplicate attribute.
        } else if o.expect > 1 || (o.expect == 1 && !added) {
            writeln!(extra, "bootstrap_expect = {}", o.expect)?;
        } else if o.n == 1 && !added {
            extra.push_str("bootstrap = true\n");
        }
        if o.retry_join_to_first && i > 1 {
            writeln!(extra, "retry_join = [\"{}\"]", turmoil::lookup(host(1)))?;
        }
        let cfg = config(
            &self.dir(i),
            &o.performance,
            &format!("{extra}{}\n{hcl}", o.hcl),
        );
        let mut opts = NodeOptions::from_config(cfg, &SeqIdGen::default())?;
        if let Some(l) = o.snapshot_limits {
            opts.server.snapshot_limits = l;
        }
        if let Some(b) = o.chunk_bytes {
            opts.server.timings.chunk_bytes = b;
        }
        if o.expect == 0 && o.n > 1 && i <= o.n && replaced.is_none() {
            let voters = (1..=o.n).map(|j| {
                let addr = format!("{}:{PORT}", turmoil::lookup(host(j)));
                (node_uuid(j).as_u128(), addr)
            });
            opts.server.bootstrap = Bootstrap::Members(voters.collect());
        }
        let off = o.offsets.get(i - 1).copied().unwrap_or(0);
        let env = Env::new(
            Arc::new(SimClock::new(off)),
            // Another seed for each start: a replaced server must not draw its old group ID.
            Arc::new(SeededRng::new(i as u64 + 1000 * self.starts(i))),
            Arc::new(SeqIdGen::default()),
        );
        let bind = |port: u16| async move {
            Ok::<_, io::Error>((
                turmoil::net::UdpSocket::bind(("0.0.0.0", port)).await?,
                turmoil::net::TcpListener::bind(("0.0.0.0", port)).await?,
            ))
        };
        let gossip = GossipSockets {
            transport: TurmoilTransport,
            lan: bind(SERF_LAN).await?,
            wan: match opts.gossip.wan {
                Some(_) => Some(bind(SERF_WAN).await?),
                None => None,
            },
        };
        let rpc = turmoil::net::TcpListener::bind(("0.0.0.0", PORT)).await?;
        Ok(ServerNode::start(TurmoilNet, rpc, gossip, opts, env).await?)
    }

    /// Crashes host `i` and starts it again on its data directory, when [`Cluster::run`] drives
    /// the simulation.
    pub fn restart_node(&self, i: usize) {
        self.requests.lock().unwrap().push(Request::RestartNode(i));
    }

    /// Crashes hosts `from` and `to` and starts the server of `from` on `to`, when
    /// [`Cluster::run`] drives the simulation: its data, name and node ID at another address.
    /// With `swap` the server of `to` starts on `from`, else that host stays down.
    pub fn move_node(&self, from: usize, to: usize, swap: bool) {
        let moved = Request::MoveNode(from, to, swap);
        self.requests.lock().unwrap().push(moved);
    }

    fn first_host(&self, i: usize) -> usize {
        self.moved.lock().unwrap().get(&i).copied().unwrap_or(i)
    }

    /// Crashes host `i` and starts it again, when [`Cluster::run`] drives the simulation, at the
    /// same address and under the same name but on a new empty data directory with node ID
    /// `new_id`: a new server that never bootstraps.
    pub fn replace_node(&self, i: usize, new_id: uuid::Uuid) {
        self.replaced.lock().unwrap().insert(i, (new_id, false));
        self.requests.lock().unwrap().push(Request::ReplaceNode(i));
    }

    /// As [`Cluster::replace_node`], with `bootstrap = true`: it founds a group of its own.
    pub fn replace_node_bootstrapping(&self, i: usize, new_id: uuid::Uuid) {
        self.replaced.lock().unwrap().insert(i, (new_id, true));
        self.requests.lock().unwrap().push(Request::ReplaceNode(i));
    }

    /// How often host `i` started its `ServerNode`; a restart counts once it is in the cluster.
    pub fn starts(&self, i: usize) -> u64 {
        self.starts.lock().unwrap().get(&i).copied().unwrap_or(0)
    }

    /// A handle on host `i`'s `ServerNode`.
    pub fn node(&self, i: usize) -> Option<Node> {
        self.nodes.lock().unwrap().get(&i).cloned()
    }

    /// Host `i` wakes from a freeze: for it `slept` has passed at once, without a message.
    pub fn wake_after(&self, i: usize, slept: Duration) {
        self.wakes.lock().unwrap()[&i].send(slept).unwrap();
    }

    /// Removes host `i`'s `ServerNode` from the cluster and shuts it down on its own host,
    /// as the last handle unless the caller holds another.
    pub async fn shutdown_node(&self, i: usize, leave: bool) -> Result {
        self.servers.lock().unwrap().remove(&i);
        let node = self
            .nodes
            .lock()
            .unwrap()
            .remove(&i)
            .ok_or("no such node")?;
        let (done, wait) = tokio::sync::oneshot::channel();
        let stops = self
            .stops
            .lock()
            .unwrap()
            .get(&i)
            .cloned()
            .ok_or("no such host")?;
        stops.send((node, leave, done)).map_err(|_| "host gone")?;
        Ok(wait.await?)
    }
}

/// gRPC `TransferLeader` without an ID on host `i`'s `0x08`, answered with `grpc-status` 0.
pub async fn transfer_leader(i: usize) -> Result {
    Ok(transfer_to(i, None).await??)
}

/// gRPC `TransferLeader` with `id` on host `i`'s `0x08` (`rpc.md` §5.1, §8.2); its
/// `grpc-message`, if it is refused.
pub async fn transfer_to(i: usize, id: Option<&str>) -> Result<std::result::Result<(), String>> {
    let mut io = turmoil::net::TcpStream::connect(addr(i)).await?;
    io.write_all(&[0x08]).await?; // rpc.md §8.2
    let (send, conn) = h2::client::handshake(io).await?;
    tokio::spawn(conn);
    let path = "/hashicorp.consul.internal.operator.OperatorService/TransferLeader"; // rpc.md §5.1
    let request = http::Request::post(format!("http://{}{path}", host(i)))
        .header("content-type", "application/grpc")
        .header("te", "trailers")
        .body(())?;
    let (response, mut stream) = send.ready().await?.send_request(request, false)?;
    let mut message = Vec::new();
    if let Some(id) = id {
        // Field 1, a string.
        message.extend([0x0a, u8::try_from(id.len())?]);
        message.extend(id.as_bytes());
    }
    // No flag, and the length.
    let mut data = vec![0];
    data.extend(u32::try_from(message.len())?.to_be_bytes());
    data.extend(message);
    stream.send_data(data.into(), true)?;
    let (head, mut body) = response.await?.into_parts();
    while let Some(chunk) = body.data().await {
        body.flow_control().release_capacity(chunk?.len())?;
    }
    // A refusal has no trailers.
    let end = body.trailers().await?.unwrap_or(head.headers);
    Ok(if end["grpc-status"] == "0" {
        Ok(())
    } else {
        Err(end["grpc-message"].to_str()?.to_owned())
    })
}

/// Reads a key on host `i` in default mode every 50 ms until `done`; the longest a read took, or
/// the first error.
pub async fn longest_default_read(i: usize, done: impl Fn() -> bool) -> Result<Duration> {
    let read = enc(&unsu_structs::KeyRequest {
        key: "a".into(),
        ..unsu_structs::KeyRequest::default()
    });
    let mut longest = Duration::ZERO;
    while !done() {
        let start = tokio::time::Instant::now();
        rpc(&addr(i), "KVS.Get", &read).await?;
        longest = longest.max(start.elapsed());
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    Ok(longest)
}

/// Cuts `i` off from each of `others`.
pub fn isolate(i: usize, others: &[usize]) {
    for o in others {
        turmoil::partition(host(i), host(*o));
    }
}

/// Undoes [`isolate`].
pub fn heal(i: usize, others: &[usize]) {
    for o in others {
        turmoil::repair(host(i), host(*o));
    }
}

/// Polls `cond` every 10 ms, for at most 60 s of simulated time.
pub async fn wait_until(what: &str, mut cond: impl FnMut() -> bool) -> Result {
    for _ in 0..6000 {
        if cond() {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    Err(format!("timed out waiting for {what}").into())
}

/// Polls `cond` every 10 ms for at most `limit` of simulated time.
pub async fn within(limit: Duration, what: &str, mut cond: impl FnMut() -> bool) -> Result {
    let end = tokio::time::Instant::now() + limit;
    while tokio::time::Instant::now() < end {
        if cond() {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    Err(format!("not within {limit:?}: {what}").into())
}

/// Moves a paused clock on by `d`, from code that cannot wait: work that takes `d`.
pub fn pass_time(d: Duration) {
    let mut advance = Box::pin(tokio::time::advance(d));
    // The first poll moves the clock.
    let _ = advance
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()));
}

/// Sleeps until `t` into the simulation.
pub async fn until(t: Duration) {
    let now = turmoil::sim_elapsed().unwrap_or_default();
    tokio::time::sleep(t.saturating_sub(now)).await;
}

/// The alive members host `i`'s LAN pool lists; 0 while it runs no node.
pub fn alive(c: &Cluster, i: usize) -> usize {
    c.node(i).map_or(0, |n| {
        let m = n.membership().lan().members();
        m.iter()
            .filter(|m| m.status == kiyome_gossip::MemberStatus::Alive)
            .count()
    })
}

/// HTTP/2 as a client sends it that makes `n` calls of `path` in one go.
pub fn calls(n: u32, path: &[u8]) -> Vec<u8> {
    let frame = |kind: u8, flags: u8, stream: u32, payload: &[u8]| {
        let length = u32::try_from(payload.len()).unwrap().to_be_bytes();
        [&length[1..], &[kind, flags], &stream.to_be_bytes(), payload].concat()
    };
    // RFC 7541 §5.1, §6.1, §6.2.2: POST, http, then `:path` with its length.
    let mut request = vec![0x83, 0x86, 0x04];
    match path.len() {
        short @ 0..0x7f => request.push(short.to_le_bytes()[0]),
        long => {
            let mut left = long - 0x7f;
            request.push(0x7f);
            while left >= 0x80 {
                request.push(0x80 | left.to_le_bytes()[0]);
                left >>= 7;
            }
            request.push(left.to_le_bytes()[0]);
        }
    }
    request.extend_from_slice(path);
    let mut calls = [
        &b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"[..],
        &frame(4, 0, 0, &[]),
    ]
    .concat();
    for i in 0..n {
        // END_STREAM and END_HEADERS.
        calls.extend(frame(1, 5, 2 * i + 1, &request));
    }
    calls
}

pub fn enc<T: Serialize>(v: &T) -> Vec<u8> {
    kiyome_codec::to_vec_with(v, Options::consul()).unwrap()
}

/// A Consul Raft entry: the type byte, then the msgpack body.
pub fn raw(kind: u8, body: &[u8]) -> Vec<u8> {
    let mut e = vec![kind];
    e.extend_from_slice(body);
    e
}

/// A `KVS` set of `key` (message type 2).
pub fn kv_set(key: &str, value: Vec<u8>) -> Vec<u8> {
    let body = enc(&KVSRequest {
        op: "set".into(),
        dir_ent: DirEntry {
            key: key.into(),
            value: Some(unsu_structs::go::Bytes(value)),
            ..DirEntry::default()
        },
        ..KVSRequest::default()
    });
    raw(2, &body)
}

/// A gzip of a tar of `entries` (name, tar type, data), with its two end blocks.
pub fn tar_gz(entries: &[(&str, u8, &[u8])]) -> Vec<u8> {
    use std::io::Write as _;
    let mut tar = Vec::new();
    for (name, kind, data) in entries {
        let mut h = [0_u8; 512];
        h[..name.len()].copy_from_slice(name.as_bytes());
        h[100..108].copy_from_slice(b"0000600\0");
        h[108..116].copy_from_slice(b"0000000\0");
        h[116..124].copy_from_slice(b"0000000\0");
        h[124..136].copy_from_slice(format!("{:011o}\0", data.len()).as_bytes());
        h[136..148].copy_from_slice(b"00000000000\0");
        h[148..156].copy_from_slice(b"        ");
        h[156] = *kind;
        h[257..263].copy_from_slice(b"ustar\0");
        h[263..265].copy_from_slice(b"00");
        let sum: u32 = h.iter().map(|&b| u32::from(b)).sum();
        h[148..156].copy_from_slice(format!("{sum:06o}\0 ").as_bytes());
        tar.extend_from_slice(&h);
        tar.extend_from_slice(data);
        tar.resize(tar.len().next_multiple_of(512), 0);
    }
    tar.resize(tar.len() + 1024, 0);
    let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    gz.write_all(&tar).unwrap();
    gz.finish().unwrap()
}

/// The members of `archive`'s tar, by name and data.
pub fn members(archive: &[u8]) -> Vec<(String, Vec<u8>)> {
    use std::io::Read as _;
    let mut tar = Vec::new();
    flate2::read::GzDecoder::new(archive)
        .read_to_end(&mut tar)
        .unwrap();
    let mut out = Vec::new();
    let mut at = 0;
    while tar[at..at + 512].iter().any(|&b| b != 0) {
        let h = &tar[at..at + 512];
        let name = String::from_utf8(h[..100].split(|&b| b == 0).next().unwrap().to_vec()).unwrap();
        let size = usize::from_str_radix(
            std::str::from_utf8(&h[124..135])
                .unwrap()
                .trim_matches(['\0', ' ']),
            8,
        )
        .unwrap();
        out.push((name, tar[at + 512..at + 512 + size].to_vec()));
        at += 512 + size.next_multiple_of(512);
    }
    out
}

/// A Consul archive of an `Fsm` that holds the `kv` entries, the last at `index`, saved at
/// `index` (`snapshot.md` §1).
pub fn archive_with(index: u64, kv: &[(String, Vec<u8>)]) -> Vec<u8> {
    let mut fsm = unsu_fsm::Fsm::new();
    let first = index + 1 - kv.len() as u64;
    for (i, (key, value)) in (first..).zip(kv) {
        fsm.apply(i, 0, &kv_set(key, value.clone())).unwrap();
    }
    archive_of(index, &fsm)
}

/// A Consul archive of `fsm`, saved at `index` (`snapshot.md` §1).
pub fn archive_of(index: u64, fsm: &unsu_fsm::Fsm) -> Vec<u8> {
    let meta = kiyome_snapshot::SnapshotMeta::new(
        1,
        index,
        0,
        kiyome_snapshot::Configuration::default(),
        0,
    );
    fsm.save(Vec::new(), &meta, 0).unwrap()
}

/// A snapshot of `index` in one chunk, as `leader` sends it in term `term`, whose membership is
/// `voters`; it holds the key `installed`.
pub fn install(
    leader: u128,
    term: u64,
    index: u64,
    voters: &[u128],
) -> InstallSnapshotRequest<TypeConfig> {
    let nodes = voters
        .iter()
        .map(|id| (*id, BasicNode::new(format!("s{id}:8300"))));
    let membership = Membership::new(
        vec![voters.iter().copied().collect::<BTreeSet<_>>()],
        nodes.collect::<BTreeMap<_, _>>(),
    );
    let last = LogId::new(CommittedLeaderId::new(term, leader), index);
    InstallSnapshotRequest {
        vote: Vote::new_committed(term, leader),
        meta: SnapshotMeta {
            last_log_id: Some(last),
            last_membership: StoredMembership::new(Some(last), membership),
            snapshot_id: format!("0-{term}-{index}-1"),
        },
        offset: 0,
        data: archive_with(index, &[("installed".into(), b"v".to_vec())]),
        done: true,
    }
}

/// `len` incompressible bytes from a `SeededRng` seeded with `seed`.
pub fn random(seed: u64, len: usize) -> Vec<u8> {
    let rng = SeededRng::new(seed);
    let mut out = Vec::with_capacity(len + 8);
    while out.len() < len {
        out.extend_from_slice(&rng.next_u64().to_le_bytes());
    }
    out.truncate(len);
    out
}

/// Calls `method` on `addr` over a `0x04` session and decodes the reply.
pub async fn call<T: serde::de::DeserializeOwned>(addr: &str, method: &str) -> T {
    let pool = Pool::new(
        TurmoilNet,
        PoolConfig::new(Preamble {
            tls: None,
            byte: 0x04,
        }),
    );
    let body = pool
        .call(addr, method, &kiyome_rpc::EMPTY_MAP)
        .await
        .unwrap();
    kiyome_codec::from_slice(&body).unwrap()
}

thread_local! {
    /// The test host's pool for [`rpc`].
    // shortcut: one pool per thread, not per host or simulation; correct while only one client
    // host calls `rpc`. A second simulation on the thread gets no answer over the sessions of the
    // first: run each on a thread of its own.
    static POOL: Arc<Pool<TurmoilNet>> = Arc::new(Pool::new(TurmoilNet, {
        let mut cfg = PoolConfig::new(Preamble { tls: None, byte: 0x04 });
        // ruling: M4c-Q60: the forwarding pools' sizes, so a blocking call outlives its wait.
        cfg.call_timeout = Duration::from_secs(700);
        cfg.max_value = 64 << 20;
        cfg.header_options = Options::consul();
        cfg
    }));
}

/// Calls `method` with `body` on `addr` over the test host's pool.
pub async fn rpc(addr: &str, method: &str, body: &[u8]) -> std::result::Result<Vec<u8>, CallError> {
    let pool = POOL.with(Clone::clone);
    pool.call(addr, method, body).await
}

/// A catalog register of `node` (message type 0).
pub fn register(node: &str) -> Vec<u8> {
    let body = enc(&RegisterRequest {
        node: node.into(),
        address: "192.0.2.1".into(),
        ..RegisterRequest::default()
    });
    raw(0, &body)
}

/// The `CoordinateBatchUpdate` entry of `coords` with the ignore flag (`0x86`,
/// `snapshot.md` §5.1; `server.md` §8.1), as the leader's flush writes it: for tests of the reads
/// on plain `Server`s, which run no batch loop.
pub fn coordinate_batch(coords: &[(&str, CoordinateCoordinate)]) -> Vec<u8> {
    let batch: Vec<Coordinate> = coords
        .iter()
        .map(|(node, c)| Coordinate {
            coord: Some(Box::new(c.clone())),
            node: (*node).into(),
            ..Coordinate::default()
        })
        .collect();
    raw(0x86, &enc(&batch))
}

/// A session create of `id` on `node` (message type 3).
pub fn session_create(id: &str, node: &str) -> Vec<u8> {
    let body = enc(&SessionRequest {
        op: "create".into(),
        session: Session {
            id: id.into(),
            node: node.into(),
            ..Session::default()
        },
        ..SessionRequest::default()
    });
    raw(3, &body)
}

/// A CA generated at run time, and its certificate for `server.dc1.consul` (rpc.md §8.3) with
/// server and client usage as PEM files in a temporary directory.
pub struct Pki {
    dir: tempfile::TempDir,
    ca: CertificateDer<'static>,
    issuer: Issuer<'static, KeyPair>,
}

impl Pki {
    pub fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let ca_key = KeyPair::generate().unwrap();
        let mut ca = CertificateParams::new(Vec::<String>::new()).unwrap();
        ca.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let ca_cert = ca.self_signed(&ca_key).unwrap();
        let issuer = Issuer::new(ca, ca_key);
        let (cert, key) = leaf(&issuer, "server.dc1.consul");
        std::fs::write(dir.path().join("ca.pem"), ca_cert.pem()).unwrap();
        std::fs::write(dir.path().join("cert.pem"), cert.pem()).unwrap();
        std::fs::write(dir.path().join("key.pem"), key.serialize_pem()).unwrap();
        Self {
            dir,
            ca: ca_cert.der().clone(),
            issuer,
        }
    }

    /// A `tls.internal_rpc` block with the files and `extra`.
    pub fn hcl(&self, extra: &str) -> String {
        let p = |f: &str| self.dir.path().join(f).display().to_string();
        format!(
            "tls {{\n  internal_rpc {{\n    ca_file = \"{}\"\n    cert_file = \"{}\"\n    key_file = \"{}\"\n    {extra}\n  }}\n}}",
            p("ca.pem"),
            p("cert.pem"),
            p("key.pem")
        )
    }

    /// A `tls.internal_rpc` block of a client agent that has the CA only, and `extra`.
    pub fn ca_only(&self, extra: &str) -> String {
        let ca = self.dir.path().join("ca.pem");
        format!(
            "tls {{\n  internal_rpc {{\n    ca_file = \"{}\"\n    verify_outgoing = true\n    {extra}\n  }}\n}}",
            ca.display()
        )
    }

    /// Client TLS trusting this CA, presenting a certificate for `name`.
    pub fn client(&self, name: &str) -> Arc<ClientConfig> {
        let (cert, key) = leaf(&self.issuer, name);
        let cfg = self
            .trusting()
            .with_client_auth_cert(
                vec![cert.der().clone()],
                PrivateKeyDer::Pkcs8(key.serialize_der().into()),
            )
            .unwrap();
        Arc::new(cfg)
    }

    /// Client TLS trusting this CA, without a certificate.
    pub fn stranger(&self) -> Arc<ClientConfig> {
        Arc::new(self.trusting().with_no_client_auth())
    }

    fn trusting(&self) -> ConfigBuilder<ClientConfig, WantsClientCert> {
        let mut roots = RootCertStore::empty();
        roots.add(self.ca.clone()).unwrap();
        let provider = Arc::new(kiyome_rpc::rustls::crypto::aws_lc_rs::default_provider());
        ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
    }
}

fn leaf(issuer: &Issuer<'static, KeyPair>, name: &str) -> (rcgen::Certificate, KeyPair) {
    let key = KeyPair::generate().unwrap();
    let mut params = CertificateParams::new(vec![name.to_owned()]).unwrap();
    params.extended_key_usages = vec![
        ExtendedKeyUsagePurpose::ServerAuth,
        ExtendedKeyUsagePurpose::ClientAuth,
    ];
    (params.signed_by(&key, issuer).unwrap(), key)
}

/// Opens a stream of the session on its driver.
type Opens = tokio::sync::mpsc::UnboundedSender<tokio::sync::oneshot::Sender<yamux::Stream>>;

/// One raw `0x04` stream, to see an error reply's body and reuse the stream.
pub struct Raw {
    stream: ValueReader<tokio_util::compat::Compat<yamux::Stream>>,
    /// The session's driver; aborting it ends every stream of the session.
    pub driver: tokio::task::AbortHandle,
    opens: Opens,
    seq: u64,
}

impl Raw {
    pub async fn open(addr: &str) -> Result<Self> {
        let preamble = Preamble {
            tls: None,
            byte: 0x04,
        };
        let io = kiyome_rpc::dial(&TurmoilNet, addr, &preamble, Duration::from_secs(5)).await?;
        let mut conn =
            yamux::Connection::new(io.compat(), yamux::Config::default(), yamux::Mode::Client);
        let (opens, mut asks) =
            tokio::sync::mpsc::unbounded_channel::<tokio::sync::oneshot::Sender<yamux::Stream>>();
        let mut asked = None;
        let driver = tokio::spawn(poll_fn(move |cx| {
            loop {
                if asked.is_none()
                    && let Poll::Ready(Some(ask)) = asks.poll_recv(cx)
                {
                    asked = Some(ask);
                }
                if let Some(ask) = asked.take() {
                    match conn.poll_new_outbound(cx) {
                        Poll::Ready(Ok(s)) => {
                            let _ = ask.send(s);
                            continue;
                        }
                        Poll::Ready(Err(_)) => return Poll::Ready(()),
                        Poll::Pending => asked = Some(ask),
                    }
                }
                match conn.poll_next_inbound(cx) {
                    Poll::Ready(Some(Ok(_))) => {}
                    Poll::Ready(_) => return Poll::Ready(()),
                    Poll::Pending => return Poll::Pending,
                }
            }
        }))
        .abort_handle();
        Self::on(opens, driver).await
    }

    /// A new stream of the session.
    async fn on(opens: Opens, driver: tokio::task::AbortHandle) -> Result<Self> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        opens.send(tx)?;
        Ok(Self {
            stream: ValueReader::new(rx.await?.compat(), 64 << 20),
            driver,
            opens,
            seq: 0,
        })
    }

    /// Another stream of the same session.
    pub async fn stream(&self) -> Result<Self> {
        Self::on(self.opens.clone(), self.driver.clone()).await
    }

    /// The yamux stream, for raw bytes and `is_closed`.
    pub fn io(&mut self) -> &mut tokio_util::compat::Compat<yamux::Stream> {
        self.stream.get_mut()
    }

    /// Sends a call without waiting for its reply.
    pub async fn send(&mut self, method: &str, body: &[u8]) -> Result {
        self.seq += 1;
        let head = RequestHeader {
            seq: self.seq,
            service_method: method.into(),
        };
        let mut bytes = kiyome_codec::to_vec_with(&head, Options::consul())?;
        bytes.extend_from_slice(body);
        self.stream.get_mut().write_all(&bytes).await?;
        self.stream.get_mut().flush().await?;
        Ok(())
    }

    /// Drops the yamux stream: yamux 0.14.1 then sends RST (flags `0x8`, `rpc.md` §2). The
    /// session's driver keeps running.
    pub fn reset(self) {
        drop(self.stream);
    }

    /// The reply's `Error` and its body.
    pub async fn call(&mut self, method: &str, body: &[u8]) -> Result<(String, Vec<u8>)> {
        self.send(method, body).await?;
        let (seq, error, body) = self.reply().await?;
        assert_eq!(seq, self.seq);
        Ok((error, body))
    }

    /// The next reply's `Seq`, `Error` and body.
    pub async fn reply(&mut self) -> Result<(u64, String, Vec<u8>)> {
        let reply: ResponseHeader = kiyome_codec::from_slice(&self.stream.next().await?.unwrap())?;
        Ok((reply.seq, reply.error, self.stream.next().await?.unwrap()))
    }
}

/// A `0x05` request header (`rpc.md` §6): `Op` 0 saves, 1 restores.
pub fn snapshot_header(op: i64, allow_stale: bool, datacenter: &str) -> Vec<u8> {
    enc(&SnapshotRequest {
        allow_stale,
        datacenter: datacenter.into(),
        op,
        token: String::new(),
    })
}

/// Opens a `0x05` connection to `addr` and writes the type byte, `header` and `archive`. A
/// write the server refused (it reset) is not an error: the reply may still be readable.
pub async fn snapshot_open(
    addr: &str,
    header: &[u8],
    archive: Option<&[u8]>,
) -> Result<turmoil::net::TcpStream> {
    let mut s = turmoil::net::TcpStream::connect(addr).await?;
    let mut first = vec![0x05];
    first.extend_from_slice(header);
    s.write_all(&first).await?;
    if let Some(a) = archive {
        let _ = s.write_all(a).await;
    }
    Ok(s)
}

/// Reads `s` to its end: the bytes, and how it ended (`Err` for a reset).
pub async fn read_all(s: &mut turmoil::net::TcpStream) -> (Vec<u8>, io::Result<()>) {
    let mut out = Vec::new();
    let mut buf = vec![0; 64 << 10];
    loop {
        match s.read(&mut buf).await {
            Ok(0) => return (out, Ok(())),
            Ok(n) => out.extend_from_slice(&buf[..n]),
            Err(e) => return (out, Err(e)),
        }
    }
}

/// The reply that starts `bytes`, and the bytes after it; `Err` when no whole reply came.
pub async fn snapshot_reply(bytes: &[u8]) -> Result<(SnapshotResponse, Vec<u8>)> {
    let head = ValueReader::new(bytes, 64 << 10)
        .next()
        .await?
        .ok_or("closed without a reply")?;
    let reply = kiyome_codec::from_slice(&head)?;
    Ok((reply, bytes[head.len()..].to_vec()))
}

/// A `0x05` request: the reply, what followed it, and how the connection ended (`Err` for a
/// reset).
pub async fn snapshot_raw(
    addr: &str,
    header: &[u8],
    archive: Option<&[u8]>,
    half_close: bool,
) -> Result<(SnapshotResponse, Vec<u8>, io::Result<()>)> {
    let mut s = snapshot_open(addr, header, archive).await?;
    if half_close {
        let _ = s.shutdown().await;
    }
    let (bytes, end) = read_all(&mut s).await;
    let (reply, rest) = snapshot_reply(&bytes).await?;
    Ok((reply, rest, end))
}

/// A `0x05` request that ends cleanly: the reply and what followed it to EOF.
pub async fn snapshot_call(
    addr: &str,
    header: &[u8],
    archive: Option<&[u8]>,
    half_close: bool,
) -> Result<(SnapshotResponse, Vec<u8>)> {
    let (reply, rest, end) = snapshot_raw(addr, header, archive, half_close).await?;
    end?;
    Ok((reply, rest))
}

/// A `tracing` subscriber that keeps each event from INFO up (openraft and turmoil write GiB
/// below it), and those of a snapshot from DEBUG up, as `target message key=value ...`.
pub mod capture {
    use std::fmt::Write as _;
    use std::sync::{Arc, Mutex};

    use tracing::field::{Field, Visit};
    use tracing::span::{Attributes, Id, Record};
    use tracing::{Event, Level, Metadata, Subscriber};

    #[derive(Clone, Default)]
    pub struct Logs(Arc<Mutex<Vec<(Level, String)>>>);

    impl Logs {
        pub fn lines(&self) -> Vec<String> {
            let lines = self.0.lock().unwrap();
            lines.iter().map(|(_, l)| l.clone()).collect()
        }

        /// How many events at `level` contain `text`.
        pub fn count(&self, level: Level, text: &str) -> usize {
            let lines = self.0.lock().unwrap();
            let found = lines
                .iter()
                .filter(|(l, t)| *l == level && t.contains(text));
            found.count()
        }
    }

    struct Line(String);

    impl Visit for Line {
        fn record_debug(&mut self, f: &Field, v: &dyn std::fmt::Debug) {
            let _ = write!(self.0, " {}={v:?}", f.name());
        }

        fn record_str(&mut self, f: &Field, v: &str) {
            let _ = write!(self.0, " {}={v}", f.name());
        }
    }

    impl Subscriber for Logs {
        fn enabled(&self, m: &Metadata<'_>) -> bool {
            let debug = ["unsu_server::snapshot_conn", "unsu_server::coordinates"];
            *m.level()
                <= if debug.contains(&m.target()) {
                    Level::DEBUG
                } else {
                    Level::INFO
                }
        }
        fn new_span(&self, _: &Attributes<'_>) -> Id {
            Id::from_u64(1)
        }
        fn record(&self, _: &Id, _: &Record<'_>) {}
        fn record_follows_from(&self, _: &Id, _: &Id) {}
        fn event(&self, e: &Event<'_>) {
            let mut line = Line(e.metadata().target().to_owned());
            e.record(&mut line);
            self.0.lock().unwrap().push((*e.metadata().level(), line.0));
        }
        fn enter(&self, _: &Id) {}
        fn exit(&self, _: &Id) {}
    }
}

/// The text between the headings `from` and `to` of the log `w17`.
pub fn w17(from: &str, to: &str) -> &'static str {
    let log = include_str!("../../../../fixtures/api/server-agent/logs/w17-1.txt");
    let log = log.split_once(from).unwrap().1;
    log.split_once(to).unwrap().0
}
