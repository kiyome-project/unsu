//! The RPC port (ADR-0015, `rpc.md` §8.1): `0x04` sessions, the snapshot stream, internal
//! gRPC and the unsu Raft stream.

use std::collections::{HashMap, HashSet};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::Duration;

use kiyome_raft::network::{
    Envelope, Request as RaftRequest, Response, check_target, read_frame, write_frame,
};
use kiyome_raft::openraft::raft::AppendEntriesResponse;
use kiyome_raft::openraft::{BasicNode, Raft, RaftMetrics, SnapshotMeta};
use kiyome_rpc::rustls::pki_types::ServerName;
use kiyome_rpc::{
    Body, ChargedReply, Closed, Conn, ErrorReply, Handler, ListenerConfig, Report, serve_session,
};
use tokio::io::AsyncReadExt as _;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};
use unsu_config::{Config, RpcTls};
use unsu_rpc::{
    Endpoints, GO_RAFT_REASON_0X01, GO_RAFT_REASON_0X09, GO_RAFT_REASON_ALPN_FORWARDING,
    GO_RAFT_REASON_ALPN_RAFT, GROUP_LEN, Request, Route, RpcRouter, STOPPED, Target,
    authorize_server_conn, group_hex, session_config,
};

use crate::Server;
use crate::group::{GroupFile, follows_member, is_voter, serves};
use crate::grpc_conn::serve_grpc;
use crate::keyring::NOT_A_MEMBER;
use crate::raft::{Machine, TypeConfig, UNSU_RAFT_FRAME, logged};
use crate::rare::Rare;
use crate::server::Inner;
use crate::snapshot_conn::serve_snapshot;

/// The most `0x55` connections open at once from one peer IP; a peer's Raft sends one request
/// per connection and few at a time.
// ruling: M4c-Q48 (amended)
const RAFT_CONNS_PER_IP: usize = 4;

/// The most peer IPs whose refusal for another group is logged, so that many addresses fill
/// neither the memory nor the log.
const REFUSED_LOGGED: usize = 1024; // unsu value

/// The most connections of all clients together, however many files may be open (unsu value;
/// ruling M5-Q87).
const CONNS_MAX: u64 = 8192;

/// The connections of all clients together, where so many files may be open. HTTP takes a half of
/// them, the rest is for files, gossip and dials (ruling M5-Q87).
fn all_conns(open_files: u64) -> NonZeroUsize {
    let conns = (open_files / 4).min(CONNS_MAX);
    // Never 0, which would be no limit.
    usize::try_from(conns)
        .ok()
        .and_then(NonZeroUsize::new)
        .unwrap_or(NonZeroUsize::MIN)
}

/// Whether `ip` is the IP of a node of the Raft configuration, the last one that is known. A node
/// whose address is a name counts as none.
pub(crate) fn is_member(
    metrics: &watch::Receiver<RaftMetrics<u128, BasicNode>>,
    ip: IpAddr,
) -> bool {
    let m = metrics.borrow();
    m.membership_config
        .membership()
        .nodes()
        // ruling: M4c-Q113: compared as canonical IPs.
        .any(|(_, n)| {
            let a = n.addr.parse::<SocketAddr>();
            a.is_ok_and(|a| a.ip().to_canonical() == ip.to_canonical())
        })
}

/// The listener settings of `c`, for the server that has `metrics`.
pub(crate) fn listener_config(
    c: &Config,
    tls: Option<&RpcTls>,
    metrics: watch::Receiver<RaftMetrics<u128, BasicNode>>,
) -> ListenerConfig {
    // config.md §5.7: 100 by default; 0 sets no cap.
    let max_conns_per_ip = usize::try_from(c.limits.rpc_max_conns_per_client)
        .ok()
        .and_then(NonZeroUsize::new);
    ListenerConfig {
        // rpc.md §8.1: 5 s by default.
        handshake_timeout: c.limits.rpc_handshake_timeout,
        tls: tls.map(|t| Arc::clone(&t.server)),
        // It is fixed once for all; [`Serving::takes`] has what a reload can change.
        require_tls: false,
        max_conns_per_ip,
        // The system does not refuse this; 1024 is its usual limit.
        max_conns: Some(all_conns(unsu_sys::open_files().unwrap_or(1024))),
        // ruling: M5-Q87: each Raft request dials anew, so strangers must not take the servers'
        // places. Without a limit per address nobody is let past.
        uncounted: max_conns_per_ip.map(|_| {
            Arc::new(move |ip| is_member(&metrics, ip)) as Arc<dyn Fn(_) -> _ + Send + Sync>
        }),
        // ruling: M4c-Q5.
        drain: c.performance.leave_drain_time,
    }
}

/// Logs the connections of one listener. The first Go Raft connection it refuses is a WARN, and so
/// is the first accept error; the others are DEBUG lines, as a Go leader comes back every 2.5 s and
/// an accept that fails is tried again every second. A connection above the limit of all is a WARN
/// once a minute, and so is a client that is refused, as for want of a certificate (ruling M8-Q29);
/// not one that sends nothing, which can be a health check. `refused` counts those.
pub(crate) fn log_reports(refused: Rare) -> impl Fn(Report<Route>) {
    const GO_RAFT: [&str; 4] = [
        GO_RAFT_REASON_0X01,
        GO_RAFT_REASON_0X09,
        GO_RAFT_REASON_ALPN_RAFT,
        GO_RAFT_REASON_ALPN_FORWARDING,
    ];
    let warned = AtomicBool::new(false);
    let failed = AtomicBool::new(false);
    let full = Rare::default();
    move |report| match (&report.closed, report.peer) {
        (Some(Closed::Accept(e)), _) if !failed.swap(true, Ordering::Relaxed) => {
            // unsu text
            tracing::warn!("cannot accept a connection (further errors are logged at debug): {e}");
        }
        (Some(Closed::AtCapacity), Some(peer)) => {
            tracing::debug!(?report, "RPC connection");
            if let Some(left_out) = full.due() {
                // unsu text
                tracing::warn!(%peer, left_out, "too many open connections on the RPC port: a quarter of the open files (LimitNOFILE), at most {CONNS_MAX}. This one is closed, and further ones are until others end");
            }
        }
        (Some(Closed::Refused(reason)), Some(peer)) if GO_RAFT.contains(reason) => {
            if warned.swap(true, Ordering::Relaxed) {
                tracing::debug!(?report, "RPC connection");
            } else {
                // unsu text
                tracing::warn!(%peer, "connection refused (further ones are logged at debug): {reason}");
            }
        }
        (
            Some(
                closed @ (Closed::Refused(_)
                | Closed::Unknown(_)
                | Closed::TlsInTls(_)
                | Closed::NoTls(_)
                | Closed::PlainRefused(_)
                | Closed::NoAlpn
                | Closed::Handshake(_)
                | Closed::TooManyConns),
            ),
            Some(peer),
        ) => {
            tracing::debug!(?report, "RPC connection");
            warn_refused(&refused, peer, &closed.to_string());
        }
        _ => tracing::debug!(?report, "RPC connection"),
    }
}

fn warn_refused(refused: &Rare, peer: SocketAddr, reason: &str) {
    if let Some(left_out) = refused.due() {
        // unsu text
        tracing::warn!(%peer, left_out, reason = ?logged(reason), "refused a client on the RPC port");
    }
}

/// Serves the routed connections of one listener.
#[derive(Clone)]
pub(crate) struct Serving {
    /// Weak, so dropping every `Server` stops the listener.
    server: Weak<Inner>,
    /// The listener's read budget for `0x04` sessions (ruling M4c-Q33).
    budget: Arc<Semaphore>,
    /// The bytes all incoming Raft frames may hold together (ruling M4c-Q48 (amended)).
    raft_budget: Arc<Semaphore>,
    /// Open `0x55` connections by peer IP.
    raft_ips: IpSlots,
    /// Held by the one Raft request that runs while this server knows no group ID (ruling
    /// M4d-Q96): from the check of the frame until its ID is taken. What holds it waits for this
    /// server's Raft core and state machine only, so neither may ever wait for it.
    unnamed: Arc<tokio::sync::Mutex<()>>,
    /// The peers whose refusal is logged: for another group, as this voter knows no ID, and as
    /// this server is joining and follows another leader.
    foreign: Arc<LoggedPeers>,
    unknown: Arc<LoggedPeers>,
    outdated: Arc<LoggedPeers>,
    /// The name a Raft peer's certificate must carry, and whether it is checked (rpc.md §8.3).
    name: ServerName<'static>,
    verify_server_hostname: bool,
    tls: Option<RpcTls>,
    /// `verify_incoming` of the config, for a server without TLS: options built by hand fail closed.
    verify_incoming: bool,
    /// As [`log_reports`] has it.
    refused: Rare,
    /// How long a `0x55` connection may take for its length prefix.
    prefix_deadline: Duration,
    /// How long a `0x55` connection may stay open after its length prefix.
    raft_deadline: Duration,
    /// How long a `0x04` reply may take to be written (ruling M4d-Q7).
    write_deadline: Duration,
}

impl Serving {
    pub(crate) fn new(
        server: Weak<Inner>,
        budget: Arc<Semaphore>,
        raft_budget: Arc<Semaphore>,
        c: &Config,
        tls: Option<&RpcTls>,
        refused: Rare,
    ) -> Self {
        Self {
            server,
            budget,
            raft_budget,
            raft_ips: Arc::default(),
            unnamed: Arc::default(),
            foreign: Arc::default(),
            unknown: Arc::default(),
            outdated: Arc::default(),
            // Without TLS no name is checked.
            name: tls.map_or(ServerName::IpAddress(Ipv4Addr::UNSPECIFIED.into()), |t| {
                t.server_name.clone()
            }),
            // From the config too: without TLS, `authorize_server_conn` then refuses.
            verify_server_hostname: c.tls.internal_rpc.verify_server_hostname
                || tls.is_some_and(|t| t.verify_server_hostname),
            tls: tls.cloned(),
            verify_incoming: c.tls.internal_rpc.verify_incoming,
            refused,
            // ruling: M4c-Q48 (amended): the length prefix within limits.rpc_handshake_timeout
            // (rpc.md §8.1, 5 s).
            prefix_deadline: c.limits.rpc_handshake_timeout,
            // ruling: the frame and the reply within
            // limits.rpc_client_timeout (config.md §5.7, 60 s).
            raft_deadline: c.limits.rpc_client_timeout,
            // ruling: M4d-Q7: limits.rpc_client_timeout (config.md §5.7, 60 s).
            write_deadline: c.limits.rpc_client_timeout,
        }
    }

    /// Whether `conn` may speak: with `verify_incoming` a plain one may not (rpc.md §8.1), as of its
    /// beginning.
    fn takes(&self, conn: &Conn<Route>) -> bool {
        conn.tls.is_some() || !self.verifies()
    }

    /// Whether `verify_incoming` is on now.
    fn verifies(&self) -> bool {
        let verifies = |t: &RpcTls| t.verify_incoming();
        self.tls.as_ref().map_or(self.verify_incoming, verifies)
    }
}

impl Handler<Route> for Serving {
    async fn handle(&self, conn: Conn<Route>) {
        if !self.takes(&conn) {
            // unsu text
            let reason = "TLS is required, as verify_incoming is on";
            return warn_refused(&self.refused, conn.peer, reason);
        }
        match conn.route {
            Route::Rpc => {
                let mut cfg = session_config(Arc::clone(&self.budget), self.write_deadline);
                cfg.draining = Some(conn.draining.clone());
                let named = authorize_server_conn(
                    conn.tls.as_ref(),
                    &self.name,
                    self.verify_server_hostname,
                );
                let has_cert = conn.tls.as_ref().is_some_and(|t| !t.peer_certs.is_empty());
                let router = RpcRouter(Endpoint {
                    server: self.server.clone(),
                    verified: has_cert && self.verifies(),
                    refused: self.refused.clone(),
                    from_server: named.is_ok(),
                });
                if let Err(e) = serve_session(conn.io, conn.peer, router, cfg).await {
                    let e = logged(&e.to_string());
                    tracing::debug!("RPC session from {}: {e:?}", conn.peer);
                }
            }
            Route::Raft => {
                let peer = conn.peer;
                if let Err(why) = self.raft(conn).await {
                    tracing::debug!("Raft connection from {peer}: {:?}", logged(&why));
                }
            }
            Route::Snapshot | Route::ForwardedSnapshot => {
                if let Some(inner) = self.server.upgrade() {
                    serve_snapshot(Server(inner), conn).await;
                }
            }
            Route::Grpc => {
                if let Some(inner) = self.server.upgrade() {
                    serve_grpc(Server(inner), conn).await;
                }
            }
        }
    }
}

impl Serving {
    /// Serves one `0x55` connection (ruling M4c-Q48 (amended)): the peer's group ID (ruling
    /// M4d-Q94), then one request, read and answered as `kiyome_raft::network::serve` does.
    async fn raft(&self, conn: Conn<Route>) -> Result<(), String> {
        // (a) A few connections per peer IP.
        let slot = IpSlot::take(&self.raft_ips, conn.peer.ip(), RAFT_CONNS_PER_IP)
            // unsu text
            .ok_or("too many Raft connections from this address")?;
        // (b) The peer's certificate name, before any byte is read (rpc.md §8.3).
        authorize_server_conn(conn.tls.as_ref(), &self.name, self.verify_server_hostname)?;
        let (raft, machine, group, requests, stop) = self
            .server
            .upgrade()
            .map(|s| {
                let (machine, requests) = (s.machine.clone(), s.raft_requests.clone());
                let (raft, group) = (s.raft.clone(), s.group.clone());
                (raft, machine, group, requests, s.stop.clone())
            })
            .ok_or("server stopped")?;
        // (c) The group ID and the length prefix within the handshake timeout.
        let (mut read, write) = tokio::io::split(conn.io);
        let (mut theirs, mut prefix) = ([0; GROUP_LEN], [0u8; 4]);
        let head = async {
            read.read_exact(&mut theirs).await?;
            read.read_exact(&mut prefix).await
        };
        tokio::time::timeout(self.prefix_deadline, head)
            .await
            // unsu text
            .map_err(|_| "no frame length within the handshake timeout".to_owned())?
            .map_err(|e| e.to_string())?;
        // (d) No frame of another group (ruling M4d-Q96).
        let theirs = Some(theirs).filter(|id| *id != [0; GROUP_LEN]);
        let own = group.group().get();
        if own.is_some() && theirs.is_some() && own != theirs {
            return Err(self.other_group(conn.peer, own, theirs));
        }
        // (e) No frame above what unsu sends (ruling M4c-Q29).
        let len = u32::from_be_bytes(prefix);
        if len > UNSU_RAFT_FRAME {
            // unsu text
            return Err(format!("frame of {len} bytes is over {UNSU_RAFT_FRAME}"));
        }
        // (f) The announced length from the Raft budget, or refused.
        let permits = Arc::clone(&self.raft_budget)
            .try_acquire_many_owned(len)
            // unsu text
            .map_err(|_| "Raft receive budget exhausted".to_owned())?;
        // (g) `read_frame` reads the prefix itself, so it is replayed in front of the rest, which
        // is capped at the announced length.
        let replayed = std::io::Cursor::new(prefix).chain(read.take(u64::from(len)));
        let served = async {
            let mut write = write;
            let mut replayed = replayed;
            let frame = read_frame(&mut replayed).await;
            let envelope: Envelope<TypeConfig> = frame.map_err(|e| e.to_string())?;
            check_target(&envelope, &raft.metrics().borrow().id).map_err(|e| e.to_string())?;
            // Before the ID is known, one request at a time. The deadline and the server's stop
            // end the wait, and with it the slot and the budget.
            let mut alone = None;
            if group.group().get().is_none() {
                let lock = Arc::clone(&self.unnamed).lock_owned();
                alone = Some(
                    stop.run_until_cancelled(lock)
                        .await
                        .ok_or("server stopped")?,
                );
            }
            // The request before this one gave the ID, which never changes.
            if group.group().get().is_some() {
                alone = None;
            }
            let request = envelope.request;
            let joining = self
                .admit(&raft, &machine, &group, theirs, conn.peer, &request)
                .await?;
            // A task of its own, with all it holds: the deadline of the connection ends neither a
            // long install nor the ID that follows it. The server's stop waits for it.
            let run = async move {
                let _held = (slot, permits, alone);
                run(raft, group, theirs, conn.peer, request, joining).await
            };
            let response = requests.spawn(run).await.map_err(|e| e.to_string())?;
            let (response, led) = response.inspect_err(|_| {
                if self.outdated.first(conn.peer.ip()) {
                    // unsu text
                    tracing::warn!(peer = %conn.peer, "Raft connection closed: this server is joining, and follows another leader with a higher vote; if this lasts, empty its data directory");
                }
            })?;
            let written = write_frame(&mut write, &response).await;
            written.map_err(|e| e.to_string())?;
            Ok(led)
        };
        let served = match tokio::time::timeout(self.raft_deadline, served).await {
            Ok(r) => r,
            // unsu text
            Err(_) => Err("no frame within the client timeout".to_owned()),
        };
        // rulings: M4c-Q62, M5-Q9: `LastContact` counts from here.
        if served == Ok(true)
            && let Some(inner) = self.server.upgrade()
        {
            Server(inner).contact();
        }
        served.map(drop)
    }

    /// Refuses `request` unless [`serves`] lets it (ruling M4d-Q96). For [`run`]: the newest
    /// snapshot of this server, if the request can make it part of the sender's group: it knows no
    /// ID, and it is no voter yet.
    ///
    /// The backlog of a server without an ID can hold the `Group` entry, and gives the ID without
    /// `unnamed`, so also between this check and Raft's turn. A server that is no voter therefore
    /// serves only its leader until it has applied what is committed: after that nothing commits
    /// but by a frame, and those wait for `unnamed`. A voter is left out: it would stop elections.
    ///
    /// Not `kiyome_raft::network::serve_with`: the vote in the frame decides before Raft runs.
    async fn admit(
        &self,
        raft: &Raft<TypeConfig>,
        machine: &Machine,
        group: &GroupFile,
        theirs: Option<[u8; GROUP_LEN]>,
        peer: SocketAddr,
        request: &RaftRequest<TypeConfig>,
    ) -> Result<Option<Meta>, String> {
        let own = group.group().get();
        if own.is_some() && own == theirs {
            return Ok(None);
        }
        let me = raft.metrics().borrow().id;
        let vote = match request {
            RaftRequest::Append(rpc) => rpc.vote,
            RaftRequest::Vote(rpc) | RaftRequest::PreVote(rpc) => rpc.vote,
            RaftRequest::Snapshot(rpc) => rpc.vote,
        };
        let state = raft.with_raft_state(|st| {
            let members = Arc::clone(st.membership_state.effective());
            let snapshot = st.snapshot_meta.clone();
            (members, *st.vote_ref(), st.committed, snapshot)
        });
        let (members, current, committed, snapshot) = state.await.map_err(|e| e.to_string())?;
        let members = members.membership();
        // The ID last: a `Group` entry gives it before it counts as applied.
        let behind = committed > machine.applied();
        let own = group.group().get();
        let joining = own.is_none() && !is_voter(members, me);
        if joining && behind && vote != current {
            // unsu text
            return Err("not this server's leader, and its log is not applied yet".to_owned());
        }
        if joining {
            let server = self.server.upgrade().ok_or("server stopped")?;
            if !Server(server).may_join(theirs, peer) {
                // unsu text
                return Err("joining, and not all servers here are of the sender's group".into());
            }
        }
        if serves(own, theirs, vote.leader_id.node_id, members, me) {
            return Ok(joining.then_some(snapshot));
        }
        Err(self.other_group(peer, own, theirs))
    }

    /// Logs a connection closed for its group ID, once per peer IP, and says why it is closed.
    fn other_group(
        &self,
        peer: SocketAddr,
        own: Option<[u8; GROUP_LEN]>,
        theirs: Option<[u8; GROUP_LEN]>,
    ) -> String {
        let hex = |id: Option<_>| id.map_or_else(|| "unknown".to_owned(), |id| group_hex(&id));
        let other = hex(theirs);
        if own.is_some() {
            if self.foreign.first(peer.ip()) {
                // unsu text
                tracing::warn!(own = %hex(own), %other, %peer, "Raft connection from another group refused");
            }
        } else if self.unknown.first(peer.ip()) {
            // unsu text
            tracing::error!(%other, %peer, "Raft connection refused: this voter knows no Raft group ID and not the sender (raft/group is lost?); it needs a leader that it knows, or an empty data directory");
        }
        "not of this server's Raft group".to_owned() // unsu text
    }
}

/// The peer IPs that one kind of refusal was logged for.
#[derive(Default)]
struct LoggedPeers(Mutex<HashSet<IpAddr>>);

impl LoggedPeers {
    /// Whether a refusal of `ip` is the first one, to be logged. Past [`REFUSED_LOGGED`]
    /// addresses it logs once that no more are.
    fn first(&self, ip: IpAddr) -> bool {
        let mut logged = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if logged.len() > REFUSED_LOGGED || !logged.insert(ip.to_canonical()) {
            return false;
        }
        if logged.len() > REFUSED_LOGGED {
            // unsu text
            tracing::warn!(
                "Raft connections refused from more than {REFUSED_LOGGED} addresses: no further address is logged"
            );
            return false;
        }
        true
    }
}

/// Open slots by peer IP, and the bytes they hold.
pub(crate) type IpSlots = Arc<Mutex<HashMap<IpAddr, Open>>>;

/// One IP's open slots and the bytes charged to them ([`IpSlot::charge`]).
#[derive(Default)]
pub(crate) struct Open {
    slots: usize,
    bytes: usize,
}

/// One of at most `max` slots of a peer IP (a `0x55` connection, a forwarded blocking read);
/// dropping it frees the slot and the bytes charged to it.
pub(crate) struct IpSlot {
    ips: IpSlots,
    ip: IpAddr,
    bytes: usize,
}

impl IpSlot {
    pub(crate) fn take(ips: &IpSlots, ip: IpAddr, max: usize) -> Option<Self> {
        // ruling: M4c-Q113: an IPv4-mapped IPv6 source counts as its IPv4 address.
        let ip = ip.to_canonical();
        let mut open = ips.lock().unwrap_or_else(PoisonError::into_inner);
        let n = open.entry(ip).or_default();
        if n.slots >= max {
            return None;
        }
        n.slots += 1;
        Some(Self {
            ips: Arc::clone(ips),
            ip,
            bytes: 0,
        })
    }

    /// Charges `bytes` to the IP until this slot is dropped, unless the IP's slots would then
    /// hold more than `max` bytes; `false` then, and nothing is charged.
    pub(crate) fn charge(&mut self, bytes: usize, max: usize) -> bool {
        let mut open = self.ips.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(n) = open.get_mut(&self.ip) else {
            return false;
        };
        match n.bytes.checked_add(bytes) {
            Some(total) if total <= max => {
                n.bytes = total;
                self.bytes += bytes;
                true
            }
            _ => false,
        }
    }
}

impl Drop for IpSlot {
    fn drop(&mut self) {
        let mut open = self.ips.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(n) = open.get_mut(&self.ip) {
            n.slots -= 1;
            n.bytes -= self.bytes;
            if n.slots == 0 {
                open.remove(&self.ip);
            }
        }
    }
}

/// Write slots by client IP (rulings M4c-Q110 (amended), Q113): a semaphore per IP, waited on
/// in FIFO order, one wake-up per freed slot. An IP's entry goes once no write holds or waits
/// for one of its slots.
#[derive(Default)]
pub(crate) struct WriteSlots(Mutex<HashMap<IpAddr, WriteEntry>>);

/// One IP's slots, and the writes that hold or wait for one.
struct WriteEntry {
    slots: Arc<Semaphore>,
    cap: usize,
    users: usize,
    waiting: usize,
}

/// A write that holds or waits for a slot of `ip`; dropping it ends that.
struct WriteUser {
    slots: Arc<WriteSlots>,
    ip: IpAddr,
    waiting: bool,
}

impl Drop for WriteUser {
    fn drop(&mut self) {
        let mut ips = self.slots.lock();
        if let Some(e) = ips.get_mut(&self.ip) {
            e.users -= 1;
            e.waiting -= usize::from(self.waiting);
            if e.users == 0 {
                ips.remove(&self.ip);
            }
        }
    }
}

/// A write slot of a client IP; dropping it frees the slot for the IP's first waiter.
pub(crate) struct WriteSlot {
    _permit: OwnedSemaphorePermit,
    _user: WriteUser,
}

/// Why no write slot was given.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum NoSlot {
    /// `wait_max` writes already wait for one of the IP's slots.
    Full,
    /// The IP's semaphore was closed; it never is.
    Closed,
}

impl WriteSlots {
    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<IpAddr, WriteEntry>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// One of `cap` slots of `ip`, waiting in FIFO order behind at most `wait_max` other
    /// writes, or [`NoSlot::Full`] at once. `cap` applies when the IP has no entry yet.
    pub(crate) async fn take(
        self: &Arc<Self>,
        ip: IpAddr,
        cap: usize,
        wait_max: usize,
    ) -> Result<WriteSlot, NoSlot> {
        // ruling: M4c-Q113: an IPv4-mapped IPv6 source counts as its IPv4 address.
        let ip = ip.to_canonical();
        let (slots, now, mut user) = {
            let mut ips = self.lock();
            let e = ips.entry(ip).or_insert_with(|| WriteEntry {
                slots: Arc::new(Semaphore::new(cap)),
                cap,
                users: 0,
                waiting: 0,
            });
            // A free permit means nobody waits: freed permits go to waiters first.
            let now = Arc::clone(&e.slots).try_acquire_owned().ok();
            if now.is_none() {
                if e.waiting >= wait_max {
                    return Err(NoSlot::Full);
                }
                e.waiting += 1;
            }
            e.users += 1;
            let user = WriteUser {
                slots: Arc::clone(self),
                ip,
                waiting: now.is_none(),
            };
            (Arc::clone(&e.slots), now, user)
        };
        let permit = if let Some(p) = now {
            p
        } else {
            let p = slots.acquire_owned().await.map_err(|_| NoSlot::Closed)?;
            if let Some(e) = self.lock().get_mut(&ip) {
                e.waiting -= 1;
            }
            user.waiting = false;
            p
        };
        Ok(WriteSlot {
            _permit: permit,
            _user: user,
        })
    }

    /// The slots held now, all IPs together.
    pub(crate) fn held(&self) -> usize {
        self.lock()
            .values()
            .map(|e| e.cap - e.slots.available_permits())
            .sum()
    }
}

/// The endpoints through a weak reference to the server.
#[derive(Clone)]
struct Endpoint {
    server: Weak<Inner>,
    /// Whether the caller had to show a certificate, and did.
    verified: bool,
    /// As [`log_reports`] has it.
    refused: Rare,
    /// Whether the caller may be a server, as for Raft. Client agents have certificates of the same
    /// CA, and what only servers send ends a term or serves reads as the leader's.
    from_server: bool,
}

impl Endpoints for Endpoint {
    fn call(
        &self,
        request: Request,
        body: Body,
        peer: SocketAddr,
        forwarded: bool,
    ) -> impl Future<Output = ChargedReply> + Send {
        let server = self.server.upgrade();
        async move {
            match server {
                // ruling: M13-Q19d
                Some(inner)
                    if matches!(request, Request::InternalKeyringOperation(_))
                        && !self.verified
                        && !Server(Arc::clone(&inner)).gives_keys_to(peer.ip()) =>
                {
                    warn_refused(&self.refused, peer, NOT_A_MEMBER);
                    Err(ErrorReply::from(NOT_A_MEMBER))
                }
                Some(inner) => Server(inner).handle(request, body, peer, forwarded).await,
                None => Err(ErrorReply::from(STOPPED)),
            }
        }
    }

    fn takes(&self, to: &Target) -> bool {
        if !self.from_server {
            // unsu text
            tracing::debug!("refusing a forwarded call: the certificate is not a server's");
            return false;
        }
        // A stopped server answers the call itself.
        self.server
            .upgrade()
            .is_none_or(|inner| Server(inner).takes(to))
    }
}

type Meta = SnapshotMeta<u128, BasicNode>;

/// Runs `request` and then takes `theirs`, before the answer goes out, if this server knows no
/// ID and the sender leads it (ruling M4d-Q96): after a matched append of a leader that is a
/// member; or, for a server that was `joining` with that newest snapshot, after a snapshot that
/// replaced it, or after entries that made it a voter. Such a server lets that leader replace all
/// it has. The leader need be no member yet, if it joined later than what it sent: without the ID
/// it would be refused from then on.
///
/// With the answer comes whether this server accepted the sender as its leader, which makes the
/// request a contact (ruling M5-Q9).
///
/// # Errors
/// Why the connection is closed without an answer: a server that was `joining` when the frame came
/// tells no leader of a higher vote. Two groups may be adding it, and a leader follows the leader
/// that such a vote names. One that was replaced in its own group learns it from the voters.
async fn run(
    raft: Raft<TypeConfig>,
    group: GroupFile,
    theirs: Option<[u8; GROUP_LEN]>,
    peer: SocketAddr,
    request: RaftRequest<TypeConfig>,
    joining: Option<Meta>,
) -> Result<(Response<TypeConfig>, bool), String> {
    let me = raft.metrics().borrow().id;
    let joins = joining.is_some();
    // The vote of an append that can match: a heartbeat without a log ID succeeds on any log.
    let (append, sent, vote) = match &request {
        RaftRequest::Append(rpc) => {
            let matches = rpc.prev_log_id.is_some() || !rpc.entries.is_empty();
            (matches.then_some(rpc.vote), None, rpc.vote)
        }
        RaftRequest::Vote(rpc) | RaftRequest::PreVote(rpc) => (None, None, rpc.vote),
        RaftRequest::Snapshot(rpc) => (None, Some(rpc.meta.clone()), rpc.vote),
    };
    // ruling: M4d-Q114: a chunk comes behind a heartbeat with its vote. That names no log ID, so
    // it takes no group ID either, as `append` above.
    let response = kiyome_raft::respond(&raft, request).await;
    let succeeded = matches!(
        response,
        Response::Append(Ok(
            AppendEntriesResponse::Success | AppendEntriesResponse::PartialSuccess(_)
        )) | Response::Snapshot(Ok(_))
    );
    if succeeded
        && group.group().get().is_none()
        && let Some(id) = theirs
    {
        let leads = raft.with_raft_state(move |st| {
            let members = st.membership_state.effective().membership();
            match (append, sent) {
                // Nothing else runs meanwhile, so it became a voter by these entries.
                (Some(vote), _) => {
                    follows_member(&vote, st.vote_ref(), members, me)
                        || joining.is_some() && is_voter(members, me)
                }
                // openraft answers a snapshot that it skips, and each chunk, with success too.
                // The vote says nothing here: this server may have granted a vote request that
                // waited for the install.
                (None, Some(sent)) => {
                    st.snapshot_meta == sent && joining.is_some_and(|before| before != sent)
                }
                (None, None) => false,
            }
        });
        // A Raft that stopped follows nobody.
        if leads.await.unwrap_or(false) && group.keep(id) {
            // unsu text
            tracing::info!(group = %group_hex(&id), source = "leader", %peer, "Raft group ID taken");
        }
    }
    // `None` for a vote request too: a candidate takes the term from the answer, and no leader.
    let higher = match &response {
        Response::Append(Ok(r)) => Some(matches!(r, AppendEntriesResponse::HigherVote(_))),
        Response::Snapshot(Ok(r)) => Some(r.vote > vote),
        _ => None,
    };
    if higher == Some(true) && joins {
        // unsu text
        return Err("this server is joining, and follows another leader".to_owned());
    }
    Ok((response, higher == Some(false)))
}

#[cfg(test)]
mod tests {
    use std::net::Ipv6Addr;

    use kiyome_raft::openraft::{Membership, StoredMembership};

    use crate::support::capture::Logs;

    use super::*;

    const IP: IpAddr = IpAddr::V4(Ipv4Addr::new(192, 0, 2, 1));

    // req: ARC-6, WIRE-004
    #[test]
    fn a_quarter_of_the_open_files_are_for_connections() {
        // ruling: M5-Q87
        for (files, conns) in [
            (0, 1),
            (1024, 256),
            (32_764, 8191),
            (32_768, 8192),
            (524_288, 8192),
            (u64::MAX, 8192),
        ] {
            assert_eq!(all_conns(files).get(), conns);
        }
    }

    // req: ARC-6, WIRE-004
    #[test]
    fn members_are_not_counted() {
        // ruling: M5-Q87
        let mut metrics = RaftMetrics::new_initial(1);
        let (sender, receiver) = watch::channel(metrics.clone());
        let hook = |max: u32| {
            let limit = format!("limits {{ rpc_max_conns_per_client = {max} }}");
            let c = crate::support::config(std::path::Path::new("/d"), "", &limit);
            listener_config(&c, None, receiver.clone()).uncounted
        };
        // Such a peer would have no limit at all.
        assert!(hook(0).is_none());
        let uncounted = hook(100).unwrap();
        // Before the membership is known.
        assert!(!uncounted(IP));
        // A voter, two learners.
        let nodes = [
            "192.0.2.1:8300",
            "[2001:db8::1]:8300",
            "192.0.2.3.example:8300",
        ];
        let nodes: std::collections::BTreeMap<_, _> =
            (1..).zip(nodes.map(BasicNode::new)).collect();
        let members = Membership::new(vec![[1].into()], nodes);
        metrics.membership_config = Arc::new(StoredMembership::new(None, members));
        sender.send(metrics).unwrap();
        for (ip, passes) in [
            ("192.0.2.1", true),
            ("::ffff:192.0.2.1", true),
            ("2001:db8::1", true),
            ("2001:db8::2", false),
            ("192.0.2.3", false),
        ] {
            assert_eq!(uncounted(ip.parse().unwrap()), passes, "{ip}");
        }
    }

    // req: RFT-004
    #[test]
    fn a_refusal_is_logged_once_per_address_up_to_a_bound() {
        let (peers, logs) = (LoggedPeers::default(), Logs::default());
        let lines = logs.clone();
        let ip = |n: usize| IpAddr::from(Ipv4Addr::from(u32::try_from(n).unwrap()));
        tracing::subscriber::with_default(logs, || {
            for n in 0..REFUSED_LOGGED {
                assert!(peers.first(ip(n)) && !peers.first(ip(n)));
            }
            assert_eq!(lines.lines().len(), 0);
            for n in 0..REFUSED_LOGGED + 3 {
                assert!(!peers.first(ip(n)));
            }
        });
        // Said once.
        assert_eq!(lines.lines().len(), 1);
    }

    // req: ARC-6
    #[tokio::test(start_paused = true)]
    async fn slot_waits_are_fifo_and_wake_one() {
        let slots = Arc::new(WriteSlots::default());
        let mut held = slots.take(IP, 1, 8).await.unwrap();
        let order = Arc::new(Mutex::new(Vec::new()));
        let mut waiters = Vec::new();
        for i in 0..3 {
            let (s, o) = (Arc::clone(&slots), Arc::clone(&order));
            waiters.push(tokio::spawn(async move {
                let slot = s.take(IP, 1, 8).await.unwrap();
                o.lock().unwrap().push(i);
                slot
            }));
            // Each waiter queues before the next one starts.
            tokio::task::yield_now().await;
        }
        // ruling: M4c-Q113: a freed slot wakes exactly one waiter, the first in line.
        for (i, waiter) in waiters.into_iter().enumerate() {
            drop(held);
            for _ in 0..3 {
                tokio::task::yield_now().await;
            }
            assert_eq!(*order.lock().unwrap(), (0..=i).collect::<Vec<_>>());
            assert_eq!(slots.held(), 1);
            held = waiter.await.unwrap();
        }
    }

    // req: ARC-6
    #[tokio::test(start_paused = true)]
    async fn waiters_beyond_the_bound_are_refused() {
        let slots = Arc::new(WriteSlots::default());
        let _held = slots.take(IP, 1, 2).await.unwrap();
        let waiters: Vec<_> = (0..2)
            .map(|_| {
                let s = Arc::clone(&slots);
                tokio::spawn(async move { s.take(IP, 1, 2).await.map(drop) })
            })
            .collect();
        tokio::task::yield_now().await;
        // ruling: M4c-Q113: two wait, the third is refused at once.
        assert_eq!(slots.take(IP, 1, 2).await.err(), Some(NoSlot::Full));
        for w in waiters {
            w.abort();
        }
    }

    // req: ARC-6
    #[tokio::test(start_paused = true)]
    async fn ipv4_mapped_source_counts_as_ipv4() {
        let slots = Arc::new(WriteSlots::default());
        let mapped = IpAddr::V6(Ipv6Addr::new(0, 0, 0, 0, 0, 0xffff, 0xc000, 0x0201));
        let _held = slots.take(IP, 1, 0).await.unwrap();
        // ruling: M4c-Q113: the same IP, so no slot is left and no wait is allowed.
        assert_eq!(slots.take(mapped, 1, 0).await.err(), Some(NoSlot::Full));
    }

    // req: ARC-6
    #[test]
    fn ip_slot_bytes_are_capped_per_ip_and_freed_with_the_slot() {
        let ips = IpSlots::default();
        let (mut a, mut b) = (
            IpSlot::take(&ips, IP, 8).unwrap(),
            IpSlot::take(&ips, IP, 8).unwrap(),
        );
        // ruling: M4d-Q40 (b): the IP's slots together hold at most `max` bytes.
        assert!(a.charge(600, 1000));
        assert!(!b.charge(401, 1000));
        assert!(b.charge(400, 1000));
        drop(a);
        assert!(b.charge(600, 1000));
        drop(b);
        assert!(ips.lock().unwrap().is_empty());
        let mut c = IpSlot::take(&ips, IP, 8).unwrap();
        assert!(c.charge(1000, 1000));
    }

    // req: ARC-6
    #[tokio::test(start_paused = true)]
    async fn unused_entries_are_removed() {
        let slots = Arc::new(WriteSlots::default());
        let held = slots.take(IP, 1, 1).await.unwrap();
        let waiter = {
            let s = Arc::clone(&slots);
            tokio::spawn(async move { s.take(IP, 1, 1).await.map(drop) })
        };
        tokio::task::yield_now().await;
        waiter.abort();
        let _ = waiter.await;
        drop(held);
        assert!(slots.lock().is_empty());
    }
}
