//! The RPC port (ADR-0015, `rpc.md` §8.1): `0x04` sessions, the snapshot stream, internal
//! gRPC and the unsu Raft stream.

use std::collections::{HashMap, HashSet};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::Duration;

use kiyome_raft::network::{
    Envelope, Request as RaftRequest, Response, check_target, read_frame, write_frame,
};
use kiyome_raft::openraft::raft::AppendEntriesResponse;
use kiyome_raft::openraft::{BasicNode, Raft, SnapshotMeta};
use kiyome_rpc::rustls::pki_types::ServerName;
use kiyome_rpc::{Body, ChargedReply, Conn, ErrorReply, Handler, ListenerConfig, serve_session};
use tokio::io::{AsyncRead, AsyncReadExt as _};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use unsu_config::{Config, RpcTls};
use unsu_rpc::{
    Endpoints, GROUP_LEN, Request, Route, RpcRouter, authorize_server_conn, group_hex,
    session_config,
};

use crate::Server;
use crate::group::{GroupFile, follows_member, serves};
use crate::grpc_conn::serve_grpc;
use crate::raft::{TypeConfig, UNSU_RAFT_FRAME};
use crate::server::Inner;
use crate::snapshot_conn::serve_snapshot;

/// The most `0x55` connections open at once from one peer IP; a peer's Raft sends one request
/// per connection and few at a time.
// ruling: M4c-Q48 (amended)
const RAFT_CONNS_PER_IP: usize = 4;

/// The most peer IPs whose refusal for another group is logged, so that many addresses fill
/// neither the memory nor the log.
const REFUSED_LOGGED: usize = 1024; // unsu value

/// The listener settings of `c`.
pub(crate) fn listener_config(c: &Config, tls: Option<&RpcTls>) -> ListenerConfig {
    ListenerConfig {
        // rpc.md §8.1: 5 s by default.
        handshake_timeout: c.limits.rpc_handshake_timeout,
        tls: tls.map(|t| Arc::clone(&t.server)),
        // rpc.md §8.1: with verify_incoming every plain byte the table does not allow is refused.
        // Read from the config too, so options built by hand fail closed (review B M1).
        require_tls: c.tls.internal_rpc.verify_incoming || tls.is_some_and(|t| t.verify_incoming),
        // config.md §5.7: 100 by default; 0 sets no cap.
        max_conns_per_ip: usize::try_from(c.limits.rpc_max_conns_per_client)
            .ok()
            .and_then(NonZeroUsize::new),
        max_conns: None,
        // ruling: M4c-Q5.
        drain: c.performance.leave_drain_time,
    }
}

/// Serves the routed connections of one listener.
#[derive(Clone)]
pub(crate) struct Serving {
    /// Weak, so dropping every `Server` stops the listener (review M3).
    server: Weak<Inner>,
    /// The listener's read budget for `0x04` sessions (ruling M4c-Q33).
    budget: Arc<Semaphore>,
    /// The bytes all incoming Raft frames may hold together (ruling M4c-Q48 (amended)).
    raft_budget: Arc<Semaphore>,
    /// Open `0x55` connections by peer IP.
    raft_ips: IpSlots,
    /// The peer IPs whose refusal for another group is logged (ruling M4d-Q96).
    refused: Arc<Mutex<HashSet<IpAddr>>>,
    /// The name a Raft peer's certificate must carry, and whether it is checked (rpc.md §8.3).
    name: ServerName<'static>,
    verify_server_hostname: bool,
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
    ) -> Self {
        Self {
            server,
            budget,
            raft_budget,
            raft_ips: Arc::default(),
            refused: Arc::default(),
            // Without TLS no name is checked.
            name: tls.map_or(ServerName::IpAddress(Ipv4Addr::UNSPECIFIED.into()), |t| {
                t.server_name.clone()
            }),
            // From the config too: without TLS, `authorize_server_conn` then refuses (review B M1).
            verify_server_hostname: c.tls.internal_rpc.verify_server_hostname
                || tls.is_some_and(|t| t.verify_server_hostname),
            // ruling: M4c-Q48 (amended): the length prefix within limits.rpc_handshake_timeout
            // (rpc.md §8.1, 5 s).
            prefix_deadline: c.limits.rpc_handshake_timeout,
            // ruling: Task 11 review M5: the frame and the reply within
            // limits.rpc_client_timeout (config.md §5.7, 60 s).
            raft_deadline: c.limits.rpc_client_timeout,
            // ruling: M4d-Q7: limits.rpc_client_timeout (config.md §5.7, 60 s).
            write_deadline: c.limits.rpc_client_timeout,
        }
    }
}

impl Handler<Route> for Serving {
    async fn handle(&self, conn: Conn<Route>) {
        match conn.route {
            Route::Rpc => {
                let mut cfg = session_config(Arc::clone(&self.budget), self.write_deadline);
                cfg.draining = Some(conn.draining.clone());
                let router = RpcRouter(Endpoint(self.server.clone()));
                if let Err(e) = serve_session(conn.io, conn.peer, router, cfg).await {
                    tracing::debug!("RPC session from {}: {e}", conn.peer);
                }
            }
            Route::Raft => {
                let peer = conn.peer;
                if let Err(why) = self.raft(conn).await {
                    tracing::debug!("Raft connection from {peer}: {why}");
                }
            }
            Route::Snapshot => {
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
        let (raft, group, requests) = self
            .server
            .upgrade()
            .map(|s| (s.raft.clone(), s.group.clone(), s.raft_requests.clone()))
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
            let peer = conn.peer;
            let request = self.request(&raft, &group, theirs, peer, replayed).await?;
            // A task of its own, with its slot and budget: the deadline of the connection ends
            // neither a long install nor the ID that follows it. The server's stop waits for it.
            let run = async move {
                let _held = (slot, permits);
                run(raft, group, theirs, peer, request).await
            };
            let response = requests.spawn(run).await.map_err(|e| e.to_string())?;
            let written = write_frame(&mut write, &response).await;
            written.map_err(|e| e.to_string())
        };
        let served = match tokio::time::timeout(self.raft_deadline, served).await {
            Ok(r) => r,
            // unsu text
            Err(_) => Err("no frame within the client timeout".to_owned()),
        };
        // ruling: M4c-Q62: `LastContact` counts from here.
        if served.is_ok()
            && let Some(inner) = self.server.upgrade()
        {
            Server(inner).contact();
        }
        served
    }

    /// Reads the request, for [`run`], and refuses it unless [`serves`] lets it (ruling M4d-Q96).
    ///
    /// Not `kiyome_raft::network::serve_with`: the vote in the frame decides before Raft runs.
    async fn request(
        &self,
        raft: &Raft<TypeConfig>,
        group: &GroupFile,
        theirs: Option<[u8; GROUP_LEN]>,
        peer: SocketAddr,
        mut read: impl AsyncRead + Unpin,
    ) -> Result<Admitted, String> {
        let me = raft.metrics().borrow().id;
        let envelope: Envelope<TypeConfig> =
            read_frame(&mut read).await.map_err(|e| e.to_string())?;
        check_target(&envelope, &me).map_err(|e| e.to_string())?;
        // The snapshot sent, for a server that knows no ID yet.
        let (vote, mut installs) = match &envelope.request {
            RaftRequest::Append(rpc) => (rpc.vote, None),
            RaftRequest::Vote(rpc) => (rpc.vote, None),
            RaftRequest::Snapshot(rpc) => (rpc.vote, Some(rpc.meta.clone())),
        };
        // Read again: it may have become known while the frame arrived.
        let own = group.group().get();
        if own != theirs {
            let state = raft.with_raft_state(move |st| {
                let members = st.membership_state.effective().membership();
                // New to a server that is no voter.
                let voter = members.voter_ids().any(|id| id == me);
                let installs = installs.filter(|meta| !voter && st.snapshot_meta != *meta);
                let served = serves(own, theirs, vote.leader_id.node_id, members, me);
                (served, installs)
            });
            let (served, new) = state.await.map_err(|e| e.to_string())?;
            if !served {
                return Err(self.other_group(peer, own, theirs));
            }
            installs = new;
        }
        Ok((envelope.request, installs))
    }

    /// Logs a connection closed for its group ID, once per peer IP, and says why it is closed.
    fn other_group(
        &self,
        peer: SocketAddr,
        own: Option<[u8; GROUP_LEN]>,
        theirs: Option<[u8; GROUP_LEN]>,
    ) -> String {
        let hex = |id: Option<_>| id.map_or_else(|| "unknown".to_owned(), |id| group_hex(&id));
        let mut logged = self.refused.lock().unwrap_or_else(PoisonError::into_inner);
        if logged.len() < REFUSED_LOGGED && logged.insert(peer.ip().to_canonical()) {
            // unsu text
            tracing::warn!(own = %hex(own), other = %hex(theirs), %peer, "Raft connection from another group refused");
        }
        "not of this server's Raft group".to_owned() // unsu text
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
struct Endpoint(Weak<Inner>);

impl Endpoints for Endpoint {
    fn call(
        &self,
        request: Request,
        body: Body,
        peer: SocketAddr,
    ) -> impl Future<Output = ChargedReply> + Send {
        let server = self.0.upgrade();
        async move {
            match server {
                Some(inner) => Server(inner).handle(request, body, peer).await,
                // unsu text
                None => Err(ErrorReply::from("server stopped")),
            }
        }
    }
}

/// A request, and the snapshot in it that is new to this server and gives it the ID.
type Admitted = (
    RaftRequest<TypeConfig>,
    Option<SnapshotMeta<u128, BasicNode>>,
);

/// Runs `request` and then takes `theirs`, before the answer goes out, if this server knows no
/// ID and the sender leads it (ruling M4d-Q96): after a matched append of a leader that is a
/// member, or after `installs`, a snapshot that is new to a server that was no voter. Such a
/// server lets that leader replace all it has, and a leader that joined after the snapshot was
/// built is no member in it: without the ID it would be refused from then on.
async fn run(
    raft: Raft<TypeConfig>,
    group: GroupFile,
    theirs: Option<[u8; GROUP_LEN]>,
    peer: SocketAddr,
    (request, installs): Admitted,
) -> Response<TypeConfig> {
    let me = raft.metrics().borrow().id;
    // The vote of an append that can match: a heartbeat without a log ID succeeds on any log.
    let appends = match &request {
        RaftRequest::Append(rpc) if rpc.prev_log_id.is_some() || !rpc.entries.is_empty() => {
            Some(rpc.vote)
        }
        _ => None,
    };
    let response: Response<TypeConfig> = match request {
        RaftRequest::Append(rpc) => Response::Append(raft.append_entries(rpc).await),
        RaftRequest::Vote(rpc) => Response::Vote(raft.vote(rpc).await),
        RaftRequest::Snapshot(rpc) => Response::Snapshot(raft.install_snapshot(rpc).await),
    };
    #[cfg(test)]
    tokio::time::sleep(tests::id_delay()).await;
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
            // openraft answers a snapshot that it skips, and each chunk, with success too. The
            // vote says nothing here: after a long install this server may have voted for itself.
            installs.is_some_and(|meta| st.snapshot_meta == meta)
                || appends.is_some_and(|vote| follows_member(&vote, st.vote_ref(), members, me))
        });
        // A Raft that stopped follows nobody.
        if leads.await.unwrap_or(false) && group.keep(id) {
            // unsu text
            tracing::info!(group = %group_hex(&id), source = "leader", %peer, "Raft group ID taken");
        }
    }
    response
}

#[cfg(test)]
pub(crate) mod tests {
    use std::cell::Cell;
    use std::net::Ipv6Addr;

    use super::*;

    thread_local! {
        /// How long a Raft request waits before it takes the ID, on this thread's runtimes.
        static ID_DELAY: Cell<Duration> = const { Cell::new(Duration::ZERO) };
    }

    pub(crate) fn id_delay() -> Duration {
        ID_DELAY.with(Cell::get)
    }

    /// Makes each Raft request on this thread that starts to wait from now on wait `d`.
    pub(crate) fn set_id_delay(d: Duration) {
        ID_DELAY.with(|c| c.set(d));
    }

    const IP: IpAddr = IpAddr::V4(Ipv4Addr::new(192, 0, 2, 1));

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
