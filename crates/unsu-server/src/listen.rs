//! The RPC port (ADR-0015, `rpc.md` §8.1): `0x04` sessions, the snapshot stream, internal
//! gRPC and the unsu Raft stream.

use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::Duration;

use kiyome_rpc::rustls::pki_types::ServerName;
use kiyome_rpc::{Body, ChargedReply, Conn, ErrorReply, Handler, ListenerConfig, serve_session};
use tokio::io::AsyncReadExt as _;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use unsu_config::{Config, RpcTls};
use unsu_rpc::{Endpoints, Request, Route, RpcRouter, authorize_server_conn, session_config};

use crate::Server;
use crate::grpc_conn::serve_grpc;
use crate::raft::UNSU_RAFT_FRAME;
use crate::server::Inner;
use crate::snapshot_conn::serve_snapshot;

/// The most `0x55` connections open at once from one peer IP; a peer's Raft sends one request
/// per connection and few at a time.
// ruling: M4c-Q48 (amended)
const RAFT_CONNS_PER_IP: usize = 4;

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
    /// Serves one `0x55` connection (ruling M4c-Q48 (amended)). The connection carries one
    /// request: `kiyome_raft::network::serve` reads one frame and answers it.
    async fn raft(&self, conn: Conn<Route>) -> Result<(), String> {
        // (a) A few connections per peer IP.
        let _slot = IpSlot::take(&self.raft_ips, conn.peer.ip(), RAFT_CONNS_PER_IP)
            // unsu text
            .ok_or("too many Raft connections from this address")?;
        // (b) The peer's certificate name, before any byte is read (rpc.md §8.3).
        authorize_server_conn(conn.tls.as_ref(), &self.name, self.verify_server_hostname)?;
        let raft = self
            .server
            .upgrade()
            .map(|s| s.raft.clone())
            .ok_or("server stopped")?;
        // (c) The length prefix within the handshake timeout.
        let (mut read, write) = tokio::io::split(conn.io);
        let mut prefix = [0u8; 4];
        tokio::time::timeout(self.prefix_deadline, read.read_exact(&mut prefix))
            .await
            // unsu text
            .map_err(|_| "no frame length within the handshake timeout".to_owned())?
            .map_err(|e| e.to_string())?;
        // (d) No frame above what unsu sends (ruling M4c-Q29).
        let len = u32::from_be_bytes(prefix);
        if len > UNSU_RAFT_FRAME {
            // unsu text
            return Err(format!("frame of {len} bytes is over {UNSU_RAFT_FRAME}"));
        }
        // (e) The announced length from the Raft budget, or refused.
        let _permits = Arc::clone(&self.raft_budget)
            .try_acquire_many_owned(len)
            // unsu text
            .map_err(|_| "Raft receive budget exhausted".to_owned())?;
        // (f) kiyome-raft reads the prefix itself and has no frame-level entry point, so the
        // prefix is replayed in front of the rest, which is capped at the announced length.
        let replayed = std::io::Cursor::new(prefix).chain(read.take(u64::from(len)));
        let served = kiyome_raft::network::serve(&raft, tokio::io::join(replayed, write));
        let served = match tokio::time::timeout(self.raft_deadline, served).await {
            Ok(r) => r.map_err(|e| e.to_string()),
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

#[cfg(test)]
mod tests {
    use std::net::Ipv6Addr;

    use super::*;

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
