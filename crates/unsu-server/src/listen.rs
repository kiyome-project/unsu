//! The RPC port (ADR-0015, `rpc.md` §8.1): `0x04` sessions and the unsu Raft stream.

use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::Duration;

use kiyome_rpc::rustls::pki_types::ServerName;
use kiyome_rpc::{Body, Conn, ErrorReply, Handler, ListenerConfig, Reply, serve_session};
use tokio::io::AsyncReadExt as _;
use tokio::sync::{Notify, Semaphore};
use unsu_config::{Config, RpcTls};
use unsu_rpc::{Endpoints, Request, Route, RpcRouter, authorize_server_conn, session_config};

use crate::Server;
use crate::raft::UNSU_RAFT_FRAME;
use crate::server::Inner;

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
        }
    }
}

impl Handler<Route> for Serving {
    async fn handle(&self, conn: Conn<Route>) {
        match conn.route {
            Route::Rpc => {
                let mut cfg = session_config(Arc::clone(&self.budget));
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
            // The table refuses these before a handler sees them (ruling M4c-Q19).
            Route::Snapshot | Route::Grpc => {}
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

/// Open slots by peer IP.
pub(crate) type IpSlots = Arc<Mutex<HashMap<IpAddr, usize>>>;

/// One of at most `max` slots of a peer IP (a `0x55` connection, a forwarded blocking read);
/// dropping it frees the slot.
pub(crate) struct IpSlot {
    ips: IpSlots,
    ip: IpAddr,
}

impl IpSlot {
    pub(crate) fn take(ips: &IpSlots, ip: IpAddr, max: usize) -> Option<Self> {
        let mut open = ips.lock().unwrap_or_else(PoisonError::into_inner);
        let n = open.entry(ip).or_insert(0);
        if *n >= max {
            return None;
        }
        *n += 1;
        Some(Self {
            ips: Arc::clone(ips),
            ip,
        })
    }
}

impl Drop for IpSlot {
    fn drop(&mut self) {
        let mut open = self.ips.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(n) = open.get_mut(&self.ip) {
            *n -= 1;
            if *n == 0 {
                open.remove(&self.ip);
            }
        }
    }
}

/// An [`IpSlot`] that wakes the waiters of [`wait_slot`] once it is free.
pub(crate) struct WaitedSlot {
    slot: Option<IpSlot>,
    freed: Arc<Notify>,
}

impl Drop for WaitedSlot {
    fn drop(&mut self) {
        // Freed before the wake-up, so a waiter woken finds it.
        drop(self.slot.take());
        self.freed.notify_waiters();
    }
}

/// One of at most `max` slots of `ip`, waiting for one to be freed when all are taken.
pub(crate) async fn wait_slot(
    ips: &IpSlots,
    freed: &Arc<Notify>,
    ip: IpAddr,
    max: usize,
) -> WaitedSlot {
    loop {
        // Registered before the look, so a slot freed in between still wakes it.
        let notified = freed.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if let Some(slot) = IpSlot::take(ips, ip, max) {
            return WaitedSlot {
                slot: Some(slot),
                freed: Arc::clone(freed),
            };
        }
        notified.await;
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
    ) -> impl Future<Output = Reply> + Send {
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
