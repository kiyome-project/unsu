//! The RPC port (ADR-0015, `rpc.md` §8.1): `0x04` sessions and the unsu Raft stream.

use std::net::Ipv4Addr;
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::sync::{Arc, Weak};
use std::time::Duration;

use kiyome_rpc::rustls::pki_types::ServerName;
use kiyome_rpc::{Conn, ErrorReply, Handler, ListenerConfig, Reply, serve_session};
use tokio::io::AsyncReadExt as _;
use tokio::sync::Semaphore;
use unsu_config::{Config, RpcTls};
use unsu_rpc::{Endpoints, LISTENER_BUDGET, Method, Route, RpcRouter, serve_raft, session_config};

use crate::Server;
use crate::raft::UNSU_RAFT_FRAME;
use crate::server::Inner;

/// The listener settings of `c`.
pub(crate) fn listener_config(c: &Config, tls: Option<&RpcTls>) -> ListenerConfig {
    ListenerConfig {
        // rpc.md §8.1: 5 s by default.
        handshake_timeout: c.limits.rpc_handshake_timeout,
        tls: tls.map(|t| Arc::clone(&t.server)),
        // rpc.md §8.1: with verify_incoming every plain byte the table does not allow is refused.
        require_tls: tls.is_some_and(|t| t.verify_incoming),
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
    /// The listener's read budget (ruling M4c-Q33).
    budget: Arc<Semaphore>,
    /// The name a Raft peer's certificate must carry, and whether it is checked (rpc.md §8.3).
    name: ServerName<'static>,
    verify_server_hostname: bool,
    /// How long a `0x55` connection may stay open.
    raft_deadline: Duration,
}

impl Serving {
    pub(crate) fn new(server: Weak<Inner>, c: &Config, tls: Option<&RpcTls>) -> Self {
        Self {
            server,
            budget: Arc::new(Semaphore::new(LISTENER_BUDGET)),
            // Without TLS no name is checked.
            name: tls.map_or(ServerName::IpAddress(Ipv4Addr::UNSPECIFIED.into()), |t| {
                t.server_name.clone()
            }),
            verify_server_hostname: tls.is_some_and(|t| t.verify_server_hostname),
            // ruling: Task 11 review M5: `serve_raft` reads a frame with no deadline of its
            // own; an idle 0x55 connection is closed after limits.rpc_client_timeout
            // (config.md §5.7, 60 s). A Raft connection carries one request.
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
                let Some(raft) = self.server.upgrade().map(|s| s.raft.clone()) else {
                    return;
                };
                // ruling: M4c-Q48: each 0x55 connection holds a frame's worth of the listener
                // budget while it is open, or is refused.
                let Ok(_permit) = Arc::clone(&self.budget).try_acquire_many_owned(UNSU_RAFT_FRAME)
                else {
                    tracing::debug!("Raft connection from {peer}: listener budget exhausted");
                    return;
                };
                // ruling: M4c-Q48: a connection carries one request (kiyome_raft::network::serve
                // reads one frame and answers it), so the reader is capped at the length prefix
                // plus one frame; a larger frame ends in EOF before it is buffered whole.
                let (read, write) = tokio::io::split(conn.io);
                let capped = tokio::io::join(read.take(4 + u64::from(UNSU_RAFT_FRAME)), write);
                let conn = Conn {
                    io: Box::new(capped),
                    ..conn
                };
                let served = serve_raft(&raft, conn, &self.name, self.verify_server_hostname);
                match tokio::time::timeout(self.raft_deadline, served).await {
                    Ok(Ok(())) => {}
                    Ok(Err(e)) => tracing::debug!("Raft connection from {peer}: {e}"),
                    Err(_) => tracing::debug!("Raft connection from {peer}: idle, closed"),
                }
            }
            // The table refuses these before a handler sees them (ruling M4c-Q19).
            Route::Snapshot | Route::Grpc => {}
        }
    }
}

/// The `Status` endpoints through a weak reference to the server.
#[derive(Clone)]
struct Endpoint(Weak<Inner>);

impl Endpoints for Endpoint {
    fn call(
        &self,
        method: Method,
        _body: Vec<u8>,
        _peer: SocketAddr,
    ) -> impl Future<Output = Reply> + Send {
        let reply = match self.0.upgrade() {
            Some(inner) => Ok(Server(inner).status(method)),
            // unsu text
            None => Err(ErrorReply::from("server stopped")),
        };
        std::future::ready(reply)
    }
}
