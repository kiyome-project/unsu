//! The RPC port (ADR-0015, `rpc.md` §8.1): `0x04` sessions and the unsu Raft stream.

use std::net::Ipv4Addr;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use kiyome_rpc::rustls::pki_types::ServerName;
use kiyome_rpc::{Conn, Handler, ListenerConfig, serve_session};
use tokio::sync::Semaphore;
use unsu_config::{Config, RpcTls};
use unsu_rpc::{LISTENER_BUDGET, Route, RpcRouter, serve_raft, session_config};

use crate::Server;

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
    server: Server,
    /// The listener's read budget (ruling M4c-Q33).
    budget: Arc<Semaphore>,
    /// The name a Raft peer's certificate must carry, and whether it is checked (rpc.md §8.3).
    name: ServerName<'static>,
    verify_server_hostname: bool,
    /// How long a `0x55` connection may stay open.
    raft_deadline: Duration,
}

impl Serving {
    pub(crate) fn new(server: Server, c: &Config, tls: Option<&RpcTls>) -> Self {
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
                let router = RpcRouter(self.server.clone());
                if let Err(e) = serve_session(conn.io, conn.peer, router, cfg).await {
                    tracing::debug!("RPC session from {}: {e}", conn.peer);
                }
            }
            Route::Raft => {
                let peer = conn.peer;
                let served = serve_raft(
                    self.server.raft(),
                    conn,
                    &self.name,
                    self.verify_server_hostname,
                );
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
