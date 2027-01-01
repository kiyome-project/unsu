//! The one way from the HTTP API and DNS to the cluster (ruling M9-Q1).

use std::collections::BTreeMap;
use std::net::SocketAddr;

use tokio::io::AsyncRead;
use unsu_rpc::Request;
use unsu_server::{Archive, RawReply, Server};
use unsu_structs::{SnapshotRequest, SnapshotResponse};
use unsu_telemetry::metrics;

use crate::Client;
use crate::client::Failed;

/// What answers the requests of this agent's interfaces. Clones share it.
#[derive(Clone)]
pub enum Upstream {
    /// The agent is a server.
    Server(Server),
    /// The agent is a client of servers.
    Client(Client),
}

impl From<Client> for Upstream {
    fn from(client: Client) -> Self {
        Self::Client(client)
    }
}

impl From<Server> for Upstream {
    fn from(server: Server) -> Self {
        Self::Server(server)
    }
}

impl Upstream {
    /// Answers `request` for `client`; see [`Server::call`] and [`Client::call`].
    ///
    /// # Errors
    /// The error text of a server.
    pub async fn call(&self, request: Request, client: SocketAddr) -> Result<RawReply, String> {
        match self {
            Self::Server(server) => {
                metrics::count("client.rpc");
                server.call(request, client).await
            }
            Self::Client(servers) => servers.call(request).await,
        }
    }

    /// As [`Self::call`], for who has an earlier answer.
    ///
    /// # Errors
    /// The error text of a server, and whether that earlier answer may still count.
    pub async fn ask(&self, request: Request, client: SocketAddr) -> Result<RawReply, Failed> {
        match self {
            Self::Server(server) => {
                metrics::count("client.rpc");
                Ok(server.call(request, client).await?)
            }
            Self::Client(servers) => servers.ask(request).await,
        }
    }

    /// Moves the leadership; see [`Server::transfer_leadership`].
    ///
    /// # Errors
    /// The error text of a server.
    pub async fn transfer_leadership(&self, id: Option<&str>) -> Result<(), String> {
        match self {
            Self::Server(server) => server.transfer_leadership(id).await,
            Self::Client(client) => client.transfer_leadership(id).await,
        }
    }

    /// Saves the state; see [`Server::save_snapshot`].
    ///
    /// # Errors
    /// The error text of a server.
    pub async fn save_snapshot(
        &self,
        request: SnapshotRequest,
    ) -> Result<(SnapshotResponse, Archive), String> {
        match self {
            Self::Server(server) => server.save_snapshot(request).await,
            Self::Client(client) => client.save_snapshot(request).await,
        }
    }

    /// Replaces the state with `archive`; see [`Server::restore_snapshot`].
    ///
    /// # Errors
    /// The error of the reader, or the error text of a server.
    pub async fn restore_snapshot(
        &self,
        request: SnapshotRequest,
        archive: impl AsyncRead + Send + Unpin + 'static,
    ) -> Result<(), String> {
        match self {
            Self::Server(server) => server.restore_snapshot(request, archive).await,
            Self::Client(client) => client.restore_snapshot(request, archive).await,
        }
    }

    /// Its groups of `Stats` in `/v1/agent/self`; see [`Server::stats`].
    #[must_use]
    pub fn stats(&self) -> BTreeMap<&'static str, BTreeMap<&'static str, String>> {
        match self {
            Self::Server(server) => server.stats(),
            Self::Client(client) => client.stats(),
        }
    }

    /// Ends once there is somebody to ask: a client knows a server, a server its leader.
    pub(crate) async fn found(&self) {
        match self {
            Self::Server(server) => {
                let mut metrics = server.metrics();
                while server.leader_addr().is_none() {
                    if metrics.changed().await.is_err() {
                        // Raft stopped, and the agent follows.
                        std::future::pending::<()>().await;
                    }
                }
            }
            Self::Client(client) => client.found().await,
        }
    }

    /// The server that this agent is, for what reads its state.
    #[must_use]
    pub fn server(&self) -> Option<&Server> {
        match self {
            Self::Server(server) => Some(server),
            Self::Client(_) => None,
        }
    }
}
