//! The server: its Raft node, the RPC port and the options read from the config (spec 05 §1;
//! RFT-001).

use std::collections::BTreeMap;
use std::fs;
use std::io::{self, Write as _};
use std::net::SocketAddr;
use std::os::unix::fs::OpenOptionsExt as _;
use std::path::Path;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use kiyome_core::{Clock, Env, IdGen};
use kiyome_raft::log_store::{RedbLogStore, StoreError};
use kiyome_raft::network::StreamNetworkFactory;
use kiyome_raft::openraft::{
    BasicNode, Config as RaftConfig, Raft, RaftMetrics, ServerState, SnapshotPolicy,
};
use kiyome_rpc::{ClientTls, Net, Reply};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use unsu_config::{Config, ConfigError, RaftTimings, RpcTls, raft_timings, rpc_tls};
use unsu_fsm::{DEFAULT_RESTORE_LIMITS, RestoreLimits};
use unsu_rpc::{
    Endpoints, Method, RaftConnector, dispatch_table, status_leader_reply, status_peers_reply,
};

use crate::listen::{Serving, listener_config};
use crate::raft::{HaltCell, Machine, MachineError, TypeConfig, UNSU_RAFT_FRAME};

/// How a new Raft log is initialised (ruling M4c-Q17). A log that holds entries or a vote is
/// never initialised again.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Bootstrap {
    /// Not initialised here: the server waits to be added.
    None,
    /// This server alone (`bootstrap = true`).
    Single,
    /// These voters, by node ID, with their RPC addresses (static clusters; M4d maps
    /// `bootstrap_expect` here).
    Members(BTreeMap<u128, String>),
}

/// What [`Server::start`] runs with.
#[derive(Debug)]
pub struct ServerOptions {
    /// The agent config.
    pub config: Arc<Config>,
    /// The openraft node ID, the `u128` of the node UUID (ruling M4c-Q16, M4-Q8).
    pub node_id: u128,
    /// The RPC address other servers and clients reach this server at.
    pub rpc_addr: String,
    /// How a new log is initialised.
    pub bootstrap: Bootstrap,
    /// RPC TLS, used by the listener and by every outgoing Raft connection.
    pub tls: Option<RpcTls>,
    /// The openraft timings (ruling M4c-Q13).
    pub timings: RaftTimings,
    /// How long [`Server::propose`] waits for the commit (ruling M4c-Q30).
    pub propose_timeout: Duration,
}

/// Why a server did not start.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum StartError {
    /// No `data_dir` (`-dev` without one is M4d's).
    // unsu text
    #[error("data_dir is not set")]
    NoDataDir,
    /// The node ID in the config or in `data_dir/node-id` is not a UUID.
    // unsu text
    #[error("node ID: {0}")]
    NodeId(String),
    /// `ports.server` is not a port number.
    // unsu text
    #[error("ports.server: {0} is not a port")]
    Port(i32),
    /// The TLS material.
    #[error(transparent)]
    Config(#[from] ConfigError),
    /// The data directory.
    // unsu text
    #[error("data_dir: {0}")]
    Io(#[from] io::Error),
    /// The snapshot directory.
    #[error(transparent)]
    Machine(#[from] MachineError),
    /// The Raft log.
    // unsu text
    #[error("raft log: {0}")]
    Log(#[from] StoreError),
    /// openraft refused the config, did not start or did not initialise.
    // unsu text
    #[error("raft: {0}")]
    Raft(String),
}

impl ServerOptions {
    /// The options of `cfg`: the node ID from `node_id`, else from `data_dir/node-id`, which is
    /// created from `ids` when missing (mode 0600, ruling M4c-Q16); the RPC address from
    /// `advertise_addr` (else `bind_addr`) and `ports.server`; [`Bootstrap::Single`] for
    /// `bootstrap = true`; and `propose_timeout` from `performance.rpc_hold_timeout`
    /// (ruling M4c-Q30).
    ///
    /// # Errors
    /// [`StartError`] for a missing `data_dir`, a node ID that is not a UUID, a node ID file
    /// that cannot be read or written, a bad server port, or TLS material that does not load.
    pub fn from_config(cfg: Arc<Config>, ids: &dyn IdGen) -> Result<Self, StartError> {
        let data_dir = cfg.data_dir.as_deref().ok_or(StartError::NoDataDir)?;
        let node_id = node_id(cfg.node_id.as_deref(), data_dir, ids)?;
        let port =
            u16::try_from(cfg.ports.server).map_err(|_| StartError::Port(cfg.ports.server))?;
        let ip = cfg.advertise_addr.unwrap_or(cfg.bind_addr);
        Ok(Self {
            node_id,
            rpc_addr: SocketAddr::new(ip, port).to_string(),
            bootstrap: if cfg.bootstrap {
                Bootstrap::Single
            } else {
                Bootstrap::None
            },
            tls: rpc_tls(&cfg)?,
            timings: raft_timings(&cfg).0,
            propose_timeout: cfg.performance.rpc_hold_timeout,
            config: cfg,
        })
    }

    /// The snapshot restore limits: `limits.restore_max_bytes` and `restore_max_elements`, and
    /// the fixed 1 MiB of the small members (ruling M4c-Q10).
    #[must_use]
    pub fn restore_limits(&self) -> RestoreLimits {
        let r = self.config.restore();
        let mut limits = DEFAULT_RESTORE_LIMITS;
        limits.archive.state_bin = r.max_bytes;
        limits.max_elements = r.max_elements;
        limits
    }
}

/// The node ID of `configured`, else of the `node-id` file in `data_dir`, else a new one.
fn node_id(configured: Option<&str>, data_dir: &Path, ids: &dyn IdGen) -> Result<u128, StartError> {
    let parse = |text: &str| {
        uuid::Uuid::parse_str(text.trim())
            .map(|u| u.as_u128())
            .map_err(|e| StartError::NodeId(format!("{text:?}: {e}")))
    };
    if let Some(id) = configured {
        return parse(id);
    }
    // ruling: M4c-Q16.
    let file = data_dir.join("node-id");
    match fs::read_to_string(&file) {
        Ok(text) => parse(&text),
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            let id = ids.generate();
            fs::create_dir_all(data_dir)?;
            let mut f = fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(&file)?;
            f.write_all(id.to_string().as_bytes())?;
            f.sync_all()?;
            Ok(id.as_u128())
        }
        Err(e) => Err(e.into()),
    }
}

/// openraft's config from the timings (ruling M4c-Q13, Q29).
fn raft_config(t: &RaftTimings) -> Result<RaftConfig, StartError> {
    RaftConfig {
        heartbeat_interval: t.heartbeat_ms,
        election_timeout_min: t.election_min_ms,
        election_timeout_max: t.election_max_ms,
        install_snapshot_timeout: t.install_snapshot_timeout_ms,
        snapshot_policy: SnapshotPolicy::LogsSinceLast(t.snapshot_threshold),
        // Keeps the log behind the newest snapshot, so the machine can fall back to the
        // older pair and replay (Task 10).
        max_in_snapshot_log_to_keep: t.trailing_logs,
        snapshot_max_chunk_size: t.chunk_bytes,
        ..RaftConfig::default()
    }
    .validate()
    .map_err(|e| StartError::Raft(e.to_string()))
}

/// A server: the Raft node over the state machine, and the RPC port. Clones share it.
#[derive(Clone)]
pub struct Server(pub(crate) Arc<Inner>);

pub(crate) struct Inner {
    pub(crate) raft: Raft<TypeConfig>,
    machine: Machine,
    halt: HaltCell,
    pub(crate) clock: Arc<dyn Clock>,
    pub(crate) propose_timeout: Duration,
    leadership: watch::Receiver<Option<u64>>,
    stop: CancellationToken,
    listener: Mutex<Option<JoinHandle<()>>>,
}

impl std::fmt::Debug for Server {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Server")
            .field("halted", &self.halted())
            .finish_non_exhaustive()
    }
}

impl Server {
    /// Opens the state machine (`data_dir/raft/snapshots`) and the Raft log
    /// (`data_dir/raft/raft.redb`), starts Raft, initialises an empty log as `opts.bootstrap`
    /// says, and serves the RPC port on `listener`.
    ///
    /// # Errors
    /// [`StartError`] when the data directory, the log or the snapshots cannot be opened, or
    /// openraft refuses to start or to initialise.
    pub async fn start<N: Net>(
        net: N,
        listener: N::Listener,
        opts: ServerOptions,
        env: Env,
    ) -> Result<Self, StartError> {
        let cfg = Arc::clone(&opts.config);
        // ruling: M4c-Q13: one info line per ignored key.
        for line in raft_timings(&cfg).1 {
            tracing::info!("{line}");
        }
        let raft_dir = cfg
            .data_dir
            .as_deref()
            .ok_or(StartError::NoDataDir)?
            .join("raft");
        let halt = HaltCell::default();
        let machine = Machine::open(
            &raft_dir.join("snapshots"),
            opts.restore_limits(),
            halt.clone(),
            Arc::clone(env.clock()),
        )?;
        let log = RedbLogStore::<TypeConfig>::open(raft_dir.join("raft.redb"))?;
        let connector = RaftConnector {
            net: net.clone(),
            // ruling: M4c-Q45: outgoing Raft always uses TLS when it is configured;
            // `RaftConnector` writes the 0x03 byte.
            tls: opts.tls.as_ref().map(|t| ClientTls {
                byte: None,
                config: Arc::clone(&t.client),
                server_name: t.server_name.clone(),
            }),
            // The peer's listener closes a slower handshake anyway (rpc.md §8.1).
            timeout: cfg.limits.rpc_handshake_timeout,
        };
        // ruling: M4c-Q29.
        let network = StreamNetworkFactory::new(connector).with_max_frame(UNSU_RAFT_FRAME);
        let raft = Raft::new(
            opts.node_id,
            Arc::new(raft_config(&opts.timings)?),
            network,
            log,
            machine.clone(),
        )
        .await
        .map_err(|e| StartError::Raft(e.to_string()))?;
        bootstrap(&raft, &opts).await?;

        let server = Self(Arc::new(Inner {
            leadership: leadership(&raft),
            raft,
            machine,
            halt,
            clock: Arc::clone(env.clock()),
            propose_timeout: opts.propose_timeout,
            stop: CancellationToken::new(),
            listener: Mutex::new(None),
        }));
        let serving = Serving::new(server.clone(), &cfg, opts.tls.as_ref());
        let listening = kiyome_rpc::serve(
            net,
            listener,
            Arc::new(dispatch_table()),
            listener_config(&cfg, opts.tls.as_ref()),
            serving,
            |report| tracing::debug!(?report, "RPC connection"),
            server.0.stop.clone(),
        );
        *server.listener() = Some(tokio::spawn(listening));
        Ok(server)
    }

    fn listener(&self) -> std::sync::MutexGuard<'_, Option<JoinHandle<()>>> {
        self.0
            .listener
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// The committed state.
    #[must_use]
    pub fn reader(&self) -> unsu_state::Reader {
        self.0.machine.reader()
    }

    /// The Raft node.
    #[must_use]
    pub fn raft(&self) -> &Raft<TypeConfig> {
        &self.0.raft
    }

    /// The leader's RPC address, if a leader is known (ruling M4c-Q27).
    #[must_use]
    pub fn leader_addr(&self) -> Option<String> {
        let m = self.0.raft.metrics();
        let m = m.borrow();
        let leader = m.current_leader?;
        let node = m.membership_config.membership().get_node(&leader)?;
        Some(node.addr.clone())
    }

    /// The voters' RPC addresses in the Raft configuration order, ascending node ID (ruling
    /// M4c-Q27): the same on every server, whoever leads.
    #[must_use]
    pub fn peers(&self) -> Vec<String> {
        let m = self.0.raft.metrics();
        let m = m.borrow();
        let membership = m.membership_config.membership();
        membership
            .voter_ids()
            .filter_map(|id| membership.get_node(&id).map(|n| n.addr.clone()))
            .collect()
    }

    /// Why the state machine halted, if it did (FSM-2, ruling M4c-Q26).
    #[must_use]
    pub fn halted(&self) -> Option<String> {
        self.0.halt.get().map(str::to_owned)
    }

    /// `Some(term)` while this server leads in `term` and has applied the term's first entry;
    /// `None` otherwise (ronin's leadership rule). A term rather than a flag, so losing and
    /// regaining leadership between two looks is seen.
    #[must_use]
    pub fn leadership(&self) -> watch::Receiver<Option<u64>> {
        self.0.leadership.clone()
    }

    /// Stops accepting, drains the RPC port for up to `performance.leave_drain_time` (ruling
    /// M4c-Q5), then shuts Raft down.
    pub async fn shutdown(self) {
        self.0.stop.cancel();
        let listening = self.listener().take();
        if let Some(listening) = listening {
            // The listener's task does not panic; a cancelled one has stopped too.
            let _ = listening.await;
        }
        if let Err(e) = self.0.raft.shutdown().await {
            tracing::warn!("raft shutdown: {e}");
        }
    }
}

/// Initialises an empty log with the members of `opts.bootstrap` (ruling M4c-Q17).
async fn bootstrap(raft: &Raft<TypeConfig>, opts: &ServerOptions) -> Result<(), StartError> {
    let members: BTreeMap<u128, BasicNode> = match &opts.bootstrap {
        Bootstrap::None => return Ok(()),
        Bootstrap::Single => BTreeMap::from([(opts.node_id, BasicNode::new(&opts.rpc_addr))]),
        Bootstrap::Members(m) => m.iter().map(|(id, a)| (*id, BasicNode::new(a))).collect(),
    };
    let raft_error = |e: &dyn std::fmt::Display| StartError::Raft(e.to_string());
    if raft.is_initialized().await.map_err(|e| raft_error(&e))? {
        return Ok(());
    }
    raft.initialize(members).await.map_err(|e| raft_error(&e))
}

/// The leadership signal of [`Server::leadership`], following `raft`'s metrics until Raft
/// stops; then `None`.
fn leadership(raft: &Raft<TypeConfig>) -> watch::Receiver<Option<u64>> {
    let (tx, rx) = watch::channel(None);
    let mut metrics = raft.metrics();
    tokio::spawn(async move {
        loop {
            let now = leading(&metrics.borrow_and_update());
            tx.send_if_modified(|was| std::mem::replace(was, now) != now);
            if metrics.changed().await.is_err() {
                break;
            }
        }
        tx.send_replace(None);
    });
    rx
}

/// ronin's rule: a leader leads once the first entry of its term is applied.
fn leading(m: &RaftMetrics<u128, BasicNode>) -> Option<u64> {
    let applied_term = m.last_applied.map(|id| id.leader_id.term);
    (m.state == ServerState::Leader && applied_term == Some(m.current_term))
        .then_some(m.current_term)
}

impl Endpoints for Server {
    fn call(
        &self,
        method: Method,
        _body: Vec<u8>,
        _peer: SocketAddr,
    ) -> impl Future<Output = Reply> + Send {
        // rpc.md §9.3: both are answered at once, with or without a leader.
        std::future::ready(Ok(match method {
            Method::StatusLeader => status_leader_reply(self.leader_addr().as_deref()),
            Method::StatusPeers => status_peers_reply(&self.peers()),
        }))
    }
}
