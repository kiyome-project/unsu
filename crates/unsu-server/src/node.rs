//! A server node: the Raft server, the gossip pools and the leader loop under one supervisor
//! (spec 03 §3; rulings M4d-Q28, Q31).

use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use kiyome_core::{Env, IdGen, ShutdownError, Supervisor};
use kiyome_gossip::Transport;
use kiyome_rpc::Net;
use tokio::sync::watch;
use tracing::warn;
use unsu_config::Config;

use crate::gossip::{GossipOptions, Membership, gossip_options};
use crate::leader::{LeaderCtx, LeaderState, Members, leader_loop};
use crate::server::{Bootstrap, Server, ServerOptions, StartError};

/// How long each supervisor step of [`ServerNode::shutdown`] waits (unsu value, as the revoke
/// of ruling M4d-Q16).
const SHUTDOWN_GRACE: Duration = Duration::from_secs(5);

/// The bound gossip sockets of a node: the LAN pair, and the WAN pair when the WAN pool runs.
pub struct GossipSockets<T: Transport> {
    /// The transport the pools run on.
    pub transport: T,
    /// The LAN UDP socket and TCP listener.
    pub lan: (T::Udp, T::Listener),
    /// The WAN pair; `None` when `ports.serf_wan` is disabled.
    pub wan: Option<(T::Udp, T::Listener)>,
}

/// What [`ServerNode::start`] runs with.
#[derive(Debug)]
pub struct NodeOptions {
    /// The Raft server.
    pub server: ServerOptions,
    /// The gossip pools.
    pub gossip: GossipOptions,
    /// `bootstrap_expect`.
    pub expect: u32,
    /// `retry_join`, as written.
    pub retry_join: Vec<String>,
    /// `retry_interval`.
    pub retry_interval: Duration,
    /// `retry_max`; 0 retries forever.
    pub retry_max: u32,
}

impl NodeOptions {
    /// The options of `cfg`: [`ServerOptions::from_config`], with [`Bootstrap::Single`] for
    /// `bootstrap_expect = 1` (ruling M4d-Q24), and [`gossip_options`] advertised at the same IP
    /// as the RPC address.
    ///
    /// # Errors
    /// [`StartError`] as [`ServerOptions::from_config`] and [`gossip_options`] give it.
    pub fn from_config(cfg: Arc<Config>, ids: &dyn IdGen) -> Result<Self, StartError> {
        let mut server = ServerOptions::from_config(cfg, ids)?;
        let cfg = Arc::clone(&server.config);
        if cfg.bootstrap_expect == 1 {
            server.bootstrap = Bootstrap::Single; // config.md §3
        }
        let advertise = cfg.advertise_addr.unwrap_or(cfg.bind_addr);
        let gossip = gossip_options(&cfg, uuid::Uuid::from_u128(server.node_id), advertise)?;
        Ok(Self {
            server,
            gossip,
            expect: cfg.bootstrap_expect,
            retry_join: cfg.retry_join.clone(),
            retry_interval: cfg.retry_interval,
            retry_max: cfg.retry_max,
        })
    }
}

/// A running server node. Clones share it.
pub struct ServerNode<T: Transport>(Arc<Inner<T>>);

impl<T: Transport> Clone for ServerNode<T> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

struct Inner<T: Transport> {
    server: Server,
    membership: Membership<T>,
    env: Env,
    /// The children `membership` and `leader` (ruling M4d-Q28); Task 11 adds `bootstrap` and
    /// `join`.
    root: Supervisor,
    leader: Supervisor,
    state: Arc<LeaderState>,
    fatal: watch::Sender<Option<String>>,
    log: Arc<Mutex<Vec<String>>>,
}

impl<T: Transport> ServerNode<T> {
    /// Starts the Raft server on `rpc`, then the gossip pools on `gossip`, then the leader
    /// loop. A pool that does not start shuts the server down again.
    ///
    /// # Errors
    /// [`StartError`] from [`Server::start`] or [`Membership::start`].
    pub async fn start<N: Net>(
        net: N,
        rpc: N::Listener,
        gossip: GossipSockets<T>,
        opts: NodeOptions,
        env: Env,
    ) -> Result<Self, StartError> {
        let server = Server::start(net, rpc, opts.server, env.clone()).await?;
        let root = Supervisor::new("node");
        let pools = root.child("membership");
        let membership = match Membership::start(
            gossip.transport,
            gossip.lan,
            gossip.wan,
            opts.gossip,
            env.clone(),
            pools.token(),
        )
        .await
        {
            Ok(m) => m,
            Err(e) => {
                server.shutdown().await;
                return Err(e);
            }
        };
        let leader = root.child("leader");
        let state = Arc::new(LeaderState::default());
        let lan: Arc<dyn Members> = Arc::clone(membership.lan()) as _;
        let ctx = LeaderCtx {
            server: server.clone(),
            lan,
            events: membership.subscribe(),
            env: env.clone(),
            state: Arc::clone(&state),
        };
        let l = leader.clone();
        drop(leader.spawn(|_| leader_loop(ctx, l)));
        Ok(Self(Arc::new(Inner {
            server,
            membership,
            env,
            root,
            leader,
            state,
            fatal: watch::Sender::new(None),
            log: Arc::default(),
        })))
    }

    /// The Raft server.
    #[must_use]
    pub fn server(&self) -> &Server {
        &self.0.server
    }

    /// The gossip pools.
    #[must_use]
    pub fn membership(&self) -> &Membership<T> {
        &self.0.membership
    }

    /// Why the node must exit, once it must (retry-join exhaustion, Task 11).
    #[must_use]
    pub fn fatal(&self) -> watch::Receiver<Option<String>> {
        self.0.fatal.subscribe()
    }

    /// Test hook: the leader subsystems running now, in start order.
    #[doc(hidden)]
    #[must_use]
    pub fn leader_tasks(&self) -> Vec<&'static str> {
        self.0
            .state
            .running
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Test hook: how often this node established leadership.
    #[doc(hidden)]
    #[must_use]
    pub fn establishments(&self) -> u64 {
        self.0
            .state
            .establishments
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Test hook: how many full reconciles this node ran as leader (`server.md` §5.5).
    #[doc(hidden)]
    #[must_use]
    pub fn reconciles(&self) -> u64 {
        self.0
            .state
            .reconciles
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Test hook: the steps [`ServerNode::shutdown`] finished, in order.
    #[doc(hidden)]
    #[must_use]
    pub fn shutdown_log(&self) -> Arc<Mutex<Vec<String>>> {
        Arc::clone(&self.0.log)
    }

    /// Stops the node one child at a time (ruling M4d-Q31): the leader loop and its
    /// subsystems; with `leave`, a graceful leave of both pools; the server (drain, then Raft);
    /// the pools; then the root supervisor with whatever is left. The pools are waited for
    /// only when this is the last handle; otherwise they are only stopped.
    pub async fn shutdown(self, leave: bool) {
        let steps = Arc::clone(&self.0.log);
        let log = |step: String| {
            steps
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(step);
        };
        let supervisor = |name: &str, r: Result<(), ShutdownError>| match r {
            Ok(()) => format!("{name}: drained"),
            Err(e) => {
                warn!(error = %e, "node shutdown");
                format!("{name}: {e}")
            }
        };
        let (clock, root) = (Arc::clone(self.0.env.clock()), self.0.root.clone());
        let stopped = self.0.leader.shutdown(&*clock, SHUTDOWN_GRACE).await;
        log(supervisor("leader", stopped));
        if leave {
            self.0.membership.leave().await;
            log("leave".into());
        }
        self.0.server.clone().shutdown().await;
        log("server".into());
        if let Ok(inner) = Arc::try_unwrap(self.0) {
            let waited = inner.membership.shutdown().await;
            log(if waited { "pools" } else { "pools: shared" }.into());
        } else {
            // unsu text
            warn!("server node still shared at shutdown: the pools are stopped, not waited for");
            log("pools: shared".into());
        }
        // Cancels the pools too when they were shared.
        log(supervisor(
            "root",
            root.shutdown(&*clock, SHUTDOWN_GRACE).await,
        ));
    }
}
