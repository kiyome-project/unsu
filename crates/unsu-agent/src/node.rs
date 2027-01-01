//! A client agent: its gossip pool and its way to the servers, under one supervisor (ruling M9-Q2).

use std::sync::Arc;

use kiyome_core::{Env, IdGen, ShutdownError, Supervisor};
use kiyome_gossip::Transport;
use kiyome_rpc::Net;
use tokio::sync::watch;
use tracing::{error, warn};
use unsu_config::Config;
use unsu_server::{
    Gossip, GossipOptions, GossipSockets, Identity, Membership, SHUTDOWN_GRACE, StartError,
    check_retry_join, gossip_options, report, send_own, start_retry_join,
};

use crate::client::{Client, caller};
use crate::servers::{Group, Servers, follow};

/// What [`ClientNode::start`] runs with.
#[derive(Debug)]
pub struct ClientOptions {
    /// The agent config.
    pub config: Arc<Config>,
    /// The node ID, the address and TLS.
    pub identity: Identity,
    /// The gossip pool.
    pub gossip: GossipOptions,
    /// The servers that this agent asked before its restart; see [`ClientNode::group`].
    pub group: Option<Group>,
}

impl ClientOptions {
    /// The options of `cfg`, a config without `server`; nothing is written.
    ///
    /// # Errors
    /// [`StartError`] as [`unsu_server::NodeOptions::from_config`] gives it.
    pub fn from_config(cfg: Arc<Config>, ids: &dyn IdGen) -> Result<Self, StartError> {
        check_retry_join(&cfg)?;
        let identity = Identity::from_config(&cfg, ids)?;
        let id = uuid::Uuid::from_u128(identity.node_id);
        let gossip = gossip_options(&cfg, id, identity.ip)?;
        Ok(Self {
            config: cfg,
            identity,
            gossip,
            group: None,
        })
    }
}

/// A running client agent. Clones share it.
pub struct ClientNode<T: Transport>(Arc<Inner<T>>);

impl<T: Transport> Clone for ClientNode<T> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

struct Inner<T: Transport> {
    client: Client,
    membership: Membership<T>,
    env: Env,
    root: Supervisor,
    /// What holds the pool, so it stops before it, as on a server (ruling M4d-Q31).
    work: Supervisor,
    group: Arc<watch::Sender<Option<Group>>>,
    fatal: Arc<watch::Sender<Option<String>>>,
}

impl<T: Transport> ClientNode<T> {
    /// Writes the node ID, starts the gossip pool on `gossip`, and `retry_join` when it has entries.
    /// The servers are dialled through `net`.
    ///
    /// # Errors
    /// [`StartError`] from [`Identity::keep`] or [`Membership::start`].
    pub async fn start<N: Net>(
        net: N,
        gossip: GossipSockets<T>,
        opts: ClientOptions,
        env: Env,
    ) -> Result<Self, StartError> {
        let cfg = opts.config;
        opts.identity.keep(&cfg)?;
        let root = Supervisor::new("node");
        let pools = root.child("membership");
        let membership = Membership::start(
            gossip.transport,
            gossip.lan,
            gossip.wan,
            opts.gossip,
            env.clone(),
            pools.token(),
        )
        .await?;
        let work = root.child("client");
        let servers = Arc::new(Servers::default());
        let client = Client::new(
            net,
            Arc::clone(&cfg),
            opts.identity.tls,
            Arc::clone(&servers),
        );
        let group = Arc::new(watch::Sender::new(opts.group));
        let fatal = Arc::new(watch::Sender::new(None));
        let lan = || Arc::clone(membership.lan());
        let (events, dc, known, e) = (
            membership.subscribe(),
            cfg.datacenter.clone(),
            Arc::clone(&group),
            env.clone(),
        );
        let (pool, all, clock) = (lan(), Arc::clone(&servers), env.clone());
        drop(work.spawn(|stop| async move {
            stop.run_until_cancelled(all.redraw_often(&clock)).await;
        }));
        drop(work.spawn(|stop| follow(pool, events, dc, servers, known, e, stop)));
        drop(work.spawn(|stop| client.clone().close_gone(stop)));
        let (pool, call, e, c) = (lan(), caller(client.clone()), env.clone(), Arc::clone(&cfg));
        drop(work.spawn(|stop| send_own(c, call, pool, e, stop)));
        let (ended, tx, name) = (
            membership.ended().clone(),
            Arc::clone(&fatal),
            cfg.node_name.clone(),
        );
        drop(work.spawn(|stop| async move {
            if stop.run_until_cancelled(ended.cancelled()).await.is_some() {
                // unsu text
                let why = format!(
                    "another agent has the node name {name:?}: this one lost the name conflict"
                );
                error!("{why}");
                report(&tx, why);
            }
        }));
        start_retry_join(
            &work,
            lan(),
            cfg.retry_join.clone(),
            cfg.retry_interval,
            cfg.retry_max,
            Arc::clone(env.clock()),
            Arc::clone(&fatal),
            Arc::default(),
        );
        Ok(Self(Arc::new(Inner {
            client,
            membership,
            env,
            root,
            work,
            group,
            fatal,
        })))
    }

    /// The way to the servers.
    #[must_use]
    pub fn client(&self) -> &Client {
        &self.0.client
    }

    /// The gossip pool.
    #[must_use]
    pub fn membership(&self) -> &Membership<T> {
        &self.0.membership
    }

    /// The gossip pool as the agent's routes show it; it does not keep it alive.
    #[must_use]
    pub fn gossip(&self) -> Gossip {
        Gossip::new(self.0.membership.lan(), None)
    }

    /// The servers that this agent asks, for [`ClientOptions::group`] of its next start (ruling
    /// M9-Q3).
    #[must_use]
    pub fn group(&self) -> watch::Receiver<Option<Group>> {
        self.0.group.subscribe()
    }

    /// Why the agent must exit, once it must: `retry_join` ran out of attempts (`config.md` §9.2), or
    /// another agent has its name (`gossip.md` §13.7).
    #[must_use]
    pub fn fatal(&self) -> watch::Receiver<Option<String>> {
        self.0.fatal.subscribe()
    }

    /// Stops the agent: the tasks that use the pool, with `leave` the graceful leave, then the pool,
    /// which is waited for only when this is the last handle. Each step is bounded. The leader takes
    /// a node that left out of the catalog (ruling M9-Q13).
    pub async fn shutdown(self, leave: bool) {
        let (clock, root) = (Arc::clone(self.0.env.clock()), self.0.root.clone());
        self.stop_work(leave).await;
        if let Ok(inner) = Arc::try_unwrap(self.0) {
            // It says itself if a pool is still shared.
            let _ = inner.membership.shutdown().await;
        } else {
            // unsu text
            warn!("client node still shared at shutdown: the pool is stopped, not waited for");
        }
        ended(root.shutdown(&*clock, SHUTDOWN_GRACE).await);
    }

    /// The leave of [`ClientNode::shutdown`], which has to follow; the client still answers then.
    pub async fn leave(&self) {
        self.stop_work(true).await;
    }

    async fn stop_work(&self, leave: bool) {
        let clock = &**self.0.env.clock();
        ended(self.0.work.shutdown(clock, SHUTDOWN_GRACE).await);
        if leave {
            self.0.membership.leave().await;
        }
    }
}

fn ended(stopped: Result<(), ShutdownError>) {
    if let Err(e) = stopped {
        warn!(error = %e, "node shutdown"); // unsu text
    }
}
