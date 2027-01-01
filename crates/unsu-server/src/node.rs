//! A server node: the Raft server, the gossip pools and the leader loop under one supervisor
//! (spec 03 §3; rulings M4d-Q28, Q31).

use std::net::{Ipv4Addr, SocketAddr};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use kiyome_core::{Clock, Env, IdGen, ShutdownError, Supervisor};
use kiyome_gossip::{Pool, Transport};
use kiyome_raft::openraft::error::Fatal;
use kiyome_raft::openraft::{BasicNode, RaftMetrics};
use kiyome_rpc::Net;
use tokio::sync::watch;
use tracing::{error, warn};
use unsu_config::Config;

use crate::bootstrap::{ExpectCtx, expect};
use crate::coordinates::send_own;
use crate::gossip::{GROUP_TAG, GossipOptions, Membership, gossip_options, server_coordinates};
use crate::gossip_view::Gossip;
use crate::group::announce;
use crate::health;
use crate::join::retry_join;
use crate::leader::{LeaderCtx, LeaderState, Members, REVOKE_GRACE, leader_loop};
use crate::propose::ProposeError;
use crate::raft::{HaltCell, logged};
use crate::server::{Bootstrap, Server, ServerOptions, StartError, stopped};

/// How long each supervisor step of [`ServerNode::shutdown`] waits (unsu value): one second
/// past a revoke's grace, so the `leader` child outlasts a revoke that reaches it.
// ruling: M4d-Q48
pub const SHUTDOWN_GRACE: Duration = REVOKE_GRACE.saturating_add(Duration::from_secs(1));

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
    /// `bootstrap_expect = 1` and [`Bootstrap::None`] with `expect` for 2 and more (ruling
    /// M4d-Q24), and [`gossip_options`] advertised at the same IP as the RPC address.
    ///
    /// # Errors
    /// [`StartError::CloudAutoJoin`] for a `retry_join` entry with a `provider=` key, and
    /// [`StartError::RetryJoinEntry`] for one with whitespace or `=`, before anything is
    /// written (ruling M4d-Q26); else [`StartError`] as
    /// [`ServerOptions::from_config`] and [`gossip_options`] give it.
    pub fn from_config(cfg: Arc<Config>, ids: &dyn IdGen) -> Result<Self, StartError> {
        check_retry_join(&cfg)?;
        let mut server = ServerOptions::from_config(cfg, ids)?;
        server.pooled = true;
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

/// Refuses entries of `retry_join` that are no `[name/]host[:port]`; see
/// [`NodeOptions::from_config`].
///
/// # Errors
/// [`StartError::CloudAutoJoin`] and [`StartError::RetryJoinEntry`].
pub fn check_retry_join(cfg: &Config) -> Result<(), StartError> {
    // ruling: M4d-Q26: a cloud auto-join entry is space-separated `key=value` pairs, in any
    // order, so `provider=` is looked for in every word, not only the first.
    let cloud = |e: &String| e.split_whitespace().any(|w| w.starts_with("provider="));
    if cfg.retry_join.iter().any(cloud) {
        return Err(StartError::CloudAutoJoin);
    }
    // No `[name/]host[:port]` holds whitespace or `=`; such an entry may hold credentials,
    // which the join errors would repeat on every attempt.
    let odd = |e: &String| e.contains(|c: char| c.is_whitespace() || c == '=');
    if cfg.retry_join.iter().any(odd) {
        return Err(StartError::RetryJoinEntry);
    }
    Ok(())
}

/// Runs `retry_join` with `addrs`, if there are any, on `join`, until it succeeds. When it runs out
/// of its `max` attempts, `fatal` is told. Each attempt is counted.
#[allow(
    clippy::too_many_arguments,
    reason = "two callers, each with its own options"
)]
pub fn start_retry_join<T: Transport>(
    join: &Supervisor,
    pool: Arc<Pool<T>>,
    addrs: Vec<String>,
    interval: Duration,
    max: u32,
    clock: Arc<dyn Clock>,
    fatal: Arc<watch::Sender<Option<String>>>,
    attempts: Arc<AtomicU64>,
) {
    if addrs.is_empty() {
        return;
    }
    drop(join.spawn(|stop| async move {
        let joined = tokio::select! {
            () = stop.cancelled() => return,
            r = retry_join(&*pool, &addrs, interval, max, &*clock, &attempts) => r,
        };
        if let Err(e) = joined {
            error!(error = %e, "Retry join failed"); // config.md §9.2
            report(&fatal, e);
        }
    }));
}

/// Tells `fatal` why the node must exit, unless it knows a reason already: the first one stays.
pub fn report(fatal: &watch::Sender<Option<String>>, why: String) {
    fatal.send_if_modified(|first| {
        let none = first.is_none();
        first.get_or_insert(why);
        none
    });
}

/// The channel of [`ServerNode::fatal`], told by a task on `root` when Raft stops other than by
/// [`Server::shutdown`], as it does after every halt (ruling M4d-Q106). Each reason is logged.
/// `root` stops last, so during a shutdown too.
fn fatal_on_stop(
    root: &Supervisor,
    mut raft: watch::Receiver<RaftMetrics<u128, BasicNode>>,
    halt: HaltCell,
) -> Arc<watch::Sender<Option<String>>> {
    let fatal = Arc::new(watch::Sender::new(None));
    let tx = Arc::clone(&fatal);
    drop(root.spawn(|stop| async move {
        let report = |why: String| {
            // It can quote an entry or a snapshot of a peer.
            error!("{:?}", logged(&why));
            report(&tx, why);
        };
        let ended = raft.wait_for(|m| m.running_state.is_err());
        drop(stop.run_until_cancelled(ended).await);
        match stopped(&raft) {
            None | Some(Fatal::Stopped) => {}
            Some(_) if halt.get().is_some() => {}
            // unsu text
            Some(e) => report(format!("Raft stopped: {e}")),
        }
        // Raft does not wait for the entry its state machine applies, which can still halt it.
        let mut halted = halt.watch();
        drop(stop.run_until_cancelled(halted.wait_for(|h| *h)).await);
        if let Some(reason) = halt.get() {
            report(ProposeError::Halted(reason.to_owned()).to_string());
        }
    }));
    fatal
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
    /// The children `membership`, `leader`, `bootstrap` and `join` (ruling M4d-Q28).
    root: Supervisor,
    leader: Supervisor,
    /// `bootstrap_expect` and `retry_join`: they hold the LAN pool, so they stop before it
    /// (ruling M4d-Q31).
    bootstrap: Supervisor,
    join: Supervisor,
    state: Arc<LeaderState>,
    fatal: Arc<watch::Sender<Option<String>>>,
    /// The `retry_join` attempts so far.
    attempts: Arc<AtomicU64>,
    log: Arc<Mutex<Vec<String>>>,
}

impl<T: Transport> ServerNode<T> {
    /// Starts the Raft server on `rpc`, then the gossip pools on `gossip`, then the leader
    /// loop, `bootstrap_expect` when it is 2 or more (`server.md` §3) and `retry_join` when it
    /// has entries. A pool that does not start shuts the server down again.
    ///
    /// # Errors
    /// [`StartError`] from [`Server::start`] or [`Membership::start`].
    #[allow(clippy::too_many_lines, reason = "one step after the other")]
    pub async fn start<N: Net>(
        net: N,
        rpc: N::Listener,
        gossip: GossipSockets<T>,
        mut opts: NodeOptions,
        env: Env,
    ) -> Result<Self, StartError> {
        let server = Server::start(net, rpc, opts.server, env.clone()).await?;
        let root = Supervisor::new("node");
        let pools = root.child("membership");
        let started = Box::pin(async {
            server.log_other_address().await?;
            // ruling: M4d-Q97: from the first moment of the pool.
            let group = server.group_tag().await?;
            let tags = &mut opts.gossip.lan.serf.tags;
            tags.extend(group.map(|g| (GROUP_TAG.to_owned(), g)));
            Membership::start(
                gossip.transport,
                gossip.lan,
                gossip.wan,
                opts.gossip,
                env.clone(),
                pools.token(),
            )
            .await
        });
        let membership = match started.await {
            Ok(m) => m,
            Err(e) => {
                server.shutdown().await;
                return Err(e);
            }
        };
        let leader = root.child("leader");
        let state = Arc::new(LeaderState::default());
        let lan: Arc<dyn Members> = Arc::clone(membership.lan()) as _;
        server.look_at(&lan);
        server.keyrings_from(Gossip::new(membership.lan(), membership.wan()));
        if let Some(wan) = membership.wan() {
            // Weak: the pools must be the last to stop (ruling M4d-Q31).
            let (wan, dc) = (Arc::downgrade(wan), server.0.config.datacenter.clone());
            server.wan_coordinates_from(move || {
                let Some(wan) = wan.upgrade() else {
                    return Vec::new();
                };
                server_coordinates(&wan.members(), &dc, |name| wan.coordinate_of(name))
            });
        }
        let ctx = LeaderCtx {
            server: server.clone(),
            lan,
            events: membership.subscribe(),
            env: env.clone(),
            state: Arc::clone(&state),
        };
        let l = leader.clone();
        drop(leader.spawn(|_| leader_loop(ctx, l)));
        // ruling: M4d-Q53: on every server, under the `leader` child but in no term; it drops
        // its pool clone when it ends (ruling M4d-Q31).
        let (s, lan) = (
            server.clone(),
            Arc::clone(membership.lan()) as Arc<dyn Members>,
        );
        let (clock, interval) = (Arc::clone(env.clock()), health::interval(s.0.config.dev));
        drop(
            leader.spawn(|stop| {
                health::health_loop(s.clone(), Arc::new(s), lan, clock, interval, stop)
            }),
        );
        // As the health loop: in no term, and they drop their pool clones when they end.
        let (s, lan) = (server.clone(), Arc::clone(membership.lan()));
        let clock = Arc::clone(env.clock());
        drop(leader.spawn(|stop| announce(s, lan, clock, stop)));
        let (s, lan) = (server.clone(), Arc::clone(membership.lan()));
        let e = env.clone();
        let cfg = Arc::clone(&s.0.config);
        let me = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
        let call = move |request| {
            let server = s.clone();
            async move { server.call(request, me).await }
        };
        drop(leader.spawn(|stop| send_own(cfg, call, lan, e, stop)));
        let bootstrap = root.child("bootstrap");
        if opts.expect >= 2 {
            let ctx = ExpectCtx {
                server: server.clone(),
                lan: Arc::clone(membership.lan()) as _,
                events: membership.subscribe(),
                expect: opts.expect,
                interval: opts.retry_interval,
                clock: Arc::clone(env.clock()),
            };
            drop(bootstrap.spawn(|stop| async move {
                tokio::select! {
                    () = stop.cancelled() => {}
                    () = expect(ctx) => {}
                }
            }));
        }
        let join = root.child("join");
        let fatal = fatal_on_stop(&root, server.metrics(), server.0.halt.clone());
        let attempts = Arc::new(AtomicU64::new(0));
        start_retry_join(
            &join,
            Arc::clone(membership.lan()),
            opts.retry_join,
            opts.retry_interval,
            opts.retry_max,
            Arc::clone(env.clock()),
            Arc::clone(&fatal),
            Arc::clone(&attempts),
        );
        Ok(Self(Arc::new(Inner {
            server,
            membership,
            env,
            root,
            leader,
            bootstrap,
            join,
            state,
            fatal,
            attempts,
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

    /// The gossip pools as the agent's routes show them; it keeps neither alive.
    #[must_use]
    pub fn gossip(&self) -> Gossip {
        let membership = &self.0.membership;
        Gossip::new(membership.lan(), membership.wan())
    }

    /// Why the node must exit, once it must: `retry_join` ran out of attempts (`config.md`
    /// §9.2), or the state machine halted or Raft stopped otherwise (ruling M4d-Q106), also
    /// during [`ServerNode::shutdown`]; the reason stays readable after it. A shutdown is none.
    #[must_use]
    pub fn fatal(&self) -> watch::Receiver<Option<String>> {
        self.0.fatal.subscribe()
    }

    /// Test hook: the `retry_join` attempts so far.
    #[doc(hidden)]
    #[must_use]
    pub fn join_attempts(&self) -> u64 {
        self.0.attempts.load(Ordering::SeqCst)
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
        self.0.state.establishments.load(Ordering::SeqCst)
    }

    /// Test hook: how many full reconciles this node ran as leader (`server.md` §5.5).
    #[doc(hidden)]
    #[must_use]
    pub fn reconciles(&self) -> u64 {
        self.0.state.reconciles.load(Ordering::SeqCst)
    }

    /// Test hook: the steps [`ServerNode::shutdown`] finished, in order.
    #[doc(hidden)]
    #[must_use]
    pub fn shutdown_log(&self) -> Arc<Mutex<Vec<String>>> {
        Arc::clone(&self.0.log)
    }

    /// Stops the node one child at a time (ruling M4d-Q31): the leader loop and its
    /// subsystems; `bootstrap_expect` and `retry_join`; the server (drain, then Raft); the pools;
    /// then the root supervisor with whatever is left. The pools are waited for only when this is
    /// the last handle; otherwise they are only stopped.
    ///
    /// With `leave` a leader hands over first, and before the server stops, the node leaves both
    /// pools and waits until it is out of the Raft membership (ruling M4d-Q107). A step
    /// that fails is logged and holds up no other. Each is bounded, except that the server waits
    /// for an install of a snapshot that runs (ruling M4d-Q84).
    ///
    /// A caller that drops `shutdown(true)` before it ends must end the process: the server runs
    /// on, but never stands for election again, and refuses work if it leads.
    pub async fn shutdown(self, leave: bool) {
        self.stop_work(leave).await;
        self.0.server.clone().shutdown().await;
        self.log("server".into());
        let steps = Arc::clone(&self.0.log);
        let (clock, root) = (Arc::clone(self.0.env.clock()), self.0.root.clone());
        let pools = if let Ok(inner) = Arc::try_unwrap(self.0) {
            let waited = inner.membership.shutdown().await;
            if waited { "pools" } else { "pools: shared" }
        } else {
            // unsu text
            warn!("server node still shared at shutdown: the pools are stopped, not waited for");
            "pools: shared"
        };
        // Cancels the pools too when they were shared.
        let stopped = drained("root", root.shutdown(&*clock, SHUTDOWN_GRACE).await);
        let mut steps = steps.lock().unwrap_or_else(PoisonError::into_inner);
        steps.extend([pools.into(), stopped]);
    }

    /// The leave of [`ServerNode::shutdown`], which has to follow; the server still answers then, as far as
    /// it can without a leader of its own.
    pub async fn leave(&self) {
        self.stop_work(true).await;
    }

    fn log(&self, step: String) {
        let steps = &self.0.log;
        let mut steps = steps.lock().unwrap_or_else(PoisonError::into_inner);
        steps.push(step);
    }

    async fn stop_work(&self, leave: bool) {
        let log = |step| self.log(step);
        if leave {
            log(match self.0.server.hand_over().await {
                Ok(()) => "hand-over".into(),
                Err(e) => {
                    // unsu text
                    warn!(error = ?logged(&e), "leaving without another leader");
                    format!("hand-over: {e}")
                }
            });
        }
        let clock = self.0.env.clock();
        let stopped = self.0.leader.shutdown(&**clock, SHUTDOWN_GRACE).await;
        log(drained("leader", stopped));
        for (name, child) in [("bootstrap", &self.0.bootstrap), ("join", &self.0.join)] {
            log(drained(
                name,
                child.shutdown(&**clock, SHUTDOWN_GRACE).await,
            ));
        }
        if leave {
            self.0.membership.leave().await;
            log("leave".into());
            let removed = self.0.server.removed().await;
            if !removed {
                self.0.server.log_unseen_removal();
            }
            log(if removed { "removed" } else { "still a member" }.into());
        }
    }
}

fn drained(name: &str, stopped: Result<(), ShutdownError>) -> String {
    match stopped {
        Ok(()) => format!("{name}: drained"),
        Err(e) => {
            warn!(error = %e, "node shutdown");
            format!("{name}: {e}")
        }
    }
}

#[cfg(test)]
mod tests {
    use kiyome_testkit::FakeClock;

    use super::*;

    // req: RFT-004
    #[test]
    fn the_first_fatal_reason_stays() {
        let (tx, mut rx) = watch::channel(None);
        report(&tx, "first".into());
        assert_eq!(rx.borrow_and_update().as_deref(), Some("first"));
        report(&tx, "second".into());
        assert_eq!(rx.borrow().as_deref(), Some("first"));
        assert!(!rx.has_changed().unwrap());
    }

    // req: RFT-004, FSM-2
    #[tokio::test]
    async fn a_halt_after_raft_stopped_reaches_fatal() {
        for ended in [Fatal::Stopped, Fatal::Panicked] {
            let (root, halt) = (Supervisor::new("node"), HaltCell::default());
            let (raft, metrics) = watch::channel(RaftMetrics::new_initial(1));
            let fatal = fatal_on_stop(&root, metrics, halt.clone());
            raft.send_modify(|m| m.running_state = Err(ended.clone()));
            for _ in 0..5 {
                tokio::task::yield_now().await;
            }
            let first = fatal.borrow().clone();
            assert_eq!(first.is_some(), ended == Fatal::Panicked);
            halt.set("late".into());
            let clock = FakeClock::default();
            root.shutdown(&clock, SHUTDOWN_GRACE).await.unwrap();
            let text = first.unwrap_or_else(|| "the server halted: late".into());
            assert_eq!(*fatal.borrow(), Some(text));
        }
    }
}
