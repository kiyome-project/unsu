//! The leadership-scoped loop (spec 03 §3, `server.md` §4; rulings M4d-Q16 to Q18): while the
//! server leads, its leader subsystems run as tasks under the node's one `leader` supervisor,
//! each establishment with its own token and tracker.

use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use kiyome_core::{Clock, Env, Supervisor};
use kiyome_gossip::{Pool, PoolError, Transport};
use tokio::sync::{broadcast, watch};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use tracing::warn;

use crate::gossip::{GossipEvent, MemberView};
use crate::reconcile::Reconciler;
use crate::server::Server;

/// How long a revoke waits for the subsystems of the term it ends (ruling M4d-Q16, unsu value).
pub(crate) const REVOKE_GRACE: Duration = Duration::from_secs(5);

/// The user event a new leader sends (`server.md` §4 step 1, `gossip.md` §5).
const NEW_LEADER_EVENT: &str = "consul:new-leader";

/// The LAN pool as the leader subsystems use it (ruling M4d-Q30); a fake in unit tests.
pub(crate) trait Members: Send + Sync + 'static {
    /// Every member.
    fn members(&self) -> Vec<MemberView>;
    /// The local node name.
    fn local_name(&self) -> String;
    /// Sends a user event, not coalesced.
    fn user_event(&self, name: &str, payload: &[u8]) -> Result<(), PoolError>;
    /// Forces member `name` out without pruning it (`server.md` §5.4).
    fn force_leave<'a>(
        &'a self,
        name: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<(), PoolError>> + Send + 'a>>;
}

impl<T: Transport> Members for Pool<T> {
    fn members(&self) -> Vec<MemberView> {
        Pool::members(self).iter().map(MemberView::from).collect()
    }

    fn local_name(&self) -> String {
        self.local_member().name
    }

    fn user_event(&self, name: &str, payload: &[u8]) -> Result<(), PoolError> {
        Pool::user_event(self, name, payload, false)
    }

    fn force_leave<'a>(
        &'a self,
        name: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<(), PoolError>> + Send + 'a>> {
        Box::pin(Pool::force_leave(self, name, false))
    }
}

/// What the loop reports, for `ServerNode`'s test hooks.
#[derive(Debug, Default)]
pub(crate) struct LeaderState {
    /// The subsystems running now, in start order.
    pub(crate) running: Mutex<Vec<&'static str>>,
    /// How often leadership was established.
    pub(crate) establishments: AtomicU64,
    /// How many full reconciles ran (`server.md` §5.5).
    pub(crate) reconciles: AtomicU64,
}

impl LeaderState {
    fn running(&self) -> std::sync::MutexGuard<'_, Vec<&'static str>> {
        self.running.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// What the leader loop runs with.
pub(crate) struct LeaderCtx {
    pub(crate) server: Server,
    /// The LAN pool, a clone of `Membership`'s; dropped when the loop ends (ruling M4d-Q31).
    pub(crate) lan: Arc<dyn Members>,
    /// The LAN events; each establishment resubscribes.
    pub(crate) events: broadcast::Receiver<GossipEvent>,
    pub(crate) env: Env,
    pub(crate) state: Arc<LeaderState>,
}

/// One establishment: its term, token and tracker (ruling M4d-Q16).
struct Held {
    term: u64,
    token: CancellationToken,
    tracker: TaskTracker,
}

/// Establishes leadership when [`Server::leadership`] turns `Some(term)`, revokes it when that
/// turns `None` or changes term, revokes and establishes again when a restore is installed
/// while leading (ruling M4d-Q17), and revokes when `leader` shuts down. The subsystems start
/// in `server.md` §4's order; the loop drops `ctx`, and its pool clone, when it ends.
pub(crate) async fn leader_loop(ctx: LeaderCtx, leader: Supervisor) {
    let (leadership, restores) = (ctx.server.leadership(), ctx.server.restores());
    let (state, clock) = (Arc::clone(&ctx.state), Arc::clone(ctx.env.clock()));
    let l = leader.clone();
    follow(leadership, restores, leader, state, clock, move |t| {
        spawn(&ctx.state, &l, t, "new-leader-event", {
            let lan = Arc::clone(&ctx.lan);
            async move { new_leader_event(&*lan) }
        });
        spawn(&ctx.state, &l, t, "group-naming", {
            let s = &ctx.server;
            crate::group::run_naming(
                s.clone(),
                Arc::clone(&ctx.lan),
                Arc::clone(&s.0.clock),
                t.token.clone(),
            )
        });
        spawn(&ctx.state, &l, t, "contact-ticker", {
            let s = &ctx.server;
            let tick = unsu_config::raft_timings(&s.0.config).0.contact_tick_ms;
            contact_ticker(
                s.clone(),
                Arc::clone(&s.0.clock),
                Duration::from_millis(tick),
                t.token.clone(),
            )
        });
        // M4d-2's subsystems, in server.md §4's order (ruling M4d-Q48).
        spawn(&ctx.state, &l, t, "tombstone-gc", {
            let s = &ctx.server;
            crate::tombstone_gc::run(
                Arc::new(s.clone()),
                s.reader(),
                Arc::clone(&s.0.clock),
                t.token.clone(),
            )
        });
        spawn(&ctx.state, &l, t, "session-timers", {
            let s = &ctx.server;
            crate::session_ttl::run(
                s.0.session_timers.clone(),
                Arc::new(s.clone()),
                s.reader(),
                Arc::clone(&s.0.clock),
                t.token.clone(),
            )
        });
        spawn(&ctx.state, &l, t, "autopilot-config", {
            let s = &ctx.server;
            crate::autopilot::run_config(s.clone(), Arc::clone(&s.0.clock), t.token.clone())
        });
        spawn(&ctx.state, &l, t, "autopilot", {
            let s = &ctx.server;
            crate::autopilot::run(
                s.clone(),
                Arc::clone(&ctx.lan),
                Arc::clone(&s.0.clock),
                t.token.clone(),
            )
        });
        spawn(&ctx.state, &l, t, "coordinates", {
            let s = &ctx.server;
            crate::coordinates::run(
                Arc::clone(&s.0.coordinates),
                Arc::new(s.clone()),
                Arc::clone(&s.0.clock),
                crate::coordinates::period(s.0.config.dev),
                t.token.clone(),
            )
        });
        spawn(&ctx.state, &l, t, "reconciler", {
            let r = Reconciler::new(ctx.server.clone(), Arc::clone(&ctx.lan));
            let clock = Arc::clone(ctx.env.clock());
            r.run(
                t.token.clone(),
                ctx.events.resubscribe(),
                clock,
                Arc::clone(&ctx.state),
            )
        });
    })
    .await;
}

/// The loop of [`leader_loop`], with `subsystems` spawning each establishment's tasks.
async fn follow(
    mut leadership: watch::Receiver<Option<u64>>,
    mut restores: watch::Receiver<u64>,
    leader: Supervisor,
    state: Arc<LeaderState>,
    clock: Arc<dyn Clock>,
    mut subsystems: impl FnMut(&Held),
) {
    let stop = leader.token();
    let mut current: Option<Held> = None;
    let mut seen = *restores.borrow_and_update();
    loop {
        let want = *leadership.borrow_and_update();
        // By value: `changed()` below marks the new count seen already.
        let now = *restores.borrow_and_update();
        let reassert = std::mem::replace(&mut seen, now) != now;
        let keep = current
            .as_ref()
            .is_some_and(|t| Some(t.term) == want && !reassert);
        if !keep {
            if let Some(t) = current.take() {
                revoke(&*clock, t).await;
            }
            // The revoke may take seconds, and `stop` may come with no revoke at all:
            // establish only what holds now (review I1).
            if stop.is_cancelled() {
                break;
            }
            current = leadership.borrow_and_update().map(|term| {
                state.establishments.fetch_add(1, Ordering::SeqCst);
                let t = Held {
                    term,
                    token: leader.token(),
                    tracker: TaskTracker::new(),
                };
                subsystems(&t);
                t.tracker.close();
                t
            });
        }
        tokio::select! {
            biased;
            () = stop.cancelled() => break,
            changed = leadership.changed() => if changed.is_err() { break },
            changed = restores.changed() => if changed.is_err() { break },
        }
    }
    if let Some(t) = current.take() {
        revoke(&*clock, t).await;
    }
}

/// Runs `task` as subsystem `name` of term `t`, listed in [`LeaderState::running`] until it
/// ends.
fn spawn(
    state: &Arc<LeaderState>,
    leader: &Supervisor,
    t: &Held,
    name: &'static str,
    task: impl Future<Output = ()> + Send + 'static,
) {
    state.running().push(name);
    let listed = Listed(Arc::clone(state), name);
    let task = t.tracker.track_future(async move {
        task.await;
        drop(listed);
    });
    drop(leader.spawn(|_| task));
}

/// Unlists its subsystem when dropped, so a cancelled or panicked task is unlisted too.
struct Listed(Arc<LeaderState>, &'static str);

impl Drop for Listed {
    fn drop(&mut self) {
        let mut running = self.0.running();
        if let Some(i) = running.iter().position(|n| *n == self.1) {
            running.remove(i);
        }
    }
}

/// Cancels term `t` and waits for its subsystems, for at most [`REVOKE_GRACE`].
async fn revoke(clock: &dyn Clock, t: Held) {
    t.token.cancel();
    tokio::select! {
        () = t.tracker.wait() => {}
        () = clock.sleep(REVOKE_GRACE) => {
            // unsu text
            warn!(remaining = t.tracker.len(), "leader subsystems still running after revoke");
        }
    }
}

/// The contact ticker (ruling M4d-Q69): sends a heartbeat every `every` while leading, so a
/// quiet follower's last contact stays at about `every` (at most 100 ms) below the 200 ms
/// autopilot threshold, while openraft's own heartbeat, which is also each `AppendEntries`
/// deadline, stays `N × 100 ms` (M4c-Q13, Q29). It skips while a leadership transfer holds
/// heartbeats paused (M4c-Q139), and for good once this server leaves (M4d-Q107): openraft's
/// trigger ignores both. Then it only keeps the metrics fresh. A trigger error, Raft stopped or
/// failed, ends it with one line.
async fn contact_ticker(
    server: Server,
    clock: Arc<dyn Clock>,
    every: Duration,
    stop: CancellationToken,
) {
    while stop.run_until_cancelled(clock.sleep(every)).await.is_some() {
        if server.heartbeats_paused() || server.defers(true) {
            // ruling: M5-Q38: openraft publishes its metrics after each call, and with the tick off
            // nothing else shows that the last answer of a quorum gets older. An error means that
            // Raft stopped; `stop` ends the loop then.
            let _ = server.0.raft.with_raft_state(|_| ()).await;
            continue;
        }
        let trigger = server.0.raft.trigger();
        match stop.run_until_cancelled(trigger.heartbeat()).await {
            Some(Ok(())) => {}
            None => return,
            Some(Err(e)) => {
                // unsu text
                warn!(error = %e, "contact ticker stopped");
                return;
            }
        }
    }
}

/// `server.md` §4 step 1: the user event `consul:new-leader` with this node's name (ruling
/// M4d-Q18). A failed send is logged.
fn new_leader_event(lan: &dyn Members) {
    let name = lan.local_name();
    if let Err(e) = lan.user_event(NEW_LEADER_EVENT, name.as_bytes()) {
        // unsu text
        warn!(error = %e, "failed to send the new leader event");
    }
}

#[cfg(test)]
mod tests {
    use kiyome_testkit::FakeClock;

    use super::*;

    /// A LAN pool that records the user events sent, or refuses them.
    #[derive(Default)]
    struct Fake {
        sent: Mutex<Vec<(String, Vec<u8>)>>,
        refuse: bool,
    }

    impl Members for Fake {
        fn members(&self) -> Vec<MemberView> {
            Vec::new()
        }

        fn local_name(&self) -> String {
            "s1".into()
        }

        fn user_event(&self, name: &str, payload: &[u8]) -> Result<(), PoolError> {
            if self.refuse {
                return Err(PoolError::Stopped);
            }
            self.sent
                .lock()
                .unwrap()
                .push((name.into(), payload.into()));
            Ok(())
        }

        fn force_leave<'a>(
            &'a self,
            _: &'a str,
        ) -> Pin<Box<dyn Future<Output = Result<(), PoolError>> + Send + 'a>> {
            Box::pin(std::future::ready(Ok(())))
        }
    }

    // req: RFT-004
    #[test]
    fn new_leader_event_names_the_local_node() {
        let fake = Fake::default();
        new_leader_event(&fake);
        assert_eq!(
            *fake.sent.lock().unwrap(),
            [("consul:new-leader".to_owned(), b"s1".to_vec())] // gossip.md §5
        );
    }

    // req: RFT-004
    #[test]
    fn a_refused_new_leader_event_is_only_logged() {
        let fake = Fake {
            refuse: true,
            ..Fake::default()
        };
        new_leader_event(&fake);
        assert!(fake.sent.lock().unwrap().is_empty());
    }

    /// A loop in term 1 whose one subsystem, once cancelled, flags `revoking` and holds the
    /// revoke until `release` turns true. The clock is a frozen `FakeClock`, so the revoke never
    /// times out.
    struct Rig {
        lead: watch::Sender<Option<u64>>,
        _restores: watch::Sender<u64>,
        release: watch::Sender<bool>,
        revoking: watch::Receiver<bool>,
        state: Arc<LeaderState>,
        leader: Supervisor,
        clock: Arc<dyn Clock>,
    }

    async fn rig() -> Rig {
        let (lead, leadership) = watch::channel(Some(1));
        let (restores_tx, restores) = watch::channel(0);
        let (release, released) = watch::channel(false);
        let (flag, revoking) = watch::channel(false);
        let flag = Arc::new(flag);
        let state = Arc::new(LeaderState::default());
        let leader = Supervisor::new("leader");
        let clock: Arc<dyn Clock> = Arc::new(FakeClock::new(jiff::Timestamp::UNIX_EPOCH));
        let (l, st) = (leader.clone(), Arc::clone(&state));
        let subsystems = move |t: &Held| {
            let (token, mut released, flag) =
                (t.token.clone(), released.clone(), Arc::clone(&flag));
            spawn(&st, &l, t, "slow", async move {
                token.cancelled().await;
                flag.send_replace(true);
                let _ = released.wait_for(|r| *r).await;
            });
        };
        let run = follow(
            leadership,
            restores,
            leader.clone(),
            Arc::clone(&state),
            Arc::clone(&clock),
            subsystems,
        );
        drop(leader.spawn(|_| run));
        let rig = Rig {
            lead,
            _restores: restores_tx,
            release,
            revoking,
            state,
            leader,
            clock,
        };
        until(|| rig.establishments() == 1).await;
        rig
    }

    impl Rig {
        fn establishments(&self) -> u64 {
            self.state.establishments.load(Ordering::SeqCst)
        }

        /// Starts term 2, and waits until term 1's revoke is held.
        async fn hold_a_revoke(&self) {
            self.lead.send_replace(Some(2));
            until(|| *self.revoking.borrow()).await;
        }
    }

    /// Yields to the loop until `cond`, then a few times more.
    async fn until(mut cond: impl FnMut() -> bool) {
        for _ in 0..1000 {
            if cond() {
                for _ in 0..10 {
                    tokio::task::yield_now().await;
                }
                return;
            }
            tokio::task::yield_now().await;
        }
        panic!("condition never held");
    }

    // req: RFT-004, ARC-3
    #[tokio::test]
    async fn leadership_lost_during_a_slow_revoke_is_not_established() {
        let rig = rig().await;
        rig.hold_a_revoke().await;
        rig.lead.send_replace(None);
        rig.release.send_replace(true);
        until(|| rig.state.running().is_empty()).await;
        assert_eq!(rig.establishments(), 1);
        assert_eq!(*rig.state.running(), [] as [&str; 0]);
        rig.leader
            .shutdown(&*rig.clock, REVOKE_GRACE)
            .await
            .unwrap();
        assert_eq!(rig.establishments(), 1);
    }

    // req: RFT-004, ARC-3
    #[tokio::test]
    async fn shutdown_during_a_revoke_does_not_establish() {
        let rig = rig().await;
        rig.hold_a_revoke().await;
        let shutdown = tokio::spawn({
            let (leader, clock) = (rig.leader.clone(), Arc::clone(&rig.clock));
            async move { leader.shutdown(&*clock, REVOKE_GRACE).await }
        });
        until(|| rig.leader.is_cancelled()).await;
        rig.release.send_replace(true);
        shutdown.await.unwrap().unwrap();
        assert_eq!(rig.establishments(), 1);
        assert_eq!(*rig.state.running(), [] as [&str; 0]);
    }

    // req: RFT-004, ARC-3
    #[tokio::test]
    async fn a_stopped_loop_does_not_establish() {
        let (_lead, leadership) = watch::channel(Some(1));
        let (_restores, restores) = watch::channel(0);
        let state = Arc::new(LeaderState::default());
        let leader = Supervisor::new("leader");
        let clock: Arc<dyn Clock> = Arc::new(FakeClock::new(jiff::Timestamp::UNIX_EPOCH));
        leader.shutdown(&*clock, REVOKE_GRACE).await.unwrap();
        let st = Arc::clone(&state);
        follow(leadership, restores, leader, st, clock, |_| {}).await;
        assert_eq!(state.establishments.load(Ordering::SeqCst), 0);
    }

    // req: RFT-005, RFT-006
    #[test]
    fn contact_ticker_keeps_followers_under_the_threshold() {
        use crate::support::{Cluster, Opts, SimClock, capture, sim, wait_until};

        let mut sim = sim(120);
        // config.md §9.7: the default multiplier, so openraft's heartbeat is 500 ms.
        let opts = Opts {
            performance: "raft_multiplier = 5".into(),
            ..Opts::default()
        };
        let c = Cluster::start(&mut sim, 3, &opts);
        sim.client("test", async move {
            c.started().await?;
            let l = c.wait_leader(&c.all()).await?;
            let s = c.server(l).unwrap();
            let followers: Vec<Server> = c
                .all()
                .into_iter()
                .filter(|i| *i != l)
                .map(|i| c.server(i).unwrap())
                .collect();
            // The largest contact age of the followers over `d`, sampled every 10 ms.
            let worst = |d: Duration| {
                let followers = followers.clone();
                async move {
                    let end = tokio::time::Instant::now() + d;
                    let mut worst = Duration::ZERO;
                    while tokio::time::Instant::now() < end {
                        for f in &followers {
                            worst = worst.max(f.contact_age());
                        }
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                    worst
                }
            };
            // Without the ticker, a quiet follower's contact ages to the 500 ms heartbeat.
            assert!(worst(Duration::from_secs(2)).await > Duration::from_millis(400));
            let tick = unsu_config::raft_timings(&s.0.config).0.contact_tick_ms;
            assert_eq!(tick, 100);
            let logs = capture::Logs::default();
            let stop = CancellationToken::new();
            let ticker = tokio::spawn(tracing::instrument::WithSubscriber::with_subscriber(
                contact_ticker(
                    s.clone(),
                    Arc::new(SimClock::new(0)),
                    Duration::from_millis(tick),
                    stop.clone(),
                ),
                logs.clone(),
            ));
            tokio::time::sleep(Duration::from_millis(600)).await;
            // ruling M4d-Q69: at most the tick, plus the link.
            let with_ticker = worst(Duration::from_secs(3)).await;
            assert!(with_ticker <= Duration::from_millis(110), "{with_ticker:?}");
            // ruling M4c-Q139: a transfer's pause holds, the ticker included.
            s.0.transfers.send_modify(|t| t.running = true);
            s.0.raft.runtime_config().heartbeat(false);
            assert!(worst(Duration::from_secs(1)).await > Duration::from_millis(800));
            s.0.transfers.send_modify(|t| t.running = false);
            s.0.raft.runtime_config().heartbeat(true);
            // A stopped Raft ends it, with one line.
            s.0.raft.shutdown().await?;
            wait_until("the ticker ends", || ticker.is_finished()).await?;
            let stopped = logs
                .lines()
                .into_iter()
                .filter(|l| l.contains("contact ticker stopped"))
                .count();
            assert_eq!(stopped, 1);
            assert!(!stop.is_cancelled());
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: RFT-004, RFT-005
    #[test]
    fn every_subsystem_waits_while_heartbeats_are_paused() {
        use std::collections::BTreeMap;

        use crate::coordinates::Apply as _;
        use crate::session_ttl::Expire as _;
        use crate::support::{Cluster, Opts, SimClock, coordinate_batch, sim, within};
        use crate::tombstone_gc::Reap as _;

        let mut sim = sim(60);
        let c = Cluster::start(&mut sim, 1, &Opts::default());
        sim.client("test", async move {
            c.started().await?;
            c.wait_leader(&[1]).await?;
            let s = c.server(1).unwrap();
            s.add_nonvoter(7, "192.0.2.7:8300".into()).await?;
            let last = || s.metrics().borrow().last_log_index;
            let before = last();
            // As a transfer holds it.
            s.0.transfers.send_modify(|t| t.running = true);
            // One write of each subsystem, and every membership change but the operator's.
            let clock: Arc<dyn Clock> = Arc::new(SimClock::new(0));
            let mut tasks = tokio::task::JoinSet::new();
            macro_rules! start {
                ($name:literal, |$s:ident| $work:expr) => {{
                    let $s = s.clone();
                    tasks.spawn(async move {
                        let _ = $work.await;
                        $name
                    });
                }};
            }
            start!("tombstone-gc", |s| s.reap(1));
            start!("coordinates", |s| s.apply(coordinate_batch(&[])));
            start!("session-timers", |s| s.destroy("none", 0));
            start!("autopilot-config", |s| {
                crate::autopilot::run_config(s, clock, CancellationToken::new())
            });
            start!("reconciler", |s| s
                .propose_own(crate::support::register("n1")));
            start!("add", |s| s.add_nonvoter(8, "192.0.2.8:8300".into()));
            start!("readdress", |s| s.readdress(7, "192.0.2.9:8300".into()));
            start!("promote", |s| s.promote(BTreeMap::new));
            start!("remove", |s| s.remove_server(9));
            tokio::time::sleep(Duration::from_secs(8)).await;
            // ruling M4d-Q82: past the propose timeout (7 s), none has ended or proposed.
            assert!(tasks.try_join_next().is_none());
            assert_eq!(last(), before);
            // Nor does one hold the membership lock, so an operator's removal is not refused.
            assert!(s.membership_lock().try_lock().is_ok());
            // A client's write does not wait.
            s.propose(crate::support::register("n2")).await?;
            s.0.transfers.send_modify(|t| t.running = false);
            within(Duration::from_secs(2), "every subsystem goes on", || {
                while tasks.try_join_next().is_some() {}
                tasks.is_empty()
            })
            .await?;
            let snap = s.reader().snapshot();
            assert!(snap.autopilot_config().is_some() && snap.node("n1").is_some());
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: ARC-3
    #[test]
    fn a_listed_subsystem_is_unlisted_when_dropped() {
        let state = Arc::new(LeaderState::default());
        state.running().extend(["new-leader-event", "reconciler"]);
        drop(Listed(Arc::clone(&state), "new-leader-event"));
        assert_eq!(*state.running(), ["reconciler"]);
    }
}
