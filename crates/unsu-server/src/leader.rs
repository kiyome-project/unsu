//! The leadership-scoped loop (spec 03 §3, `server.md` §4; rulings M4d-Q16 to Q18): while the
//! server leads, its leader subsystems run as tasks under the node's one `leader` supervisor,
//! each establishment with its own token and tracker.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use kiyome_core::{Env, Supervisor};
use kiyome_gossip::{Pool, PoolError, Transport};
use tokio::sync::broadcast;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use tracing::warn;

use crate::gossip::{GossipEvent, MemberView};
use crate::server::Server;

/// How long a revoke waits for the subsystems of the term it ends (ruling M4d-Q16, unsu value).
pub(crate) const REVOKE_GRACE: Duration = Duration::from_secs(5);

/// The user event a new leader sends (`server.md` §4 step 1, `gossip.md` §5).
const NEW_LEADER_EVENT: &str = "consul:new-leader";

/// The LAN pool as the leader subsystems use it (ruling M4d-Q30); a fake in unit tests.
pub(crate) trait Members: Send + Sync + 'static {
    /// Every member.
    // Task 10's reconciler reads it.
    #[allow(dead_code)]
    fn members(&self) -> Vec<MemberView>;
    /// The local node name.
    fn local_name(&self) -> String;
    /// Sends a user event, not coalesced.
    fn user_event(&self, name: &str, payload: &[u8]) -> Result<(), PoolError>;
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
}

/// What the loop reports, for `ServerNode`'s test hooks.
#[derive(Debug, Default)]
pub(crate) struct LeaderState {
    /// The subsystems running now, in start order.
    pub(crate) running: Mutex<Vec<&'static str>>,
    /// How often leadership was established.
    pub(crate) establishments: AtomicU64,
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
/// while leading (ruling M4d-Q17), and revokes when `leader` shuts down.
pub(crate) async fn leader_loop(ctx: LeaderCtx, leader: Supervisor) {
    let stop = leader.token();
    let mut leadership = ctx.server.leadership();
    let mut restores = ctx.server.restores();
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
                revoke(&ctx, t).await;
            }
            current = want.map(|term| establish(&ctx, &leader, term));
        }
        tokio::select! {
            biased;
            () = stop.cancelled() => break,
            changed = leadership.changed() => if changed.is_err() { break },
            changed = restores.changed() => if changed.is_err() { break },
        }
    }
    if let Some(t) = current.take() {
        revoke(&ctx, t).await;
    }
}

/// Starts the subsystems, in `server.md` §4's order, under `leader` with a token and tracker
/// of their own.
fn establish(ctx: &LeaderCtx, leader: &Supervisor, term: u64) -> Held {
    ctx.state.establishments.fetch_add(1, Ordering::SeqCst);
    let t = Held {
        term,
        token: leader.token(),
        tracker: TaskTracker::new(),
    };
    spawn(ctx, leader, &t, "new-leader-event", {
        let lan = Arc::clone(&ctx.lan);
        async move { new_leader_event(&*lan) }
    });
    // M4d-2 inserts its subsystems here.
    spawn(ctx, leader, &t, "reconciler", {
        let (token, events) = (t.token.clone(), ctx.events.resubscribe());
        reconciler(token, events)
    });
    t.tracker.close();
    t
}

/// Runs `task` as subsystem `name` of term `t`, listed in [`LeaderState::running`] until it
/// ends.
fn spawn(
    ctx: &LeaderCtx,
    leader: &Supervisor,
    t: &Held,
    name: &'static str,
    task: impl Future<Output = ()> + Send + 'static,
) {
    ctx.state.running().push(name);
    let listed = Listed(Arc::clone(&ctx.state), name);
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
async fn revoke(ctx: &LeaderCtx, t: Held) {
    t.token.cancel();
    tokio::select! {
        () = t.tracker.wait() => {}
        () = ctx.env.clock().sleep(REVOKE_GRACE) => {
            // unsu text
            warn!(remaining = t.tracker.len(), "leader subsystems still running after revoke");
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

/// The member reconciler; Task 10 fills it. Until then it waits for the revoke.
async fn reconciler(stop: CancellationToken, _events: broadcast::Receiver<GossipEvent>) {
    stop.cancelled().await;
}

#[cfg(test)]
mod tests {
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
        assert_eq!(fake.members(), []);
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

    // req: ARC-3
    #[test]
    fn a_listed_subsystem_is_unlisted_when_dropped() {
        let state = Arc::new(LeaderState::default());
        state.running().extend(["new-leader-event", "reconciler"]);
        drop(Listed(Arc::clone(&state), "new-leader-event"));
        assert_eq!(*state.running(), ["reconciler"]);
    }
}
