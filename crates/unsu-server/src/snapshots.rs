//! Snapshot builds on every server, leader or not (ruling M4d-Q77).
//!
//! openraft's own policy is off ([`SnapshotPolicy::Never`](kiyome_raft::openraft::SnapshotPolicy)):
//! openraft treats a failed build as a storage error and stops Raft, so a state that cannot be
//! saved within the apply ceiling must never reach a build. Once the applied log is
//! `raft_snapshot_threshold` entries past the last snapshot, this task captures the state,
//! computes its saved size ([`Machine::check_build`](crate::raft::Machine::check_build)) and
//! triggers a build of that capture only if it fits, so no later write can fail it (ruling
//! M4d-Q80). A refused build logs one ERROR and waits for another threshold of entries; the
//! log keeps growing meanwhile.
//!
//! After each user restore a second task builds one more and purges the log up to and with the
//! `Restore` entry (ruling M5-Q94), as the parts of the archive are in it.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use kiyome_raft::openraft::error::Fatal;
use kiyome_raft::openraft::{BasicNode, LogId, Raft, RaftMetrics};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use unsu_fsm::{SavedSize, SnapshotError};

use crate::raft::{Machine, MachineError, TypeConfig};
use crate::server::{Server, ServerOptions};

/// The capture and size check before a build: `Machine::check_build`.
pub(crate) type Fits = Arc<dyn Fn() -> Result<SavedSize, MachineError> + Send + Sync>;

/// When the next build is due, in openraft's next-index form (`index + 1`, 0 for none).
#[derive(Debug)]
struct Pacer {
    threshold: u64,
    /// The last snapshot seen.
    snapshot: Option<u64>,
    /// The applied next-index at which a build is due.
    due: u64,
}

fn next(id: Option<LogId<u128>>) -> u64 {
    id.map_or(0, |l| l.index.saturating_add(1))
}

impl Pacer {
    fn new(threshold: u64) -> Self {
        Self {
            threshold,
            snapshot: None,
            due: 0,
        }
    }

    /// Whether a build is due at `applied` with the last snapshot at `snapshot`. A new
    /// snapshot moves the next one `threshold` past it; a due build, built or refused, moves
    /// it `threshold` past `applied`, so a refusal is retried only after that many entries.
    fn due(&mut self, applied: u64, snapshot: u64) -> bool {
        if self.snapshot != Some(snapshot) {
            self.snapshot = Some(snapshot);
            self.due = snapshot.saturating_add(self.threshold);
        }
        if applied < self.due {
            return false;
        }
        self.due = applied.saturating_add(self.threshold);
        true
    }
}

/// Starts [`run`] for `server`: the machine's check every `raft_snapshot_threshold` entries,
/// and openraft's trigger; and [`after_restores`].
pub(crate) fn spawn(server: &Server, opts: &ServerOptions) {
    let machine = server.0.machine.clone();
    let fits: Fits = Arc::new(move || machine.check_build());
    let raft = server.0.raft.clone();
    let metrics = raft.metrics();
    let trigger = move || {
        let raft = raft.clone();
        async move { raft.trigger().snapshot().await }
    };
    let restores = after_restores(server.0.machine.clone(), server.0.raft.clone());
    let stop = server.0.stop.clone();
    tokio::spawn(async move { stop.run_until_cancelled(restores).await });
    let threshold = opts.timings.snapshot_threshold;
    tokio::spawn(run(
        metrics,
        threshold,
        fits,
        trigger,
        server.0.stop.clone(),
    ));
}

/// Builds snapshots per [`Pacer`] from `metrics` until Raft stops or `stop`: `fits` runs off
/// the async workers, then `trigger` asks openraft for the build.
pub(crate) async fn run<T, F>(
    mut metrics: watch::Receiver<RaftMetrics<u128, BasicNode>>,
    threshold: u64,
    fits: Fits,
    trigger: T,
    stop: CancellationToken,
) where
    T: Fn() -> F,
    F: Future<Output = Result<(), Fatal<u128>>>,
{
    let mut pacer = Pacer::new(threshold);
    loop {
        let due = {
            let m = metrics.borrow_and_update();
            pacer.due(next(m.last_applied), next(m.snapshot))
        };
        if due {
            let fits = Arc::clone(&fits);
            if checked(move || fits()).await && trigger().await.is_err() {
                // Raft has stopped.
                break;
            }
        }
        tokio::select! {
            changed = metrics.changed() => if changed.is_err() { break },
            () = stop.cancelled() => break,
        }
    }
}

/// Runs `fits` off the async workers; a refusal is logged.
async fn checked(fits: impl FnOnce() -> Result<SavedSize, MachineError> + Send + 'static) -> bool {
    match tokio::task::spawn_blocking(fits).await {
        Ok(Ok(_)) => return true,
        // unsu text
        Ok(Err(e)) => {
            let until = match e {
                MachineError::Snapshot(SnapshotError::SaveTooLarge { .. }) => "the state fits",
                _ => "a later build succeeds",
            };
            tracing::error!("snapshot not built: {e}; the log keeps growing until {until}");
        }
        Err(e) => tracing::error!("snapshot size check failed: {e}"),
    }
    false
}

/// How long a build that was asked for may take to begin, or to end, before it is asked for again.
const ASK_AGAIN: Duration = Duration::from_secs(1);

/// Builds a snapshot after each user restore, and purges the log up to and with its `Restore`
/// entry once a snapshot that holds it is on disk (ruling M5-Q94). A build that fails is not
/// tried again before the next restore; the purge then follows any later snapshot. Ends when Raft
/// does.
async fn after_restores(machine: Machine, raft: Raft<TypeConfig>) {
    let (mut restores, mut tried) = (machine.restores(), machine.tried());
    let mut metrics = raft.metrics();
    loop {
        // One of a log replayed at the start may be there already.
        let restore = *restores.borrow_and_update();
        if restore > 0 {
            #[cfg(test)]
            tests::pause().await;
            let this = machine.clone();
            let fits = checked(move || this.check_build()).await;
            // openraft ignores the call while it builds an older state.
            while fits && tried.borrow().0 < restore {
                if raft.trigger().snapshot().await.is_err() {
                    return;
                }
                let done = tried.wait_for(|t| t.0 >= restore);
                let _ = tokio::time::timeout(ASK_AGAIN, done).await;
            }
            let written = fits && tried.borrow().1;
            if !written {
                machine.settle(restore);
            }
            let held = |m: &RaftMetrics<_, _>| m.snapshot.is_some_and(|s| s.index >= restore);
            tokio::select! {
                held = metrics.wait_for(held) => if held.is_err() { return },
                // Only a failed build is given up for the next restore. One that was written is
                // there in a moment, and restores may come faster than builds end.
                changed = restores.changed(), if !written => if changed.is_err() { return } else { continue },
            }
            // openraft holds the purge back while it sends one of these entries.
            if raft.trigger().purge_log(restore).await.is_err() {
                return;
            }
            let purged = |m: &RaftMetrics<_, _>| m.purged.is_some_and(|p| p.index >= restore);
            tokio::select! {
                purged = metrics.wait_for(purged) => if purged.is_err() { return },
                // Came to a follower, or after `ROUND_MAX`; its own purge does for both.
                changed = restores.changed() => if changed.is_err() { return } else { restores.mark_changed() },
            }
            machine.settle(restore);
        }
        if restores.changed().await.is_err() {
            return;
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    #![allow(clippy::unwrap_used, clippy::panic)] // test-only

    use std::cell::Cell;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use kiyome_raft::openraft::CommittedLeaderId;

    use super::*;
    use crate::support::capture;

    thread_local! {
        /// How long the build after a restore waits, on this thread's runtimes.
        static DELAY: Cell<Duration> = const { Cell::new(Duration::ZERO) };
    }

    pub(crate) fn set_delay(d: Duration) {
        DELAY.set(d);
    }

    pub(super) async fn pause() {
        tokio::time::sleep(DELAY.get()).await;
    }

    // req: RFT-003
    #[test]
    fn builds_are_due_every_threshold_and_a_refusal_waits_for_another() {
        // ruling: M4d-Q77.
        let mut p = Pacer::new(10);
        assert!(!p.due(9, 0));
        assert!(p.due(10, 0));
        // A refused or pending build: not again until 10 more entries.
        assert!(!p.due(15, 0));
        assert!(p.due(20, 0));
        // The build of 20 lands: the next is due 10 past it.
        assert!(!p.due(29, 20));
        assert!(p.due(30, 20));
        // A snapshot installed from the leader moves it too.
        assert!(!p.due(55, 50));
        assert!(p.due(60, 50));
    }

    /// Waits until `cond` holds, letting the task and its blocking check run.
    async fn until(cond: impl Fn() -> bool) {
        for _ in 0..1000 {
            if cond() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        panic!("condition never held");
    }

    // req: RFT-003, ARC-6
    #[tokio::test]
    async fn oversize_state_is_not_built_and_logs_once_per_threshold() {
        // ruling: M4d-Q77: the node never stops for it; the log grows.
        let (tx, rx) = watch::channel(RaftMetrics::new_initial(1));
        let fits_ok = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let checks = Arc::new(AtomicUsize::new(0));
        let fits: Fits = {
            let (ok, checks) = (Arc::clone(&fits_ok), Arc::clone(&checks));
            Arc::new(move || {
                checks.fetch_add(1, Ordering::SeqCst);
                if ok.load(Ordering::SeqCst) {
                    Ok(SavedSize::default())
                } else {
                    Err(MachineError::Snapshot(SnapshotError::SaveTooLarge {
                        units: 2,
                        bytes: 2,
                        copies: 0,
                        max_elements: 1,
                        max_bytes: 1,
                    }))
                }
            })
        };
        let triggers = Arc::new(AtomicUsize::new(0));
        let trigger = {
            let triggers = Arc::clone(&triggers);
            move || {
                triggers.fetch_add(1, Ordering::SeqCst);
                std::future::ready(Ok(()))
            }
        };
        let logs = capture::Logs::default();
        let stop = CancellationToken::new();
        let task = tokio::spawn(tracing::instrument::WithSubscriber::with_subscriber(
            run(rx, 10, fits, trigger, stop.clone()),
            logs.clone(),
        ));
        let applied = |i: u64| {
            tx.send_modify(|m| m.last_applied = Some(LogId::new(CommittedLeaderId::new(1, 1), i)));
        };
        let errors = || {
            logs.lines()
                .iter()
                .filter(|l| l.contains("snapshot not built"))
                .count()
        };
        // Past next-index 10: due once, refused, one ERROR (the watch may coalesce the steps).
        for i in 0..=14 {
            applied(i);
        }
        until(|| errors() == 1).await;
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!((errors(), checks.load(Ordering::SeqCst)), (1, 1));
        // At least 10 more entries: checked again, refused again.
        applied(24);
        until(|| errors() == 2).await;
        // It fits now: the next due check builds.
        fits_ok.store(true, Ordering::SeqCst);
        applied(34);
        until(|| triggers.load(Ordering::SeqCst) == 1).await;
        assert_eq!(errors(), 2, "{:?}", logs.lines());
        assert!(
            logs.lines()
                .iter()
                .any(|l| l.contains("the log keeps growing until the state fits"))
        );
        stop.cancel();
        task.await.unwrap();
    }

    // req: RFT-003, ARC-6
    #[tokio::test]
    async fn a_check_that_fails_otherwise_does_not_blame_the_size() {
        let (tx, rx) = watch::channel(RaftMetrics::new_initial(1));
        tx.send_modify(|m| m.last_applied = Some(LogId::new(CommittedLeaderId::new(1, 1), 9)));
        let fits: Fits = Arc::new(|| Err(std::io::Error::other("no staging").into()));
        let logs = capture::Logs::default();
        let stop = CancellationToken::new();
        let task = tokio::spawn(tracing::instrument::WithSubscriber::with_subscriber(
            run(rx, 10, fits, || std::future::ready(Ok(())), stop.clone()),
            logs.clone(),
        ));
        until(|| !logs.lines().is_empty()).await;
        let text = "snapshot not built: snapshot directory: no staging; the log keeps growing \
                    until a later build succeeds";
        let lines = logs.lines();
        assert!(lines[0].contains(text), "{lines:?}");
        stop.cancel();
        task.await.unwrap();
    }
}
