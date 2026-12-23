//! The leader's coordinate batching (`server.md` §8.1; ruling M4d-Q51): `Coordinate.Update`
//! buffers into [`Pending`] while the `coordinates` subsystem runs, and the subsystem proposes
//! the buffer every [`PERIOD`] in slices of [`BATCH_SIZE`].

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use kiyome_core::Clock;
use tokio_util::sync::CancellationToken;
use tracing::warn;
use unsu_structs::Coordinate;

use crate::Server;
use crate::endpoints::batch_entries;

/// Coordinates per `CoordinateBatchUpdate` entry (`server.md` §10).
pub(crate) const BATCH_SIZE: usize = 128;
/// Entries per flush (`server.md` §10).
pub(crate) const MAX_BATCHES: usize = 5;
/// The flush period (`server.md` §10).
pub(crate) const PERIOD: Duration = Duration::from_secs(5);
/// The flush period with `-dev` (`config.md` §9.5).
pub(crate) const DEV_PERIOD: Duration = Duration::from_millis(100);

/// The flush period: [`DEV_PERIOD`] with `-dev`, else [`PERIOD`].
pub(crate) fn period(dev: bool) -> Duration {
    if dev { DEV_PERIOD } else { PERIOD }
}

/// The updates waiting for the next flush, by node (the segment is always empty, ruling
/// M4c-Q122), and how many were discarded since the last one (ruling M4d-Q51).
///
/// Bound: at most [`BATCH_SIZE`] × [`MAX_BATCHES`] nodes. Only nodes found in the catalog are
/// inserted, so invented names cannot grow it; an update for a new node past the bound is
/// counted, not kept.
#[derive(Debug, Default)]
pub(crate) struct Pending {
    /// Set while the `coordinates` subsystem runs; inserts are no-ops otherwise.
    active: bool,
    updates: BTreeMap<String, Coordinate>,
    discarded: u64,
}

impl Pending {
    /// Starts buffering.
    pub(crate) fn activate(&mut self) {
        self.active = true;
    }

    /// Buffers `c` under its node while active, replacing the node's earlier update; a new
    /// node past the bound is counted instead.
    pub(crate) fn insert(&mut self, c: Coordinate) {
        if !self.active {
            return;
        }
        if self.updates.len() >= BATCH_SIZE * MAX_BATCHES && !self.updates.contains_key(&c.node) {
            self.discarded = self.discarded.saturating_add(1);
            return;
        }
        self.updates.insert(c.node.clone(), c);
    }

    /// Every buffered update, in node order, and the count discarded; both start again empty.
    pub(crate) fn take(&mut self) -> (Vec<Coordinate>, u64) {
        let updates = std::mem::take(&mut self.updates).into_values().collect();
        (updates, std::mem::take(&mut self.discarded))
    }

    /// Empties the buffer and the count, and stops buffering.
    pub(crate) fn clear(&mut self) {
        *self = Self::default();
    }

    /// The nodes buffered.
    pub(crate) fn len(&self) -> usize {
        self.updates.len()
    }
}

/// Locks `pending`, also after a panic elsewhere: it holds no invariant a panic can break.
pub(crate) fn lock(pending: &Mutex<Pending>) -> MutexGuard<'_, Pending> {
    pending.lock().unwrap_or_else(PoisonError::into_inner)
}

/// What proposes a batch entry: [`Server`], or a fake in the tests.
pub(crate) trait Apply: Send + Sync {
    /// Proposes `entry` and waits for its commit.
    fn apply(
        &self,
        entry: Vec<u8>,
    ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + '_>>;
}

impl Apply for Server {
    fn apply(
        &self,
        entry: Vec<u8>,
    ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + '_>> {
        Box::pin(async move {
            self.propose(entry)
                .await
                .map(drop)
                .map_err(|e| e.to_string())
        })
    }
}

/// Clears the buffer when the subsystem ends, by a revoke or otherwise.
struct ClearOnDrop(Arc<Mutex<Pending>>);

impl Drop for ClearOnDrop {
    fn drop(&mut self) {
        lock(&self.0).clear();
    }
}

/// The `coordinates` subsystem (`server.md` §8.1; ruling M4d-Q51): activates `pending`, then
/// every `period`, re-armed after each flush, takes it, logs the updates discarded, and
/// proposes its slices one at a time; a failed slice is logged and dropped. It clears
/// `pending` when it ends.
pub(crate) async fn run(
    pending: Arc<Mutex<Pending>>,
    apply: Arc<dyn Apply>,
    clock: Arc<dyn Clock>,
    period: Duration,
    stop: CancellationToken,
) {
    lock(&pending).activate();
    let _clear = ClearOnDrop(Arc::clone(&pending));
    // Bounds: one flush per period, each at most MAX_BATCHES proposals, one in flight; every
    // await is inside a `select!` with `stop` (ruling M4d-Q48).
    loop {
        tokio::select! {
            biased;
            () = stop.cancelled() => return,
            () = clock.sleep(period) => {}
        }
        let (updates, discarded) = lock(&pending).take();
        if discarded > 0 {
            // server.md §8.1
            warn!(number_discarded = discarded, "Discarded coordinate updates");
        }
        let entries = batch_entries(&updates).unwrap_or_else(|e| {
            // unsu text
            warn!(error = %e.text, "coordinate batch update failed");
            Vec::new()
        });
        for entry in entries {
            tokio::select! {
                biased;
                () = stop.cancelled() => return,
                r = apply.apply(entry) => if let Err(error) = r {
                    // unsu text
                    warn!(%error, "coordinate batch update failed");
                },
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use kiyome_testkit::FakeClock;
    use tokio::sync::Notify;
    use unsu_structs::CoordinateCoordinate;

    use super::*;
    use crate::support::capture;

    fn update(node: &str, x: f64) -> Coordinate {
        Coordinate {
            coord: Some(Box::new(CoordinateCoordinate {
                vec: Some(vec![x; 8]),
                ..CoordinateCoordinate::default()
            })),
            node: node.into(),
            ..Coordinate::default()
        }
    }

    fn active() -> Pending {
        let mut p = Pending::default();
        p.activate();
        p
    }

    /// The coordinates of a batch entry.
    fn decoded(entry: &[u8]) -> Vec<Coordinate> {
        let batch: unsu_structs::Coordinates = kiyome_codec::from_slice(&entry[1..]).unwrap();
        batch.unwrap()
    }

    // req: CAT-003, WIRE-004
    #[test]
    fn batches_are_128_and_at_most_5() {
        // server.md §8.1, C2: 700 updates keep 640, discard 60, in 5 entries of 128.
        let mut p = active();
        for i in 0..700 {
            p.insert(update(&format!("n{i:03}"), 0.1));
        }
        let (updates, discarded) = p.take();
        assert_eq!((updates.len(), discarded), (640, 60));
        let entries = batch_entries(&updates).unwrap();
        assert_eq!(entries.len(), 5);
        for (k, e) in entries.iter().enumerate() {
            // snapshot.md §5.1: `0x80 | 6`.
            assert_eq!(e[0], 0x86);
            assert_eq!(decoded(e), updates[k * 128..(k + 1) * 128]);
        }
        // The first 640 to arrive are kept, in node order.
        assert_eq!(updates[639].node, "n639");
        assert_eq!(p.take(), (Vec::new(), 0));
        // server.md §8.1, C2: 129 give 2 entries, 10 give 1.
        for (n, sizes) in [(129, vec![128, 1]), (10, vec![10])] {
            let updates: Vec<_> = (0..n).map(|i| update(&format!("n{i}"), 0.1)).collect();
            let entries = batch_entries(&updates).unwrap();
            let got: Vec<usize> = entries.iter().map(|e| decoded(e).len()).collect();
            assert_eq!(got, sizes);
        }
    }

    // req: CAT-003
    #[test]
    fn later_update_replaces_the_earlier() {
        let mut p = active();
        p.insert(update("n1", 0.1));
        p.insert(update("n1", 0.2));
        assert_eq!(p.len(), 1);
        assert_eq!(p.take(), (vec![update("n1", 0.2)], 0));
    }

    // req: CAT-003
    #[test]
    fn full_buffer_still_replaces_a_buffered_node() {
        let mut p = active();
        for i in 0..640 {
            p.insert(update(&format!("n{i:03}"), 0.1));
        }
        p.insert(update("n000", 0.2));
        let (updates, discarded) = p.take();
        assert_eq!((updates[0].clone(), discarded), (update("n000", 0.2), 0));
    }

    // req: CAT-003
    #[test]
    fn inactive_buffer_keeps_nothing() {
        let mut p = Pending::default();
        p.insert(update("n1", 0.1));
        assert_eq!(p.len(), 0);
        let mut p = active();
        p.insert(update("n1", 0.1));
        p.clear();
        p.insert(update("n2", 0.1));
        assert_eq!(p.take(), (Vec::new(), 0));
    }

    // req: CAT-003
    #[test]
    fn period_follows_dev() {
        // server.md §10, config.md §9.5.
        assert_eq!(period(false), Duration::from_secs(5));
        assert_eq!(period(true), Duration::from_millis(100));
    }

    /// Records each entry; holds the first until `release`, fails those after it.
    #[derive(Default)]
    struct Held {
        entries: Mutex<Vec<Vec<u8>>>,
        release: Notify,
    }

    impl Apply for Held {
        fn apply(
            &self,
            entry: Vec<u8>,
        ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + '_>> {
            let first = {
                let mut entries = self.entries.lock().unwrap();
                entries.push(entry);
                entries.len() == 1
            };
            Box::pin(async move {
                if first {
                    self.release.notified().await;
                    Ok(())
                } else {
                    Err("refused".into())
                }
            })
        }
    }

    /// Yields to the spawned tasks until `cond`, then a few times more.
    async fn until(mut cond: impl FnMut() -> bool) {
        for _ in 0..10_000 {
            if cond() {
                for _ in 0..100 {
                    tokio::task::yield_now().await;
                }
                return;
            }
            tokio::task::yield_now().await;
        }
        panic!("condition never held");
    }

    // req: CAT-003, ARC-7
    #[tokio::test]
    async fn flush_logs_discards_and_failed_slices_and_revoke_clears() {
        let pending = Arc::new(Mutex::new(Pending::default()));
        let held = Arc::new(Held::default());
        let clock = FakeClock::default();
        let stop = CancellationToken::new();
        let logs = capture::Logs::default();
        let task = tokio::spawn(tracing::instrument::WithSubscriber::with_subscriber(
            run(
                Arc::clone(&pending),
                Arc::clone(&held) as Arc<dyn Apply>,
                Arc::new(clock.clone()),
                PERIOD,
                stop.clone(),
            ),
            logs.clone(),
        ));
        until(|| clock.pending_sleepers() == 1).await;
        for i in 0..700 {
            lock(&pending).insert(update(&format!("n{i:03}"), 0.1));
        }
        clock.advance(PERIOD);
        until(|| held.entries.lock().unwrap().len() == 1).await;
        let discards = |l: &String| l.contains("Discarded coordinate updates");
        let lines = logs.lines();
        assert_eq!(lines.iter().filter(|l| discards(l)).count(), 1, "{lines:?}");
        assert!(lines.iter().any(|l| l.contains("number_discarded=60")));
        // One slice at a time: the rest wait for the held first one.
        lock(&pending).insert(update("n999", 0.1));
        assert_eq!(lock(&pending).len(), 1);
        held.release.notify_one();
        until(|| held.entries.lock().unwrap().len() == 5).await;
        let failed = |l: &String| l.contains("coordinate batch update failed");
        assert_eq!(logs.lines().iter().filter(|l| failed(l)).count(), 4);
        // Re-armed after the flush: the next one takes n999.
        until(|| clock.pending_sleepers() == 1).await;
        clock.advance(PERIOD);
        until(|| held.entries.lock().unwrap().len() == 6).await;
        assert_eq!(
            decoded(&held.entries.lock().unwrap()[5]),
            [update("n999", 0.1)]
        );
        // A revoke clears the buffer and stops buffering.
        lock(&pending).insert(update("n1", 0.1));
        stop.cancel();
        task.await.unwrap();
        assert_eq!(lock(&pending).len(), 0);
        lock(&pending).insert(update("n2", 0.1));
        assert_eq!(lock(&pending).take(), (Vec::new(), 0));
    }

    // req: CAT-003, ARC-7
    #[tokio::test]
    async fn revoke_during_a_held_slice_ends_the_flush() {
        let pending = Arc::new(Mutex::new(Pending::default()));
        let held = Arc::new(Held::default());
        let clock = FakeClock::default();
        let stop = CancellationToken::new();
        let task = tokio::spawn(run(
            Arc::clone(&pending),
            Arc::clone(&held) as Arc<dyn Apply>,
            Arc::new(clock.clone()),
            PERIOD,
            stop.clone(),
        ));
        until(|| clock.pending_sleepers() == 1).await;
        for i in 0..300 {
            lock(&pending).insert(update(&format!("n{i:03}"), 0.1));
        }
        clock.advance(PERIOD);
        until(|| held.entries.lock().unwrap().len() == 1).await;
        lock(&pending).insert(update("n1", 0.1));
        stop.cancel();
        task.await.unwrap();
        // The two slices after the held one are dropped with the term.
        assert_eq!(held.entries.lock().unwrap().len(), 1);
        assert_eq!(lock(&pending).len(), 0);
    }
}
