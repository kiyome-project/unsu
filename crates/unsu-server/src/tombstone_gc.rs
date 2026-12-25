//! The leader's tombstone GC (`server.md` §7; rulings M4d-Q50, Q60): a tombstone is reaped once
//! the leader's wall clock passes its delete plus [`TOMBSTONE_TTL`], rounded up to the next
//! multiple of [`GRANULARITY`].

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use jiff::Timestamp;
use kiyome_core::Clock;
use kiyome_state::WatchSet;
use tokio_util::sync::CancellationToken;
use tracing::warn;
use unsu_fsm::MessageType;
use unsu_state::{Reader, Table};
use unsu_structs::TombstoneRequest;

use crate::Server;

/// How long a tombstone is kept (`server.md` §10).
pub(crate) const TOMBSTONE_TTL: Duration = Duration::from_mins(15);
/// Expiries are rounded up to a multiple of this (`server.md` §10).
pub(crate) const GRANULARITY: Duration = Duration::from_secs(30);
/// The most bins kept; 31 suffice while the wall clock moves forward.
pub(crate) const MAX_BINS: usize = 64; // ruling: M4d-Q50

/// When a tombstone hinted at `now` expires: `now` + [`TOMBSTONE_TTL`], rounded up to the next
/// multiple of [`GRANULARITY`] of the Unix epoch, strictly after (`server.md` §7).
pub(crate) fn expiry(now: Timestamp) -> Timestamp {
    const NANOS: i128 = 1_000_000_000;
    let g = i128::from(GRANULARITY.as_secs()) * NANOS;
    let t = now.as_nanosecond() + i128::from(TOMBSTONE_TTL.as_secs()) * NANOS;
    Timestamp::from_nanosecond((t.div_euclid(g) + 1) * g).unwrap_or(Timestamp::MAX)
}

/// Pending reaps: each expiry with the highest index hinted for it. Bins are monotone (ruling
/// M4d-Q60): a later bin never holds a lower index, so a reap never takes a tombstone before its
/// own expiry. Bound: at most [`MAX_BINS`].
#[derive(Debug, Default)]
pub(crate) struct Bins(BTreeMap<Timestamp, u64>);

impl Bins {
    /// Hints that every tombstone up to `index` exists at `now`: it expires at
    /// `max(expiry(now), the latest bin's)` (ruling M4d-Q60). With [`MAX_BINS`] bins a new
    /// expiry joins the latest bin instead, which moves to that expiry: its earlier hints are
    /// reaped late, never early (ruling M4d-Q50). Returns the latest bin's expiry when it is
    /// later than `expiry(now)`: the wall clock went back.
    pub(crate) fn hint(&mut self, index: u64, now: Timestamp) -> Option<Timestamp> {
        let mut at = expiry(now);
        let mut index = index;
        let mut back = None;
        if let Some((&latest, &held)) = self.0.last_key_value() {
            back = (latest > at).then_some(latest);
            at = at.max(latest);
            if at > latest && self.0.len() >= MAX_BINS {
                self.0.remove(&latest);
                index = index.max(held);
            }
        }
        let held = self.0.entry(at).or_default();
        *held = (*held).max(index);
        back
    }

    /// Removes every bin at or before `now` and returns their highest index.
    pub(crate) fn due(&mut self, now: Timestamp) -> Option<u64> {
        let mut due = None;
        while let Some(bin) = self.0.first_entry() {
            if *bin.key() > now {
                break;
            }
            due = due.max(Some(bin.remove()));
        }
        due
    }

    /// The earliest expiry.
    pub(crate) fn next(&self) -> Option<Timestamp> {
        self.0.keys().next().copied()
    }

    /// The number of bins.
    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.0.len()
    }
}

/// What proposes a reap: [`Server`], or a fake in the tests.
pub(crate) trait Reap: Send + Sync {
    /// Proposes `TombstoneRequest{Datacenter, Op: "reap", ReapIndex}` (`server.md` §7).
    fn reap(
        &self,
        reap_index: u64,
    ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + '_>>;
}

impl Reap for Server {
    fn reap(
        &self,
        reap_index: u64,
    ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + '_>> {
        Box::pin(async move {
            let request = TombstoneRequest {
                datacenter: self.0.config.datacenter.clone(),
                op: "reap".into(),
                reap_index,
                ..TombstoneRequest::default()
            };
            let entry =
                crate::endpoints::entry(MessageType::Tombstone, &request).map_err(|e| e.text)?;
            self.propose_own(entry)
                .await
                .map(drop)
                .map_err(|e| e.to_string())
        })
    }
}

/// The `tombstone-gc` subsystem (`server.md` §7): hints the state's index, then every rise of
/// table `Tombstones`' index, its own reaps' included (ruling M4d-Q60), and proposes a reap for
/// each due bin until `stop`. A failed reap is logged and not retried (ruling M4d-Q50). After a
/// user restore the leader loop reasserts: it stops this run and starts a fresh one (ruling
/// M4d-Q17). The run also ends by itself if the state's index moves back, which a user restore
/// never does (ruling M4c-Q36).
pub(crate) async fn run(
    reap: Arc<dyn Reap>,
    reader: Reader,
    clock: Arc<dyn Clock>,
    stop: CancellationToken,
) {
    let mut set = WatchSet::new();
    set.table(Table::Tombstones);
    let mut bins = Bins::default();
    let snap = reader.snapshot();
    let (mut index, mut seen) = (snap.index(), snap.table_index(Table::Tombstones));
    drop(snap);
    let _ = bins.hint(index, clock.now());
    let mut warned = false;
    // Bounds: at most MAX_BINS bins and one reap in flight. Each pass waits, on `stop`, for one
    // reap, then for a change of the table or the next bin: while the wall clock moves forward,
    // at most TOMBSTONE_TTL + GRANULARITY; after it is set back, until the latest bin (M4d-Q60).
    loop {
        let now = clock.now();
        if let Some(reap_index) = bins.due(now) {
            tokio::select! {
                biased;
                () = stop.cancelled() => break,
                r = reap.reap(reap_index) => if let Err(error) = r {
                    warn!(error = ?crate::raft::logged(&error), reap_index, "tombstone reap failed"); // unsu text
                },
            }
        }
        // A wait below zero (the clock moved on during the reap) is none.
        let now = clock.now();
        let wait = bins
            .next()
            .map(|at| Duration::try_from(now.duration_until(at)).unwrap_or(Duration::ZERO));
        tokio::select! {
            biased;
            () = stop.cancelled() => break,
            () = reader.watch(&set, index) => {
                let snap = reader.snapshot();
                // The state moved back: the bins describe another history.
                if snap.index() < index {
                    break;
                }
                index = snap.index();
                let table = snap.table_index(Table::Tombstones);
                if table > seen {
                    seen = table;
                    let now = clock.now();
                    if let Some(latest) = bins.hint(table, now) && !std::mem::replace(&mut warned, true) {
                        // unsu text; once per term
                        warn!(%now, %latest, "wall clock went back, tombstone reaps wait for the latest bin");
                    }
                }
            }
            () = async {
                match wait {
                    Some(d) => clock.sleep(d).await,
                    None => std::future::pending().await,
                }
            } => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use jiff::SignedDuration;
    use kiyome_testkit::FakeClock;
    use unsu_state::{Data, Store, write};
    use unsu_structs::{DirEntry, KVSRequest};

    use super::*;
    use crate::support::{EPOCH, capture};

    const S: Duration = Duration::from_secs(1);

    /// `EPOCH` plus `ms` milliseconds.
    fn at(ms: i64) -> Timestamp {
        Timestamp::constant(EPOCH, 0) + SignedDuration::from_millis(ms)
    }

    /// No bin that expires before a hint's own expiry holds an index at or above the hint's.
    fn never_early(bins: &Bins, hints: &[(u64, Timestamp)]) {
        for &(index, own) in hints {
            for (&expires, &held) in &bins.0 {
                assert!(
                    expires >= own || held < index,
                    "bin {expires} holds {held}, hint {index} expires {own}"
                );
            }
        }
    }

    // req: KV-001, ARC-7
    #[test]
    fn expiry_rounds_up_to_the_next_30_s_boundary() {
        // server.md §7, T1: the two bins.
        assert_eq!(expiry(at(877_360)), at(1_800_000));
        assert_eq!(expiry(at(937_860)), at(1_860_000));
        // server.md §7: a value already on a multiple moves to the next one.
        assert_eq!(expiry(at(0)), at(930_000));
    }

    // req: KV-001, ARC-7
    #[test]
    fn hints_in_one_bin_keep_the_highest_index() {
        let mut bins = Bins::default();
        bins.hint(29, at(877_360));
        bins.hint(30, at(877_370));
        assert_eq!(bins.len(), 1);
        bins.hint(36, at(937_860));
        assert_eq!(bins.len(), 2);
        assert_eq!(bins.next(), Some(at(1_800_000)));
        assert_eq!(bins.due(at(1_799_999)), None);
        assert_eq!(bins.due(at(1_800_000)), Some(30));
        assert_eq!(bins.due(at(1_859_000)), None);
        assert_eq!(bins.next(), Some(at(1_860_000)));
        assert_eq!(bins.due(at(1_860_000)), Some(36));
        assert_eq!((bins.len(), bins.next()), (0, None));
    }

    // req: KV-001, ARC-7
    #[test]
    fn bins_are_capped_and_never_reap_early() {
        let mut bins = Bins::default();
        let mut hints = Vec::new();
        for i in 0..100 {
            let now = at(i * 30_000);
            let index = 10 + u64::try_from(i).unwrap();
            bins.hint(index, now);
            hints.push((index, expiry(now)));
            assert!(bins.len() <= MAX_BINS, "{} bins", bins.len());
            never_early(&bins, &hints);
        }
        assert_eq!(bins.len(), MAX_BINS);
        // The capped bin is the latest, at the last hint's own expiry, with its index.
        assert_eq!(
            bins.0.last_key_value(),
            Some((&expiry(at(99 * 30_000)), &109))
        );
    }

    // req: KV-001, ARC-7
    #[test]
    fn clock_set_back_never_reaps_early() {
        let mut bins = Bins::default();
        assert_eq!(bins.hint(10, at(3_600_000)), None);
        // It reports the later bin it joined.
        assert_eq!(bins.hint(20, at(0)), Some(at(4_530_000)));
        assert_eq!(bins.len(), 1);
        never_early(&bins, &[(10, expiry(at(3_600_000))), (20, expiry(at(0)))]);
        assert_eq!(bins.next(), Some(at(4_530_000)));
        assert_eq!(bins.due(at(930_000)), None);
        assert_eq!(bins.due(at(4_530_000)), Some(20));
    }

    /// Writes a `KVS` `op` of `key` at `index`.
    fn kv(store: &mut Store, index: u64, op: &str, key: &str) {
        let mut w = write(store, index).unwrap();
        w.kvs_apply(&KVSRequest {
            op: op.into(),
            dir_ent: DirEntry {
                key: key.into(),
                ..DirEntry::default()
            },
            ..KVSRequest::default()
        })
        .unwrap();
        w.commit();
    }

    /// A store with keys `a`, `b` and `c` set at 1 to 3, and `a` deleted at 4.
    fn store() -> Store {
        let mut store = Store::new();
        for (i, (op, key)) in (1..).zip([("set", "a"), ("set", "b"), ("set", "c"), ("delete", "a")])
        {
            kv(&mut store, i, op, key);
        }
        store
    }

    /// Reaps applied to a store. The first one applies a delete of `b` just before its own
    /// entry, so both show in one wake of the GC (ruling M4d-Q60).
    struct Beside {
        store: Mutex<Store>,
        reaps: Mutex<Vec<u64>>,
    }

    impl Beside {
        fn new(store: Store) -> Arc<Self> {
            Arc::new(Self {
                store: Mutex::new(store),
                reaps: Mutex::default(),
            })
        }

        fn reaps(&self) -> Vec<u64> {
            self.reaps.lock().unwrap().clone()
        }
    }

    impl Reap for Beside {
        fn reap(
            &self,
            reap_index: u64,
        ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + '_>> {
            let mut store = self.store.lock().unwrap();
            let mut reaps = self.reaps.lock().unwrap();
            reaps.push(reap_index);
            let mut next = store.snapshot().index() + 1;
            if reaps.len() == 1 {
                kv(&mut store, next, "delete", "b");
                next += 1;
            }
            let mut w = write(&mut store, next).unwrap();
            w.tombstone_reap(&TombstoneRequest {
                op: "reap".into(),
                reap_index,
                ..TombstoneRequest::default()
            });
            w.commit();
            Box::pin(async { Ok(()) })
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

    // req: KV-001, ARC-7
    #[tokio::test]
    async fn delete_beside_a_reap_is_hinted() {
        let store = store();
        let reader = store.reader();
        let beside = Beside::new(store);
        let clock = FakeClock::default();
        let stop = CancellationToken::new();
        let task = tokio::spawn(run(
            Arc::clone(&beside) as Arc<dyn Reap>,
            reader.clone(),
            Arc::new(clock.clone()),
            stop.clone(),
        ));
        // FakeClock::default() is at EPOCH: the start hint (index 4) expires at EPOCH + 930 s.
        until(|| clock.pending_sleepers() == 1).await;
        clock.advance(930 * S);
        // The reap of 4 applied `b`'s delete at 5 and itself at 6, in one wake.
        until(|| beside.reaps() == [4]).await;
        assert_eq!(reader.snapshot().tombstones().count(), 1);
        clock.advance(929 * S);
        until(|| true).await;
        assert_eq!(beside.reaps(), [4], "reaped before its own expiry");
        clock.advance(S);
        until(|| beside.reaps().len() == 2).await;
        // The next ReapIndex covers `b`'s delete at 5.
        assert_eq!(beside.reaps(), [4, 6]);
        assert_eq!(reader.snapshot().tombstones().count(), 0);
        stop.cancel();
        task.await.unwrap();
    }

    // req: KV-001, ARC-7
    #[tokio::test]
    async fn restore_to_a_lower_index_ends_the_run() {
        let store = store();
        let reader = store.reader();
        let beside = Beside::new(store);
        let clock = FakeClock::default();
        let task = tokio::spawn(run(
            Arc::clone(&beside) as Arc<dyn Reap>,
            reader,
            Arc::new(clock.clone()),
            CancellationToken::new(),
        ));
        until(|| clock.pending_sleepers() == 1).await;
        beside
            .store
            .lock()
            .unwrap()
            .install(2, Data::default(), [])
            .unwrap();
        until(|| task.is_finished()).await;
        clock.advance(930 * S);
        until(|| true).await;
        assert_eq!(beside.reaps(), Vec::<u64>::new());
    }

    /// A wall clock the test sets; its sleeps never end.
    #[derive(Debug)]
    struct Wall(Mutex<Timestamp>);

    impl Clock for Wall {
        fn now(&self) -> Timestamp {
            *self.0.lock().unwrap()
        }

        fn monotonic(&self) -> Duration {
            Duration::ZERO
        }

        fn sleep(&self, _: Duration) -> kiyome_core::Sleep {
            Box::pin(std::future::pending())
        }
    }

    // req: KV-001, ARC-7
    #[tokio::test]
    async fn clock_set_back_warns_once_per_term() {
        let store = store();
        let reader = store.reader();
        let beside = Beside::new(store);
        let wall = Arc::new(Wall(Mutex::new(at(3_600_000))));
        let logs = capture::Logs::default();
        let stop = CancellationToken::new();
        let task = tokio::spawn(tracing::instrument::WithSubscriber::with_subscriber(
            run(
                Arc::clone(&beside) as Arc<dyn Reap>,
                reader,
                Arc::clone(&wall) as Arc<dyn Clock>,
                stop.clone(),
            ),
            logs.clone(),
        ));
        until(|| true).await;
        *wall.0.lock().unwrap() = at(0);
        for (i, key) in [(5, "b"), (6, "c")] {
            kv(&mut beside.store.lock().unwrap(), i, "delete", key);
            until(|| true).await;
        }
        let back = |l: &String| l.contains("wall clock went back");
        assert_eq!(
            logs.lines().iter().filter(|l| back(l)).count(),
            1,
            "{:?}",
            logs.lines()
        );
        stop.cancel();
        task.await.unwrap();
    }
}
