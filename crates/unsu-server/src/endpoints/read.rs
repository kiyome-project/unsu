//! The read path: the blocking wait, the blocking loop and the query meta (`rpc.md` §9.5,
//! §9.16 g; `http-api.md` §3.4).

use std::time::Duration;

use kiyome_core::Rng;
use kiyome_state::WatchSet;
use tokio::time::Instant;
use unsu_state::{Reader, Snapshot, Table, WatchKey};
use unsu_structs::{
    FeatureGateGetResponse, IndexedCheckServiceNodes, IndexedCoordinates, IndexedDirEntries,
    IndexedHealthChecks, IndexedKeyList, IndexedNodeServiceList, IndexedNodeServices, IndexedNodes,
    IndexedPreparedQueries, IndexedServiceNodes, IndexedServices, IndexedSessions,
    PreparedQueryExecuteResponse, PreparedQueryExplainResponse, QueryMeta, TxnReadResponse,
    UsageResponse,
};

use crate::offload::{Kind, offload};

/// `rpc.md` §9.5, `http-api.md` §3.4.1: the wait without `MaxQueryTime`, and its cap.
const DEFAULT_WAIT: u64 = 300_000_000_000;
const MAX_WAIT: u64 = 600_000_000_000;

/// A rerun after a run of this length is long work (unsu value).
// ruling: M5-Q40
pub(crate) const LONG_RUN: Duration = Duration::from_millis(1);

/// A rerun begins at the earliest this many times the length of the last run after its end, but
/// at most [`PAUSE_MAX`]: under steady writes a read spends a tenth of its time running (unsu
/// values).
// ruling: M5-Q40
const PAUSE: u32 = 10;
const PAUSE_MAX: Duration = Duration::from_secs(1);

/// The pause after a run that `took` so long.
pub(crate) fn pause(took: Duration) -> Duration {
    (took * PAUSE).min(PAUSE_MAX)
}

/// The timer of a blocking read whose `MaxQueryTime` is `max_query_time` nanoseconds: the
/// wait clamped to 600 s, or 300 s when it is 0 or negative, plus a jitter of up to 1/16 of
/// that (`rpc.md` §9.5).
// ruling: M4c-Q58: the jitter's base is the clamped wait.
#[must_use]
pub fn wait_time(max_query_time: i64, rng: &dyn Rng) -> Duration {
    let wait = clamped(max_query_time);
    let jitter = kiyome_core::rng::below(rng, wait / 16 + 1).unwrap_or(0);
    Duration::from_nanos(wait + jitter)
}

/// The longest timer [`wait_time`] gives for `max_query_time`: the wait plus all of its jitter.
#[must_use]
pub fn longest_wait(max_query_time: i64) -> Duration {
    let wait = clamped(max_query_time);
    Duration::from_nanos(wait + wait / 16)
}

/// [`wait_time`] without its jitter.
#[must_use]
pub fn least_wait(max_query_time: i64) -> Duration {
    Duration::from_nanos(clamped(max_query_time))
}

/// The wait of `max_query_time` nanoseconds, clamped (`rpc.md` §9.5).
fn clamped(max_query_time: i64) -> u64 {
    match u64::try_from(max_query_time) {
        Ok(0) | Err(_) => DEFAULT_WAIT,
        Ok(n) => n.min(MAX_WAIT),
    }
}

/// Runs `run` on the latest snapshot and answers when the index it reports is above
/// `min_index`, at once for `min_index` 0 or when `run` says so with its flag, or when `wait` has
/// passed. Between runs it waits for a change to what `run` put in the watch set (ruling
/// M4c-Q58). A rerun after a wake that reports an index below the previous run's answers at once:
/// what it watched went away, as a deregistered node reports 1 (`http-api.md` §4.3; ruling
/// M4c-Q148). An index that is only below `min_index` is a state behind the client's, as on a
/// lagging follower.
///
/// A restore wakes it with the answer it had (`http-api.md` §3.4.3 run R).
///
/// The wait keeps only the snapshot's index and restore mark, never the snapshot: a snapshot
/// pins its whole store version, every value later writes replaced.
///
/// Each run of a read of a long `kind`, and each rerun of one whose last run took [`LONG_RUN`], goes
/// [off the runtime's threads](offload). A rerun may have to [pause](PAUSE) first, so the first
/// change after a quiet time is answered at once, and many in a row together. The read's time and a
/// restore end the pause and the wait for a permit as they end the wait for a change: with the
/// answer it had (ruling M5-Q40).
pub(crate) async fn block<T>(
    reader: &Reader,
    min_index: u64,
    wait: Duration,
    kind: impl Into<Kind>,
    mut run: impl FnMut(&Snapshot, &mut WatchSet<Table>) -> (T, u64, bool),
) -> (T, u64) {
    let (deadline, kind) = (Instant::now() + wait, kind.into());
    let mut once = || {
        let start = Instant::now();
        let snapshot = reader.snapshot();
        let mut set = WatchSet::new();
        let (answer, reported, at_once) = run(&snapshot, &mut set);
        Ran {
            answer,
            reported,
            at_once,
            set,
            index: snapshot.index(),
            restored_at: snapshot.restored_at(),
            took: start.elapsed(),
            ended: Instant::now(),
        }
    };
    let mut last = offload(kind, &mut once).await;
    while min_index > 0 && !last.at_once && last.reported <= min_index {
        let restored_at = last.restored_at;
        let rerun = async {
            reader.watch(&last.set, last.index).await;
            let next = last.ended + pause(last.took);
            let kind = if kind == Kind::Short {
                (last.took >= LONG_RUN).into()
            } else {
                kind
            };
            let run = async {
                // A sleep that is over still takes up to 1 ms.
                if next > Instant::now() {
                    tokio::time::sleep_until(next).await;
                }
                // In the closure, so that the old answer is dropped there too.
                offload(kind, || {
                    let ran = once();
                    if ran.restored_at != last.restored_at {
                        return true;
                    }
                    // ruling: M4c-Q148
                    let fell = ran.reported < last.reported;
                    last = ran;
                    fell
                })
                .await
            };
            tokio::select! {
                biased;
                stop = run => stop,
                () = restored(reader, restored_at) => true,
            }
        };
        if tokio::time::timeout_at(deadline, rerun)
            .await
            .unwrap_or(true)
        {
            break;
        }
    }
    (last.answer, last.reported)
}

/// Waits until a restore has replaced the state with the restore mark `mark`.
async fn restored(reader: &Reader, mark: u64) {
    // A restore wakes whoever watches anything, and no write has this key.
    let mut set = WatchSet::new();
    set.key(&WatchKey::KvKey(String::new()));
    loop {
        let snapshot = reader.snapshot();
        if snapshot.restored_at() != mark {
            return;
        }
        let index = snapshot.index();
        drop(snapshot);
        reader.watch(&set, index).await;
    }
}

/// One run of a read.
struct Ran<T> {
    answer: T,
    /// The index the read reports.
    reported: u64,
    at_once: bool,
    set: WatchSet<Table>,
    /// The snapshot's index and restore mark.
    index: u64,
    restored_at: u64,
    took: Duration,
    ended: Instant,
}

/// The query meta of a read reply (ruling M4c-Q57): `Backend` 0, `NotModified` false and
/// `ResultsFilteredByACLs` false.
pub(crate) fn query_meta(
    index: u64,
    known_leader: bool,
    last_contact_ns: i64,
    level: &str,
) -> QueryMeta {
    QueryMeta {
        index,
        known_leader,
        last_contact: last_contact_ns,
        consistency_level: level.to_owned(),
        ..QueryMeta::default()
    }
}

/// Whether a read answers `NotModified` (`rpc.md` §9.5, ruling M4c-Q130): `allow`
/// (`AllowNotModifiedResponse`) is set, `min_index` is above 0 and the read answers exactly that
/// index. Then `meta` says so, and the caller answers its payload nil.
pub(super) fn not_modified(allow: bool, min_index: u64, meta: &mut QueryMeta) -> bool {
    meta.not_modified = allow && min_index > 0 && meta.index == min_index;
    meta.not_modified
}

/// A reply that carries the query meta.
pub(crate) trait WithMeta {
    /// The reply with `meta`'s fields.
    fn with_meta(self, meta: &QueryMeta) -> Self;
}

macro_rules! with_meta {
    ($($t:ty),*) => {$(
        impl WithMeta for $t {
            fn with_meta(self, m: &QueryMeta) -> Self {
                Self {
                    backend: m.backend,
                    consistency_level: m.consistency_level.clone(),
                    index: m.index,
                    known_leader: m.known_leader,
                    last_contact: m.last_contact,
                    not_modified: m.not_modified,
                    results_filtered_by_ac_ls: m.results_filtered_by_ac_ls,
                    ..self
                }
            }
        }
    )*};
}

with_meta!(
    IndexedDirEntries,
    IndexedKeyList,
    IndexedSessions,
    IndexedCoordinates,
    FeatureGateGetResponse,
    IndexedNodes,
    IndexedServices,
    IndexedServiceNodes,
    IndexedNodeServices,
    IndexedNodeServiceList,
    IndexedHealthChecks,
    IndexedCheckServiceNodes,
    IndexedPreparedQueries,
    PreparedQueryExecuteResponse,
    PreparedQueryExplainResponse,
    TxnReadResponse,
    UsageResponse
);

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use kiyome_testkit::SeededRng;
    use tokio::task::JoinHandle;
    use unsu_state::{IndexKey, KvRead as _, Restore, Store, node_key, write};
    use unsu_structs::{DeregisterRequest, DirEntry, IndexEntry, KVSRequest, RegisterRequest};

    use super::*;
    use crate::offload::all_permits;
    use crate::support::pass_time;

    const SEC: i64 = 1_000_000_000;

    // req: WIRE-004
    #[test]
    fn not_modified_needs_the_flag_and_the_same_index() {
        // rpc.md §9.5; ruling: M4c-Q130.
        let at = |index| QueryMeta {
            index,
            ..QueryMeta::default()
        };
        let mut m = at(7);
        assert!(not_modified(true, 7, &mut m));
        assert!(m.not_modified);
        for (allow, min, index) in [(false, 7, 7), (true, 0, 1), (true, 6, 7)] {
            let mut m = at(index);
            assert!(!not_modified(allow, min, &mut m));
            assert!(!m.not_modified);
        }
    }

    // req: WIRE-004, ARC-7
    #[test]
    fn max_query_time_is_clamped_and_jittered() {
        // rpc.md §9.5, http-api.md §3.4.1: 300 s default, 600 s cap, jitter up to 1/16.
        let within = |d: Duration, lo_us: u64, hi_us: u64| {
            assert!(
                d >= Duration::from_micros(lo_us) && d <= Duration::from_micros(hi_us),
                "{d:?}"
            );
        };
        let mut one_s = Vec::new();
        for seed in 0..16 {
            let rng = SeededRng::new(seed);
            for mqt in [0, -1] {
                within(wait_time(mqt, &rng), 300_000_000, 318_750_000);
            }
            for mqt in [660 * SEC, 1_200 * SEC] {
                within(wait_time(mqt, &rng), 600_000_000, 637_500_000);
            }
            let d = wait_time(SEC, &rng);
            within(d, 1_000_000, 1_062_500);
            one_s.push(d);
        }
        assert!(one_s.iter().any(|d| *d != one_s[0]), "{one_s:?}");
    }

    /// Sets `r/a` at `index`, with the index as its flags so each set changes it.
    fn set_r_a(store: &mut Store, index: u64) {
        let mut w = write(store, index).unwrap();
        w.kvs_apply(&KVSRequest {
            op: "set".into(),
            dir_ent: DirEntry {
                key: "r/a".into(),
                flags: index,
                ..DirEntry::default()
            },
            ..KVSRequest::default()
        })
        .unwrap();
        w.commit();
    }

    /// A store holding `r/a` at index 296, then a restore at 291 with the `kvs` index 291 and
    /// without `r/a` (http-api.md §3.4.3 run R).
    fn store_at_296() -> Store {
        let mut store = Store::new();
        set_r_a(&mut store, 296);
        store
    }

    fn restore_291(store: &mut Store) {
        let mut r = Restore::new();
        r.index(IndexEntry {
            key: "kvs".into(),
            value: 291,
        });
        r.install(store, 291).unwrap();
    }

    /// A `kv_list("r/")` read: its keys and index, watching table `Kvs`.
    fn list(s: &Snapshot, set: &mut WatchSet<Table>) -> (Vec<String>, u64, bool) {
        set.table(Table::Kvs);
        let (entries, index) = s.kv_list("r/");
        let keys = entries.iter().map(|e| e.key.clone()).collect();
        (keys, index, false)
    }

    // req: WIRE-004
    #[tokio::test(start_paused = true)]
    async fn restore_wakes_a_blocked_read_with_the_old_answer() {
        let mut store = store_at_296();
        let reader = store.reader();
        let start = Instant::now();
        let blocked =
            tokio::spawn(
                async move { block(&reader, 296, Duration::from_secs(30), false, list).await },
            );
        tokio::time::sleep(Duration::from_secs(1)).await;
        restore_291(&mut store);
        let (keys, index) = blocked.await.unwrap();
        // http-api.md §3.4.3 run R: the old body and the old index, when the restore happens.
        assert_eq!((keys, index), (vec!["r/a".to_owned()], 296));
        assert!(
            start.elapsed() <= Duration::from_millis(1010),
            "{:?}",
            start.elapsed()
        );
    }

    // req: WIRE-004
    #[tokio::test(start_paused = true)]
    async fn blocked_read_after_a_restore_waits_the_full_time() {
        let mut store = store_at_296();
        restore_291(&mut store);
        let reader = store.reader();
        let start = Instant::now();
        let (keys, index) = block(&reader, 307, Duration::from_secs(1), false, list).await;
        // http-api.md §3.4.3 run R2: the full wait, then the restored index, below the one asked.
        assert_eq!((keys, index), (Vec::<String>::new(), 291));
        let took = start.elapsed();
        assert!(
            took >= Duration::from_secs(1) && took <= Duration::from_millis(1010),
            "{took:?}"
        );
    }

    // req: WIRE-004, CAT-001
    #[tokio::test(start_paused = true)]
    async fn an_index_that_rose_and_fell_back_ends_the_wait() {
        // http-api.md §4.3: an unknown node reports 1; ruling: M4c-Q148. The client's index 12 is
        // from a server further ahead.
        let mut store = Store::new();
        set_r_a(&mut store, 3);
        let reader = store.reader();
        let start = Instant::now();
        let blocked = tokio::spawn(async move {
            block(&reader, 12, Duration::from_secs(300), false, |s, set| {
                set.key(&WatchKey::node("n1"));
                let index = s.index_entry(&IndexKey::Node(node_key("n1")));
                ((), index.max(1), false)
            })
            .await
        });
        tokio::time::sleep(Duration::from_secs(1)).await;
        let mut w = write(&mut store, 10).unwrap();
        w.ensure_registration(&RegisterRequest {
            node: "n1".into(),
            address: "192.0.2.1".into(),
            ..RegisterRequest::default()
        })
        .unwrap();
        w.commit();
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(!blocked.is_finished());
        let mut w = write(&mut store, 15).unwrap();
        w.deregister(&DeregisterRequest {
            node: "n1".into(),
            ..DeregisterRequest::default()
        })
        .unwrap();
        w.commit();
        assert_eq!(blocked.await.unwrap(), ((), 1));
        let took = start.elapsed();
        assert!(took <= Duration::from_millis(2010), "{took:?}");
    }

    // req: WIRE-004, ARC-3
    #[tokio::test(start_paused = true)]
    async fn a_read_that_waits_for_a_permit_ends_with_its_time() {
        // ruling: M5-Q40
        let mut store = store_at_296();
        let (long, short) = (store.reader(), store.reader());
        let start = Instant::now();
        let read = |reader: Reader, long| {
            let wait = Duration::from_secs(30);
            tokio::spawn(async move { block(&reader, 296, wait, long, list).await })
        };
        let (long, short) = (read(long, true), read(short, false));
        tokio::time::sleep(Duration::from_secs(1)).await;
        // While it waits for a change it holds none.
        let held = all_permits().await;
        assert!(start.elapsed() <= Duration::from_millis(1_010));
        set_r_a(&mut store, 297);
        assert_eq!(short.await.unwrap().1, 297);
        assert!(start.elapsed() <= Duration::from_millis(1_010));
        let answer = (vec!["r/a".to_owned()], 296);
        assert_eq!(long.await.unwrap(), answer);
        let took = start.elapsed();
        assert!(
            took >= Duration::from_secs(30) && took <= Duration::from_millis(30_010),
            "{took:?}"
        );
        drop(held);
    }

    // req: WIRE-004, ARC-3
    #[tokio::test(start_paused = true)]
    async fn the_rerun_of_a_run_of_1_ms_is_long_work() {
        // ruling: M5-Q40
        for (run_us, waits) in [(999, false), (1_000, true)] {
            let mut store = store_at_296();
            let reader = store.reader();
            let blocked = tokio::spawn(async move {
                let run = |s: &Snapshot, set: &mut WatchSet<Table>| {
                    pass_time(Duration::from_micros(run_us));
                    list(s, set)
                };
                block(&reader, 296, Duration::from_secs(30), false, run).await
            });
            tokio::time::sleep(Duration::from_secs(1)).await;
            let held = all_permits().await;
            set_r_a(&mut store, 297);
            tokio::time::sleep(Duration::from_secs(5)).await;
            assert_eq!(blocked.is_finished(), !waits, "{run_us}");
            drop(held);
            assert_eq!(blocked.await.unwrap().1, 297);
        }
    }

    /// A read of `r/` blocked from index 296 for 30 s, each run of which takes `run`, and the
    /// times its runs began.
    fn slow_read(reader: Reader, run: Duration) -> (JoinHandle<(Vec<String>, u64)>, Began) {
        let began = Began::default();
        let mark = Arc::clone(&began);
        let read = tokio::spawn(async move {
            let run = |s: &Snapshot, set: &mut WatchSet<Table>| {
                mark.lock().unwrap().push(Instant::now());
                pass_time(run);
                // Every write wakes it, none answers it.
                let (keys, _, now) = list(s, set);
                (keys, 296, now)
            };
            block(&reader, 296, Duration::from_secs(30), false, run).await
        });
        (read, began)
    }

    type Began = Arc<Mutex<Vec<Instant>>>;

    // req: WIRE-004, ARC-6
    #[tokio::test(start_paused = true)]
    async fn reruns_leave_a_pause_of_ten_runs() {
        // ruling: M5-Q40: at most 1 s.
        for (run_ms, pause_ms) in [(20, 200), (300, 1_000)] {
            let mut store = store_at_296();
            let (read, began) = slow_read(store.reader(), Duration::from_millis(run_ms));
            tokio::time::sleep(Duration::from_secs(5)).await;
            // Then a write every 10 ms.
            let start = Instant::now();
            for index in 297.. {
                set_r_a(&mut store, index);
                if began.lock().unwrap().len() >= 5 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            let began = began.lock().unwrap().clone();
            // The first change after a quiet time at once.
            assert!(began[1] <= start + Duration::from_millis(1), "{run_ms}");
            for (last, next) in began[1..].iter().zip(&began[2..]) {
                let from = Duration::from_millis(run_ms + pause_ms);
                let to = from + Duration::from_millis(run_ms + 11);
                let took = *next - *last;
                assert!(took >= from && took <= to, "{run_ms}: {took:?}");
            }
            read.abort();
        }
    }

    // req: WIRE-004, ARC-6
    #[tokio::test(start_paused = true)]
    async fn a_restore_and_the_deadline_end_the_pause_and_the_wait_for_a_permit() {
        // ruling: M5-Q40; http-api.md §3.4.3 run R: with the answer it had.
        for (permits, restore) in [(true, true), (true, false), (false, true), (false, false)] {
            let mut store = store_at_296();
            let start = Instant::now();
            // The pause after the second run ends at 30.5 s, or at 29.42 s.
            let run = Duration::from_millis(if permits { 300 } else { 20 });
            let (read, began) = slow_read(store.reader(), run);
            tokio::time::sleep(Duration::from_millis(29_200)).await;
            set_r_a(&mut store, 297);
            tokio::time::sleep(Duration::from_millis(500)).await;
            let mut held = None;
            if !permits {
                held = Some(all_permits().await);
            }
            assert_eq!(began.lock().unwrap().len(), 2);
            set_r_a(&mut store, 298);
            tokio::time::sleep(Duration::from_millis(50)).await;
            let then = Instant::now();
            if restore {
                restore_291(&mut store);
            }
            let (keys, index) = read.await.unwrap();
            assert_eq!((keys, index), (vec!["r/a".to_owned()], 296));
            let end = if restore {
                then
            } else {
                start + Duration::from_secs(30)
            };
            let late = Instant::now() - end;
            assert!(
                late <= Duration::from_millis(1),
                "{permits} {restore}: {late:?}"
            );
            assert_eq!(began.lock().unwrap().len(), 2);
            drop(held);
        }
    }

    // req: WIRE-004
    #[tokio::test(start_paused = true)]
    async fn blocked_read_keeps_no_store_version() {
        let mut store = store_at_296();
        let reader = store.reader();
        let old = Arc::downgrade(&reader.snapshot().kv_get("r/a").0.unwrap());
        // Blocked on the sessions table, which the write below leaves alone.
        let blocked = tokio::spawn(async move {
            block(&reader, 296, Duration::from_secs(30), false, |s, set| {
                set.table(Table::Sessions);
                ((), s.index(), false)
            })
            .await
        });
        tokio::time::sleep(Duration::from_secs(1)).await;
        set_r_a(&mut store, 297);
        // The wait keeps no version of the store, so the replaced entry is gone.
        assert!(old.upgrade().is_none());
        assert!(!blocked.is_finished());
        blocked.abort();
    }
}
