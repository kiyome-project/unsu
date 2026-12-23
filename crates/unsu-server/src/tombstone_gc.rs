//! The leader's tombstone GC (`server.md` §7; rulings M4d-Q50, Q60): a tombstone is reaped once
//! the leader's wall clock passes its delete plus [`TOMBSTONE_TTL`], rounded up to the next
//! multiple of [`GRANULARITY`].

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use jiff::Timestamp;
use kiyome_core::Clock;
use kiyome_state::WatchSet;
use tokio_util::sync::CancellationToken;
use tracing::warn;
use unsu_fsm::MessageType;
use unsu_state::Table;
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
    /// reaped late, never early (ruling M4d-Q50).
    pub(crate) fn hint(&mut self, index: u64, now: Timestamp) {
        let mut at = expiry(now);
        let mut index = index;
        if let Some((&latest, &held)) = self.0.last_key_value() {
            at = at.max(latest);
            if at > latest && self.0.len() >= MAX_BINS {
                self.0.remove(&latest);
                index = index.max(held);
            }
        }
        let held = self.0.entry(at).or_default();
        *held = (*held).max(index);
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

/// The `tombstone-gc` subsystem (`server.md` §7): hints the state's index, then every rise of
/// table `Tombstones`' index, its own reaps' included (ruling M4d-Q60), and proposes a reap for
/// each due bin until `stop`. A failed reap is logged and not retried (ruling M4d-Q50).
pub(crate) async fn run(server: Server, clock: Arc<dyn Clock>, stop: CancellationToken) {
    let reader = server.reader();
    let mut set = WatchSet::new();
    set.table(Table::Tombstones);
    let mut bins = Bins::default();
    let snap = reader.snapshot();
    let (mut index, mut seen) = (snap.index(), snap.table_index(Table::Tombstones));
    drop(snap);
    bins.hint(index, clock.now());
    // Bounds: at most MAX_BINS bins and one reap in flight. Each pass waits, on `stop`, for one
    // reap, then for a change of the table or the next bin: while the wall clock moves forward,
    // at most TOMBSTONE_TTL + GRANULARITY; after it is set back, until the latest bin (M4d-Q60).
    loop {
        let now = clock.now();
        if let Some(reap_index) = bins.due(now) {
            tokio::select! {
                biased;
                () = stop.cancelled() => break,
                r = reap(&server, reap_index) => if let Err(error) = r {
                    warn!(%error, reap_index, "tombstone reap failed"); // unsu text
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
                index = snap.index();
                let table = snap.table_index(Table::Tombstones);
                if table > seen {
                    seen = table;
                    bins.hint(table, clock.now());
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

/// Proposes `TombstoneRequest{Datacenter, Op: "reap", ReapIndex}` (`server.md` §7).
async fn reap(server: &Server, reap_index: u64) -> Result<(), String> {
    let request = TombstoneRequest {
        datacenter: server.0.config.datacenter.clone(),
        op: "reap".into(),
        reap_index,
        ..TombstoneRequest::default()
    };
    let entry = crate::endpoints::entry(MessageType::Tombstone, &request).map_err(|e| e.text)?;
    server
        .propose(entry)
        .await
        .map(drop)
        .map_err(|e| e.to_string())
}

#[cfg(test)]
mod tests {
    use jiff::SignedDuration;

    use super::*;
    use crate::support::EPOCH;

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
        bins.hint(10, at(3_600_000));
        bins.hint(20, at(0));
        assert_eq!(bins.len(), 1);
        never_early(&bins, &[(10, expiry(at(3_600_000))), (20, expiry(at(0)))]);
        assert_eq!(bins.next(), Some(at(4_530_000)));
        assert_eq!(bins.due(at(930_000)), None);
        assert_eq!(bins.due(at(4_530_000)), Some(20));
    }
}
