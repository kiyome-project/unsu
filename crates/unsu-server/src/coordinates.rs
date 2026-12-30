//! The leader's coordinate batching (`server.md` §8.1; rulings M4d-Q51, Q65 to Q67):
//! `Coordinate.Update` buffers into [`Pending`] while the `coordinates` subsystem runs, and the
//! subsystem proposes the buffer every [`PERIOD`] in slices of [`BATCH_SIZE`]. And [`send_own`],
//! with which every server sends its own (`server.md` §8.2).

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use kiyome_core::{Clock, Env, rng::below};
use kiyome_gossip::{MemberStatus, Pool, SerfMember, Transport};
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};
use unsu_config::Config;
use unsu_rpc::{NO_LEADER, NO_SERVERS, Request};
use unsu_state::node_key;
use unsu_structs::{Coordinate, CoordinateCoordinate, CoordinateUpdateRequest};

use crate::endpoints::{batch_entry, batch_slices};
use crate::gossip::SERVER_ROLE;
use crate::raft::{MAX_ENTRY, logged};
use crate::{ProposeError, RawReply, Server};

/// Coordinates per `CoordinateBatchUpdate` entry (`server.md` §10).
pub(crate) const BATCH_SIZE: usize = 128;
/// Entries per flush (`server.md` §10).
pub(crate) const MAX_BATCHES: usize = 5;
/// The flush period (`server.md` §10).
pub(crate) const PERIOD: Duration = Duration::from_secs(5);
/// The flush period with `-dev` (`config.md` §9.5).
pub(crate) const DEV_PERIOD: Duration = Duration::from_millis(100);
/// The largest encoded update `Coordinate.Update` takes.
pub(crate) const MAX_UPDATE: usize = 4 << 10; // ruling: M4d-Q65

/// The flush period: [`DEV_PERIOD`] with `-dev`, else [`PERIOD`].
pub(crate) fn period(dev: bool) -> Duration {
    if dev { DEV_PERIOD } else { PERIOD }
}

/// How long an agent waits at least before it sends its own coordinate, at most twice that
/// (`server.md` §8.2): 15 s, or a second for each 64 members.
fn sync_interval(members: usize) -> Duration {
    let members = u32::try_from(members).unwrap_or(u32::MAX);
    (Duration::from_secs(1) * members / 64).max(Duration::from_secs(15))
}

/// Whether each server among the live members with these `tags` takes coordinates: it speaks
/// Consul's protocol 3 (`server.md` §8.2, `gossip.md` §4 `vsn_max`).
fn take_coordinates<'a>(mut tags: impl Iterator<Item = &'a BTreeMap<String, String>>) -> bool {
    tags.all(|tags| {
        let tag = |name: &str| tags.get(name).map_or("", String::as_str);
        tag("role") != SERVER_ROLE || tag("vsn_max").parse().is_ok_and(|max: u32| max >= 3)
    })
}

/// Sends this agent's coordinate in the LAN pool to the leader with `call`, again and again
/// (`server.md` §8.2), as every agent does. An update that fails is logged: the next one follows.
pub async fn send_own<T: Transport, F: Future<Output = Result<RawReply, String>> + Send>(
    cfg: Arc<Config>,
    call: impl Fn(Request) -> F + Send,
    lan: Arc<Pool<T>>,
    env: Env,
    stop: CancellationToken,
) {
    let sending = async {
        loop {
            let least = sync_interval(lan.members().len());
            let alive = |m: &&SerfMember| m.status == MemberStatus::Alive;
            let more = below(&**env.rng(), u64::try_from(least.as_millis()).unwrap_or(0));
            let wait = least + Duration::from_millis(more.unwrap_or(0));
            env.clock().sleep(wait).await;
            if !take_coordinates(lan.members().iter().filter(alive).map(|m| &m.tags)) {
                // unsu text
                debug!("own coordinate not sent: a server does not speak protocol 3");
                continue;
            }
            let c = lan.coordinate();
            let request = Request::CoordinateUpdate(Box::new(CoordinateUpdateRequest {
                datacenter: cfg.datacenter.clone(),
                node: cfg.node_name.clone(),
                coord: Some(Box::new(CoordinateCoordinate {
                    adjustment: c.adjustment,
                    error: c.error,
                    height: c.height,
                    vec: Some(c.vec),
                })),
                ..CoordinateUpdateRequest::default()
            }));
            // unsu texts
            match call(request).await {
                Ok(_) => {}
                // The loss of the leader is logged already.
                Err(e) if e.ends_with(NO_LEADER) || e == NO_SERVERS => {
                    debug!("own coordinate not sent: no leader");
                }
                Err(e) => warn!(error = ?logged(&e), "own coordinate not sent"),
            }
        }
    };
    stop.run_until_cancelled(sending).await;
}

/// The updates waiting for the next flush, by [`node_key`] (the segment is always empty, ruling
/// M4c-Q122), and how many were discarded since the last one (ruling M4d-Q51).
///
/// Bound: at most [`BATCH_SIZE`] × [`MAX_BATCHES`] nodes of at most [`MAX_UPDATE`] bytes each
/// (ruling M4d-Q65). Only nodes found in the catalog are inserted, so invented names cannot grow
/// it; an update for a new node past the bound is counted, not kept.
#[derive(Debug, Default)]
pub(crate) struct Pending {
    /// Set while the `coordinates` subsystem runs.
    active: bool,
    /// The establishment the buffer belongs to; kept across terms (ruling M4d-Q66).
    term: u64,
    updates: BTreeMap<String, Coordinate>,
    discarded: u64,
}

impl Pending {
    /// Starts buffering for a new establishment, empty, and returns its term (ruling M4d-Q66).
    pub(crate) fn activate(&mut self) -> u64 {
        let term = self.term.wrapping_add(1);
        *self = Self {
            active: true,
            term,
            ..Self::default()
        };
        term
    }

    /// Buffers `c` under its node, replacing the node's earlier update; a new node past the
    /// bound is counted instead. Gives `c` back while inactive (ruling M4d-Q67).
    pub(crate) fn insert(&mut self, c: Coordinate) -> Option<Coordinate> {
        if !self.active {
            return Some(c);
        }
        let node = node_key(&c.node);
        if self.updates.len() >= BATCH_SIZE * MAX_BATCHES && !self.updates.contains_key(&node) {
            self.discarded = self.discarded.saturating_add(1);
            return None;
        }
        self.updates.insert(node, c);
        None
    }

    /// Every buffered update, in node order, and the count discarded; both start again empty.
    pub(crate) fn take(&mut self) -> (Vec<Coordinate>, u64) {
        let updates = std::mem::take(&mut self.updates).into_values().collect();
        (updates, std::mem::take(&mut self.discarded))
    }

    /// Empties the buffer and the count and stops buffering, if `term` is still the current
    /// establishment: a late cleanup of an earlier one changes nothing (ruling M4d-Q66).
    pub(crate) fn clear(&mut self, term: u64) {
        if self.term == term {
            *self = Self {
                term,
                ..Self::default()
            };
        }
    }

    /// The nodes buffered; `None` while inactive.
    pub(crate) fn len(&self) -> Option<usize> {
        self.active.then_some(self.updates.len())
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
    ) -> Pin<Box<dyn Future<Output = Result<(), ProposeError>> + Send + '_>>;
}

impl Apply for Server {
    fn apply(
        &self,
        entry: Vec<u8>,
    ) -> Pin<Box<dyn Future<Output = Result<(), ProposeError>> + Send + '_>> {
        Box::pin(async move { self.propose_own(entry).await.map(drop) })
    }
}

/// Clears the buffer of its term when the subsystem ends, by a revoke or otherwise.
struct ClearOnDrop(Arc<Mutex<Pending>>, u64);

impl Drop for ClearOnDrop {
    fn drop(&mut self) {
        lock(&self.0).clear(self.1);
    }
}

/// The `coordinates` subsystem (`server.md` §8.1; ruling M4d-Q51): activates `pending`, then
/// every `period`, re-armed after each flush, takes it, logs the updates discarded, and
/// proposes its slices one at a time. A slice refused as too large is split in two and both
/// halves proposed (ruling M4d-Q65); another failure is logged and the slice dropped. It clears
/// `pending` when it ends.
pub(crate) async fn run(
    pending: Arc<Mutex<Pending>>,
    apply: Arc<dyn Apply>,
    clock: Arc<dyn Clock>,
    period: Duration,
    stop: CancellationToken,
) {
    let term = lock(&pending).activate();
    let _clear = ClearOnDrop(Arc::clone(&pending), term);
    // Bounds: one flush per period of at most BATCH_SIZE × MAX_BATCHES updates, one proposal in
    // flight. Each split leaves two non-empty halves, so a flush makes at most 2n - 1 proposals
    // for n updates; every await is inside a `select!` with `stop` (ruling M4d-Q48).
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
        // A stack, the first slice on top.
        let mut slices = batch_slices(&updates, MAX_ENTRY);
        slices.reverse();
        while let Some(slice) = slices.pop() {
            let entry = match batch_entry(slice) {
                Ok(entry) => entry,
                Err(e) => {
                    // unsu text
                    warn!(error = %e.text, nodes = slice.len(), "coordinate batch update failed");
                    continue;
                }
            };
            tokio::select! {
                biased;
                () = stop.cancelled() => return,
                r = apply.apply(entry) => match r {
                    Ok(()) => {}
                    Err(ProposeError::TooLarge) if slice.len() > 1 => {
                        let (first, second) = slice.split_at(slice.len() / 2);
                        slices.extend([second, first]);
                    }
                    Err(error) => {
                        // unsu text
                        warn!(error = ?logged(&error.to_string()), nodes = slice.len(), "coordinate batch update failed");
                    }
                },
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use kiyome_testkit::FakeClock;
    use tokio::sync::Notify;

    use super::*;

    // req: CAT-003
    #[test]
    fn the_sync_interval_grows_with_the_pool() {
        // server.md §8.2
        for (members, least) in [(4, 15), (960, 15), (1920, 30), (6400, 100)] {
            assert_eq!(sync_interval(members), Duration::from_secs(least));
        }
    }

    // req: CAT-003
    #[test]
    fn coordinates_wait_for_servers_that_take_them() {
        // server.md §8.2
        let member = |role: &str, max: Option<&str>| {
            let mut tags = BTreeMap::from([("role".to_owned(), role.to_owned())]);
            tags.extend(max.map(|max| ("vsn_max".to_owned(), max.to_owned())));
            tags
        };
        let new = member("consul", Some("3"));
        for (other, want) in [
            (member("consul", Some("4")), true),
            (member("node", Some("2")), true),
            (member("consul", Some("2")), false),
            (member("consul", Some("x")), false),
            (member("consul", None), false),
        ] {
            assert_eq!(
                take_coordinates([&new, &other].into_iter()),
                want,
                "{other:?}"
            );
        }
        assert!(take_coordinates(std::iter::empty()));
    }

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

    /// The entries of `updates` under the real limit.
    fn encode(updates: &[Coordinate]) -> Vec<Vec<u8>> {
        let slices = batch_slices(updates, MAX_ENTRY);
        slices.iter().map(|s| batch_entry(s).unwrap()).collect()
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
        for i in (0..700).rev() {
            assert_eq!(p.insert(update(&format!("n{i:03}"), 0.1)), None);
        }
        let (updates, discarded) = p.take();
        assert_eq!((updates.len(), discarded), (640, 60));
        let entries = encode(&updates);
        assert_eq!(entries.len(), 5);
        for (k, e) in entries.iter().enumerate() {
            // snapshot.md §5.1: `0x80 | 6`.
            assert_eq!(e[0], 0x86);
            assert_eq!(decoded(e), updates[k * 128..(k + 1) * 128]);
        }
        // The first 640 to arrive (n699 down to n060) are kept, in node order (ruling M4d-Q51).
        assert_eq!((&*updates[0].node, &*updates[639].node), ("n060", "n699"));
        assert_eq!(p.take(), (Vec::new(), 0));
        // server.md §8.1, C2: 129 give 2 entries, 10 give 1.
        for (n, sizes) in [(129, vec![128, 1]), (10, vec![10])] {
            let updates: Vec<_> = (0..n).map(|i| update(&format!("n{i}"), 0.1)).collect();
            let entries = encode(&updates);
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
        assert_eq!(p.len(), Some(1));
        assert_eq!(p.take(), (vec![update("n1", 0.2)], 0));
    }

    // req: CAT-003
    #[test]
    fn updates_under_two_spellings_are_one() {
        // server.md §5.6: they are one node.
        let mut p = active();
        p.insert(update("n1", 0.1));
        p.insert(update("N1", 0.2));
        assert_eq!(p.take(), (vec![update("N1", 0.2)], 0));
        // Also in a full buffer.
        for i in 0..640 {
            p.insert(update(&format!("n{i:03}"), 0.1));
        }
        p.insert(update("N000", 0.2));
        let (updates, discarded) = p.take();
        assert_eq!((updates[0].clone(), discarded), (update("N000", 0.2), 0));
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
    fn inactive_buffer_gives_the_update_back() {
        // ruling: M4d-Q67: the endpoint proposes it itself.
        let mut p = Pending::default();
        assert_eq!(p.insert(update("n1", 0.1)), Some(update("n1", 0.1)));
        assert_eq!(p.len(), None);
        let mut p = Pending::default();
        let term = p.activate();
        assert_eq!(p.insert(update("n1", 0.1)), None);
        p.clear(term);
        assert_eq!(p.insert(update("n2", 0.1)), Some(update("n2", 0.1)));
        assert_eq!((p.len(), p.take()), (None, (Vec::new(), 0)));
    }

    // req: CAT-003, ARC-7
    #[test]
    fn late_cleanup_does_not_disable_the_next_term() {
        // ruling: M4d-Q66: term 1's cleanup runs after term 2 activated.
        let mut p = Pending::default();
        let first = p.activate();
        assert_eq!(p.insert(update("n1", 0.1)), None);
        let second = p.activate();
        assert_eq!(p.len(), Some(0));
        p.clear(first);
        assert_eq!(p.insert(update("n2", 0.1)), None);
        assert_eq!(p.len(), Some(1));
        p.clear(second);
        assert_eq!(p.len(), None);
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
        ) -> Pin<Box<dyn Future<Output = Result<(), ProposeError>> + Send + '_>> {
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
                    // The reason of a halt can quote what a peer sent.
                    Err(ProposeError::Halted("a\nforged".to_owned()))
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
        assert_eq!(lock(&pending).len(), Some(1));
        held.release.notify_one();
        until(|| held.entries.lock().unwrap().len() == 5).await;
        let failed = |l: &String| l.contains("coordinate batch update failed");
        assert_eq!(logs.lines().iter().filter(|l| failed(l)).count(), 4);
        let escaped = |l: &String| !failed(l) || l.contains(r"halted: a\nforged");
        assert!(logs.lines().iter().all(escaped), "{:?}", logs.lines());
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
        assert_eq!(lock(&pending).len(), None);
        assert!(lock(&pending).insert(update("n2", 0.1)).is_some());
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
        assert_eq!(lock(&pending).len(), None);
    }

    /// Refuses as too large every entry longer than `max`; records the rest.
    struct Limit {
        max: usize,
        applied: Mutex<Vec<Vec<u8>>>,
    }

    impl Apply for Limit {
        fn apply(
            &self,
            entry: Vec<u8>,
        ) -> Pin<Box<dyn Future<Output = Result<(), ProposeError>> + Send + '_>> {
            let r = if entry.len() > self.max {
                Err(ProposeError::TooLarge)
            } else {
                self.applied.lock().unwrap().push(entry);
                Ok(())
            };
            Box::pin(async move { r })
        }
    }

    // req: CAT-003, ARC-7
    #[tokio::test]
    async fn too_large_slice_is_split_and_retried() {
        // ruling: M4d-Q65: one refused slice never discards its neighbours.
        let updates: Vec<Coordinate> = (0..10).map(|i| update(&format!("n{i}"), 0.1)).collect();
        let limit = Arc::new(Limit {
            max: batch_entry(&updates[..3]).unwrap().len(),
            applied: Mutex::default(),
        });
        let pending = Arc::new(Mutex::new(Pending::default()));
        let clock = FakeClock::default();
        let stop = CancellationToken::new();
        let task = tokio::spawn(run(
            Arc::clone(&pending),
            Arc::clone(&limit) as Arc<dyn Apply>,
            Arc::new(clock.clone()),
            PERIOD,
            stop.clone(),
        ));
        until(|| clock.pending_sleepers() == 1).await;
        for u in &updates {
            assert_eq!(lock(&pending).insert(u.clone()), None);
        }
        clock.advance(PERIOD);
        until(|| clock.pending_sleepers() == 1).await;
        let applied = limit.applied.lock().unwrap().clone();
        assert!(applied.len() > 1, "{} entries", applied.len());
        let all: Vec<Coordinate> = applied.iter().flat_map(|e| decoded(e)).collect();
        assert_eq!(all, updates);
        stop.cancel();
        task.await.unwrap();
    }
}
