//! The leader's session TTL timers (`server.md` §6.2; rulings M4d-Q49, Q59): one set, driven by
//! its next deadline on the clock's monotonic time (ronin's heartbeat pattern), never a task per
//! session. A timer is 2 × TTL; at expiry the leader proposes the session's destroy.

use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use kiyome_core::Clock;
use tokio::sync::Notify;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, warn};
use unsu_fsm::MessageType;
use unsu_state::{Reader, Snapshot};
use unsu_structs::go::duration::parse_go_signed;
use unsu_structs::{Session, SessionRequest};

use crate::Server;

/// `server.md` §10: the session TTL multiplier.
pub(crate) const TTL_MULTIPLIER: u32 = 2;
/// `server.md` §10: session invalidate retries, 6 attempts in all.
pub(crate) const INVALIDATE_ATTEMPTS: u32 = 6;
/// `server.md` §10: the first pause between attempts, doubling each attempt.
pub(crate) const INVALIDATE_BASE: Duration = Duration::from_secs(10);
/// The expiry proposals in flight at once; the rest wait their turn.
// ruling: M4d-Q49
pub(crate) const EXPIRY_IN_FLIGHT: usize = 64;
/// How often the set is matched against the state (the reconcile interval).
// ruling: M4d-Q49
pub(crate) const RESYNC_INTERVAL: Duration = Duration::from_secs(60);
/// A TTL above this counts as this, so no timer exceeds 48 h (a restored archive is not checked
/// as a create is, `server.md` §6.1).
// ruling: M4d-Q49
pub(crate) const TTL_CAP: Duration = Duration::from_hours(24);

/// The timer of a session with TTL text `ttl`: `None` for an empty, unparsable or not positive
/// TTL; else `min(ttl, TTL_CAP) × 2`.
pub(crate) fn timer_ttl(ttl: &str) -> Option<Duration> {
    let nanos = parse_go_signed(ttl)
        .ok()
        .and_then(|n| u64::try_from(n).ok())?;
    let ttl = Duration::from_nanos(nanos).min(TTL_CAP);
    (!ttl.is_zero()).then(|| ttl.saturating_mul(TTL_MULTIPLIER))
}

/// The leader's session timers; clones share them. Every method but `activate` is a no-op while
/// the set is inactive (followers, and a revoked leader).
#[derive(Clone, Default)]
pub(crate) struct SessionTimers(Arc<Shared>);

#[derive(Default)]
struct Shared {
    timers: Mutex<Timers>,
    /// An earlier deadline was armed.
    earlier: Notify,
}

/// Bounds (ruling M4d-Q49): `by_id` and `queue` hold one entry per armed session, at most the
/// live TTL sessions plus those invalidated since the last resync; `pending` holds the expiries
/// taken from them, and `generations` one entry per armed or pending session; `warned` and
/// `gave_up` hold IDs of sessions in the state, pruned to the state at each resync.
#[derive(Default)]
struct Timers {
    active: bool,
    /// Session ID to (deadline, attempt).
    by_id: HashMap<String, (Duration, u32)>,
    /// (deadline, session ID), earliest first.
    queue: BTreeSet<(Duration, String)>,
    /// The generation of each armed or pending session's last arming (ruling M4d-Q63).
    generations: HashMap<String, u64>,
    /// The next generation; kept across terms, so no expiry of an earlier term is current.
    next_generation: u64,
    /// The establishment the set belongs to; kept across terms (ruling M4d-Q66).
    term: u64,
    /// The generation of each session's latest expiry taken by `expired` that has not ended:
    /// waiting for a slot or in flight.
    pending: HashMap<String, u64>,
    /// The sessions whose TTL was logged as not armed.
    warned: HashSet<String>,
    /// The sessions given up on this term, logged once each (ruling M4d-Q64).
    gave_up: HashSet<String>,
}

impl SessionTimers {
    fn lock(&self) -> MutexGuard<'_, Timers> {
        self.0.timers.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Turns the set active and empty for a new establishment, then arms every TTL session
    /// `reader`'s state holds now, so a create that commits meanwhile is armed by this or by its
    /// endpoint (ruling M4d-Q59). Returns the establishment's term (ruling M4d-Q66).
    pub(crate) fn activate(&self, reader: &Reader, now: Duration) -> u64 {
        let term = {
            let mut t = self.lock();
            let term = t.term.wrapping_add(1);
            t.reset(term);
            t.active = true;
            term
        };
        for s in reader.snapshot().sessions() {
            self.arm(&s.id, &s.ttl, now);
        }
        term
    }

    /// Drops every timer and stops arming, if `term` is still the current establishment: a
    /// late cleanup of an earlier one changes nothing (ruling M4d-Q66).
    pub(crate) fn deactivate(&self, term: u64) {
        let mut t = self.lock();
        if t.term == term {
            t.reset(term);
        }
    }

    /// Arms session `id` at `now + timer_ttl(ttl)`, replacing its deadline (also the renew).
    /// An empty or 0 TTL arms nothing, silently (`server.md` §6.1); one that does not parse or
    /// is below 0 arms nothing and warns once per session.
    pub(crate) fn arm(&self, id: &str, ttl: &str, now: Duration) {
        let mut t = self.lock();
        if !t.active {
            return;
        }
        match timer_ttl(ttl) {
            Some(after) => {
                let due = now.saturating_add(after);
                let generation = t.next_generation;
                t.next_generation = generation.wrapping_add(1);
                t.generations.insert(id.to_owned(), generation);
                if t.set(id.to_owned(), due, 1) {
                    self.0.earlier.notify_one();
                }
            }
            None if ttl.is_empty() || parse_go_signed(ttl) == Ok(0) => {}
            None => {
                if t.warned.insert(id.to_owned()) {
                    // unsu text
                    warn!(ttl, "session TTL not armed");
                }
            }
        }
    }

    /// Drops session `id`'s timer.
    pub(crate) fn disarm(&self, id: &str) {
        self.lock().remove(id);
    }

    /// Removes and returns the timers due at `now`, with their attempt number and generation,
    /// earliest first; each is pending until [`done`](Self::done) or [`retry`](Self::retry).
    pub(crate) fn expired(&self, now: Duration) -> Vec<(String, u32, u64)> {
        let mut t = self.lock();
        let mut out = Vec::new();
        while t.queue.first().is_some_and(|(due, _)| *due <= now) {
            if let Some((_, id)) = t.queue.pop_first()
                && let Some((_, attempt)) = t.by_id.remove(&id)
            {
                let generation = t.generations.get(&id).copied().unwrap_or_default();
                t.pending.insert(id.clone(), generation);
                out.push((id, attempt, generation));
            }
        }
        out
    }

    /// Whether the expiry of `id` taken at `generation` still holds: the set is active and `id`
    /// was not armed since, as by a renew (ruling M4d-Q63).
    pub(crate) fn current(&self, id: &str, generation: u64) -> bool {
        let t = self.lock();
        t.active && t.generations.get(id) == Some(&generation)
    }

    /// The expiry of `id` taken at `generation` ended: proposed, or dropped.
    pub(crate) fn done(&self, id: &str, generation: u64) {
        let mut t = self.lock();
        t.end(id, generation);
        t.forget(id);
    }

    /// After failed attempt `attempt` (from 1) of the expiry taken at `generation`, re-arms `id`
    /// at `now + 10 s × 2^(attempt − 1)` while `attempt < 6` (`server.md` §10), unless it was
    /// armed since (ruling M4d-Q63); `false` when it gives up.
    pub(crate) fn retry(&self, id: String, attempt: u32, generation: u64, now: Duration) -> bool {
        let mut t = self.lock();
        if !t.active {
            return false;
        }
        t.end(&id, generation);
        if t.generations.get(&id) != Some(&generation) || t.by_id.contains_key(&id) {
            return true;
        }
        if attempt >= INVALIDATE_ATTEMPTS {
            t.forget(&id);
            return false;
        }
        let doubling = 1_u32
            .checked_shl(attempt.saturating_sub(1))
            .unwrap_or(u32::MAX);
        let due = now.saturating_add(INVALIDATE_BASE.saturating_mul(doubling));
        if t.set(id, due, attempt.saturating_add(1)) {
            self.0.earlier.notify_one();
        }
        true
    }

    /// Whether `id` was not given up on before this term; logged once per session and term
    /// (ruling M4d-Q64).
    pub(crate) fn give_up(&self, id: &str) -> bool {
        let mut t = self.lock();
        t.active && t.gave_up.insert(id.to_owned())
    }

    /// Drops the timers whose session `snap` no longer holds, arms its TTL sessions that have
    /// none and no pending expiry (a given-up one too, ruling M4d-Q64), and prunes the warned
    /// and given-up IDs to it.
    pub(crate) fn resync(&self, snap: &Snapshot, now: Duration) {
        let unarmed: Vec<(String, String)> = {
            let mut t = self.lock();
            if !t.active {
                return;
            }
            let gone: Vec<String> = t
                .by_id
                .keys()
                .filter(|id| snap.session(id).is_none())
                .cloned()
                .collect();
            for id in gone {
                t.remove(&id);
            }
            t.warned.retain(|id| snap.session(id).is_some());
            t.gave_up.retain(|id| snap.session(id).is_some());
            snap.sessions()
                .filter(|s| !t.by_id.contains_key(&s.id) && !t.pending.contains_key(&s.id))
                .map(|s| (s.id.clone(), s.ttl.clone()))
                .collect()
        };
        for (id, ttl) in unarmed {
            self.arm(&id, &ttl, now);
        }
    }

    /// The earliest deadline.
    pub(crate) fn next_deadline(&self) -> Option<Duration> {
        self.lock().queue.first().map(|(due, _)| *due)
    }

    /// How many timers are armed.
    pub(crate) fn len(&self) -> usize {
        self.lock().by_id.len()
    }

    /// Waits until a deadline earlier than the ones before was armed.
    async fn earlier(&self) {
        self.0.earlier.notified().await;
    }
}

impl Timers {
    /// Empty and inactive, in `term`; keeps the generation counter.
    fn reset(&mut self, term: u64) {
        *self = Self {
            next_generation: self.next_generation,
            term,
            ..Self::default()
        };
    }

    /// Sets `id`'s deadline and attempt, replacing its timer; whether it is now the earliest.
    fn set(&mut self, id: String, due: Duration, attempt: u32) -> bool {
        self.unset(&id);
        self.queue.insert((due, id.clone()));
        self.by_id.insert(id, (due, attempt));
        self.queue.first().is_some_and(|(first, _)| *first == due)
    }

    /// Drops `id`'s timer and, unless its expiry is pending, its generation.
    fn remove(&mut self, id: &str) {
        self.unset(id);
        self.forget(id);
    }

    fn unset(&mut self, id: &str) {
        if let Some((due, _)) = self.by_id.remove(id) {
            self.queue.remove(&(due, id.to_owned()));
        }
    }

    /// Ends `id`'s expiry taken at `generation`; a later one stays pending.
    fn end(&mut self, id: &str, generation: u64) {
        if self.pending.get(id) == Some(&generation) {
            self.pending.remove(id);
        }
    }

    /// Drops `id`'s generation once it is neither armed nor pending.
    fn forget(&mut self, id: &str) {
        if !self.by_id.contains_key(id) && !self.pending.contains_key(id) {
            self.generations.remove(id);
        }
    }
}

/// Destroys an expired session; [`Server`] proposes it, a fake in unit tests.
pub(crate) trait Expire: Send + Sync {
    /// Proposes the destroy of session `id` unless the state no longer holds it or its expiry,
    /// taken at `generation`, is no longer current (ruling M4d-Q63).
    fn destroy<'a>(
        &'a self,
        id: &'a str,
        generation: u64,
    ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>>;
}

/// The `session-timers` subsystem: activates `timers`, then expires sessions at their
/// deadlines, at most [`EXPIRY_IN_FLIGHT`] at once, and resyncs every [`RESYNC_INTERVAL`] until
/// `stop`; the set is deactivated on the way out.
pub(crate) async fn run(
    timers: SessionTimers,
    expire: Arc<dyn Expire>,
    reader: Reader,
    clock: Arc<dyn Clock>,
    stop: CancellationToken,
) {
    /// Deactivates the set however `run` ends.
    struct Off(SessionTimers, u64);
    impl Drop for Off {
        fn drop(&mut self) {
            self.0.deactivate(self.1);
        }
    }

    let term = timers.activate(&reader, clock.monotonic());
    let _off = Off(timers.clone(), term);
    // Bounds (ruling M4d-Q49): at most EXPIRY_IN_FLIGHT tasks; `waiting` holds timers already
    // taken from the set, so at most the set's size.
    let mut in_flight = JoinSet::new();
    let mut waiting = VecDeque::new();
    let mut resync_at = clock.monotonic().saturating_add(RESYNC_INTERVAL);
    loop {
        let now = clock.monotonic();
        if now >= resync_at {
            timers.resync(&reader.snapshot(), now);
            resync_at = now.saturating_add(RESYNC_INTERVAL);
        }
        waiting.extend(timers.expired(now));
        let snap = reader.snapshot();
        while in_flight.len() < EXPIRY_IN_FLIGHT {
            let Some((id, attempt, generation)) = waiting.pop_front() else {
                break;
            };
            // ruling: M4d-Q49: a session gone from the state is dropped without a proposal;
            // M4d-Q63: so is one renewed since its timer fired.
            if snap.session(&id).is_none() || !timers.current(&id, generation) {
                timers.done(&id, generation);
                tokio::task::yield_now().await;
                if stop.is_cancelled() {
                    break;
                }
                continue;
            }
            // No line has the ID of a session: whoever reads it can release its locks.
            debug!("session expired"); // unsu text
            let expire = Arc::clone(&expire);
            in_flight.spawn(async move {
                let done = expire.destroy(&id, generation).await;
                (id, attempt, generation, done)
            });
        }
        let wake = timers.next_deadline().unwrap_or(resync_at).min(resync_at);
        tokio::select! {
            biased;
            () = stop.cancelled() => break,
            // Any end frees a slot, so the loop runs again.
            // shortcut: a panicked destroy (none can: no panics outside tests) leaves its session
            // pending, unarmed until the next term.
            Some(done) = in_flight.join_next() => match done {
                Ok((id, _, generation, Ok(()))) => timers.done(&id, generation),
                Ok((id, attempt, generation, Err(e))) => {
                    let now = clock.monotonic();
                    if !timers.retry(id.clone(), attempt, generation, now) && timers.give_up(&id) {
                        // unsu text
                        error!(error = ?crate::raft::logged(&e), "session invalidation failed, giving up");
                    }
                }
                Err(_) => {}
            },
            () = timers.earlier() => {}
            () = clock.sleep(wake.saturating_sub(now)) => {}
        }
    }
}

impl Expire for Server {
    /// `SessionRequest{Datacenter, Op: "destroy", Session{ID}}` through `propose_checked` with
    /// the destroy endpoint's existence check (ruling M4d-Q49) and the expiry's generation
    /// (Q63); counted in
    /// [`Server::session_expiries`] when proposed.
    fn destroy<'a>(
        &'a self,
        id: &'a str,
        generation: u64,
    ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>> {
        Box::pin(async move {
            let r = SessionRequest {
                datacenter: self.0.config.datacenter.clone(),
                op: "destroy".into(),
                session: Session {
                    id: id.to_owned(),
                    ..Session::default()
                },
                ..SessionRequest::default()
            };
            let entry = crate::endpoints::entry(MessageType::Session, &r).map_err(|e| e.text)?;
            let timers = &self.0.session_timers;
            // ruling: M4d-Q82
            self.unpaused().await;
            // ruling: M4d-Q107: it refuses the renewals, so only the next leader can judge.
            if self.0.leaving.load(Ordering::SeqCst) {
                return Ok(());
            }
            let checked = self.propose_checked(entry, |snap, _| {
                // ruling: M4d-Q63: a renew acknowledged before this check wins.
                let live = snap.session(id).is_some() && timers.current(id, generation);
                live.then_some(()).ok_or(())
            });
            match checked.await.map_err(|e| e.to_string())? {
                Ok(_) => {
                    self.0.session_expiries.fetch_add(1, Ordering::SeqCst);
                    Ok(())
                }
                Err(()) => Ok(()),
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;

    use kiyome_testkit::FakeClock;
    use tokio::sync::Semaphore;
    use unsu_state::{Store, write};
    use unsu_structs::{HealthCheck, RegisterRequest};

    use super::*;
    use crate::support::{Cluster, Opts, capture, register, session_create, sim};

    const S: Duration = Duration::from_secs(1);

    /// A store holding node `n1` with `serfHealth` passing and a session per `(id, ttl)`.
    fn store(sessions: &[(String, &str)]) -> Store {
        let mut store = Store::new();
        let mut w = write(&mut store, 1).unwrap();
        w.ensure_registration(&RegisterRequest {
            node: "n1".into(),
            address: "192.0.2.1".into(),
            checks: Some(vec![HealthCheck {
                check_id: "serfHealth".into(),
                status: "passing".into(),
                ..HealthCheck::default()
            }]),
            ..RegisterRequest::default()
        })
        .unwrap();
        w.commit();
        for (i, (id, ttl)) in (2..).zip(sessions) {
            let mut w = write(&mut store, i).unwrap();
            w.session_apply(&SessionRequest {
                op: "create".into(),
                session: Session {
                    id: id.clone(),
                    node: "n1".into(),
                    ttl: (*ttl).into(),
                    node_checks: Some(vec!["serfHealth".into()]),
                    ..Session::default()
                },
                ..SessionRequest::default()
            })
            .unwrap();
            w.commit();
        }
        store
    }

    fn active() -> SessionTimers {
        let t = SessionTimers::default();
        t.activate(&Store::new().reader(), Duration::ZERO);
        t
    }

    fn ids(n: usize, ttl: &'static str) -> Vec<(String, &'static str)> {
        (0..n).map(|i| (format!("t{i}"), ttl)).collect()
    }

    // req: KV-001, ARC-7
    #[test]
    fn timer_is_twice_the_ttl() {
        let t = active();
        t.arm("s1", "10s", Duration::ZERO);
        // server.md §6.2, S1
        assert_eq!(t.next_deadline(), Some(20 * S));
        assert_eq!(t.expired(Duration::from_millis(19_999)), []);
        assert_eq!(t.expired(20 * S), [("s1".to_owned(), 1, 0)]);
        assert_eq!((t.len(), t.next_deadline()), (0, None));
    }

    // req: KV-001, ARC-7
    #[test]
    fn renew_restarts_the_timer() {
        let t = active();
        t.arm("s1", "10s", Duration::ZERO);
        // server.md §6.2, S2: renewed at 12 s.
        t.arm("s1", "10s", 12 * S);
        assert_eq!(t.len(), 1);
        assert_eq!(t.expired(Duration::from_millis(31_900)), []);
        assert_eq!(t.expired(32 * S), [("s1".to_owned(), 1, 1)]);
    }

    // req: KV-001, ARC-7
    #[test]
    fn inactive_set_arms_nothing() {
        let t = SessionTimers::default();
        t.arm("s1", "10s", Duration::ZERO);
        assert_eq!(t.len(), 0);
        let term = t.activate(&Store::new().reader(), Duration::ZERO);
        t.arm("s1", "10s", Duration::ZERO);
        assert_eq!(t.len(), 1);
        t.deactivate(term);
        assert_eq!((t.len(), t.next_deadline()), (0, None));
        t.arm("s2", "10s", Duration::ZERO);
        assert!(!t.retry("s3".into(), 1, 0, Duration::ZERO));
        t.resync(&store(&ids(3, "10s")).snapshot(), Duration::ZERO);
        assert_eq!(t.len(), 0);
    }

    // req: KV-001, ARC-7
    #[test]
    fn late_cleanup_does_not_disable_the_next_term() {
        // ruling: M4d-Q66: term 1's cleanup runs after term 2 activated.
        let t = SessionTimers::default();
        let first = t.activate(&Store::new().reader(), Duration::ZERO);
        t.arm("s1", "10s", Duration::ZERO);
        let second = t.activate(&Store::new().reader(), Duration::ZERO);
        assert_eq!(t.len(), 0, "a new term starts empty");
        t.deactivate(first);
        t.arm("s2", "10s", Duration::ZERO);
        assert_eq!(t.len(), 1);
        t.deactivate(second);
        assert_eq!(t.len(), 0);
        t.arm("s3", "10s", Duration::ZERO);
        assert_eq!(t.len(), 0);
    }

    // req: KV-001, ARC-7
    #[test]
    fn restored_ttl_is_clamped_or_skipped() {
        for ttl in ["", "abc", "-5s", "0s"] {
            assert_eq!(timer_ttl(ttl), None, "{ttl:?}");
        }
        assert_eq!(timer_ttl("10s"), Some(20 * S));
        // ruling: M4d-Q49: above 24 h counts as 24 h.
        assert_eq!(timer_ttl("100h"), Some(Duration::from_hours(48)));

        // Not parsable or below 0 warns once per session; "" and 0 arm nothing silently.
        let logs = capture::Logs::default();
        let t = active();
        tracing::subscriber::with_default(logs.clone(), || {
            for _ in 0..2 {
                for (id, ttl) in [("bad", "abc"), ("neg", "-5s"), ("none", ""), ("zero", "0s")] {
                    t.arm(id, ttl, Duration::ZERO);
                }
            }
        });
        let warned: Vec<String> = logs
            .lines()
            .into_iter()
            .filter(|l| l.contains("session TTL not armed"))
            .collect();
        assert_eq!(warned.len(), 2, "{warned:?}");
        assert!(warned.iter().any(|l| l.contains("ttl=abc")), "{warned:?}");
        assert!(warned.iter().any(|l| l.contains("ttl=-5s")), "{warned:?}");
        assert!(!warned.concat().contains("session="), "{warned:?}");
        assert_eq!(t.len(), 0);
        // The warned IDs are pruned to the state at a resync.
        t.resync(&Store::new().snapshot(), Duration::ZERO);
        assert!(t.lock().warned.is_empty());
    }

    // req: KV-001, ARC-7
    #[test]
    fn timers_are_pruned_to_live_sessions() {
        let mut sessions = ids(10, "10s");
        sessions.extend([("none".to_owned(), ""), ("zero".to_owned(), "0s")]);
        let store = store(&sessions);
        let logs = capture::Logs::default();
        let t = SessionTimers::default();
        tracing::subscriber::with_default(logs.clone(), || {
            t.activate(&store.reader(), Duration::ZERO);
        });
        assert_eq!(t.len(), 10);
        // server.md §6.1: a session without a timer, and nothing logged.
        assert_eq!(logs.lines(), [] as [String; 0]);
        for i in 0..1000 {
            t.arm(&format!("other{i}"), "10s", Duration::ZERO);
        }
        assert_eq!(t.len(), 1010);
        t.resync(&store.snapshot(), S);
        assert_eq!(t.len(), 10);
        // The live ones keep their deadlines: a resync does not restart them.
        assert_eq!(t.next_deadline(), Some(20 * S));
    }

    // req: KV-001, ARC-7
    #[test]
    fn resync_arms_ttl_sessions_without_a_timer() {
        let store = store(&ids(2, "10s"));
        let t = SessionTimers::default();
        t.activate(&Store::new().reader(), Duration::ZERO);
        t.resync(&store.snapshot(), 5 * S);
        assert_eq!(t.len(), 2);
        assert_eq!(t.next_deadline(), Some(25 * S));
    }

    // req: KV-001, ARC-7
    #[test]
    fn failed_expiry_retries_with_doubling_pauses() {
        let t = active();
        // server.md §10: 6 attempts, a pause of 10 s doubling.
        for attempt in 1..=6 {
            t.arm(&format!("s{attempt}"), "1h", Duration::ZERO);
        }
        let taken = t.expired(Duration::from_hours(2));
        for ((id, _, generation), (attempt, pause)) in
            taken.into_iter().zip((1..=6).zip([10, 20, 40, 80, 160]))
        {
            assert!(t.retry(id.clone(), attempt, generation, Duration::ZERO));
            let due = t.lock().by_id[&id];
            assert_eq!(due, (pause * S, attempt + 1), "attempt {attempt}");
        }
        assert!(!t.retry("s6".into(), 6, 5, Duration::ZERO));
        assert_eq!(t.len(), 5);
        // Nothing is left pending: the given-up one and the re-armed ones are done.
        assert!(t.lock().pending.is_empty());
        assert_eq!(t.expired(10 * S), [("s1".to_owned(), 2, 0)]);
    }

    // req: KV-001, ARC-7
    #[test]
    fn activate_then_arm_is_one_timer() {
        let store = store(&[("s1".to_owned(), "10s")]);
        let t = SessionTimers::default();
        t.activate(&store.reader(), Duration::ZERO);
        // ruling: M4d-Q59: the create's endpoint arms it again after its commit.
        t.arm("s1", "10s", Duration::ZERO);
        assert_eq!(t.len(), 1);
        assert_eq!(t.lock().queue.len(), 1);
        assert_eq!(t.expired(20 * S), [("s1".to_owned(), 1, 1)]);
    }

    // req: KV-001, ARC-7
    #[test]
    fn retry_after_a_renew_keeps_the_renewed_timer() {
        let t = active();
        t.arm("s1", "10s", Duration::ZERO);
        let [(id, attempt, generation)] = t.expired(20 * S).try_into().unwrap();
        // ruling: M4d-Q63: renewed while its destroy was in flight.
        t.arm("s1", "10s", 21 * S);
        assert!(!t.current("s1", generation));
        assert!(t.retry(id, attempt, generation, 22 * S));
        assert_eq!(t.lock().by_id["s1"], (41 * S, 1));
        assert!(t.lock().pending.is_empty());
    }

    // req: KV-001, ARC-7
    #[test]
    fn resync_does_not_re_arm_a_pending_expiry() {
        let store = store(&[("s1".to_owned(), "10s")]);
        let t = SessionTimers::default();
        t.activate(&store.reader(), Duration::ZERO);
        let [(id, _, generation)] = t.expired(20 * S).try_into().unwrap();
        t.resync(&store.snapshot(), 21 * S);
        assert_eq!(t.len(), 0);
        assert!(t.current(&id, generation));
        t.done(&id, generation);
        // Once it ended, the resync arms it again.
        t.resync(&store.snapshot(), 22 * S);
        assert_eq!(t.len(), 1);
    }

    /// Destroys that start, count, and end only when a permit is added.
    struct Stuck {
        started: AtomicUsize,
        finish: Semaphore,
    }

    impl Expire for Stuck {
        fn destroy<'a>(
            &'a self,
            _id: &'a str,
            _generation: u64,
        ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>> {
            Box::pin(async move {
                self.started.fetch_add(1, Ordering::SeqCst);
                self.finish.acquire().await.unwrap().forget();
                Ok(())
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

    // req: KV-001, ARC-7
    #[tokio::test]
    async fn expiries_run_at_most_64_at_once() {
        let store = store(&ids(100, "10s"));
        let stuck = Arc::new(Stuck {
            started: AtomicUsize::new(0),
            finish: Semaphore::new(0),
        });
        let clock = FakeClock::default();
        let (timers, stop) = (SessionTimers::default(), CancellationToken::new());
        let task = tokio::spawn(run(
            timers.clone(),
            Arc::clone(&stuck) as Arc<dyn Expire>,
            store.reader(),
            Arc::new(clock.clone()),
            stop.clone(),
        ));
        until(|| timers.len() == 100).await;
        clock.advance(20 * S);
        until(|| stuck.started.load(Ordering::SeqCst) >= EXPIRY_IN_FLIGHT).await;
        assert_eq!(stuck.started.load(Ordering::SeqCst), 64);
        stuck.finish.add_permits(1);
        until(|| stuck.started.load(Ordering::SeqCst) > 64).await;
        assert_eq!(stuck.started.load(Ordering::SeqCst), 65);
        stop.cancel();
        task.await.unwrap();
        // Deactivated on the way out.
        assert_eq!(timers.len(), 0);
        timers.arm("x", "10s", Duration::ZERO);
        assert_eq!(timers.len(), 0);
    }

    /// Destroys that fail, recording the IDs.
    #[derive(Default)]
    struct Failing(Mutex<Vec<String>>);

    impl Expire for Failing {
        fn destroy<'a>(
            &'a self,
            id: &'a str,
            _generation: u64,
        ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>> {
            self.0.lock().unwrap().push(id.to_owned());
            Box::pin(async { Err("no quorum".to_owned()) })
        }
    }

    // req: KV-001, ARC-7
    #[tokio::test]
    async fn failed_expiry_gives_up_after_six_attempts_and_a_gone_session_proposes_nothing() {
        // ruling: M4d-Q64: retried by the next resync, the ERROR once per session and term.
        let mut store = store(&[("a".to_owned(), "10s"), ("b".to_owned(), "10s")]);
        let failing = Arc::new(Failing::default());
        let clock = FakeClock::default();
        let (timers, stop) = (SessionTimers::default(), CancellationToken::new());
        let logs = capture::Logs::default();
        let task = tokio::spawn(tracing::instrument::WithSubscriber::with_subscriber(
            run(
                timers.clone(),
                Arc::clone(&failing) as Arc<dyn Expire>,
                store.reader(),
                Arc::new(clock.clone()),
                stop.clone(),
            ),
            logs.clone(),
        ));
        until(|| timers.len() == 2).await;
        let mut w = write(&mut store, 100).unwrap();
        w.invalidate_session("b");
        w.commit();
        // server.md §10: at 20 s, then after pauses of 10, 20, 40, 80 and 160 s.
        for step in [20, 10, 20, 40, 80, 160] {
            clock.advance(step * S);
            until(|| true).await;
        }
        assert_eq!(*failing.0.lock().unwrap(), ["a"; 6]);
        assert_eq!(timers.len(), 0);
        // 330 s: the resync at 360 s arms it again; it gives up again at 690 s.
        for _ in 0..40 {
            clock.advance(10 * S);
            until(|| true).await;
        }
        assert_eq!(*failing.0.lock().unwrap(), ["a"; 12]);
        let lines = logs.lines();
        let gave_up = lines
            .iter()
            .filter(|l| l.contains("session invalidation failed, giving up"))
            .count();
        assert_eq!(gave_up, 1);
        // Who reads the ID of a session can release its locks.
        assert!(!lines.concat().contains("session="), "{lines:?}");
        stop.cancel();
        task.await.unwrap();
    }

    /// One destroy, held until `release`, that then proposes only if its expiry is current,
    /// as [`Server`]'s check does.
    struct Held {
        timers: SessionTimers,
        started: Semaphore,
        release: Semaphore,
        proposed: Mutex<Vec<bool>>,
    }

    impl Expire for Held {
        fn destroy<'a>(
            &'a self,
            id: &'a str,
            generation: u64,
        ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>> {
            Box::pin(async move {
                self.started.add_permits(1);
                self.release.acquire().await.unwrap().forget();
                let current = self.timers.current(id, generation);
                self.proposed.lock().unwrap().push(current);
                Ok(())
            })
        }
    }

    // req: KV-001, ARC-7
    #[tokio::test]
    async fn renew_after_the_timer_fired_keeps_the_session() {
        let store = store(&[("s1".to_owned(), "10s")]);
        let clock = FakeClock::default();
        let (timers, stop) = (SessionTimers::default(), CancellationToken::new());
        let held = Arc::new(Held {
            timers: timers.clone(),
            started: Semaphore::new(0),
            release: Semaphore::new(0),
            proposed: Mutex::default(),
        });
        let task = tokio::spawn(run(
            timers.clone(),
            Arc::clone(&held) as Arc<dyn Expire>,
            store.reader(),
            Arc::new(clock.clone()),
            stop.clone(),
        ));
        until(|| timers.len() == 1).await;
        clock.advance(20 * S);
        until(|| held.started.available_permits() == 1).await;
        held.started.acquire().await.unwrap().forget();
        // ruling: M4d-Q63: the renew is acknowledged before the proposal.
        timers.arm("s1", "10s", clock.monotonic());
        held.release.add_permits(1);
        until(|| !held.proposed.lock().unwrap().is_empty()).await;
        assert_eq!(*held.proposed.lock().unwrap(), [false]);
        assert_eq!(timers.next_deadline(), Some(40 * S));
        // The renewed timer fires and, unrenewed, proposes.
        clock.advance(20 * S);
        until(|| held.started.available_permits() == 1).await;
        held.started.acquire().await.unwrap().forget();
        held.release.add_permits(1);
        until(|| held.proposed.lock().unwrap().len() == 2).await;
        assert_eq!(*held.proposed.lock().unwrap(), [false, true]);
        stop.cancel();
        task.await.unwrap();
    }

    // req: KV-001, ARC-7
    #[tokio::test]
    async fn renew_while_the_expiry_waits_for_a_slot_starts_no_destroy() {
        // ruling: M4d-Q63: 64 destroys in flight, the 65th waits and is renewed.
        let sessions: Vec<_> = (0..65).map(|i| (format!("t{i:02}"), "10s")).collect();
        let store = store(&sessions);
        let stuck = Arc::new(Stuck {
            started: AtomicUsize::new(0),
            finish: Semaphore::new(0),
        });
        let clock = FakeClock::default();
        let (timers, stop) = (SessionTimers::default(), CancellationToken::new());
        let task = tokio::spawn(run(
            timers.clone(),
            Arc::clone(&stuck) as Arc<dyn Expire>,
            store.reader(),
            Arc::new(clock.clone()),
            stop.clone(),
        ));
        until(|| timers.len() == 65).await;
        clock.advance(20 * S);
        until(|| stuck.started.load(Ordering::SeqCst) >= EXPIRY_IN_FLIGHT).await;
        timers.arm("t64", "10s", clock.monotonic());
        stuck.finish.add_permits(64);
        until(|| timers.lock().pending.is_empty()).await;
        assert_eq!(stuck.started.load(Ordering::SeqCst), 64);
        assert_eq!(timers.next_deadline(), Some(40 * S));
        stop.cancel();
        task.await.unwrap();
    }

    // req: KV-001, RFT-004
    #[test]
    fn server_destroys_only_for_a_current_expiry() {
        // ruling: M4d-Q63: a renew acknowledged before the proposal's check wins.
        let mut sim = sim(60);
        let c = Cluster::start(&mut sim, 1, &Opts::default());
        sim.client("test", async move {
            c.started().await?;
            c.wait_leader(&[1]).await?;
            c.propose(&[1], register("n1")).await?;
            c.propose(&[1], session_create("s1", "n1")).await?;
            let s = c.server(1).unwrap();
            let held = || s.reader().snapshot().session("s1").is_some();
            assert!(held());
            let timers = &s.0.session_timers;
            timers.activate(&s.reader(), Duration::ZERO);
            timers.arm("s1", "10s", Duration::ZERO);
            let [(id, _, fired)] = timers.expired(20 * S).try_into().unwrap();
            timers.arm("s1", "10s", 20 * S);
            Expire::destroy(&s, &id, fired).await?;
            assert!(held());
            assert_eq!(s.session_expiries(), 0);
            let [(id, _, fired)] = timers.expired(40 * S).try_into().unwrap();
            Expire::destroy(&s, &id, fired).await?;
            assert!(!held());
            assert_eq!(s.session_expiries(), 1);
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: KV-001, RFT-004
    #[test]
    fn a_leaving_leader_ends_no_session() {
        // ruling: M4d-Q107: it refuses the renewals.
        let mut sim = sim(60);
        let c = Cluster::start(&mut sim, 1, &Opts::default());
        sim.client("test", async move {
            c.started().await?;
            c.wait_leader(&[1]).await?;
            c.propose(&[1], register("n1")).await?;
            c.propose(&[1], session_create("s1", "n1")).await?;
            let s = c.server(1).unwrap();
            let timers = &s.0.session_timers;
            timers.activate(&s.reader(), Duration::ZERO);
            timers.arm("s1", "10s", Duration::ZERO);
            let [(id, _, fired)] = timers.expired(20 * S).try_into().unwrap();
            s.hand_over().await?;
            Expire::destroy(&s, &id, fired).await?;
            assert!(s.reader().snapshot().session("s1").is_some());
            assert_eq!(s.session_expiries(), 0);
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: KV-001, ARC-7
    #[test]
    fn a_stale_expiry_that_ends_late_keeps_the_newer_one() {
        // ruling: M4d-Q63: renewed while its destroy was in flight, then fired again.
        for failed in [false, true] {
            let t = active();
            t.arm("s1", "10s", Duration::ZERO);
            let [(id, attempt, stale)] = t.expired(20 * S).try_into().unwrap();
            t.arm("s1", "10s", 20 * S);
            let [(_, _, newer)] = t.expired(40 * S).try_into().unwrap();
            if failed {
                assert!(t.retry(id.clone(), attempt, stale, 41 * S));
            } else {
                t.done(&id, stale);
            }
            assert!(t.current(&id, newer), "failed: {failed}");
            assert_eq!(t.len(), 0);
            t.done(&id, newer);
            let t = t.lock();
            assert!(t.pending.is_empty() && t.generations.is_empty());
        }
    }
}
