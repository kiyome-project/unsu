//! A TTL check: critical when nobody beats it in time (`agent.md` §5.2).

use std::time::Duration;

use crate::{State, Update};

/// What happens to a TTL check.
pub enum Event {
    /// Somebody reports a state.
    Beat(State),
    /// Time goes by.
    Tick,
}

/// A TTL check at one moment. Times are monotonic, since any fixed point.
#[derive(Clone)]
pub struct Ttl {
    full: Duration,
    /// When it runs out; `None` after it has, until the next beat.
    ends: Option<Duration>,
    /// Whether [`Ttl::state`] has the output of a beat since the start.
    beaten: bool,
    state: State,
}

impl Ttl {
    /// A check that has `state` and its full time from `now` on: a new one, or one after a restart
    /// (`agent.md` §5.2).
    #[must_use]
    pub fn new(ttl: Duration, state: State, now: Duration) -> Self {
        Self {
            full: ttl,
            ends: Some(now.saturating_add(ttl)),
            beaten: false,
            state,
        }
    }

    /// The same check, registered again with `ttl`: it keeps its state and has its full time.
    #[must_use]
    pub fn again(self, ttl: Duration, now: Duration) -> Self {
        Self {
            full: ttl,
            ends: Some(now.saturating_add(ttl)),
            ..self
        }
    }

    /// The same check with the full time `ttl` since its last beat, if it is not over yet.
    #[must_use]
    pub fn retimed(self, ttl: Duration) -> Self {
        let since = |ends: Duration| ends.saturating_sub(self.full);
        Self {
            full: ttl,
            ends: self.ends.map(|ends| since(ends).saturating_add(ttl)),
            ..self
        }
    }

    /// The check after `event` at `now`, and what is new. A beat counts, however late it is, also in
    /// the instant in which the time runs out.
    #[must_use]
    pub fn step(&self, event: Event, now: Duration) -> (Self, Update) {
        let next = match event {
            Event::Beat(state) => Self {
                full: self.full,
                ends: Some(now.saturating_add(self.full)),
                beaten: true,
                state,
            },
            Event::Tick if self.ends.is_some_and(|ends| now >= ends) => Self {
                full: self.full,
                ends: None,
                beaten: false,
                state: State {
                    status: crate::Status::Critical,
                    output: self.expired(),
                },
            },
            Event::Tick => self.clone(),
        };
        let update = next.state.since(&self.state);
        (next, update)
    }

    // agent.md §5.2: without the last output after a restart.
    fn expired(&self) -> String {
        let last = &self.state.output;
        if self.beaten && !last.is_empty() {
            format!("TTL expired (last output before timeout follows): {last}")
        } else {
            "TTL expired".to_owned()
        }
    }

    /// When the next [`Event::Tick`] changes something.
    #[must_use]
    pub fn ends(&self) -> Option<Duration> {
        self.ends
    }

    /// Its full time.
    #[must_use]
    pub fn ttl(&self) -> Duration {
        self.full
    }

    /// Its state.
    #[must_use]
    pub fn state(&self) -> &State {
        &self.state
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Status::{self, Critical, Passing, Warning};

    const TTL: Duration = Duration::from_secs(30);

    fn at(secs: u64) -> Duration {
        Duration::from_secs(secs)
    }

    fn before(t: Duration) -> Duration {
        t.saturating_sub(Duration::from_nanos(1))
    }

    fn state(status: Status, output: &str) -> State {
        let output = output.to_owned();
        State { status, output }
    }

    fn shown(t: &Ttl) -> (Status, &str) {
        (t.state().status, &t.state().output)
    }

    /// Takes `event` and returns what is new.
    fn step(t: &mut Ttl, event: Event, now: Duration) -> Update {
        let (next, update) = t.step(event, now);
        *t = next;
        update
    }

    // req: CHK-001
    #[test]
    fn it_runs_out_exactly_at_its_ttl() {
        let mut t = Ttl::new(TTL, state(Critical, ""), at(5));
        assert_eq!(
            step(&mut t, Event::Beat(state(Passing, "ok")), at(10)),
            Update::Status
        );
        assert_eq!(t.ends(), Some(at(40)));
        assert_eq!(step(&mut t, Event::Tick, before(at(40))), Update::None);
        assert_eq!(shown(&t), (Passing, "ok"));
        assert_eq!(step(&mut t, Event::Tick, at(40)), Update::Status);
        // agent.md §5.2
        let text = "TTL expired (last output before timeout follows): ok";
        assert_eq!(shown(&t), (Critical, text));
        // Once.
        assert_eq!(t.ends(), None);
        assert_eq!(step(&mut t, Event::Tick, at(400)), Update::None);
        assert_eq!(shown(&t), (Critical, text));
        assert_eq!(
            step(&mut t, Event::Beat(state(Passing, "")), at(500)),
            Update::Status
        );
        assert_eq!((t.ends(), shown(&t)), (Some(at(530)), (Passing, "")));
        step(&mut t, Event::Tick, at(530));
        assert_eq!(shown(&t), (Critical, "TTL expired"));
    }

    // req: CHK-001
    #[test]
    fn a_beat_in_the_instant_of_the_end_counts() {
        let first = Ttl::new(TTL, state(Passing, "a"), at(0));
        let beat = || Event::Beat(state(Passing, "b"));
        let mut t = first.clone();
        assert_eq!(step(&mut t, beat(), at(30)), Update::Output);
        assert_eq!(step(&mut t, Event::Tick, at(30)), Update::None);
        assert_eq!((t.ends(), shown(&t)), (Some(at(60)), (Passing, "b")));
        let mut t = first;
        step(&mut t, Event::Tick, at(30));
        step(&mut t, beat(), at(30));
        assert_eq!((t.ends(), shown(&t)), (Some(at(60)), (Passing, "b")));
    }

    // req: CHK-001
    #[test]
    fn warn_and_fail_hold_until_it_runs_out() {
        for status in [Warning, Critical] {
            let mut t = Ttl::new(TTL, state(Passing, ""), at(0));
            assert_eq!(
                step(&mut t, Event::Beat(state(status, "x")), at(1)),
                Update::Status
            );
            assert_eq!(step(&mut t, Event::Tick, before(at(31))), Update::None);
            assert_eq!(shown(&t), (status, "x"));
            let new = step(&mut t, Event::Tick, at(31));
            assert_eq!(new == Update::Output, status == Critical);
            assert_eq!(
                shown(&t),
                (
                    Critical,
                    "TTL expired (last output before timeout follows): x"
                )
            );
        }
    }

    // req: CHK-001, AGT-003
    #[test]
    fn after_a_restart_it_has_its_full_time_and_no_last_output() {
        let mut t = Ttl::new(TTL, state(Passing, "from-pass"), at(100));
        assert_eq!(step(&mut t, Event::Tick, before(at(130))), Update::None);
        assert_eq!(shown(&t), (Passing, "from-pass"));
        step(&mut t, Event::Tick, at(130));
        assert_eq!(shown(&t), (Critical, "TTL expired"));
    }

    // req: CHK-001
    #[test]
    fn registered_again_it_keeps_its_state_and_takes_the_new_ttl() {
        let mut t = Ttl::new(TTL, state(Critical, ""), at(0));
        step(&mut t, Event::Beat(state(Warning, "w")), at(10));
        let mut t = t.again(at(5), at(20));
        assert_eq!(
            (t.ttl(), t.ends(), shown(&t)),
            (at(5), Some(at(25)), (Warning, "w"))
        );
        step(&mut t, Event::Tick, at(25));
        let text = "TTL expired (last output before timeout follows): w";
        assert_eq!(shown(&t), (Critical, text));
    }

    // req: CHK-001
    #[test]
    fn a_clock_that_stands_still_or_ends_changes_nothing() {
        let mut t = Ttl::new(TTL, state(Passing, ""), at(7));
        for _ in 0..1000 {
            assert_eq!(step(&mut t, Event::Tick, at(7)), Update::None);
        }
        assert_eq!(t.ends(), Some(at(37)));
        let mut t = Ttl::new(Duration::MAX, state(Passing, ""), at(7));
        assert_eq!(
            step(&mut t, Event::Tick, before(Duration::MAX)),
            Update::None
        );
    }
}
