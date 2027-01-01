//! What the results of a check make of its status.

use std::time::Duration;

use crate::{State, Status};

/// How many results in a row a status needs (`checks.md` §9). TTL checks have none.
#[derive(Clone)]
pub struct Counter {
    successes: u32,
    failures: u32,
    success: u32,
    warning: u32,
    critical: u32,
}

impl Counter {
    /// A check that was registered or started just now: its first result counts. The thresholds are
    /// `SuccessBeforePassing`, `FailuresBeforeWarning` and `FailuresBeforeCritical`; 0 is none, and
    /// without the second only the third counts.
    #[must_use]
    pub fn new(success: u32, warning: u32, critical: u32) -> Self {
        Self {
            successes: success,
            failures: critical,
            success,
            warning: if warning == 0 { critical } else { warning },
            critical,
        }
    }

    /// The counter after `result`, and what the check shows from then on. `None`: nothing changes, not
    /// even the output.
    #[must_use]
    pub fn step(&self, result: State) -> (Self, Option<State>) {
        let mut next = self.clone();
        // A `warning` is a success.
        let said = if result.status == Status::Critical {
            next.failures = self.failures.saturating_add(1);
            next.successes = 0;
            if next.failures >= self.critical {
                Some(result)
            } else if next.failures >= self.warning {
                Some(State {
                    status: Status::Warning,
                    ..result
                })
            } else {
                None
            }
        } else {
            next.successes = self.successes.saturating_add(1);
            next.failures = 0;
            (next.successes >= self.success).then_some(result)
        };
        (next, said)
    }
}

/// Since when a check is critical by a result, for `DeregisterCriticalServiceAfter` (`checks.md` §10).
/// Times are monotonic, since any fixed point. A check that was registered or started just now has the
/// default.
#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub struct Critical(Option<Duration>);

impl Critical {
    /// After a result at `now` that made or left the status `status`.
    #[must_use]
    pub fn step(self, status: Status, now: Duration) -> Self {
        Self((status == Status::Critical).then(|| self.0.unwrap_or(now)))
    }

    /// Whether it is critical by a result.
    #[must_use]
    pub fn is_running(self) -> bool {
        self.0.is_some()
    }

    /// Whether it is critical for `after` or longer.
    #[must_use]
    pub fn is_over(self, after: Duration, now: Duration) -> bool {
        self.0
            .is_some_and(|since| now.saturating_sub(since) >= after)
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;
    use crate::Status::{Critical as C, Passing as P, Warning as W};

    fn state(status: Status, output: &str) -> State {
        State {
            status,
            output: output.to_owned(),
        }
    }

    /// What `counter` says to each of `results`, as in the tables: the status alone.
    fn said(mut counter: Counter, results: &[Status]) -> Vec<Option<Status>> {
        let step = |r: &Status| {
            let (next, said) = counter.step(state(*r, ""));
            counter = next;
            said.map(|s| s.status)
        };
        results.iter().map(step).collect()
    }

    /// The number of `key` in a definition as the log has it.
    fn number(definition: &str, key: &str) -> i64 {
        let value = definition.split(&format!("'{key}': ")).nth(1);
        value.map_or(0, |v| v.split([',', '}']).next().unwrap().parse().unwrap())
    }

    /// What the agent showed after each change, by the log of a run, for the check that `head` and `line`
    /// describe; and what a counter makes of the same answers.
    fn assert_row(head: &str, line: &str) {
        let (definition, answers) = head.split_once(" answers ").unwrap();
        let answers: Vec<_> = answers.split(" -> ").next().unwrap().split(' ').collect();
        // checks.md §9: a negative S counts as 0, a negative W as 1.
        let s = number(definition, "SuccessBeforePassing").max(0);
        let w = number(definition, "FailuresBeforeWarning").abs();
        let c = number(definition, "FailuresBeforeCritical");
        let [s, w, c] = [s, w, c].map(|n| u32::try_from(n).unwrap());

        let events: Vec<_> = line.split(", ").collect();
        let asked = events.iter().filter(|e| e.starts_with('[')).count();
        // The first is what the check had before its first run.
        let seen = events
            .iter()
            .filter(|e| !e.starts_with('[') && !e.ends_with("''"));
        let seen: Vec<_> = seen.map(|e| (*e).to_owned()).collect();

        // After `n` answers; the last one of the row goes on.
        let expected = |n: usize| {
            let mut counter = Counter::new(s, w, c);
            let mut all: Vec<String> = Vec::new();
            for i in (0..n).map(|i| i.min(answers.len() - 1)) {
                let status = [("P", P), ("W", W), ("C", C)];
                let status = status
                    .into_iter()
                    .find(|(a, _)| *a == answers[i])
                    .unwrap()
                    .1;
                let (next, said) = counter.step(state(status, &format!("{}{}", answers[i], i + 1)));
                counter = next;
                all.extend(said.map(|s| format!("{} {}", s.status.as_str(), s.output)));
                all.dedup();
            }
            all
        };
        // The log ends in the middle: the last two answers can have come to nobody yet.
        assert!(
            asked > 2 && expected(asked).starts_with(&seen),
            "{head}: {seen:?}, {:?}",
            expected(asked)
        );
        assert!(seen.len() >= expected(asked - 2).len(), "{head}: {seen:?}");
    }

    // req: CHK-001 (checks.md §9)
    #[test]
    fn the_recorded_rows_of_the_thresholds() {
        let dir = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../fixtures/server/m11/logs/"
        );
        for run in ["c2count-1.txt", "c2count-2.txt"] {
            let log = std::fs::read_to_string(format!("{dir}{run}")).unwrap();
            let lines: Vec<_> = log.lines().collect();
            let mut rows = 0;
            for pair in lines.windows(2) {
                let what = "[answer] and what the agent said then: ";
                if let Some((_, line)) = pair[1].split_once(what) {
                    assert_row(pair[0].split_once("## ").unwrap().1, line);
                    rows += 1;
                }
            }
            assert_eq!(rows, 28, "{run}");
        }
    }

    // req: CHK-001 (checks.md §9)
    #[test]
    fn the_first_result_counts() {
        for first in [P, W, C] {
            assert_eq!(said(Counter::new(5, 5, 5), &[first]), [Some(first)]);
        }
        // Only the first one.
        assert_eq!(
            said(Counter::new(2, 2, 3), &[P, C, C, C, P, P]),
            [Some(P), None, Some(W), Some(C), None, Some(P)]
        );
    }

    // req: CHK-001 (checks.md §9)
    #[test]
    fn below_a_threshold_the_output_stays() {
        let (counter, _) = Counter::new(2, 2, 3).step(state(P, "well"));
        let (counter, said) = counter.step(state(C, "one"));
        assert!(said.is_none());
        // The output of the failure, though the status is another.
        let (counter, said) = counter.step(state(C, "two"));
        assert!(said == Some(state(W, "two")));
        let (counter, said) = counter.step(state(C, "three"));
        assert!(said == Some(state(C, "three")));
        assert!(counter.step(state(P, "four")).1.is_none());
    }

    // req: CHK-001 (checks.md §9)
    #[test]
    fn zero_one_and_nothing_are_one() {
        let row = [P, C, P, W, C, C, P];
        for (s, c) in [(0, 0), (1, 0), (0, 1), (1, 1)] {
            assert_eq!(said(Counter::new(s, 0, c), &row), row.map(Some));
        }
        // Without a W there is no warning of a failure.
        assert_eq!(
            said(Counter::new(0, 0, 3), &[P, C, C, C]),
            [Some(P), None, None, Some(C)]
        );
        assert_eq!(
            said(Counter::new(0, 1, 3), &[P, C, C, C]),
            [Some(P), Some(W), Some(W), Some(C)]
        );
    }

    fn any_status() -> impl Strategy<Value = Status> {
        prop_oneof![Just(P), Just(W), Just(C)]
    }

    proptest! {
        // req: CHK-001 (checks.md §9)
        #[test]
        fn three_failures_in_a_row_are_critical(
            before in proptest::collection::vec(any_status(), 0..40),
            s in 0_u32..6,
            w in 0_u32..4,
        ) {
            let counter = Counter::new(s, w, 3);
            let all = said(counter, &[&before[..], &[C, C, C]].concat());
            prop_assert_eq!(all.last(), Some(&Some(C)));
        }
    }

    // req: CHK-001 (checks.md §9)
    #[test]
    fn a_counter_comes_to_no_end() {
        let mut counter = Counter::new(u32::MAX, 0, u32::MAX);
        for result in [P, P, C, C] {
            counter = counter.step(state(result, "")).0;
        }
        assert!(counter.step(state(C, "")).1.is_none());
    }

    // req: CHK-001 (checks.md §10)
    #[test]
    fn critical_counts_from_its_first_result() {
        let at = Duration::from_secs;
        let new = Critical::default();
        assert!(!new.is_over(at(0), at(1000)));
        // Another result that is critical does not begin anew.
        let since = new.step(C, at(10)).step(C, at(50));
        assert!(!since.is_over(at(60), at(70).saturating_sub(Duration::from_nanos(1))));
        assert!(since.is_over(at(60), at(70)));
        for other in [P, W] {
            let since = since.step(other, at(55));
            assert!(!since.is_over(at(0), at(1000)));
            let since = since.step(C, at(60));
            assert!(!since.is_over(at(60), at(119)) && since.is_over(at(60), at(120)));
        }
    }
}
