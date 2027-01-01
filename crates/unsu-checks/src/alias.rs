//! What an alias makes of the checks that it sees (`checks.md` §8; ruling M11-Q3).

use crate::{OUTPUT_MAX, State, Status};

/// A check that an alias sees.
#[derive(Clone, Copy)]
pub struct Seen<'a> {
    /// Its name.
    pub name: &'a str,
    /// Its status.
    pub status: Status,
    /// Its output.
    pub output: &'a str,
    /// Whether it is an alias, whose output is left out: two that see each other would repeat theirs
    /// without an end.
    pub is_alias: bool,
}

/// The state of an alias that sees `checks`: the worst one counts, and of several the first.
pub fn state<'a>(checks: impl IntoIterator<Item = Seen<'a>>) -> State {
    let mut worst: Option<Seen<'_>> = None;
    for check in checks {
        if worst.is_none_or(|w| check.status > w.status) {
            worst = Some(check);
        }
    }
    let (status, output) = match worst {
        None => (Status::Passing, "No checks found.".to_owned()),
        Some(w) if w.status == Status::Passing => (w.status, "All checks passing.".to_owned()),
        Some(w) => {
            let output = if w.is_alias { "" } else { w.output };
            (
                w.status,
                format!("Aliased check {:?} failing: {output}", w.name),
            )
        }
    };
    State { status, output }.cut()
}

impl State {
    /// With the first [`OUTPUT_MAX`] bytes of its output at most.
    fn cut(mut self) -> Self {
        let end = self.output.floor_char_boundary(OUTPUT_MAX);
        self.output.truncate(end);
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Status::{Critical, Passing, Warning};

    fn seen<'a>(name: &'a str, status: Status, output: &'a str) -> Seen<'a> {
        Seen {
            name,
            status,
            output,
            is_alias: false,
        }
    }

    // req: CHK-001 (checks.md §8)
    #[test]
    fn the_worst_check_counts() {
        let (p, w) = (seen("p", Passing, "x"), seen("first", Warning, ""));
        let (c, d) = (
            seen("second", Critical, "bad"),
            seen("third", Critical, "worse"),
        );
        let alias = Seen {
            is_alias: true,
            ..d
        };
        for (checks, status, output) in [
            (vec![], Passing, "No checks found."),
            (vec![p, p], Passing, "All checks passing."),
            (vec![p, w, p], Warning, r#"Aliased check "first" failing: "#),
            (
                vec![w, c, d, p],
                Critical,
                r#"Aliased check "second" failing: bad"#,
            ),
            (
                vec![alias, c],
                Critical,
                r#"Aliased check "third" failing: "#,
            ),
        ] {
            let state = state(checks);
            assert_eq!((state.status, &*state.output), (status, output));
        }
        let long = "é".repeat(OUTPUT_MAX);
        let state = state([seen("a", Critical, &long)]);
        assert!((OUTPUT_MAX - 1..=OUTPUT_MAX).contains(&state.output.len()));
    }
}
